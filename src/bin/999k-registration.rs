#[path = "../cloud/enrollment_store.rs"]
mod enrollment_store;
#[path = "../cloud/hosted_cloudflare.rs"]
mod hosted_cloudflare;
#[path = "../cloud/hosted_email.rs"]
mod hosted_email;
#[path = "../cloud/hosted_registration_http.rs"]
mod hosted_registration_http;
#[path = "../cloud/hosted_registration_lifecycle.rs"]
mod hosted_registration_lifecycle;

#[path = "../cloud/operator_preflight.rs"]
mod operator_preflight;

use clap::{ArgGroup, Parser, Subcommand};
use enrollment_store::{
    DEFAULT_HOSTED_CAPACITY, Enrollment, EnrollmentState, LifecycleRecord, Registry, RegistryError,
};
#[path = "../cloud/hosted_origin.rs"]
mod hosted_origin;
use hosted_cloudflare::lifecycle::SavedCloudflareInstallation;
use hosted_cloudflare::{CloudflareProvisioner, CloudflareResources, valid_public_mcp_path};
use hosted_email::{SmtpMailer, SmtpSettings};
use hosted_origin::{HostedDotOauth, UnixOrigin};
use hosted_registration_http::{
    RegistrationHttpError as HttpError, RegistrationResponse, RequestKind, approval_blocked,
    approval_result, json_response, login_form, otp_form, parse_request,
};
use http::{Method, Request, StatusCode, header};
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use p_999k::{arrival_notify, private_file};
use reqwest::Url;
use serde::Deserialize;
use serde_json::json;
use std::{
    convert::Infallible,
    io::{self, Read},
    net::Ipv4Addr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{net::TcpListener, sync::Semaphore};
use uuid::Uuid;

#[derive(Parser)]
#[command(
    name = "999k-registration",
    about = "Serve and manage hosted 999K registration",
    subcommand_negates_reqs = true,
    args_conflicts_with_subcommands = true,
    group(ArgGroup::new("operation").args(["list", "status", "revoke", "reissue", "track_dot_access"]))
)]
struct Options {
    #[command(subcommand)]
    command: Option<Command>,
    #[arg(long, required = true)]
    home: Option<PathBuf>,
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..), required_unless_present = "operation", conflicts_with = "operation")]
    port: Option<u16>,
    /// List registrations and the recorded Cloudflare lifecycle state.
    #[arg(long)]
    list: bool,
    /// Inspect the recorded lifecycle state of one installation.
    #[arg(long)]
    status: Option<Uuid>,
    /// Read Cloudflare's current state for the installation selected by --status.
    #[arg(long, requires = "status")]
    check_cloudflare: bool,
    /// Track an existing dedicated Dot Access application for one ready installation.
    #[arg(long, requires = "access_app")]
    track_dot_access: Option<Uuid>,
    /// The exact Cloudflare Access application ID for --track-dot-access.
    #[arg(long, requires = "track_dot_access")]
    access_app: Option<String>,
    /// Revoke the public connection of one enrolled installation.
    #[arg(long)]
    revoke: Option<Uuid>,
    /// Reopen email verification for a revoked installation at its assigned URL.
    #[arg(long)]
    reissue: Option<Uuid>,
}

#[derive(Subcommand)]
enum Command {
    /// Check private settings and registration counts without changing the home.
    Preflight {
        #[arg(long)]
        home: PathBuf,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    registration_origin: String,
    email_smtp: Option<SmtpSettings>,
    registration_notice_to: Option<String>,
    idle_reclaim_days: Option<u32>,
    hosted_exempt_installation: Option<Uuid>,
    max_hosted_addresses: Option<NonZeroU32>,
    #[serde(default, rename = "supabase_url")]
    _supabase_url: Option<serde::de::IgnoredAny>,
    #[serde(default, rename = "supabase_publishable_key")]
    _supabase_publishable_key: Option<serde::de::IgnoredAny>,
    // Read older settings without treating an obsolete list as authorization.
    #[serde(default)]
    invited_accounts: Option<serde::de::IgnoredAny>,
    cloudflare_account_id: String,
    cloudflare_zone_id: String,
    cloudflare_zone_name: String,
    hub_port: u16,
    mcp_path: Option<String>,
    #[serde(default)]
    mcp_paths: Vec<String>,
    selectable_mcp_paths: Option<Vec<String>>,
    dot_oauth: Option<serde_json::Value>,
}

impl Config {
    fn read(home: &Path) -> io::Result<Self> {
        serde_json::from_slice(&read_private(&home.join("settings.json"))?)
            .map_err(|_| unavailable())
    }

    fn cloudflare(&self, home: &Path) -> io::Result<CloudflareProvisioner> {
        let token = read_private(&home.join("cloudflare.key"))?;
        let token = std::str::from_utf8(&token)
            .map_err(|_| unavailable())?
            .trim();
        CloudflareProvisioner::new(
            &self.cloudflare_account_id,
            &self.cloudflare_zone_id,
            &self.cloudflare_zone_name,
            token,
        )
        .map_err(|_| unavailable())
    }
}

fn installation_hostname(id: Uuid, zone: &str) -> String {
    format!("u-{}.{zone}", id.simple())
}

struct Operator {
    origin: Url,
    mailer: SmtpMailer,
    notice_to: Option<lettre::Address>,
    idle_reclaim_seconds: Option<i64>,
    hosted_exempt_installation: Option<Uuid>,
    hosted_capacity: u32,
    email_key: [u8; 32],
    cloudflare: CloudflareProvisioner,
    zone: String,
    hub_port: u16,
    mcp_paths: Vec<String>,
    selectable_mcp_paths: Vec<String>,
    dot_oauth: Option<serde_json::Value>,
    registry: Mutex<Registry>,
    home: PathBuf,
    account_id: String,
    zone_id: String,
}

fn unavailable() -> io::Error {
    io::Error::other("registration configuration or private state is unavailable")
}

fn read_private(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    private_file::open_private_file(path)
        .map_err(|_| unavailable())?
        .take(private_file::MAX_PRIVATE_CONFIG_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| unavailable())?;
    if bytes.len() as u64 > private_file::MAX_PRIVATE_CONFIG_BYTES {
        return Err(unavailable());
    }
    Ok(bytes)
}

fn https_origin(value: &str) -> io::Result<Url> {
    let url = Url::parse(value).map_err(|_| unavailable())?;
    if url.scheme() != "https"
        || url.domain().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(unavailable());
    }
    Ok(url)
}

fn epoch_seconds() -> Result<i64, HttpError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|time| i64::try_from(time.as_secs()).ok())
        .ok_or(HttpError::TemporarilyUnavailable)
}

fn registry_error(error: RegistryError) -> HttpError {
    match error {
        RegistryError::InvalidRequest => HttpError::InvalidRequest,
        RegistryError::NotFound => HttpError::RegistrationNotFound,
        RegistryError::Expired => HttpError::RegistrationExpired,
        RegistryError::Pending => HttpError::LoginPending,
        RegistryError::Revoked => HttpError::RegistrationRevoked,
        RegistryError::RateLimited => HttpError::RateLimited,
        RegistryError::ActiveAddress => HttpError::ActiveAddress,
        RegistryError::HostedCapacity => HttpError::HostedCapacity,
        RegistryError::Unavailable => HttpError::TemporarilyUnavailable,
    }
}

impl Operator {
    fn from_home(home: &Path) -> io::Result<Self> {
        let config = Config::read(home)?;
        let origin = https_origin(&config.registration_origin)?;
        let cloudflare = config.cloudflare(home)?;
        let password = read_private(&home.join("smtp.key"))?;
        let password = std::str::from_utf8(&password)
            .map_err(|_| unavailable())?
            .trim();
        let mailer = SmtpMailer::new(config.email_smtp.ok_or_else(unavailable)?, password)
            .ok_or_else(unavailable)?;
        let notice_to = config
            .registration_notice_to
            .as_deref()
            .map(str::parse)
            .transpose()
            .map_err(|_| io::Error::other("registration_notice_to must be an email address"))?;
        let idle_reclaim_seconds = match config.idle_reclaim_days {
            Some(days) => {
                if !(1..=365).contains(&days) {
                    return Err(io::Error::other(
                        "idle_reclaim_days must be between 1 and 365",
                    ));
                }
                if config.hosted_exempt_installation.is_none() {
                    return Err(io::Error::other(
                        "idle_reclaim_days requires hosted_exempt_installation",
                    ));
                }
                Some(i64::from(days) * 86_400)
            }
            None => None,
        };
        let email_key = read_private(&home.join("email-otp.key"))?
            .try_into()
            .map_err(|_| unavailable())?;
        if config.invited_accounts.is_some() {
            eprintln!("Warning: invited_accounts is obsolete and does not restrict registration.");
        }
        let mut mcp_paths = config.mcp_path.into_iter().collect::<Vec<_>>();
        for path in config.mcp_paths {
            if !mcp_paths.contains(&path) {
                mcp_paths.push(path);
            }
        }
        let selectable_mcp_paths = config
            .selectable_mcp_paths
            .unwrap_or_else(|| mcp_paths.clone());
        if config.hub_port == 0
            || !mcp_paths
                .iter()
                .chain(&selectable_mcp_paths)
                .all(|path| valid_public_mcp_path(path))
        {
            return Err(unavailable());
        }
        Ok(Self {
            mailer,
            notice_to,
            idle_reclaim_seconds,
            hosted_exempt_installation: config.hosted_exempt_installation,
            hosted_capacity: config
                .max_hosted_addresses
                .map_or(DEFAULT_HOSTED_CAPACITY, NonZeroU32::get),
            email_key,
            cloudflare,
            origin,
            zone: config.cloudflare_zone_name,
            hub_port: config.hub_port,
            mcp_paths,
            selectable_mcp_paths,
            dot_oauth: config.dot_oauth,
            registry: Mutex::new(
                Registry::open(&home.join("enrollments.sqlite3")).map_err(|_| unavailable())?,
            ),
            home: home.to_path_buf(),
            account_id: config.cloudflare_account_id,
            zone_id: config.cloudflare_zone_id,
        })
    }

    fn record<T>(
        &self,
        f: impl FnOnce(&mut Registry) -> Result<T, RegistryError>,
    ) -> Result<T, HttpError> {
        let mut store = self
            .registry
            .lock()
            .map_err(|_| HttpError::TemporarilyUnavailable)?;
        f(&mut store).map_err(registry_error)
    }

    fn hostname(&self, id: Uuid) -> String {
        installation_hostname(id, &self.zone)
    }

    fn public_url(&self, id: Uuid) -> String {
        format!("https://{}", self.hostname(id))
    }

    fn trusted_request<B>(&self, request: &Request<B>) -> bool {
        let host = request.headers().get_all(header::HOST);
        let mut values = host.iter();
        if values.next().and_then(|value| value.to_str().ok()) != self.origin.host_str()
            || values.next().is_some()
        {
            return false;
        }
        if request.method() == Method::POST && request.uri().path().starts_with("/register/") {
            let origin = request.headers().get_all(header::ORIGIN);
            let mut values = origin.iter();
            return values.next().and_then(|value| value.to_str().ok())
                == Some(self.origin.as_str().trim_end_matches('/'))
                && values.next().is_none();
        }
        true
    }

    fn validate_route_request(
        &self,
        resources: &CloudflareResources,
        has_saved_resources: bool,
        requested: Option<&[String]>,
    ) -> Result<(), HttpError> {
        let Some(requested) = requested else {
            if resources.selected_routes.is_some() {
                return Err(HttpError::InvalidRequest);
            }
            return Ok(());
        };
        if has_saved_resources && resources.selected_routes.is_none() {
            return Err(HttpError::InvalidRequest);
        }
        let selected = resources.selected_routes.as_deref().unwrap_or_default();
        if selected
            .iter()
            .chain(&resources.pending_routes)
            .chain(&resources.withdrawn_pending_routes)
            .any(|path| !valid_public_mcp_path(path))
        {
            return Err(HttpError::TemporarilyUnavailable);
        }
        // Older clients repeat their saved routes. Accept a withdrawn route in
        // that history only when the request also selects a permitted route.
        let selecting_permitted = requested
            .iter()
            .any(|p| self.selectable_mcp_paths.contains(p));
        let known = |path: &String| {
            selected.contains(path)
                || resources.pending_routes.contains(path)
                || resources.withdrawn_pending_routes.contains(path)
        };
        if let [path] = requested
            && !selecting_permitted
            && known(path)
        {
            return Err(HttpError::RouteWithdrawn);
        }
        let withdrawn_count = selected
            .iter()
            .chain(&resources.pending_routes)
            .chain(&resources.withdrawn_pending_routes)
            .filter(|p| !self.selectable_mcp_paths.contains(p))
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        if requested.len() > self.selectable_mcp_paths.len() + withdrawn_count
            || requested.iter().any(|p| {
                !self.selectable_mcp_paths.contains(p) && !(selecting_permitted && known(p))
            })
        {
            return Err(HttpError::InvalidRequest);
        }
        Ok(())
    }

    fn selectable_routes(
        &self,
        resources: &CloudflareResources,
        requested: &[String],
        published: &[String],
    ) -> (Vec<String>, Vec<String>, bool) {
        let previous = resources.selected_routes.as_deref().unwrap_or_default();
        let pending = &resources.pending_routes;
        let request = requested.iter().cloned().collect();
        let live = |path: &String| {
            published.contains(path) && !resources.withdrawn_pending_routes.contains(path)
        };
        let targets = |path: &String| {
            if !requested.contains(path) || requested.len() == 1 {
                return requested.contains(path);
            }
            if pending.contains(path) {
                return resources.pending_requests.get(path) == Some(&request)
                    && (!live(path) || path == "/dot/mcp");
            }
            !previous.contains(path) && !resources.withdrawn_pending_routes.contains(path)
        };
        let withdrawn_pending = |path: &String| {
            !self.selectable_mcp_paths.contains(path) && pending.contains(path) && !live(path)
        };
        let mut selected: Vec<_> = previous
            .iter()
            .filter(|path| !withdrawn_pending(path))
            .cloned()
            .collect();
        for path in pending {
            if !selected.contains(path)
                && !withdrawn_pending(path)
                && (live(path) || requested.contains(path))
            {
                selected.push(path.clone());
            }
        }
        for path in requested {
            if !selected.contains(path)
                && !withdrawn_pending(path)
                && (!resources.withdrawn_pending_routes.contains(path)
                    || targets(path)
                    || live(path))
            {
                selected.push(path.clone());
            }
        }
        let mut active: Vec<_> = selected
            .iter()
            .filter(|path| {
                self.selectable_mcp_paths.contains(path) && (targets(path) || live(path))
            })
            .cloned()
            .collect();
        let dot = String::from("/dot/mcp");
        let dot_allowed = self.selectable_mcp_paths.contains(&dot);
        if dot_allowed && live(&dot) && !active.contains(&dot) {
            active.push(dot.clone());
        }
        (selected, active, dot_allowed && targets(&dot))
    }

    #[cfg(test)]
    async fn finish(&self, id: Uuid, proof: String) -> Result<RegistrationResponse, HttpError> {
        self.finish_at(id, proof, None, None).await
    }

    async fn finish_at(
        &self,
        id: Uuid,
        proof: String,
        unix: Option<UnixOrigin>,
        routes: Option<Vec<String>>,
    ) -> Result<RegistrationResponse, HttpError> {
        if routes.is_none() && unix.is_some() && self.mcp_paths.is_empty() {
            return Err(HttpError::TemporarilyUnavailable);
        }
        let now = epoch_seconds()?;
        let record = self.record(|reg| reg.get(id, &proof, now))?;
        require_approved(&record)?;
        let _single_write = self
            .provider_guard()
            .map_err(|_| HttpError::TemporarilyUnavailable)?;
        let now = epoch_seconds()?;
        let record = self.record(|reg| reg.get(id, &proof, now))?;
        require_approved(&record)?;

        self.check_finish_lifecycle(id)
            .map_err(|_| HttpError::TemporarilyUnavailable)?;
        let mut resources = self
            .bound_resources(record.resources.as_deref())
            .map_err(|_| HttpError::TemporarilyUnavailable)?;
        resources.recover_legacy_pending_requests();
        let requested = routes.as_deref();
        let validation =
            self.validate_route_request(&resources, record.resources.is_some(), requested);
        if matches!(validation, Err(HttpError::RouteWithdrawn)) {
            self.record(|reg| reg.bind_origin(id, &proof, now, unix.as_ref()))?;
            let mut cancelled = resources.clone();
            for path in &resources.pending_routes {
                if !self.selectable_mcp_paths.contains(path) {
                    cancelled.withdrawn_pending_routes.insert(path.clone());
                    cancelled.pending_requests.remove(path);
                    if let Some(selected) = &mut cancelled.selected_routes {
                        selected.retain(|saved| saved != path);
                    }
                }
            }
            cancelled
                .pending_routes
                .retain(|path| self.selectable_mcp_paths.contains(path));
            if !self
                .selectable_mcp_paths
                .iter()
                .any(|path| path == "/dot/mcp")
            {
                cancelled.pending_dot_oauth = None;
            }
            if cancelled != resources {
                let snapshot = record
                    .resources
                    .as_deref()
                    .filter(|_| record.state == EnrollmentState::Ready);
                self.persist_route_resources(id, &cancelled, snapshot)
                    .map_err(|_| HttpError::TemporarilyUnavailable)?;
            }
        }
        validation?;
        let dot = String::from("/dot/mcp");
        let requests_dot =
            requested.is_some_and(|p| p.contains(&dot)) && self.selectable_mcp_paths.contains(&dot);
        self.record(|reg| reg.bind_origin(id, &proof, now, unix.as_ref()))?;
        let hostname = self.hostname(id);
        let saved_port = resources.hub_port;
        let mut port = saved_port.unwrap_or(self.hub_port);
        if port == 0 {
            return Err(HttpError::TemporarilyUnavailable);
        }
        let published = if record.state == EnrollmentState::Ready
            && (requested.is_some() || saved_port.is_none())
        {
            let (live_port, published) = self
                .cloudflare
                .published_routes(
                    &resources,
                    &hostname,
                    port,
                    unix.as_ref(),
                    requested.unwrap_or(&self.mcp_paths),
                )
                .await
                .map_err(|_| HttpError::TemporarilyUnavailable)?;
            port = live_port;
            published
        } else {
            Vec::new()
        };
        let (selected, mut paths, requires_dot) = if let Some(requested) = requested {
            let (selected, paths, requires_dot) =
                self.selectable_routes(&resources, requested, &published);
            (Some(selected), paths, requires_dot)
        } else {
            (None, self.mcp_paths.clone(), false)
        };
        // Pending cumulative targets already matched their original unordered request.
        // A singleton is explicit setup and always checks the current Dot binding.
        let replay_dot = requires_dot
            && requested.is_some_and(|paths| paths.len() > 1)
            && resources.pending_routes.contains(&dot)
            && published.contains(&dot)
            && resources.pending_dot_oauth.is_some();
        let legacy_dot_only =
            unix.is_some() && requested.is_none() && self.mcp_paths == ["/dot/mcp"];
        let mut dot_oauth = if replay_dot {
            resources.pending_dot_oauth.clone()
        } else if requires_dot || legacy_dot_only {
            self.dot_oauth
                .clone()
                .and_then(|value| serde_json::from_value::<HostedDotOauth>(value).ok())
                .filter(HostedDotOauth::valid)
        } else if requests_dot && !resources.pending_routes.contains(&dot) {
            resources.verified_dot_oauth.clone()
        } else {
            None
        };
        if requires_dot && dot_oauth.is_none() {
            return Err(HttpError::TemporarilyUnavailable);
        }
        if ((requires_dot && !replay_dot) || requested.is_none())
            && let Some(app) = &resources.dot_access_app
        {
            self.cloudflare
                .require_dot_access(&hostname, app)
                .await
                .map_err(|_| HttpError::TemporarilyUnavailable)?;
            if !paths.contains(&dot) {
                paths.push(dot.clone());
            }
        }
        if !paths.contains(&dot) {
            dot_oauth = None;
        }
        resources.hub_port = Some(port);
        // Save the selectable mode and provider IDs during allocation. A failed
        // provisioning attempt must not admit its proposed routes on a retry.
        if selected.is_some() && record.resources.is_none() {
            resources.selected_routes = Some(Vec::new());
            self.persist_resources(id, &resources)
                .map_err(|_| HttpError::TemporarilyUnavailable)?;
        }
        let mut ready_snapshot = record
            .resources
            .filter(|_| record.state == EnrollmentState::Ready);
        let ready_request = requested
            .filter(|_| ready_snapshot.is_some())
            .map(|paths| (paths, dot_oauth.as_ref().filter(|_| requires_dot)));
        let provisioned = self
            .cloudflare
            .provision_at(
                id,
                &hostname,
                port,
                unix.as_ref(),
                &paths,
                ready_request,
                &mut resources,
                |resources| {
                    let saved =
                        self.persist_route_resources(id, resources, ready_snapshot.as_deref())?;
                    if ready_snapshot.is_some() {
                        ready_snapshot = Some(saved);
                    }
                    Ok(())
                },
            )
            .await
            .map_err(|_| HttpError::TemporarilyUnavailable)?;
        let binding_changed = requires_dot && resources.verified_dot_oauth != dot_oauth;
        if binding_changed
            || resources.pending_dot_oauth.is_some()
            || !resources.withdrawn_pending_routes.is_empty()
            || !resources.pending_routes.is_empty()
            || resources.selected_routes != selected
            || saved_port != resources.hub_port
        {
            if binding_changed {
                resources.verified_dot_oauth = dot_oauth.clone();
            }
            if requires_dot || !self.selectable_mcp_paths.contains(&dot) {
                resources.pending_dot_oauth = None;
            }
            for path in &resources.pending_routes {
                if !self.selectable_mcp_paths.contains(path) && !published.contains(path) {
                    resources.withdrawn_pending_routes.insert(path.clone());
                }
            }
            resources
                .withdrawn_pending_routes
                .retain(|path| !paths.contains(path));
            resources.pending_routes.retain(|path| {
                self.selectable_mcp_paths.contains(path)
                    && (!paths.contains(path) || (path == &dot && !requires_dot))
            });
            resources
                .pending_requests
                .retain(|path, _| resources.pending_routes.contains(path));
            resources.selected_routes = selected;
            self.persist_route_resources(id, &resources, ready_snapshot.as_deref())
                .map_err(|_| HttpError::TemporarilyUnavailable)?;
        }
        let now = epoch_seconds()?;
        self.record(|reg| reg.mark_ready(id, now, self.notice_to.is_some()))?;
        let public_url = provisioned.origin.clone();
        let mut response = json!({
            "state": "ready", "public_url": public_url,
            "connector_token": provisioned.into_connector_token()
        });
        // An implicit tracked Dot route does not enroll the client in Dot.
        let enrollment_paths = resources
            .selected_routes
            .as_ref()
            .unwrap_or(&self.mcp_paths);
        paths.retain(|p| enrollment_paths.contains(p));
        if let Some(selected) = &resources.selected_routes {
            let inactive: Vec<_> = selected.iter().filter(|p| !paths.contains(p)).collect();
            if !inactive.is_empty() {
                response["inactive_routes"] = json!(inactive);
            }
        }
        if let Some(unix) = unix {
            response["origin"] = json!({
                "kind": unix.kind(), "nonce": unix.nonce(),
                "hub_port": port, "mcp_paths": paths,
            });
        }
        if let Some(binding) = dot_oauth {
            response["dot_oauth"] = json!(binding);
        }
        Ok(json_response(StatusCode::OK, response))
    }

    async fn dispatch<B: hyper::body::Body<Data = bytes::Bytes>>(
        &self,
        req: Request<B>,
    ) -> Result<RegistrationResponse, HttpError> {
        if !self.trusted_request(&req) {
            return Err(HttpError::RegistrationNotFound);
        }
        let request = parse_request(req).await?;
        let now = epoch_seconds()?;
        match request {
            RequestKind::Begin {
                request_id,
                user_code,
                proof,
            } => {
                let record = self.record(|reg| reg.begin(request_id, &proof, &user_code, now))?;
                let mut login_url = self
                    .origin
                    .join(&format!("register/{}", record.id))
                    .map_err(|_| HttpError::TemporarilyUnavailable)?;
                if let Some(handoff) =
                    self.record(|reg| reg.handoff_url_secret(record.id, &proof, now))?
                {
                    login_url.set_fragment(Some(&handoff));
                }
                let expires_at = chrono::DateTime::from_timestamp(record.expires_at, 0)
                    .ok_or(HttpError::TemporarilyUnavailable)?
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                Ok(json_response(
                    StatusCode::OK,
                    json!({
                        "installation_id": record.id.to_string(), "public_url": self.public_url(record.id),
                        "login_url": login_url.as_str(), "expires_at": expires_at,
                        "notify_supported": false
                    }),
                ))
            }
            RequestKind::Status {
                installation_id,
                proof,
            } => {
                let record = self.record(|reg| reg.get(installation_id, &proof, now))?;
                let state = match record.state {
                    EnrollmentState::Pending => "pending",
                    EnrollmentState::Approved => "approved",
                    EnrollmentState::Ready => "ready",
                    EnrollmentState::Revoked => "revoked",
                };
                Ok(json_response(
                    StatusCode::OK,
                    json!({
                        "state": state, "lifecycle": record.phase.name(),
                        "public_url": self.public_url(record.id)
                    }),
                ))
            }
            RequestKind::Finish {
                installation_id,
                proof,
            } => self.finish_at(installation_id, proof, None, None).await,
            RequestKind::FinishUnix {
                installation_id,
                proof,
                origin,
                routes,
            } => {
                self.finish_at(installation_id, proof, Some(origin), routes)
                    .await
            }
            RequestKind::RegisterPage { installation_id } => {
                let login = self.record(|reg| reg.login(installation_id, now))?;
                if login.expires_at <= now {
                    return Err(HttpError::RegistrationExpired);
                }
                login_form(login.id, &self.hostname(login.id))
            }
            RequestKind::RegisterSubmit {
                installation_id,
                handoff,
                email,
            } => {
                let attempt = self.record(|reg| {
                    reg.start_handoff_attempt(
                        installation_id,
                        &handoff,
                        &email,
                        &self.email_key,
                        now,
                    )
                })?;
                // Keep success and delivery failure indistinguishable in the request form.
                if self.mailer.send_code(&email, &attempt.code).await.is_some() {
                    let now = epoch_seconds()?;
                    self.record(|reg| reg.mark_email_sent(attempt.id, installation_id, now))?;
                }
                Ok(otp_form(installation_id, attempt.id))
            }
            RequestKind::VerifyEmail {
                installation_id,
                otp,
                attempt,
            } => {
                match self.record(|reg| {
                    reg.verify_email_code(
                        installation_id,
                        attempt,
                        &otp,
                        &self.email_key,
                        now,
                        self.hosted_capacity,
                    )
                }) {
                    Ok(_) => Ok(approval_result()),
                    Err(error) => approval_blocked(error).ok_or(error),
                }
            }
        }
    }
}

fn require_approved(record: &Enrollment) -> Result<(), HttpError> {
    match record.state {
        EnrollmentState::Approved => Ok(()),
        EnrollmentState::Ready if record.issued_at.is_some() => Ok(()),
        EnrollmentState::Ready => Err(HttpError::TemporarilyUnavailable),
        EnrollmentState::Pending => Err(HttpError::LoginPending),
        EnrollmentState::Revoked => Err(HttpError::RegistrationRevoked),
    }
}

fn lifecycle_view(record: &LifecycleRecord) -> serde_json::Value {
    json!({
        "installation_id": record.id.to_string(),
        "lifecycle": record.phase.name(),
        "provider_resources_recorded": record.resources.is_some(),
        "cloudflare_connection_previously_seen": record.ever_connected,
    })
}

async fn inspect_cloudflare(
    home: &Path,
    record: &LifecycleRecord,
) -> io::Result<serde_json::Value> {
    let config = Config::read(home)?;
    let resources = hosted_registration_lifecycle::bound_resources(
        &config.cloudflare_account_id,
        &config.cloudflare_zone_id,
        record.resources.as_deref(),
    )?;
    let hostname = installation_hostname(record.id, &config.cloudflare_zone_name);
    let target = SavedCloudflareInstallation {
        installation_id: record.id,
        account_id: &config.cloudflare_account_id,
        zone_id: &config.cloudflare_zone_id,
        hostname: &hostname,
        resources: &resources,
    };
    let cloudflare = config.cloudflare(home)?;
    let view = cloudflare.inspect_owned(&target).await;
    Ok(match view {
        Ok(view) => view,
        Err(error) => json!({"state": "unverified", "reason": error.to_string()}),
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let options = Options::parse();
    if let Some(Command::Preflight { home }) = options.command {
        if operator_preflight::run(&home) {
            return Ok(());
        }
        std::process::exit(1);
    }
    let home = options
        .home
        .ok_or_else(unavailable)?
        .canonicalize()
        .map_err(|_| unavailable())?;
    if options.list || options.status.is_some() {
        let registry = Registry::open_for_inspection(&home.join("enrollments.sqlite3"))
            .map_err(|_| unavailable())?;
        if let Some(id) = options.status {
            let record = registry.lifecycle(id).map_err(|_| unavailable())?;
            let mut view = lifecycle_view(&record);
            if options.check_cloudflare {
                view["cloudflare"] = if record.resources.is_some() {
                    inspect_cloudflare(&home, &record).await?
                } else {
                    json!({"state": "no_recorded_resources"})
                };
            }
            println!("{view}");
        } else {
            let records = registry.list_lifecycle().map_err(|_| unavailable())?;
            println!(
                "{}",
                json!({"installations": records.iter().map(lifecycle_view).collect::<Vec<_>>()})
            );
        }
        return Ok(());
    }
    if let (Some(id), Some(app_id)) = (options.track_dot_access, options.access_app) {
        if !home.join("enrollments.sqlite3").is_file() {
            return Err(unavailable());
        }
        Operator::from_home(&home)?
            .track_dot_access(id, &app_id)
            .await?;
        println!("dot_access_tracked");
        return Ok(());
    }
    if let Some(id) = options.revoke.or(options.reissue) {
        if !home.join("enrollments.sqlite3").is_file() {
            return Err(unavailable());
        }
        let operator = Operator::from_home(&home)?;
        if options.revoke.is_some() {
            operator.revoke_installation(id).await?;
            println!("revoked");
        } else {
            operator.reissue_installation(id)?;
            println!("reissue_pending_email_verification");
        }
        return Ok(());
    }
    let _process_lock = arrival_notify::lock_state(&home.join("enrollments.sqlite3"))
        .map_err(|_| io::Error::other("registration home is in use or unavailable"))?;
    let operator = Arc::new(Operator::from_home(&home)?);
    let listener =
        TcpListener::bind((Ipv4Addr::LOCALHOST, options.port.ok_or_else(unavailable)?)).await?;
    let _ = tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_target(false)
        .try_init();
    tokio::spawn(Arc::clone(&operator).cleanup_loop());
    let connections = Arc::new(Semaphore::new(32));
    loop {
        let (stream, _) = listener.accept().await?;
        let Ok(permit) = connections.clone().try_acquire_owned() else {
            continue;
        };
        let operator = operator.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let server = service_fn(move |request| {
                let operator = operator.clone();
                async move {
                    let result = operator
                        .dispatch(request)
                        .await
                        .unwrap_or_else(HttpError::response);
                    Ok::<_, Infallible>(result)
                }
            });
            let _ = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(Duration::from_secs(5))
                .keep_alive(false)
                .serve_connection(TokioIo::new(stream), server)
                .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use serde_json::Value;

    #[test]
    fn cumulative_retry_recovers_pending_routes_without_enabling_a_sibling() {
        let (_home, mut operator) = fixture();
        let paths = |values: &[&str]| values.iter().map(|p| String::from(*p)).collect::<Vec<_>>();
        let cue = ["/cue/mcp"];
        let all = ["/cue/mcp", "/dot/mcp", "/muse/mcp"];
        operator.selectable_mcp_paths = paths(&all);
        let mut resources = CloudflareResources {
            selected_routes: Some(paths(&cue)),
            pending_routes: paths(&["/dot/mcp"]),
            ..CloudflareResources::default()
        };

        resources.recover_legacy_pending_requests();
        // A dropped, unapplied PUT is still retryable by the same cumulative client.
        let retry = paths(&all[..2]);
        let (selected, active, verify_dot) =
            operator.selectable_routes(&resources, &retry, &paths(&cue));
        assert_eq!(selected, retry);
        assert_eq!(active, retry);
        assert!(verify_dot);

        // A different peer action observes a pending Dot without rotating its binding.
        let (selected, active, verify_dot) =
            operator.selectable_routes(&resources, &paths(&all), &retry);
        assert_eq!(selected, all);
        assert_eq!(active, all);
        assert!(!verify_dot);

        // If Dot was absent, identical cumulative requests must leave it absent.
        let (selected, active, verify_dot) =
            operator.selectable_routes(&resources, &paths(&all), &paths(&cue));
        assert_eq!(selected, all);
        assert_eq!(active, ["/cue/mcp", "/muse/mcp"]);
        assert!(!verify_dot);
        let (recalled, published, _) = {
            operator.selectable_mcp_paths.retain(|p| p != "/dot/mcp");
            operator.selectable_routes(&resources, &paths(&["/muse/mcp"]), &retry)
        };
        assert_eq!(recalled, selected);
        assert_eq!(published, active);
        operator.selectable_mcp_paths = paths(&all);
        resources.selected_routes = Some(recalled);
        resources.pending_routes.clear();
        let (selected_again, active_again, verify_dot) =
            operator.selectable_routes(&resources, &paths(&all), &active);
        assert_eq!(selected_again, selected);
        assert_eq!(active_again, active);
        assert!(!verify_dot);
    }

    pub(crate) fn fixture() -> (tempfile::TempDir, Operator) {
        let home = tempfile::tempdir().unwrap();
        std::fs::set_permissions(
            home.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let settings = json!({
            "registration_origin": "https://init.example.com",
            "email_smtp": {
                "host": "smtp.example.test",
                "port": 587,
                "username": "mailer@example.test",
                "from": "mailer@example.test"
            },
            "cloudflare_account_id": "a".repeat(32),
            "cloudflare_zone_id": "b".repeat(32),
            "cloudflare_zone_name": "example.com",
            "hub_port": 54843,
            "mcp_path": "/muse/mcp"
        });
        private_file::replace_private(
            &home.path().join("settings.json"),
            &serde_json::to_vec(&settings).unwrap(),
        )
        .unwrap();
        private_file::replace_private(&home.path().join("cloudflare.key"), b"fixture").unwrap();
        private_file::replace_private(&home.path().join("smtp.key"), b"fixture").unwrap();
        private_file::replace_private(&home.path().join("email-otp.key"), &[42; 32]).unwrap();
        let operator = Operator::from_home(home.path()).unwrap();
        (home, operator)
    }

    pub(crate) async fn call(
        operator: &Operator,
        method: Method,
        path: &str,
        proof: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "init.example.com")
            .header(header::AUTHORIZATION, format!("Bearer {proof}"));
        let body = match body {
            Some(body) => {
                request = request.header(header::CONTENT_TYPE, "application/json");
                body.to_string()
            }
            None => String::new(),
        };
        let response = operator
            .dispatch(request.body(Full::new(Bytes::from(body))).unwrap())
            .await
            .unwrap_or_else(HttpError::response);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let (head, body) = response.into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        (head.status, serde_json::from_slice(&body).unwrap())
    }

    #[test]
    fn provider_writes_serialize_and_saved_resources_cannot_cross_zones() {
        let (home, operator) = fixture();
        let second = Operator::from_home(home.path()).unwrap();
        let guard = operator.provider_guard().unwrap();
        assert!(second.provider_guard().is_err());
        drop(guard);
        assert!(second.provider_guard().is_ok());

        let wrong_zone = serde_json::to_vec(&json!({
            "account_id": "a".repeat(32),
            "zone_id": "c".repeat(32),
            "resources": CloudflareResources::default(),
        }))
        .unwrap();
        assert!(operator.bound_resources(Some(&wrong_zone)).is_err());
    }

    enum SmtpReply {
        Accept,
        Decline,
        Disconnect,
    }

    async fn smtp_fixture(
        operator: &mut Operator,
        reply: SmtpReply,
    ) -> tokio::task::JoinHandle<String> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        operator
            .mailer
            .use_loopback_fixture(listener.local_addr().unwrap().port());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            stream
                .get_mut()
                .write_all(b"220 fixture ESMTP\r\n")
                .await
                .unwrap();
            let mut message = String::new();
            loop {
                let mut line = String::new();
                if stream.read_line(&mut line).await.unwrap() == 0 {
                    break;
                }
                let response: &[u8] = if line.starts_with("EHLO ") {
                    b"250 fixture\r\n"
                } else if line.starts_with("MAIL FROM:") || line.starts_with("RCPT TO:") {
                    b"250 ok\r\n"
                } else if line == "DATA\r\n" {
                    stream
                        .get_mut()
                        .write_all(b"354 send mail\r\n")
                        .await
                        .unwrap();
                    loop {
                        line.clear();
                        assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                        if line == ".\r\n" {
                            break;
                        }
                        message.push_str(&line);
                    }
                    match reply {
                        SmtpReply::Accept => b"250 queued\r\n",
                        SmtpReply::Decline => b"451 unavailable\r\n",
                        SmtpReply::Disconnect => break,
                    }
                } else if line == "QUIT\r\n" {
                    stream.get_mut().write_all(b"221 bye\r\n").await.unwrap();
                    break;
                } else {
                    panic!("unexpected SMTP command");
                };
                stream.get_mut().write_all(response).await.unwrap();
            }
            message
        })
    }

    #[tokio::test]
    async fn issuance_notice_survives_restart_and_retries_only_a_declined_delivery() {
        let (home, operator) = fixture();
        let settings_path = home.path().join("settings.json");
        let mut settings: Value =
            serde_json::from_slice(&read_private(&settings_path).unwrap()).unwrap();
        settings["registration_notice_to"] = json!("operator@example.test");
        private_file::replace_private(&settings_path, &serde_json::to_vec(&settings).unwrap())
            .unwrap();

        let issued_at = 1_800_000_000;
        let proof = URL_SAFE_NO_PAD.encode([7; 32]);
        let issue = |operator: &Operator, at| {
            operator
                .record(|registry| {
                    let id = registry
                        .begin(Uuid::new_v4(), &proof, "A1B2C3D4", at - 5)?
                        .id;
                    registry.approve_for_test(id, &proof, at - 1)?;
                    registry.save_resources(id, b"fixture resource", at)?;
                    registry.mark_ready(id, at, true)?;
                    Ok(id)
                })
                .unwrap()
        };
        let id = issue(&operator, issued_at);
        drop(operator);

        let mut operator = Operator::from_home(home.path()).unwrap();
        let declined = smtp_fixture(&mut operator, SmtpReply::Decline).await;
        operator.deliver_issuance_notices().await;
        declined.await.unwrap();
        let accepted = smtp_fixture(&mut operator, SmtpReply::Accept).await;
        operator.deliver_issuance_notices().await;
        let message = accepted.await.unwrap();
        assert!(message.contains("To: operator@example.test"));
        assert!(message.contains("A hosted address was issued at 2027-01-15T08:00:00Z."));
        assert!(!message.contains(&id.to_string()));
        assert!(!message.contains("fixture@example.test"));
        assert!(!message.contains("A1B2C3D4"));
        assert!(
            operator
                .record(|r| r.issuance_notices())
                .unwrap()
                .is_empty()
        );
        issue(&operator, issued_at + 60);
        let disconnected = smtp_fixture(&mut operator, SmtpReply::Disconnect).await;
        operator.deliver_issuance_notices().await;
        assert!(disconnected.await.unwrap().contains("2027-01-15T08:01:00Z"));
        drop(operator);
        let operator = Operator::from_home(home.path()).unwrap();
        assert!(
            operator
                .record(|r| r.issuance_notices())
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn installer_retry_keeps_its_address_and_cannot_finish_before_approval() {
        let (_home, mut operator) = fixture();
        let upstream = smtp_fixture(&mut operator, SmtpReply::Decline).await;
        let proof = URL_SAFE_NO_PAD.encode([1; 32]);
        let other_proof = URL_SAFE_NO_PAD.encode([2; 32]);
        let begin = json!({ "request_id": Uuid::new_v4().to_string(), "user_code": "A1B2C3D4" });
        let (status, first) = call(
            &operator,
            Method::POST,
            "/v1/enrollments",
            &proof,
            Some(begin.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (_, retry) = call(
            &operator,
            Method::POST,
            "/v1/enrollments",
            &proof,
            Some(begin),
        )
        .await;
        assert_eq!(first, retry);
        assert_eq!(first["notify_supported"], false);
        let path = format!(
            "/v1/enrollments/{}",
            first["installation_id"].as_str().unwrap()
        );
        let (status, pending) = call(&operator, Method::GET, &path, &proof, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pending["state"], "pending");
        assert_eq!(pending["lifecycle"], "pending");
        assert_eq!(pending["public_url"], first["public_url"]);
        let (status, _) = call(&operator, Method::GET, &path, &other_proof, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, body) = call(
            &operator,
            Method::POST,
            &format!("{path}/finish"),
            &proof,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body, json!({"error": "login_pending"}));

        let install_id = first["installation_id"].as_str().unwrap();
        let login_path = format!("/register/{install_id}");
        let link = Url::parse(first["login_url"].as_str().unwrap()).unwrap();
        let handoff = link.fragment().unwrap();
        let form = |origin: &'static str| {
            Request::builder()
                .method(Method::POST)
                .uri(&login_path)
                .header(header::HOST, "init.example.com")
                .header(header::ORIGIN, origin)
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Full::new(Bytes::from(format!(
                    "handoff={handoff}&email=not-invited%40example.test"
                ))))
                .unwrap()
        };
        assert!(matches!(
            operator.dispatch(form("https://other.example.com")).await,
            Err(HttpError::RegistrationNotFound)
        ));
        let otp = operator
            .dispatch(form("https://init.example.com"))
            .await
            .unwrap();
        assert_eq!(otp.status(), StatusCode::OK);
        assert!(
            otp.headers()[header::SET_COOKIE]
                .to_str()
                .unwrap()
                .starts_with("__Host-p-999k-registration=")
        );
        upstream.await.unwrap();
    }

    fn mailed_code(mail: &str) -> String {
        mail.split_once("verification code is ")
            .unwrap()
            .1
            .split(|c: char| !c.is_ascii_digit())
            .next()
            .unwrap()
            .to_owned()
    }

    fn browser_post(path: String, cookies: &[String], body: String) -> Request<Full<Bytes>> {
        let mut req = Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::HOST, "init.example.com")
            .header(header::ORIGIN, "https://init.example.com")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
        for cookie in cookies {
            req = req.header(header::COOKIE, cookie);
        }
        req.body(Full::new(Bytes::from(body))).unwrap()
    }

    fn set_cookies(response: &RegistrationResponse) -> Vec<String> {
        response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .map(|value| value.to_str().unwrap().to_owned())
            .collect()
    }

    const NEW_COOKIE: &str = "__Host-p-999k-registration";
    const OLD_COOKIE: &str = "__Host-pigeonmq-registration";

    fn cleared() -> Vec<String> {
        [NEW_COOKIE, OLD_COOKIE]
            .map(|name| format!("{name}=; Path=/; Max-Age=0; Secure; HttpOnly; SameSite=Strict"))
            .to_vec()
    }

    #[tokio::test]
    async fn an_attempt_begun_before_the_upgrade_finishes_on_the_new_server() {
        use hmac::{Hmac, KeyInit, Mac};
        use sha2::{Digest, Sha256};
        let (home, mut operator) = fixture();
        let upstream = smtp_fixture(&mut operator, SmtpReply::Accept).await;
        let proof = URL_SAFE_NO_PAD.encode([5; 32]);
        let request = Uuid::new_v4();
        let begin = || {
            call(
                &operator,
                Method::POST,
                "/v1/enrollments",
                &proof,
                Some(json!({"request_id":request.to_string(),"user_code":"A1B2C3D4"})),
            )
        };
        let (status, first) = begin().await;
        assert_eq!(status, StatusCode::OK);
        let id: Uuid = first["installation_id"].as_str().unwrap().parse().unwrap();

        // The old server stored a 32-byte generation and computed the old link context.
        let generation = [9u8; 32];
        rusqlite::Connection::open(home.path().join("enrollments.sqlite3"))
            .unwrap()
            .execute(
                "UPDATE enrollments SET code_digest = ?2 WHERE id = ?1",
                rusqlite::params![id.to_string(), generation.as_slice()],
            )
            .unwrap();
        let (_, reopened) = begin().await;
        let link = Url::parse(reopened["login_url"].as_str().unwrap()).unwrap();
        let handoff = link.fragment().unwrap().to_owned();
        let digest = Sha256::digest([5u8; 32]);
        let mut mac = Hmac::<Sha256>::new_from_slice(&digest).unwrap();
        mac.update(b"pigeonmq/install-browser-handoff/v1");
        mac.update(id.as_bytes());
        mac.update(&generation);
        assert_eq!(handoff, URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes()));

        // The new server accepts that link and issues only the new cookie.
        let otp_page = operator
            .dispatch(browser_post(
                format!("/register/{id}"),
                &[],
                format!("handoff={handoff}&email=invited%40example.test"),
            ))
            .await
            .unwrap();
        let cookies = set_cookies(&otp_page);
        assert_eq!(cookies.len(), 2);
        let attempt = cookies[0]
            .strip_prefix("__Host-p-999k-registration=")
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_owned();
        assert_eq!(
            cookies[0],
            format!(
                "{NEW_COOKIE}={attempt}; Path=/; Max-Age=300; Secure; HttpOnly; SameSite=Strict"
            )
        );
        assert_eq!(
            cookies[1],
            format!("{OLD_COOKIE}=; Path=/; Max-Age=0; Secure; HttpOnly; SameSite=Strict")
        );
        let code = mailed_code(&upstream.await.unwrap());

        // The browser still holds the cookie that the old server set for this attempt.
        let verify = |cookies: &[String]| {
            browser_post(
                format!("/register/{id}/verify"),
                cookies,
                format!("otp={code}"),
            )
        };
        let old = format!("{OLD_COOKIE}={attempt}");
        let new = format!("{NEW_COOKIE}={attempt}");
        // Both names in one request, in one header or two, never pass.
        for both in [
            vec![format!("{old}; {new}")],
            vec![old.clone(), new.clone()],
            vec![format!("{new}; {new}")],
        ] {
            assert!(matches!(
                operator.dispatch(verify(&both)).await,
                Err(HttpError::InvalidRequest)
            ));
        }
        let now = epoch_seconds().unwrap();
        assert_eq!(
            operator
                .record(|reg| reg.get(id, &proof, now))
                .unwrap()
                .state,
            EnrollmentState::Pending
        );
        let done = operator
            .dispatch(verify(std::slice::from_ref(&old)))
            .await
            .unwrap();
        assert_eq!(done.status(), StatusCode::OK);
        assert_eq!(set_cookies(&done), cleared());
        assert_eq!(
            operator
                .record(|reg| reg.get(id, &proof, now))
                .unwrap()
                .state,
            EnrollmentState::Approved
        );
        // The code is spent for either name.
        for cookie in [old, new] {
            assert!(matches!(
                operator.dispatch(verify(&[cookie])).await,
                Err(HttpError::RegistrationNotFound)
            ));
        }
    }

    #[tokio::test]
    async fn a_new_attempt_refuses_missing_foreign_and_expired_cookies() {
        let (home, mut operator) = fixture();
        let upstream = smtp_fixture(&mut operator, SmtpReply::Accept).await;
        let proof = URL_SAFE_NO_PAD.encode([6; 32]);
        let now = epoch_seconds().unwrap();
        let id = operator
            .record(|reg| reg.begin(Uuid::new_v4(), &proof, "A1B2C3D4", now))
            .unwrap()
            .id;
        let handoff = operator
            .record(|reg| reg.handoff_url_secret(id, &proof, now))
            .unwrap()
            .unwrap();
        let otp_page = operator
            .dispatch(browser_post(
                format!("/register/{id}"),
                &[],
                format!("handoff={handoff}&email=invited%40example.test"),
            ))
            .await
            .unwrap();
        let attempt = set_cookies(&otp_page)[0]
            .split_once('=')
            .unwrap()
            .1
            .split(';')
            .next()
            .unwrap()
            .to_owned();
        let code = mailed_code(&upstream.await.unwrap());
        let verify = |cookies: &[String], code: &str| {
            browser_post(
                format!("/register/{id}/verify"),
                cookies,
                format!("otp={code}"),
            )
        };
        // No cookie, look-alike names and another attempt's value are refused.
        for cookies in [
            vec![],
            vec![format!("{NEW_COOKIE}x={attempt}")],
            vec![format!("{OLD_COOKIE}x={attempt}")],
            vec![format!("__Host-p-999k-registrations={attempt}")],
            vec![format!("__host-p-999k-registration={attempt}")],
            vec![format!("p-999k-registration={attempt}")],
            vec![format!("{NEW_COOKIE}={}", Uuid::new_v4())],
            vec![format!("{OLD_COOKIE}={}", Uuid::new_v4())],
        ] {
            let result = operator.dispatch(verify(&cookies, &code)).await;
            assert!(
                matches!(
                    result,
                    Err(HttpError::InvalidRequest | HttpError::RegistrationNotFound)
                ),
                "{cookies:?}"
            );
        }
        // An attempt past its expiry is refused for either name. The code has no second use.
        let db = home.path().join("enrollments.sqlite3");
        rusqlite::Connection::open(db)
            .unwrap()
            .execute("UPDATE browser_attempts SET expires_at = ?1", [now - 1])
            .unwrap();
        for name in [NEW_COOKIE, OLD_COOKIE] {
            assert!(matches!(
                operator
                    .dispatch(verify(&[format!("{name}={attempt}")], &code))
                    .await,
                Err(HttpError::RegistrationExpired)
            ));
        }
        assert_eq!(
            operator
                .record(|reg| reg.get(id, &proof, now))
                .unwrap()
                .state,
            EnrollmentState::Pending
        );
    }

    #[tokio::test]
    async fn email_otp_is_bound_to_one_installation_and_one_attempt() {
        let (home, mut operator) = fixture();
        let db = home.path().join("enrollments.sqlite3");
        let upstream = smtp_fixture(&mut operator, SmtpReply::Accept).await;

        let now = epoch_seconds().unwrap();
        let proof_a = URL_SAFE_NO_PAD.encode([1; 32]);
        let proof_b = URL_SAFE_NO_PAD.encode([2; 32]);
        let a = operator
            .record(|reg| reg.begin(Uuid::new_v4(), &proof_a, "A1B2C3D4", now))
            .unwrap();
        let b = operator
            .record(|reg| reg.begin(Uuid::new_v4(), &proof_b, "A1B2C3D4", now))
            .unwrap();
        let browser = |path: String, cookie: Option<String>, body: &str| {
            let mut req = Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(header::HOST, "init.example.com")
                .header(header::ORIGIN, "https://init.example.com")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
            if let Some(cookie) = cookie {
                req = req.header(header::COOKIE, cookie);
            }
            req.body(Full::new(Bytes::copy_from_slice(body.as_bytes())))
                .unwrap()
        };
        let request_otp = |id, proof: &str| {
            let handoff = operator
                .record(|reg| reg.handoff_url_secret(id, proof, now))
                .unwrap()
                .unwrap();
            browser(
                format!("/register/{id}"),
                None,
                &format!("handoff={handoff}&email=invited%40example.test"),
            )
        };
        let submit = |id, cookie, otp| browser(format!("/register/{id}/verify"), Some(cookie), otp);
        let read_cookie = |response: RegistrationResponse| {
            response.headers()[header::SET_COOKIE]
                .to_str()
                .unwrap()
                .split(';')
                .next()
                .unwrap()
                .to_owned()
        };

        let cookie = read_cookie(
            operator
                .dispatch(request_otp(a.id, &proof_a))
                .await
                .unwrap(),
        );
        let mail = upstream.await.unwrap();
        assert!(mail.contains("invited@example.test"));
        let otp = mail
            .split_once("verification code is ")
            .unwrap()
            .1
            .split(|c: char| !c.is_ascii_digit())
            .next()
            .unwrap();
        assert!(hosted_email::valid_otp(otp));
        let form_code = format!("otp={otp}");
        let pending = std::fs::read(&db).unwrap();
        assert!(
            !pending
                .windows(b"invited@example.test".len())
                .any(|bytes| bytes == b"invited@example.test")
        );
        assert!(matches!(
            operator.dispatch(request_otp(b.id, &proof_b)).await,
            Err(HttpError::RateLimited)
        ));
        assert!(matches!(
            operator
                .dispatch(submit(b.id, cookie.clone(), &form_code))
                .await,
            Err(HttpError::RegistrationNotFound)
        ));
        assert!(
            operator
                .dispatch(submit(a.id, cookie.clone(), &form_code))
                .await
                .is_ok()
        );
        assert!(matches!(
            operator.dispatch(submit(a.id, cookie, &form_code)).await,
            Err(HttpError::RegistrationNotFound)
        ));
        assert_eq!(
            operator
                .record(|reg| reg.get(a.id, &proof_a, now))
                .unwrap()
                .state,
            EnrollmentState::Approved
        );
        assert_eq!(
            operator
                .record(|reg| reg.get(b.id, &proof_b, now))
                .unwrap()
                .state,
            EnrollmentState::Pending
        );

        assert!(matches!(
            operator.finish(b.id, proof_b.clone()).await,
            Err(HttpError::LoginPending)
        ));
        let connection = rusqlite::Connection::open(db).unwrap();
        let attempts = connection
            .query_row("SELECT COUNT(*) FROM browser_attempts", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
        assert_eq!(attempts, 0);

        let second = operator
            .record(|reg| {
                let handoff = reg.handoff_url_secret(b.id, &proof_b, now)?.unwrap();
                let attempt = reg.start_handoff_attempt(
                    b.id,
                    &handoff,
                    "invited@example.test",
                    &operator.email_key,
                    now,
                )?;
                reg.mark_email_sent(attempt.id, b.id, now)?;
                Ok(attempt)
            })
            .unwrap();
        let response = operator
            .dispatch(submit(
                b.id,
                // A cookie from an attempt that the old server began is still accepted.
                format!("__Host-pigeonmq-registration={}", second.id),
                &format!("otp={}", second.code),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let html = response.into_body().collect().await.unwrap().to_bytes();
        let html = std::str::from_utf8(&html).unwrap();
        assert!(html.contains("Use your existing installation"));
        assert!(!html.contains("invited@example.test"));
        let (status, body) = call(
            &operator,
            Method::GET,
            &format!("/v1/enrollments/{}", b.id),
            &proof_b,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body, json!({"error":"active_hosted_address"}));
        assert!(matches!(
            operator.finish(b.id, proof_b).await,
            Err(HttpError::ActiveAddress)
        ));
    }
}
