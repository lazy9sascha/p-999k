use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, Method, RequestBuilder, Url};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use uuid::Uuid;

const CF_API: &str = "https://api.cloudflare.com/client/v4/";
pub(crate) const DEFAULT_MAX_DNS_RECORDS: usize = 200;
const PAGE_SIZE: usize = 100;
const RESPONSE_LIMIT: usize = 1024 * 1024;

/// The two spellings of the provider names that belong to one installation. Installations
/// made before the rename keep `Legacy` on the provider. New ones are created as `Current`.
/// No provider resource is ever renamed, and both forms are exact for one installation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResourceNames {
    Current,
    Legacy,
}

impl ResourceNames {
    pub(crate) const BOTH: [Self; 2] = [Self::Current, Self::Legacy];

    pub(crate) fn tunnel(self, installation_id: Uuid) -> String {
        match self {
            Self::Current => format!("p-999k-{installation_id}"),
            Self::Legacy => format!("pigeonmq-{installation_id}"),
        }
    }

    pub(crate) fn marker(self, installation_id: Uuid) -> String {
        match self {
            Self::Current => format!("p-999k installation {installation_id}"),
            Self::Legacy => format!("pigeonmq installation {installation_id}"),
        }
    }

    /// The form that this exact DNS comment spells for the installation.
    pub(crate) fn of_marker(installation_id: Uuid, comment: Option<&str>) -> Option<Self> {
        let comment = comment?;
        Self::BOTH
            .into_iter()
            .find(|names| names.marker(installation_id) == comment)
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) enum ResourceState {
    #[default]
    New,
    Attempted,
    Known(String),
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct CloudflareResources {
    pub(crate) tunnel: ResourceState,
    pub(crate) dns_record: ResourceState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) selected_routes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) pending_routes: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) pending_requests: BTreeMap<String, BTreeSet<String>>,
    // A cancelled addition stays outside client history until a new explicit selection.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(crate) withdrawn_pending_routes: BTreeSet<String>,
    #[serde(
        default,
        deserialize_with = "crate::hosted_origin::cached_dot_oauth",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) pending_dot_oauth: Option<crate::hosted_origin::HostedDotOauth>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) hub_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) dot_access_app: Option<String>,
    #[serde(
        default,
        deserialize_with = "crate::hosted_origin::cached_dot_oauth",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) verified_dot_oauth: Option<crate::hosted_origin::HostedDotOauth>,
}

impl CloudflareResources {
    pub(crate) fn recover_legacy_pending_requests(&mut self) {
        if self
            .pending_routes
            .iter()
            .all(|path| self.pending_requests.contains_key(path))
        {
            return;
        }
        // Older records kept the pending paths but not the cumulative request that selected them.
        let history: BTreeSet<_> = self
            .selected_routes
            .iter()
            .flatten()
            .chain(&self.pending_routes)
            .cloned()
            .collect();
        for path in &self.pending_routes {
            self.pending_requests
                .entry(path.clone())
                .or_insert_with(|| history.clone());
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ProvisionError {
    #[error("invalid Cloudflare provisioning settings")]
    Settings,
    #[error("Cloudflare registration resources do not match")]
    Conflict,
    #[error("Cloudflare create outcome is unknown")]
    Uncertain,
    #[error("failed to save Cloudflare registration state")]
    Persist,
    #[error("Cloudflare DNS quota reached ({count} records, limit {limit})")]
    DnsQuotaExceeded { count: usize, limit: usize },
    #[error("Cloudflare API returned HTTP {0}")]
    Http(u16),
    #[error("Cloudflare API could not be reached")]
    Transport,
    #[error("Cloudflare API returned an invalid response")]
    Response,
}

impl ProvisionError {
    fn rejected_create(&self) -> bool {
        matches!(self, Self::Http(400 | 401 | 403 | 404 | 429))
    }
}

pub(crate) struct ProvisionedTunnel {
    pub(crate) origin: String,
    connector_token: String,
}

impl ProvisionedTunnel {
    pub(crate) fn into_connector_token(self) -> String {
        self.connector_token
    }
}

pub(crate) struct CloudflareProvisioner {
    client: Client,
    api: Url,
    authorization: HeaderValue,
    account_id: String,
    zone_id: String,
    zone_name: String,
    max_dns_records: usize,
}

#[derive(Deserialize)]
struct Envelope<T> {
    success: bool,
    result: T,
    result_info: Option<Page>,
}

#[derive(Deserialize)]
struct Page {
    per_page: Option<usize>,
    total_count: Option<usize>,
}

#[derive(Deserialize)]
struct Tunnel {
    id: String,
    account_tag: String,
    name: String,
    config_src: String,
}

#[derive(Deserialize)]
struct DnsRecord {
    id: String,
    #[serde(rename = "type")]
    kind: String,
    name: String,
    content: Option<String>,
    proxied: Option<bool>,
    comment: Option<String>,
}

impl DnsRecord {
    fn matches(&self, hostname: &str, target: &str, marker: &str) -> bool {
        valid_provider_id(&self.id)
            && self.kind == "CNAME"
            && self.name == hostname
            && self.content.as_deref().map(|x| x.trim_end_matches('.')) == Some(target)
            && self.proxied == Some(true)
            && self.comment.as_deref() == Some(marker)
    }
}

fn ingress_rules(
    hostname: &str,
    loopback_port: u16,
    unix: Option<&super::hosted_origin::UnixOrigin>,
    approved_mcp_paths: &[impl AsRef<str>],
) -> Vec<serde_json::Value> {
    let origin_host = format!("127.0.0.1:{loopback_port}");
    let service = match unix {
        Some(origin) => format!("unix:{}", origin.socket_path()),
        None => format!("http://{origin_host}"),
    };
    let mut ingress = Vec::new();
    // The route validator limits MCP paths to literal regex characters.
    let route = |path| {
        json!({"hostname": hostname, "path": path, "service": service,
                   "originRequest": {"httpHostHeader": origin_host}})
    };
    for path in approved_mcp_paths.iter().map(AsRef::as_ref) {
        ingress.push(route(format!("^{path}$")));
        if unix.is_some()
            && let Some(pair) = p_999k::mailbox_catalog::pairing_sibling(path)
        {
            ingress.push(route(format!("^{pair}$")));
        }
        if matches!(path, "/dot/mcp" | "/codex/mcp") {
            ingress.push(route(format!(
                r"^/\.well-known/oauth-protected-resource{path}$"
            )));
        }
    }
    ingress.push(json!({"service":"http_status:404"}));
    ingress
}

pub(crate) fn valid_public_mcp_path(path: &str) -> bool {
    p_999k::mailbox_catalog::valid_mcp_route(path)
        && !matches!(path, "/receiver/mcp" | "/admin/mcp" | "/rpc/mcp")
}

fn valid_provider_id(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|c| c.is_ascii_hexdigit())
}

fn valid_label(value: &str) -> bool {
    let bytes = value.as_bytes();
    (1..=63).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes[bytes.len() - 1].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

fn save(
    resources: &mut CloudflareResources,
    next: CloudflareResources,
    persist: &mut impl FnMut(&CloudflareResources) -> io::Result<()>,
) -> Result<(), ProvisionError> {
    persist(&next).map_err(|_| ProvisionError::Persist)?;
    *resources = next;
    Ok(())
}

impl CloudflareProvisioner {
    pub(crate) fn new(
        account_id: &str,
        zone_id: &str,
        zone_name: &str,
        management_token: &str,
    ) -> Result<Self, ProvisionError> {
        Self::new_with_max_dns_records(
            account_id,
            zone_id,
            zone_name,
            management_token,
            DEFAULT_MAX_DNS_RECORDS,
        )
    }

    pub(crate) fn new_with_max_dns_records(
        account_id: &str,
        zone_id: &str,
        zone_name: &str,
        management_token: &str,
        max_dns_records: usize,
    ) -> Result<Self, ProvisionError> {
        if !valid_provider_id(account_id)
            || !valid_provider_id(zone_id)
            || zone_name.len() > 189
            || !zone_name.contains('.')
            || !zone_name.split('.').all(valid_label)
            || management_token.is_empty()
            || management_token.bytes().any(|c| c.is_ascii_whitespace())
        {
            return Err(ProvisionError::Settings);
        }
        let mut authorization = HeaderValue::from_str(&format!("Bearer {management_token}"))
            .map_err(|_| ProvisionError::Settings)?;
        authorization.set_sensitive(true);
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|_| ProvisionError::Settings)?;
        Ok(Self {
            client,
            api: Url::parse(CF_API).map_err(|_| ProvisionError::Settings)?,
            authorization,
            account_id: account_id.to_owned(),
            zone_id: zone_id.to_owned(),
            zone_name: zone_name.to_owned(),
            max_dns_records,
        })
    }

    fn request(&self, method: Method, path: &str) -> Result<RequestBuilder, ProvisionError> {
        let url = self.api.join(path).map_err(|_| ProvisionError::Settings)?;
        Ok(self
            .client
            .request(method, url)
            .header(AUTHORIZATION, self.authorization.clone()))
    }

    async fn send<T: DeserializeOwned>(
        request: RequestBuilder,
    ) -> Result<Envelope<T>, ProvisionError> {
        let mut response = request
            .send()
            .await
            .map_err(|_| ProvisionError::Transport)?;
        if !response.status().is_success() {
            return Err(ProvisionError::Http(response.status().as_u16()));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| ProvisionError::Transport)?
        {
            if chunk.len() > RESPONSE_LIMIT - body.len() {
                return Err(ProvisionError::Response);
            }
            body.extend_from_slice(&chunk);
        }
        let envelope: Envelope<T> =
            serde_json::from_slice(&body).map_err(|_| ProvisionError::Response)?;
        if !envelope.success {
            return Err(ProvisionError::Response);
        }
        Ok(envelope)
    }

    async fn list<T: DeserializeOwned>(request: RequestBuilder) -> Result<Vec<T>, ProvisionError> {
        let page: Envelope<Vec<T>> =
            Self::send(request.query(&[("page", 1), ("per_page", PAGE_SIZE)])).await?;
        // Cloudflare's total_count includes records outside the filter. A full
        // page does not prove the lookup is complete, so require a short page.
        let page_size = page
            .result_info
            .and_then(|p| p.per_page)
            .filter(|size| *size > 0)
            .unwrap_or(PAGE_SIZE);
        if page.result.len() >= page_size {
            return Err(ProvisionError::Uncertain);
        }
        Ok(page.result)
    }

    async fn write<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: serde_json::Value,
    ) -> Result<T, ProvisionError> {
        Ok(Self::send(
            self.request(method, path)?
                .header(CONTENT_TYPE, "application/json")
                .body(body.to_string()),
        )
        .await?
        .result)
    }

    fn owned_tunnel(&self, tunnel: &Tunnel, name: &str) -> bool {
        tunnel.account_tag == self.account_id
            && tunnel.name == name
            && tunnel.config_src == "cloudflare"
            && Uuid::parse_str(&tunnel.id)
                .is_ok_and(|id| !id.is_nil() && id.to_string() == tunnel.id)
    }

    async fn create<T: DeserializeOwned>(
        &self,
        path: &str,
        body: serde_json::Value,
        resources: &mut CloudflareResources,
        state: fn(&mut CloudflareResources) -> &mut ResourceState,
        persist: &mut impl FnMut(&CloudflareResources) -> io::Result<()>,
    ) -> Result<T, ProvisionError> {
        // Persist the attempt before the POST. A transport failure can hide success.
        let mut next = resources.clone();
        *state(&mut next) = ResourceState::Attempted;
        save(resources, next, persist)?;

        let result = self.write(Method::POST, path, body).await;
        if result.as_ref().is_err_and(ProvisionError::rejected_create) {
            let mut next = resources.clone();
            *state(&mut next) = ResourceState::New;
            save(resources, next, persist)?;
        }
        result
    }

    async fn find_tunnel(
        &self,
        collection: &str,
        name: &str,
    ) -> Result<Option<Tunnel>, ProvisionError> {
        let tunnels = Self::list::<Tunnel>(
            self.request(Method::GET, collection)?
                .query(&[("name", name), ("is_deleted", "false")]),
        )
        .await?;
        let mut matches = tunnels.into_iter().filter(|tunnel| tunnel.name == name);
        let found = matches.next();
        if matches.next().is_some() {
            return Err(ProvisionError::Conflict);
        }
        Ok(found)
    }

    /// Find or create the installation's tunnel. An existing tunnel keeps the name it was
    /// created with. Only an absent tunnel is created, and only under the current name.
    async fn ensure_tunnel(
        &self,
        collection: &str,
        installation_id: Uuid,
        resources: &mut CloudflareResources,
        persist: &mut impl FnMut(&CloudflareResources) -> io::Result<()>,
    ) -> Result<(String, ResourceNames), ProvisionError> {
        let current = ResourceNames::Current.tunnel(installation_id);
        let found = self.find_tunnel(collection, &current).await?;
        let (id, names) = match (&resources.tunnel, found) {
            (ResourceState::Known(id), Some(t))
                if *id == t.id && self.owned_tunnel(&t, &current) =>
            {
                return Ok((id.clone(), ResourceNames::Current));
            }
            (ResourceState::Attempted, Some(t)) if self.owned_tunnel(&t, &current) => {
                (t.id, ResourceNames::Current)
            }
            (state, None) => {
                // A tunnel from before the rename has the old name. Look for it before
                // anything is created, so a mismatch never produces a second tunnel.
                let legacy = ResourceNames::Legacy.tunnel(installation_id);
                match (state, self.find_tunnel(collection, &legacy).await?) {
                    (ResourceState::Known(id), Some(t))
                        if *id == t.id && self.owned_tunnel(&t, &legacy) =>
                    {
                        return Ok((id.clone(), ResourceNames::Legacy));
                    }
                    (ResourceState::Attempted, Some(t)) if self.owned_tunnel(&t, &legacy) => {
                        (t.id, ResourceNames::Legacy)
                    }
                    (ResourceState::Attempted, None) => return Err(ProvisionError::Uncertain),
                    (ResourceState::New, None) => {
                        let tunnel: Tunnel = self
                            .create(
                                collection,
                                json!({"name": current, "config_src": "cloudflare"}),
                                resources,
                                |resources| &mut resources.tunnel,
                                persist,
                            )
                            .await?;
                        if !self.owned_tunnel(&tunnel, &current) {
                            return Err(ProvisionError::Uncertain);
                        }
                        (tunnel.id, ResourceNames::Current)
                    }
                    _ => return Err(ProvisionError::Conflict),
                }
            }
            _ => return Err(ProvisionError::Conflict),
        };
        save(
            resources,
            CloudflareResources {
                tunnel: ResourceState::Known(id.clone()),
                ..resources.clone()
            },
            persist,
        )?;
        Ok((id, names))
    }

    #[cfg(test)]
    pub(crate) async fn provision(
        &self,
        installation_id: Uuid,
        hostname: &str,
        loopback_port: u16,
        approved_mcp_paths: &[impl AsRef<str>],
        resources: &mut CloudflareResources,
        persist: impl FnMut(&CloudflareResources) -> io::Result<()>,
    ) -> Result<ProvisionedTunnel, ProvisionError> {
        self.provision_at(
            installation_id,
            hostname,
            loopback_port,
            None,
            approved_mcp_paths,
            None,
            resources,
            persist,
        )
        .await
    }

    /// The operator must hold the installation lock through this request and its state writes.
    /// The host, port, and MCP paths come from the operator, and the installation UUID is server-issued.
    #[allow(
        clippy::too_many_arguments,
        reason = "Keep operator scope, installation routing and durable provisioning state explicit"
    )]
    pub(crate) async fn provision_at(
        &self,
        installation_id: Uuid,
        hostname: &str,
        loopback_port: u16,
        unix: Option<&super::hosted_origin::UnixOrigin>,
        approved_mcp_paths: &[impl AsRef<str>],
        ready_request: Option<(&[String], Option<&crate::hosted_origin::HostedDotOauth>)>,
        resources: &mut CloudflareResources,
        mut persist: impl FnMut(&CloudflareResources) -> io::Result<()>,
    ) -> Result<ProvisionedTunnel, ProvisionError> {
        let first_label = hostname
            .strip_suffix(&self.zone_name)
            .and_then(|label| label.strip_suffix('.'));
        if installation_id.is_nil()
            || !first_label.is_some_and(valid_label)
            || loopback_port == 0
            || !approved_mcp_paths
                .iter()
                .all(|path| valid_public_mcp_path(path.as_ref()))
        {
            return Err(ProvisionError::Settings);
        }

        let collection = format!("accounts/{}/cfd_tunnel", self.account_id);
        let dns_collection = format!("zones/{}/dns_records", self.zone_id);
        let records = Self::list::<DnsRecord>(
            self.request(Method::GET, &dns_collection)?
                .query(&[("name.exact", hostname)]),
        )
        .await?;
        let record = match (&resources.dns_record, records.as_slice()) {
            (ResourceState::New, []) => None,
            (ResourceState::Attempted, []) => return Err(ProvisionError::Uncertain),
            (ResourceState::Attempted, [record])
                if ResourceNames::of_marker(installation_id, record.comment.as_deref())
                    .is_some() =>
            {
                Some(record)
            }
            (ResourceState::Known(id), [record])
                if *id == record.id
                    && ResourceNames::of_marker(installation_id, record.comment.as_deref())
                        .is_some() =>
            {
                Some(record)
            }
            _ => return Err(ProvisionError::Conflict),
        };
        // DNS publication follows tunnel ownership and configuration. If the DNS record exists,
        // the saved tunnel ID must also exist. Never create a second tunnel for it.
        if record.is_some() && !matches!(resources.tunnel, ResourceState::Known(_)) {
            return Err(ProvisionError::Conflict);
        }
        let (tunnel, names) = self
            .ensure_tunnel(&collection, installation_id, resources, &mut persist)
            .await?;
        // The record and the tunnel must use one form, so a mixed pair is a mismatch.
        let marker = names.marker(installation_id);
        let target = format!("{tunnel}.cfargotunnel.com");
        if record.is_some_and(|r| !r.matches(hostname, &target, &marker)) {
            return Err(ProvisionError::Conflict);
        }

        let token: Envelope<String> =
            Self::send(self.request(Method::GET, &format!("{collection}/{tunnel}/token"))?).await?;
        if token.result.is_empty() || token.result.bytes().any(|c| c.is_ascii_whitespace()) {
            return Err(ProvisionError::Response);
        }

        // A dropped PUT response can leave a new family live before enrollment commits.
        // Journal only after ownership and token checks, immediately before the mutation.
        if let Some((requested, dot_oauth)) = ready_request {
            let selected = resources.selected_routes.as_deref().unwrap_or_default();
            let mut next = resources.clone();
            for path in requested {
                if !selected.contains(path)
                    && !next.pending_routes.contains(path)
                    && (!next.withdrawn_pending_routes.contains(path) || requested.len() == 1)
                {
                    next.pending_routes.push(path.clone());
                    next.pending_requests
                        .insert(path.clone(), requested.iter().cloned().collect());
                }
            }
            if let Some(binding) = dot_oauth
                && next.pending_routes.iter().any(|path| path == "/dot/mcp")
            {
                next.pending_dot_oauth = Some(binding.clone());
            }
            if &next != resources {
                save(resources, next, &mut persist)?;
            }
        }
        let ingress = ingress_rules(hostname, loopback_port, unix, approved_mcp_paths);
        self.write::<serde_json::Value>(
            Method::PUT,
            &format!("{collection}/{tunnel}/configurations"),
            json!({"config":{"ingress": ingress}}),
        )
        .await?;

        let record_id = match record {
            Some(record) => record.id.clone(),
            None => {
                let page: Envelope<Vec<serde::de::IgnoredAny>> = Self::send(
                    self.request(Method::GET, &dns_collection)?
                        .query(&[("per_page", 1)]),
                )
                .await?;
                let count = page
                    .result_info
                    .and_then(|info| info.total_count)
                    .ok_or(ProvisionError::Response)?;
                if count >= self.max_dns_records {
                    return Err(ProvisionError::DnsQuotaExceeded {
                        count,
                        limit: self.max_dns_records,
                    });
                }
                let record: DnsRecord = self
                    .create(
                        &dns_collection,
                        json!({"type":"CNAME","name":hostname,"content":target,
                               "proxied":true,"ttl":1,"comment":marker}),
                        resources,
                        |resources| &mut resources.dns_record,
                        &mut persist,
                    )
                    .await?;
                if !record.matches(hostname, &target, &marker) {
                    return Err(ProvisionError::Uncertain);
                }
                record.id
            }
        };
        if resources.dns_record != ResourceState::Known(record_id.clone()) {
            save(
                resources,
                CloudflareResources {
                    dns_record: ResourceState::Known(record_id),
                    ..resources.clone()
                },
                &mut persist,
            )?;
        }

        Ok(ProvisionedTunnel {
            origin: format!("https://{hostname}"),
            connector_token: token.result,
        })
    }
}

#[cfg(test)]
#[path = "hosted_cloudflare_tests.rs"]
mod tests;

#[path = "hosted_cloudflare_lifecycle.rs"]
pub(crate) mod lifecycle;
