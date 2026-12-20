//! Resume a single hosted enrollment without exposing browser or machine secrets.
use crate::{
    cloud_setup,
    hosted_origin::UnixOrigin,
    hosted_origin_local,
    hosted_registration::{self, OriginDescriptor},
    registration_origin::https_origin,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use p_999k::{arrival_notify::lock_state, private_file};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, DirBuilder},
    io::{self, Read},
    os::unix::fs::DirBuilderExt,
    path::Path,
    time::{Duration, Instant},
};
use url::Url;
use uuid::Uuid;

pub(crate) const FILE: &str = "hosted-enrollment.json";
const RESUME: &str = "Run the same init --reserve-address command with the same --home to resume.";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Enrollment {
    origin: String,
    request_id: String,
    user_code: String,
    proof: String,
    binding: Option<Binding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unix_nonce: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unix_descriptor: Option<OriginDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    selected_mcp_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requested_routes: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "crate::hosted_origin::cached_dot_oauth",
        skip_serializing_if = "Option::is_none"
    )]
    dot_oauth: Option<hosted_registration::HostedDotOauth>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Binding {
    installation_id: String,
    public_url: String,
    expires_at: String,
}

fn valid_secret(value: &str) -> bool {
    value.len() == 43
        && URL_SAFE_NO_PAD
            .decode(value)
            .is_ok_and(|bytes| bytes.len() == 32 && URL_SAFE_NO_PAD.encode(bytes) == value)
}

fn new_enrollment(origin: &Url) -> Enrollment {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    Enrollment {
        origin: origin.to_string(),
        request_id: Uuid::new_v4().to_string(),
        user_code: Uuid::new_v4().simple().to_string()[..8].to_uppercase(),
        proof: URL_SAFE_NO_PAD.encode(bytes),
        binding: None,
        unix_nonce: None,
        unix_descriptor: None,
        selected_mcp_path: None,
        requested_routes: None,
        dot_oauth: None,
    }
}

fn load(path: &Path) -> Result<Option<Enrollment>, String> {
    match path.symlink_metadata() {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err("cannot inspect hosted enrollment state".into()),
        Ok(_) => {}
    }
    let file = private_file::open_private_file(path)
        .map_err(|_| "hosted enrollment state must be an owner-private file")?;
    let limit = private_file::MAX_PRIVATE_CONFIG_BYTES;
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "cannot read hosted enrollment state")?;
    if bytes.len() as u64 > limit {
        return Err("hosted enrollment state is too large".into());
    }
    let saved: Enrollment =
        serde_json::from_slice(&bytes).map_err(|_| "invalid hosted enrollment state")?;
    if !Uuid::parse_str(&saved.request_id).is_ok_and(|id| {
        id.get_version() == Some(uuid::Version::Random) && id.to_string() == saved.request_id
    }) || !valid_secret(&saved.proof)
        || saved.user_code.len() != 8
        || !saved
            .user_code
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase())
    {
        return Err("invalid hosted enrollment state".into());
    }
    let unix = saved
        .unix_nonce
        .as_deref()
        .map(|value| UnixOrigin::parse(value).ok_or("invalid hosted Unix origin intent"))
        .transpose()?;
    if let Some(descriptor) = &saved.unix_descriptor {
        // The descriptor's kind names its layout, which 0.3.18 saved as unix_v1.
        let origin = descriptor.origin()?;
        if unix.as_ref().map(UnixOrigin::nonce) != Some(origin.nonce()) {
            return Err("missing hosted Unix origin intent".into());
        }
    }
    Ok(Some(saved))
}

pub(crate) fn notify_provider(
    path: &Path,
) -> Result<Option<p_999k::arrival_notify::Provider<'static>>, String> {
    let Some(saved) = load(path)? else {
        return Ok(None);
    };
    let Some(binding) = saved.binding else {
        return Ok(None);
    };
    let home = path.parent().ok_or("missing hosted enrollment directory")?;
    let Some(connection) = crate::hosted_connector::connection_info(home)? else {
        return Ok(None);
    };
    if connection.origin != binding.public_url || connection.registration != binding.installation_id
    {
        return Err("hosted credentials do not belong to this enrollment".into());
    }
    // Older released Workers predate the capability field.
    if !connection
        .notify_supported
        .unwrap_or(saved.origin == RELEASE_ORIGIN)
    {
        return Ok(None);
    }
    let origin = https_origin(&saved.origin);
    #[cfg(test)]
    let origin = origin.or_else(|error| {
        Url::parse(&saved.origin)
            .ok()
            .filter(|u| {
                u.scheme() == "http"
                    && matches!(u.host_str(), Some("127.0.0.1" | "[::1]"))
                    && u.origin().ascii_serialization() + "/" == saved.origin
            })
            .ok_or(error)
    });
    let mut endpoint = origin?;
    let id =
        Uuid::parse_str(&binding.installation_id).map_err(|_| "invalid hosted installation ID")?;
    if id.is_nil() || id.to_string() != binding.installation_id {
        return Err("invalid hosted installation ID".into());
    }
    endpoint.set_path(&format!("/v1/enrollments/{id}/notify"));
    Ok(Some(p_999k::arrival_notify::Provider::Hosted {
        endpoint,
        proof: saved.proof,
    }))
}

fn save(path: &Path, enrollment: &Enrollment) -> Result<(), String> {
    let bytes = serde_json::to_vec(enrollment).map_err(|_| "invalid hosted enrollment state")?;
    private_file::replace_private(path, &bytes)
        .map_err(|_| "cannot save hosted enrollment state".into())
}

fn login_link(origin: &Url, id: Uuid, input: &str, proof: &str) -> Result<Option<Url>, String> {
    let url = Url::parse(input).map_err(|_| "invalid hosted browser link")?;
    if input != url.as_str()
        || url.origin() != origin.origin()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != format!("/register/{id}")
        || url.query().is_some()
    {
        return Err("invalid hosted browser link".into());
    }
    match url.fragment() {
        None => Ok(None), // The operator has already consumed the handoff.
        Some(secret) if valid_secret(secret) && secret != proof => Ok(Some(url)),
        _ => Err("invalid hosted browser link".into()),
    }
}

fn open_browser(link: &Url) -> Result<(), String> {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    let failure = || "cannot open the default browser".to_owned();
    // Pass the secret in stdin, not in the process arguments or its environment.
    // The script quotes the URL as data and asks AppKit to choose the browser.
    let quoted = serde_json::to_string(link.as_str()).map_err(|_| failure())?;
    let mut child = Command::new("/usr/bin/osascript")
        .args(["-l", "JavaScript", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| failure())?;
    let written = writeln!(
        child.stdin.take().ok_or_else(failure)?,
        r#"ObjC.import("AppKit");
if (!$.NSWorkspace.sharedWorkspace.openURL($.NSURL.URLWithString({quoted}))) throw Error("browser");"#
    );
    let status = child.wait();
    if written.is_ok() && status.is_ok_and(|status| status.success()) {
        Ok(())
    } else {
        Err(failure())
    }
}

#[derive(PartialEq, Eq)]
enum OriginIntent {
    Legacy,
    UnixV1,
    SelectableUnix,
}

#[allow(
    clippy::too_many_arguments,
    reason = "Keep the enrollment options and injected browser and activation boundaries explicit"
)]
fn enroll(
    home: &Path,
    origin: &Url,
    api: &str,
    wait: Duration,
    poll: Duration,
    intent: OriginIntent,
    selected_mcp_path: Option<&str>,
    open: impl FnOnce(&Url) -> Result<(), String>,
    finalize: impl FnOnce(&str, &str, &str, Option<bool>) -> Result<(), String>,
) -> Result<String, String> {
    let path = home.join(FILE);
    let _lock = lock_state(&path).map_err(|_| "hosted enrollment is busy or its lock is unsafe")?;
    let mut saved = match reusable_enrollment(home)? {
        Some(saved) if saved.origin != origin.as_str() => {
            return Err("use the original HTTPS registration origin for this home".into());
        }
        Some(saved)
            if saved.unix_nonce.is_some() == (intent != OriginIntent::Legacy)
                && saved.requested_routes.is_some() == (intent == OriginIntent::SelectableUnix) =>
        {
            saved
        }
        Some(_) => return Err("use the original hosted origin mode for this home".into()),
        None => {
            let mut enrollment = new_enrollment(origin);
            if intent != OriginIntent::Legacy {
                let nonce = hosted_origin_local::new_origin()
                    .map_err(|_| "cannot select a hosted Unix origin")?;
                enrollment.unix_nonce = Some(nonce.nonce().to_owned());
            }
            if intent == OriginIntent::SelectableUnix {
                enrollment.requested_routes = Some(Vec::new());
            } else {
                enrollment.selected_mcp_path = selected_mcp_path.map(str::to_owned);
            }
            save(&path, &enrollment)?;
            enrollment
        }
    };
    if intent != OriginIntent::SelectableUnix
        && let Some(selected) = selected_mcp_path
        && Some(selected) != saved.selected_mcp_path.as_deref()
        && !saved
            .unix_descriptor
            .as_ref()
            .is_some_and(|scope| exact_peer_scope(&scope.mcp_paths, selected))
    {
        return Err("This home has a different hosted enrollment. Preserve it and use an approved exact ingress for this peer.".into());
    }
    let required_path = saved
        .selected_mcp_path
        .clone()
        .or_else(|| selected_mcp_path.map(str::to_owned));
    // A saved descriptor proves the layout. Otherwise ask for the current one.
    let unix = match saved.unix_descriptor.as_ref() {
        Some(descriptor) => descriptor.origin().ok(),
        None => saved.unix_nonce.as_deref().and_then(UnixOrigin::parse),
    };

    // Retry the same begin even if the last call reached the server but lost its response.
    let procedure = (|| -> Result<String, String> {
        let reg =
            hosted_registration::begin(api, &saved.request_id, &saved.user_code, &saved.proof)?;
        let installation_id =
            Uuid::parse_str(&reg.installation_id).map_err(|_| "invalid hosted installation ID")?;
        if installation_id.to_string() != reg.installation_id {
            return Err("invalid hosted installation ID".into());
        }
        https_origin(&reg.public_url)?;
        let expiry = chrono::DateTime::parse_from_rfc3339(&reg.expires_at)
            .map_err(|_| "invalid hosted enrollment expiry")?;
        let binding = Binding {
            installation_id: reg.installation_id.clone(),
            public_url: reg.public_url,
            expires_at: reg.expires_at,
        };
        let link = login_link(origin, installation_id, &reg.login_url, &saved.proof)?;
        if let Some(old) = &saved.binding {
            let previous = chrono::DateTime::parse_from_rfc3339(&old.expires_at)
                .map_err(|_| "hosted enrollment binding changed")?;
            if old.installation_id != binding.installation_id
                || old.public_url != binding.public_url
                || expiry < previous
            {
                return Err("hosted enrollment binding changed".into());
            }
            if expiry > previous
                && let Some(routes) = &mut saved.requested_routes
            {
                // Reissue replaces the tunnel. Keep the Unix origin pinned, but
                // only previously confirmed paths can carry over to the new one.
                *routes = saved
                    .unix_descriptor
                    .as_mut()
                    .map(|scope| std::mem::take(&mut scope.mcp_paths))
                    .unwrap_or_default();
                saved.dot_oauth = None;
            }
        }
        let previous_routes = saved.requested_routes.clone();
        if let Some(routes) = &mut saved.requested_routes
            && let Some(selected) = selected_mcp_path
            && !routes.iter().any(|path| path == selected)
        {
            routes.push(selected.to_owned());
        }
        if saved.binding.as_ref() != Some(&binding) || saved.requested_routes != previous_routes {
            saved.binding = Some(binding);
            save(&path, &saved)?;
        }
        let binding = saved
            .binding
            .as_ref()
            .ok_or("missing hosted enrollment binding")?;

        let deadline = Instant::now() + wait;
        let mut opener = Some(open);
        loop {
            let status = hosted_registration::status(api, &reg.installation_id, &saved.proof)?;
            if status.public_url != binding.public_url {
                return Err("hosted enrollment binding changed".into());
            }
            if let Some(phase @ ("expiring" | "revoking" | "expired")) = status.lifecycle.as_deref()
            {
                return Err(lifecycle_notice(phase).into());
            }
            match status.state.as_str() {
                "approved" | "ready" => break,
                "pending" => {
                    if let Some(open) = opener.take()
                        && let Some(link) = link.as_ref()
                    {
                        // The OS opener receives the link; the CLI never prints or saves it.
                        open(link)?;
                        eprintln!(
                            "Approve this installation in your browser. Waiting for approval."
                        );
                    }
                }
                "revoked" => return Err("registration_revoked".into()),
                _ => return Err("unexpected hosted enrollment state".into()),
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err("browser approval is pending".into());
            }
            std::thread::sleep(remaining.min(poll));
        }
        let (public_url, token, descriptor, inactive_routes, oauth) = if let Some(origin) =
            unix.as_ref()
        {
            let result = hosted_registration::finish_unix(
                api,
                &reg.installation_id,
                &saved.proof,
                origin,
                saved
                    .requested_routes
                    .as_ref()
                    .map(|_| selected_mcp_path.as_slice()),
            );
            if matches!(&result, Err(reason) if matches!(reason.as_str(), "http_400" | "route_withdrawn"))
                && saved.requested_routes != previous_routes
            {
                saved.requested_routes = previous_routes;
                save(&path, &saved)?;
            }
            let finish = result.map_err(|reason| match reason.as_str() {
                "http_400" if selected_mcp_path.is_some() && saved.requested_routes.is_some() => {
                    "The registration provider did not accept the selected peer route".into()
                }
                _ => reason,
            })?;
            (
                finish.public_url,
                finish.connector_token,
                Some(finish.origin),
                finish.inactive_routes,
                finish.dot_oauth,
            )
        } else {
            let (url, token) =
                hosted_registration::finish(api, &reg.installation_id, &saved.proof)?;
            (url, token, None, Vec::new(), None)
        };
        if public_url != binding.public_url
            || token.is_empty()
            || token.len() as u64 > private_file::MAX_PRIVATE_CONFIG_BYTES
            || token
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err("invalid hosted finish response".into());
        }
        if let Some(descriptor) = descriptor.as_ref() {
            if let Some(requested) = &saved.requested_routes {
                // A lost finish response can leave an earlier selection pending locally.
                // Only routes in the local journal can become active.
                if descriptor
                    .mcp_paths
                    .iter()
                    .any(|path| !requested.contains(path))
                    || selected_mcp_path
                        .is_some_and(|selected| !descriptor.mcp_paths.iter().any(|p| p == selected))
                    || saved.unix_descriptor.as_ref().is_some_and(|previous| {
                        !descriptor.same_origin(previous)
                            || previous.mcp_paths.iter().any(|p| {
                                !descriptor.mcp_paths.contains(p) && !inactive_routes.contains(p)
                            })
                    })
                {
                    return Err("hosted Unix origin binding changed or provider did not approve the requested peer routes".into());
                }
            } else if required_path
                .as_deref()
                .is_some_and(|path| !exact_peer_scope(&descriptor.mcp_paths, path))
            {
                return Err("Registration provider did not approve exactly the selected peer route; connector remains unattached".into());
            }
            if saved.requested_routes.is_none()
                && saved
                    .unix_descriptor
                    .as_ref()
                    .is_some_and(|previous| previous != descriptor)
            {
                return Err("hosted Unix origin binding changed".into());
            }
        }
        if selected_mcp_path == Some("/dot/mcp") && oauth.is_none() {
            return Err("The registration provider did not return a Dot OAuth binding. Use your own domain (docs/orca.md#switch-to-your-own-domain) or report the setup problem at https://github.com/lazy9sascha/p-999k/issues/new/choose.".into());
        }
        finalize(
            &public_url,
            &reg.installation_id,
            &token,
            reg.notify_supported,
        )?;
        let next_dot_oauth = oauth.or_else(|| {
            descriptor
                .as_ref()
                .is_some_and(|d| d.mcp_paths.iter().any(|p| p == "/dot/mcp"))
                .then(|| saved.dot_oauth.clone())
                .flatten()
        });
        if let Some(approved) = descriptor {
            let approved_routes = saved.requested_routes.as_ref().map(|requested| {
                // Older registrars may remember inactive paths that this Mac never confirmed.
                approved
                    .mcp_paths
                    .iter()
                    .cloned()
                    .chain(
                        inactive_routes
                            .into_iter()
                            .filter(|path| requested.contains(path)),
                    )
                    .collect()
            });
            if saved.unix_descriptor.as_ref() != Some(&approved)
                || saved.dot_oauth != next_dot_oauth
                || saved.requested_routes != approved_routes
            {
                saved.dot_oauth = next_dot_oauth;
                saved.requested_routes = approved_routes;
                saved.unix_descriptor = Some(approved);
                save(&path, &saved)?;
            }
        }
        Ok(public_url)
    })();

    match procedure {
        Err(reason) if reason == "registration_expired" => {
            if crate::hosted_connector::load_connection(home)?.is_some() {
                return Err("The saved hosted connection expired. Use your own domain (docs/orca.md#switch-to-your-own-domain) or report the setup problem at https://github.com/lazy9sascha/p-999k/issues/new/choose.".into());
            }
            fs::remove_file(&path).map_err(|_| "cannot clear expired enrollment state")?;
            fs::File::open(home)
                .and_then(|dir| dir.sync_all())
                .map_err(|_| "cannot sync cleared enrollment state")?;
            Err("Registration expired. Run the same command to request a new address.".into())
        }
        Err(reason) if reason == "registration_revoked" => Err(
            "Registration was revoked. Do not reuse this enrollment. Use your own domain (docs/orca.md#switch-to-your-own-domain) or report the setup problem at https://github.com/lazy9sascha/p-999k/issues/new/choose.".into(),
        ),
        Err(reason) if reason == "active_hosted_address" => Err(
            "This email already has a hosted address. Use the existing installation or your own HTTPS domain.".into(),
        ),
        Err(reason) if reason == "route_withdrawn" => Err(
            "The operator withdrew this peer’s hosted route. Use your own domain (docs/orca.md#switch-to-your-own-domain) or report the setup problem at https://github.com/lazy9sascha/p-999k/issues/new/choose.".into(),
        ),
        Err(reason) if reason == "hosted_capacity" => Err(
            "Hosted addresses are full. Try again later or use your own HTTPS domain.".into(),
        ),
        Err(reason) if required_path.is_some() => Err(format!(
            "{reason}. Repeat the same selected-peer setup command to resume."
        )),
        Err(reason) => Err(format!("{reason}. {RESUME}")),
        Ok(url) => Ok(url),
    }
}

fn reusable_enrollment(home: &Path) -> Result<Option<Enrollment>, String> {
    let saved = load(&home.join(FILE))?;
    if let Some((url, id)) = crate::hosted_connector::load_connection(home)? {
        let binding = saved.as_ref().and_then(|record| record.binding.as_ref());
        if binding.is_none_or(|binding| binding.public_url != url || binding.installation_id != id)
        {
            return Err("Restore this hub's hosted-enrollment.json to reuse its existing hosted connection.".into());
        }
    }
    Ok(saved)
}

pub(crate) fn address_only_home(home: &Path) -> Result<bool, Box<dyn std::error::Error>> {
    if !has_selectable_reservation(home)?
        || !staged_unix(home)?.is_some_and(|(_, scope, _)| scope.mcp_paths.is_empty())
    {
        return Ok(false);
    }
    for entry in fs::read_dir(home)? {
        if !matches!(
            entry?.file_name().to_str(),
            Some(
                FILE | "hosted-enrollment.lock"
                    | "hosted-connection.json"
                    | crate::hosted_connector::TOKEN_FILE
            )
        ) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn staged_unix(home: &Path) -> Result<Option<(Uuid, OriginDescriptor, String)>, String> {
    let Some(saved) = load(&home.join(FILE))? else {
        return Ok(None);
    };
    let Some(descriptor) = saved.unix_descriptor else {
        return Ok(None);
    };
    let binding = saved.binding.ok_or("missing hosted installation binding")?;
    let id = Uuid::parse_str(&binding.installation_id)
        .map_err(|_| "invalid hosted installation binding")?;
    if id.is_nil() || id.to_string() != binding.installation_id {
        return Err("invalid hosted installation binding".into());
    }
    let staged = crate::hosted_connector::load_connection(home)?;
    if staged.as_ref().is_none_or(|(url, installation)| {
        *url != binding.public_url || *installation != binding.installation_id
    }) {
        return Err("hosted credentials do not belong to this enrollment".into());
    }
    private_file::open_private_file(&home.join(crate::hosted_connector::TOKEN_FILE))
        .map_err(|_| "hosted connector credential is unavailable")?;
    Ok(Some((id, descriptor, binding.public_url)))
}

fn exact_peer_scope(paths: &[String], selected: &str) -> bool {
    paths == [selected]
}

const RELEASE_ORIGIN: &str = env!("P999K_COMPILED_REGISTRATION_ORIGIN");

pub(crate) fn run(home: &Path, unix: bool) -> Result<(), String> {
    let saved = reusable_enrollment(home)?;
    let intent = match saved.as_ref() {
        Some(saved) if saved.requested_routes.is_some() => OriginIntent::SelectableUnix,
        Some(saved) if saved.unix_nonce.is_some() => OriginIntent::UnixV1,
        Some(_) if !unix => OriginIntent::Legacy,
        _ if unix => OriginIntent::UnixV1,
        _ => OriginIntent::SelectableUnix,
    };
    let origin = match saved {
        Some(saved) => https_origin(&saved.origin)?,
        None => registration_origin()?,
    };
    reserve(home, &origin, intent, None, None).map(|_| ())
}

pub(crate) fn selected_provider(home: &Path, peer: &str) -> Result<Url, String> {
    if peer != "dot" && crate::pairing::route(peer).is_none() {
        return Err("The selected peer does not support hosted HTTPS enrollment.".into());
    }
    match reusable_enrollment(home)? {
        Some(saved) => https_origin(&saved.origin),
        None => registration_origin(),
    }
}

pub(crate) fn reserve_selected_peer(
    home: &Path,
    origin: &Url,
    route: &str,
) -> Result<String, String> {
    reserve(home, origin, selected_intent(home)?, Some(route), None)
}

fn selected_intent(home: &Path) -> Result<OriginIntent, String> {
    Ok(match load(&home.join(FILE))? {
        Some(saved) if saved.requested_routes.is_none() => OriginIntent::UnixV1,
        _ => OriginIntent::SelectableUnix,
    })
}

pub(crate) fn has_selectable_reservation(home: &Path) -> Result<bool, String> {
    Ok(load(&home.join(FILE))?.is_some_and(|saved| saved.requested_routes.is_some()))
}

fn lifecycle_notice(phase: &str) -> &'static str {
    match phase {
        "pending" => "Approve the registration in your browser.",
        "approval_expired" => {
            "The approval expired. Run the same setup command to request a new address."
        }
        "approved" => "Run hosted setup again to finish reserving the address.",
        "ready" => "The registration is ready. Check each peer's connection in its app.",
        "expiring" => "The unused hosted connection is being removed.",
        "revoking" => "The operator has started removing public access.",
        "expired" => {
            "The unused hosted connection expired. Use your own domain (docs/orca.md#switch-to-your-own-domain) or report the setup problem at https://github.com/lazy9sascha/p-999k/issues/new/choose."
        }
        "revoked" => {
            "Public access was revoked. Use your own domain (docs/orca.md#switch-to-your-own-domain) or report the setup problem at https://github.com/lazy9sascha/p-999k/issues/new/choose."
        }
        _ => "Hosted registration status is unavailable.",
    }
}

pub(crate) fn local_registration_state(home: &Path) -> Result<&'static str, String> {
    let Some(saved) = reusable_enrollment(home)? else {
        return Ok("not_configured");
    };
    https_origin(&saved.origin)?;
    if let Some(binding) = saved.binding {
        https_origin(&binding.public_url)?;
        if !Uuid::parse_str(&binding.installation_id)
            .is_ok_and(|id| !id.is_nil() && id.to_string() == binding.installation_id)
        {
            return Err("invalid hosted installation binding".into());
        }
        return Ok("binding_saved");
    }
    Ok("started")
}

pub(crate) fn print_status(home: &Path) -> Result<(), String> {
    let home =
        cloud_setup::require_home(home).map_err(|_| "hosted hub home must be owner-private")?;
    let Some(saved) = load(&home.join(FILE))? else {
        println!("No hosted registration is saved in this hub home.");
        return Ok(());
    };
    let Some(binding) = saved.binding else {
        println!("Hosted setup has started. Run the same setup command to continue.");
        return Ok(());
    };
    let origin = https_origin(&saved.origin)?;
    let status =
        hosted_registration::status(origin.as_str(), &binding.installation_id, &saved.proof);
    let phase = match status {
        Ok(status) if status.public_url == binding.public_url => {
            status.lifecycle.unwrap_or(status.state)
        }
        Ok(_) => return Err("hosted enrollment binding changed".into()),
        Err(reason) if reason == "registration_expired" => "approval_expired".into(),
        Err(reason) if reason == "registration_revoked" => "revoked".into(),
        Err(reason) => return Err(reason),
    };
    println!("{}", lifecycle_notice(&phase));
    Ok(())
}

pub(crate) fn saved_route_provider(home: &Path, route: &str) -> Result<Option<Url>, String> {
    let Some(saved) = load(&home.join(FILE))? else {
        return Ok(None);
    };
    if saved.requested_routes.is_none()
        || saved
            .unix_descriptor
            .as_ref()
            .is_some_and(|scope| scope.mcp_paths.iter().any(|path| path == route))
    {
        return Ok(None);
    }
    https_origin(&saved.origin).map(Some)
}

const REGISTRATION_URL_VARIABLES: [&str; 3] = [
    "P999K_REGISTRATION_URL",
    "RADIO999K_REGISTRATION_URL",
    "PIGEONMQ_REGISTRATION_URL",
];

fn registration_origin() -> Result<Url, String> {
    registration_origin_from(|name| std::env::var_os(name), RELEASE_ORIGIN)
}

/// The first variable that is set decides. An invalid value is an error, never a reason to try the next name.
fn registration_origin_from(
    var: impl Fn(&str) -> Option<std::ffi::OsString>,
    compiled: &str,
) -> Result<Url, String> {
    let configured = REGISTRATION_URL_VARIABLES
        .iter()
        .find_map(|name| var(name))
        .or_else(|| (!compiled.is_empty()).then(|| compiled.into()))
        .ok_or("This build has no hosted registration provider. Use an operator-configured build or set P999K_REGISTRATION_URL to your operator’s HTTPS origin.")?
        .into_string()
        .map_err(|_| "registration origin must be an HTTPS origin")?;
    https_origin(&configured)
}

pub(crate) fn configure_saved_dot(home: &Path, email: Option<&str>) -> Result<bool, String> {
    let _lock = lock_state(&home.join(FILE)).map_err(|_| "Hosted enrollment is busy")?;
    if let Some(saved) = reusable_enrollment(home)?
        && let Some(oauth) = saved.dot_oauth
    {
        let (_, scope, origin) = staged_unix(home)?.ok_or("Hosted Dot binding is unavailable")?;
        if !oauth.valid() || !scope.mcp_paths.iter().any(|p| p == "/dot/mcp") {
            return Err("Hosted Dot binding changed".into());
        }
        crate::lifecycle::configure_hosted_dot(
            home,
            &origin,
            &oauth,
            email,
            crate::orca_onboard::hosted_dot_resolver,
        )?;
        return Ok(true);
    }
    Ok(false)
}

pub(crate) fn reserve_dot(
    home: &Path,
    origin: &Url,
    email: Option<&str>,
) -> Result<String, String> {
    reserve(
        home,
        origin,
        selected_intent(home)?,
        Some("/dot/mcp"),
        email,
    )
}

fn reserve(
    home: &Path,
    origin: &Url,
    intent: OriginIntent,
    selected_mcp_path: Option<&str>,
    dot_email: Option<&str>,
) -> Result<String, String> {
    if !cfg!(target_os = "macos") {
        return Err("hosted enrollment requires macOS".into());
    }
    match DirBuilder::new().mode(0o700).create(home) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
        Err(_) => return Err("cannot create hosted hub home".into()),
    }
    let home =
        cloud_setup::require_home(home).map_err(|_| "hosted hub home must be owner-private")?;
    crate::hosted_connector::preflight(None).map_err(
        |_| "Install cloudflared first (for example, brew install cloudflared), then retry.",
    )?;
    let selectable = intent == OriginIntent::SelectableUnix;
    let schedule = intent == OriginIntent::UnixV1 || selected_mcp_path.is_some();
    let public_url = enroll(
        &home,
        origin,
        origin.as_str(),
        Duration::from_secs(90),
        Duration::from_secs(2),
        intent,
        selected_mcp_path,
        open_browser,
        |url, id, token, notify| {
            crate::hosted_connector::stage_with_notify(&home, url, id, token, notify)
        },
    )?;
    if selected_mcp_path.is_none() {
        println!("reserved_address={public_url}");
        if selectable && staged_unix(&home)?.is_some_and(|(_, scope, _)| scope.mcp_paths.is_empty())
        {
            eprintln!("Address reserved. Select a peer to publish its route.");
        }
    } else {
        println!("Hosted address reserved.");
    }
    if selected_mcp_path == Some("/dot/mcp") && !configure_saved_dot(&home, dot_email)? {
        return Err("The registration provider did not return a Dot OAuth binding. Use your own domain (docs/orca.md#switch-to-your-own-domain) or report the setup problem at https://github.com/lazy9sascha/p-999k/issues/new/choose.".into());
    }
    let scheduled = if schedule {
        match crate::lifecycle::schedule_hosted_unix(&home, selected_mcp_path) {
            Ok(value) => value,
            Err(err) => {
                println!("hosted_connector=staged");
                println!("hosted_public_route=unverified");
                return Err(format!("The hosted credential is still staged: {err}"));
            }
        }
    } else {
        false
    };
    println!(
        "hosted_connector={}",
        if scheduled { "scheduled" } else { "staged" }
    );
    println!("hosted_public_route=unverified");
    if !scheduled && schedule {
        eprintln!("Activate the required managed profiles, then repeat hosted setup.");
    }
    if selected_mcp_path.is_some() && !scheduled {
        return Err("The selected route is staged. Start its managed profile and repeat selected-peer setup.".into());
    }
    println!(
        "Check 999k hosted-status for the reservation. For a custom domain, see docs/orca.md#switch-to-your-own-domain."
    );
    Ok(public_url)
}

#[cfg(test)]
pub(crate) fn stage_unix_fixture(home: &Path, id: Uuid, port: u16, paths: &[&str]) {
    let origin = https_origin("https://init.example.test").unwrap();
    let mut saved = new_enrollment(&origin);
    let nonce = hosted_origin_local::new_origin().unwrap();
    let public_url = "https://u-fixture.example.test";
    saved.binding = Some(Binding {
        installation_id: id.to_string(),
        public_url: public_url.into(),
        expires_at: "2026-01-01T00:00:00Z".into(),
    });
    saved.unix_nonce = Some(nonce.nonce().to_owned());
    saved.unix_descriptor = Some(
        serde_json::from_value(serde_json::json!({
            "kind":"unix_v2", "nonce":nonce.nonce(), "hub_port":port, "mcp_paths":paths
        }))
        .unwrap(),
    );
    if paths.is_empty() {
        saved.requested_routes = Some(Vec::new());
    }
    save(&home.join(FILE), &saved).unwrap();
    crate::hosted_connector::stage_with_notify(
        home,
        public_url,
        &id.to_string(),
        "synthetic-token",
        Some(true),
    )
    .unwrap();
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::{
        collections::VecDeque,
        io::{BufRead, BufReader, Write},
        net::{TcpListener, TcpStream},
        os::unix::fs::PermissionsExt,
        thread,
    };

    fn temp_home() -> tempfile::TempDir {
        let home = tempfile::tempdir().unwrap();
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
        home
    }

    fn origin_with(set: &[(&str, &str)], compiled: &str) -> Result<Url, String> {
        registration_origin_from(
            |name| {
                set.iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| (*value).into())
            },
            compiled,
        )
    }

    #[test]
    fn the_registration_origin_is_read_in_a_fixed_order_and_the_first_set_name_decides() {
        let new = ("P999K_REGISTRATION_URL", "https://new.example.test");
        let radio = ("RADIO999K_REGISTRATION_URL", "https://radio.example.test");
        let old = ("PIGEONMQ_REGISTRATION_URL", "https://old.example.test");
        let compiled = "https://compiled.example.test";
        let host = |url: Result<Url, String>| url.unwrap().host_str().unwrap().to_owned();
        assert_eq!(
            host(origin_with(&[old, radio, new], compiled)),
            "new.example.test"
        );
        assert_eq!(
            host(origin_with(&[old, radio], compiled)),
            "radio.example.test"
        );
        assert_eq!(host(origin_with(&[old], compiled)), "old.example.test");
        assert_eq!(host(origin_with(&[], compiled)), "compiled.example.test");
        let error = origin_with(&[], "").unwrap_err();
        assert!(error.contains("P999K_REGISTRATION_URL"), "{error}");
    }

    #[test]
    fn an_invalid_first_value_is_an_error_and_never_falls_through() {
        let good = [
            ("RADIO999K_REGISTRATION_URL", "https://radio.example.test"),
            ("PIGEONMQ_REGISTRATION_URL", "https://old.example.test"),
        ];
        for bad in [
            "http://plain.example.test",
            "not a url",
            "https://a.example.test/path?x=1",
            "",
        ] {
            let mut set = vec![("P999K_REGISTRATION_URL", bad)];
            set.extend(good);
            assert!(
                origin_with(&set, "https://compiled.example.test").is_err(),
                "{bad:?} must not fall through to a later name"
            );
        }
        let mut set = vec![("RADIO999K_REGISTRATION_URL", "http://plain.example.test")];
        set.push(good[1]);
        assert!(origin_with(&set, "https://compiled.example.test").is_err());
    }

    const ORIGIN: &str = "https://init.example.test";
    const PUBLIC: &str = "https://u-install.example.test";
    const ID: &str = "11111111-1111-4111-8111-111111111111";
    const OTHER: &str = "22222222-2222-4222-8222-222222222222";

    fn begin(base: &str, id: &str, fragment: Option<&str>) -> Value {
        let fragment = fragment
            .map(|value| format!("#{value}"))
            .unwrap_or_default();
        json!({
            "installation_id": id,
            "public_url": PUBLIC,
            "expires_at": "2020-01-01T00:15:00Z",
            "login_url": format!("{base}/register/{id}{fragment}"),
        })
    }

    pub(crate) fn read_request(stream: &TcpStream) -> (String, String, Vec<u8>) {
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let request = line.trim().to_owned();
        let mut content_length = 0;
        let mut proof = String::new();
        loop {
            line.clear();
            reader.read_line(&mut line).unwrap();
            let lower = line.to_ascii_lowercase();
            if let Some(value) = lower.strip_prefix("content-length:") {
                content_length = value.trim().parse().unwrap();
            }
            if let Some((header, value)) = line.split_once(':')
                && header.eq_ignore_ascii_case("authorization")
            {
                proof = value.trim().to_owned();
            }
            if line == "\r\n" {
                break;
            }
            assert!(!line.is_empty());
        }
        let mut body = vec![0; content_length];
        reader.read_exact(&mut body).unwrap();
        (request, proof, body)
    }

    #[test]
    fn hosted_notify_cli_retries_then_commits_the_cursor() {
        use clap::Parser;
        use p_999k::{Envelope, Queue};
        let home = temp_home();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let mut enrollment = new_enrollment(&origin);
        let installation = Uuid::new_v4();
        enrollment.binding = Some(Binding {
            installation_id: installation.to_string(),
            public_url: "https://example.test".into(),
            expires_at: "".into(),
        });
        let path = home.path().join(FILE);
        save(&path, &enrollment).unwrap();
        crate::hosted_connector::save_connection(
            home.path(),
            "https://example.test",
            &installation.to_string(),
            Some(true),
        )
        .unwrap();
        let db = home.path().join("queue");
        let registration = home.path().join("registration");
        let state = home.path().join("state");
        let config = home.path().join("targets");
        let recipient = "synthetic@bot.cue.im";
        private_file::replace_private(
            &registration,
            br#"{"dot":{"mailbox":"dot","revoked":false},"cue":{"mailbox":"cue","revoked":false}}"#,
        )
        .unwrap();
        private_file::replace_private(
            &config,
            serde_json::json!({"cue":{"generation":"cue","after":0,"recipient":recipient}})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        let mut q = Queue::open(&db).unwrap();
        fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
        let invoke = || {
            crate::run_cli(crate::Cli::parse_from([
                "999k",
                "notify-arrivals",
                "--queue",
                db.to_str().unwrap(),
                "--registration",
                registration.to_str().unwrap(),
                "--state",
                state.to_str().unwrap(),
                "--config",
                config.to_str().unwrap(),
                "--hosted-enrollment",
                path.to_str().unwrap(),
            ]))
        };
        invoke().unwrap();
        for statuses in [&[502, 429, 200][..], &[403][..], &[400][..]] {
            let id = q
                .send(Envelope {
                    sender: "dot".into(),
                    recipient: "cue".into(),
                    body: "private body".into(),
                    correlation_id: None,
                    in_reply_to: None,
                    idempotency_key: None,
                })
                .unwrap()
                .message
                .id;
            for &status in statuses {
                thread::scope(|scope| {
                    let server = scope.spawn(|| {
                        let (mut stream, _) = listener.accept().unwrap();
                        let (request, auth, body) = read_request(&stream);
                        assert_eq!(
                            request,
                            format!("POST /v1/enrollments/{installation}/notify HTTP/1.1")
                        );
                        assert!(auth == format!("Bearer {}", enrollment.proof));
                        assert_eq!(
                            serde_json::from_slice::<Value>(&body).unwrap(),
                            serde_json::json!({"to":recipient,"message_id":id})
                        );
                        write!(
                            stream,
                            "HTTP/1.1 {status} Test\r\nContent-Length: 0\r\n\r\n"
                        )
                        .unwrap();
                    });
                    let result = invoke();
                    if status == 200 {
                        result.unwrap()
                    } else {
                        let error = result.unwrap_err().to_string();
                        for secret in [origin.as_str(), recipient, enrollment.proof.as_str()] {
                            assert!(!error.contains(secret));
                        }
                    }
                    server.join().unwrap();
                });
            }
            invoke().unwrap();
        }
    }

    fn operator(
        home: &Path,
        responses: Vec<(&'static str, Option<(u16, Value)>)>,
    ) -> (String, thread::JoinHandle<()>) {
        operator_with_intent(home, responses, false)
    }

    fn operator_with_intent(
        home: &Path,
        responses: Vec<(&'static str, Option<(u16, Value)>)>,
        expected_unix: bool,
    ) -> (String, thread::JoinHandle<()>) {
        operator_expecting_routes(home, responses, expected_unix, None)
    }

    fn operator_expecting_routes(
        home: &Path,
        responses: Vec<(&'static str, Option<(u16, Value)>)>,
        expected_unix: bool,
        routes: Option<Vec<&'static str>>,
    ) -> (String, thread::JoinHandle<()>) {
        let path = home.join(FILE);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let server = thread::spawn(move || {
            let mut responses = VecDeque::from(responses);
            let mut retry_as_unix_v1 = false;
            let deadline = Instant::now() + Duration::from_secs(12);
            while let Some((expected, response)) = responses.pop_front() {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(err)
                            if err.kind() == io::ErrorKind::WouldBlock
                                && Instant::now() < deadline =>
                        {
                            thread::sleep(Duration::from_millis(2))
                        }
                        Err(_) => panic!("operator did not receive an expected request"),
                    }
                };
                stream.set_nonblocking(false).unwrap();
                let (request, authorization, body) = read_request(&stream);
                assert_eq!(request, expected);
                // The first Begin is not allowed to reach the operator before the journal.
                let saved = load(&path).unwrap().unwrap();
                assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
                assert!(authorization == format!("Bearer {}", saved.proof));
                if request == "POST /v1/enrollments HTTP/1.1" {
                    assert_eq!(saved.unix_nonce.is_some(), expected_unix);
                    let body: Value = serde_json::from_slice(&body).unwrap();
                    assert!(
                        body == json!({"request_id":saved.request_id, "user_code":saved.user_code})
                    );
                } else {
                    assert!(saved.binding.is_some());
                }
                if request.ends_with("/finish-unix HTTP/1.1") {
                    let body: Value = serde_json::from_slice(&body).unwrap();
                    // An installation saved by 0.3.18 keeps asking in the layout it has.
                    // After a rejection the client retries once in the older layout.
                    let kind = saved.unix_descriptor.as_ref().map_or(
                        if retry_as_unix_v1 {
                            "unix_v1"
                        } else {
                            "unix_v2"
                        },
                        |descriptor| descriptor.origin().unwrap().kind(),
                    );
                    retry_as_unix_v1 = false;
                    let mut expected = json!({"kind":kind, "nonce":saved.unix_nonce});
                    if let Some(routes) = &routes {
                        expected["routes"] = json!(routes);
                    }
                    assert_eq!(body, expected);
                }
                if let Some((status, value)) = response {
                    retry_as_unix_v1 = status == 400 && request.ends_with("/finish-unix HTTP/1.1");
                    let body = value.to_string();
                    write!(stream, "HTTP/1.1 {status} fixture\r\nContent-Length: {}\r\nConnection: close\r\nContent-Type: application/json\r\n\r\n{body}", body.len()).unwrap();
                    stream.flush().unwrap();
                }
            }
        });
        (format!("http://{address}"), server)
    }

    const BEGIN: &str = "POST /v1/enrollments HTTP/1.1";
    const STATUS: &str = "GET /v1/enrollments/11111111-1111-4111-8111-111111111111 HTTP/1.1";
    const FINISH: &str =
        "POST /v1/enrollments/11111111-1111-4111-8111-111111111111/finish HTTP/1.1";

    fn fixture(
        home: &Path,
        api: &str,
        open: impl FnOnce(&Url) -> Result<(), String>,
        finalize: impl FnOnce(&str, &str, &str, Option<bool>) -> Result<(), String>,
    ) -> Result<String, String> {
        enroll(
            home,
            &https_origin(ORIGIN).unwrap(),
            api,
            Duration::ZERO,
            Duration::ZERO,
            OriginIntent::Legacy,
            None,
            open,
            finalize,
        )
    }

    #[test]
    fn unix_intent_survives_dropped_begin_and_refuses_downgrade_or_changed_reply() {
        let home = temp_home();
        let path = home.path().join(FILE);
        let origin = https_origin(ORIGIN).unwrap();
        let (drop_api, drop_server) = operator_with_intent(home.path(), vec![(BEGIN, None)], true);
        let run = |api: &str, intent| {
            enroll(
                home.path(),
                &origin,
                api,
                Duration::ZERO,
                Duration::ZERO,
                intent,
                None,
                |_| panic!("unexpected opener"),
                |_, _, _, _| Ok(()),
            )
        };
        assert!(
            run(&drop_api, OriginIntent::UnixV1)
                .unwrap_err()
                .contains(RESUME)
        );
        drop_server.join().unwrap();
        let first = load(&path).unwrap().unwrap();
        let nonce = first.unix_nonce.as_deref().unwrap();
        assert!(UnixOrigin::parse(nonce).is_some());
        assert!(!fs::read_to_string(&path).unwrap().contains("hub.sock"));
        assert!(
            run(&drop_api, OriginIntent::Legacy)
                .unwrap_err()
                .contains("origin mode")
        );
        let finish =
            "POST /v1/enrollments/11111111-1111-4111-8111-111111111111/finish-unix HTTP/1.1";
        let provider = |nonce: &str, route: &str| {
            json!({
                "state":"ready", "public_url":PUBLIC, "connector_token":"fixture-token",
                "origin":{"kind":"unix_v2","nonce":nonce,"hub_port":54843,"mcp_paths":[route]}
            })
        };
        let mut reissued = begin(ORIGIN, ID, None);
        reissued["expires_at"] = json!("2027-01-01T00:00:00Z");
        let (api, server) = operator_with_intent(
            home.path(),
            vec![
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"approved","public_url":PUBLIC}))),
                ),
                (
                    finish,
                    Some((
                        200,
                        provider("00000000000000000000000000000000", "/muse/mcp"),
                    )),
                ),
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"approved","public_url":PUBLIC}))),
                ),
                (finish, Some((200, provider(nonce, "/muse/mcp")))),
                (BEGIN, Some((200, reissued.clone()))),
                (
                    STATUS,
                    Some((200, json!({"state":"ready","public_url":PUBLIC}))),
                ),
                (finish, Some((200, provider(nonce, "/dot/mcp")))),
                (BEGIN, Some((200, reissued))),
                (
                    STATUS,
                    Some((200, json!({"state":"ready","public_url":PUBLIC}))),
                ),
                (finish, Some((200, provider(nonce, "/muse/mcp")))),
            ],
            true,
        );
        assert!(
            run(&api, OriginIntent::UnixV1)
                .unwrap_err()
                .contains("binding changed")
        );
        assert!(load(&path).unwrap().unwrap().unix_descriptor.is_none());
        assert_eq!(run(&api, OriginIntent::UnixV1).unwrap(), PUBLIC);
        assert!(
            run(&api, OriginIntent::UnixV1)
                .unwrap_err()
                .contains("binding changed")
        );
        assert_eq!(run(&api, OriginIntent::UnixV1).unwrap(), PUBLIC);
        let stored = load(&path).unwrap().unwrap();
        assert_eq!(stored.request_id, first.request_id);
        assert!(stored.proof == first.proof && stored.unix_nonce == first.unix_nonce);
        assert_eq!(stored.unix_descriptor.unwrap().mcp_paths, ["/muse/mcp"]);
        server.join().unwrap();
    }

    #[test]
    fn an_installation_saved_by_0_3_18_keeps_unix_v1_and_its_pmq_directory() {
        let home = temp_home();
        let path = home.path().join(FILE);
        let origin = https_origin(ORIGIN).unwrap();
        let nonce = hosted_origin_local::new_origin().unwrap();
        // This is the state 0.3.18 wrote. It names no layout except the descriptor's kind.
        let mut saved = new_enrollment(&origin);
        saved.binding = Some(Binding {
            installation_id: ID.into(),
            public_url: PUBLIC.into(),
            expires_at: "2020-01-01T00:15:00Z".into(),
        });
        saved.unix_nonce = Some(nonce.nonce().into());
        saved.unix_descriptor = Some(
            serde_json::from_value(json!({
                "kind":"unix_v1", "nonce":nonce.nonce(), "hub_port":54843, "mcp_paths":["/muse/mcp"]
            }))
            .unwrap(),
        );
        save(&path, &saved).unwrap();
        crate::hosted_connector::stage_with_notify(home.path(), PUBLIC, ID, "fixture-token", None)
            .unwrap();
        let (_, descriptor, _) = staged_unix(home.path()).unwrap().unwrap();
        assert_eq!(
            descriptor.origin().unwrap().socket_path(),
            format!("/private/tmp/pmq-{}/hub.sock", nonce.nonce())
        );

        // A resumed request names unix_v1 and the reply must stay in that layout.
        let finish =
            "POST /v1/enrollments/11111111-1111-4111-8111-111111111111/finish-unix HTTP/1.1";
        let reply = |kind: &str| {
            json!({
                "state":"ready", "public_url":PUBLIC, "connector_token":"fixture-token",
                "origin":{"kind":kind,"nonce":nonce.nonce(),"hub_port":54843,"mcp_paths":["/muse/mcp"]}
            })
        };
        let run = |api: &str| {
            enroll(
                home.path(),
                &origin,
                api,
                Duration::ZERO,
                Duration::ZERO,
                OriginIntent::UnixV1,
                None,
                |_| panic!("unexpected opener"),
                |_, _, _, _| Ok(()),
            )
        };
        let (api, server) = operator_with_intent(
            home.path(),
            vec![
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"ready","public_url":PUBLIC}))),
                ),
                (finish, Some((200, reply("unix_v1")))),
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"ready","public_url":PUBLIC}))),
                ),
                // A registrar must not move the saved installation to another directory.
                (finish, Some((200, reply("unix_v2")))),
            ],
            true,
        );
        assert_eq!(run(&api).unwrap(), PUBLIC);
        assert!(run(&api).is_err());
        server.join().unwrap();
        let stored = load(&path).unwrap().unwrap();
        assert_eq!(
            stored.unix_descriptor.unwrap().origin().unwrap().kind(),
            "unix_v1"
        );
    }

    #[test]
    fn a_new_enrollment_that_a_pre_rename_registrar_rejects_falls_back_and_saves_unix_v1() {
        let home = temp_home();
        let path = home.path().join(FILE);
        let origin = https_origin(ORIGIN).unwrap();
        let run = |api: &str| {
            enroll(
                home.path(),
                &origin,
                api,
                Duration::ZERO,
                Duration::ZERO,
                OriginIntent::UnixV1,
                None,
                |_| panic!("unexpected opener"),
                |_, _, _, _| Ok(()),
            )
        };
        // Drop the first Begin reply so the journal and its nonce exist.
        let (dropped, server) = operator_with_intent(home.path(), vec![(BEGIN, None)], true);
        assert!(run(&dropped).is_err());
        server.join().unwrap();
        let saved = load(&path).unwrap().unwrap();
        let nonce = saved.unix_nonce.clone().unwrap();
        assert!(saved.unix_descriptor.is_none());

        let finish =
            "POST /v1/enrollments/11111111-1111-4111-8111-111111111111/finish-unix HTTP/1.1";
        // The harness asserts that the first finish names unix_v2 and the retry unix_v1.
        let (api, server) = operator_with_intent(
            home.path(),
            vec![
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"approved","public_url":PUBLIC}))),
                ),
                (finish, Some((400, json!({"error":"invalid_request"})))),
                (
                    finish,
                    Some((
                        200,
                        json!({
                            "state":"ready", "public_url":PUBLIC, "connector_token":"fixture-token",
                            "origin":{"kind":"unix_v1","nonce":nonce,"hub_port":54843,"mcp_paths":["/muse/mcp"]}
                        }),
                    )),
                ),
                // A later call keeps asking in the saved layout and never tries unix_v2 again.
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"ready","public_url":PUBLIC}))),
                ),
                (
                    finish,
                    Some((
                        200,
                        json!({
                            "state":"ready", "public_url":PUBLIC, "connector_token":"fixture-token",
                            "origin":{"kind":"unix_v1","nonce":nonce,"hub_port":54843,"mcp_paths":["/muse/mcp"]}
                        }),
                    )),
                ),
            ],
            true,
        );
        assert_eq!(run(&api).unwrap(), PUBLIC);
        let stored = load(&path).unwrap().unwrap();
        let origin_after = stored.unix_descriptor.as_ref().unwrap().origin().unwrap();
        assert_eq!(origin_after.kind(), "unix_v1");
        assert_eq!(
            origin_after.socket_path(),
            format!("/private/tmp/pmq-{nonce}/hub.sock")
        );
        assert_eq!(run(&api).unwrap(), PUBLIC);
        server.join().unwrap();
    }

    #[test]
    fn selected_enrollment_never_finalizes_a_wider_provider_scope() {
        check_fixed_route("/muse/mcp");
        check_fixed_route("/dot/mcp");
    }

    fn check_fixed_route(selected: &str) {
        let home = temp_home();
        let path = home.path().join(FILE);
        let origin = https_origin(ORIGIN).unwrap();
        let (drop_api, dropped) = operator_with_intent(home.path(), vec![(BEGIN, None)], true);
        let run =
            |api: &str, finalize: fn(&str, &str, &str, Option<bool>) -> Result<(), String>| {
                enroll(
                    home.path(),
                    &origin,
                    api,
                    Duration::ZERO,
                    Duration::ZERO,
                    OriginIntent::UnixV1,
                    Some(selected),
                    |_| panic!("unexpected opener"),
                    finalize,
                )
            };
        assert!(run(&drop_api, |_, _, _, _| panic!("unexpected finalization")).is_err());
        dropped.join().unwrap();
        let pending = load(&path).unwrap().unwrap();
        assert_eq!(pending.selected_mcp_path.as_deref(), Some(selected));
        assert!(selected_intent(home.path()).unwrap() == OriginIntent::UnixV1);
        let nonce = pending.unix_nonce.as_deref().unwrap();
        let finish =
            "POST /v1/enrollments/11111111-1111-4111-8111-111111111111/finish-unix HTTP/1.1";
        let binding = if selected == "/dot/mcp" {
            json!({"issuer":"https://fixture.cloudflareaccess.com","audience":"a".repeat(64)})
        } else {
            json!({"issuer":false})
        };
        let complete = |paths: &[&str]| {
            vec![
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"approved","public_url":PUBLIC}))),
                ),
                (
                    finish,
                    Some((
                        200,
                        json!({
                            "state":"ready", "public_url":PUBLIC, "connector_token":"fixture-token",
                            "origin":{"kind":"unix_v2","nonce":nonce,"hub_port":54843,"mcp_paths":paths},
                            "dot_oauth":binding
                        }),
                    )),
                ),
            ]
        };
        let (api, server) =
            operator_with_intent(home.path(), complete(&[selected, "/cue/mcp"]), true);
        let error = run(&api, |_, _, _, _| {
            panic!("broader ingress must not reach finalization")
        })
        .unwrap_err();
        assert!(error.contains("did not approve exactly the selected peer route"));
        server.join().unwrap();
        assert!(load(&path).unwrap().unwrap().unix_descriptor.is_none());

        let (api, server) = operator_with_intent(home.path(), complete(&[selected]), true);
        assert_eq!(run(&api, |_, _, _, _| Ok(())).unwrap(), PUBLIC);
        server.join().unwrap();
        assert_eq!(
            load(&path)
                .unwrap()
                .unwrap()
                .unix_descriptor
                .unwrap()
                .mcp_paths,
            [selected]
        );
    }

    fn selectable_steps(
        nonce: &UnixOrigin,
        paths: &[&str],
    ) -> Vec<(&'static str, Option<(u16, Value)>)> {
        vec![
            (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
            (
                STATUS,
                Some((200, json!({"state":"ready","public_url":PUBLIC}))),
            ),
            (
                "POST /v1/enrollments/11111111-1111-4111-8111-111111111111/finish-unix HTTP/1.1",
                Some((
                    200,
                    json!({
                        "state":"ready", "public_url":PUBLIC, "connector_token":"fixture-token",
                        "origin":{"kind":"unix_v2","nonce":nonce.nonce(),"hub_port":54843,"mcp_paths":paths}
                    }),
                )),
            ),
        ]
    }

    #[test]
    fn selectable_enrollment_reuses_saved_origin_and_rejects_extra_routes() {
        let home = temp_home();
        let path = home.path().join(FILE);
        let origin = https_origin(ORIGIN).unwrap();
        let mut saved = new_enrollment(&origin);
        let nonce = hosted_origin_local::new_origin().unwrap();
        saved.unix_nonce = Some(nonce.nonce().into());
        saved.requested_routes = Some(Vec::new());
        save(&path, &saved).unwrap();
        let steps = |paths: &[&str]| selectable_steps(&nonce, paths);
        for (selected, paths, accepted) in [
            (None, &[][..], true),
            (Some("/cue/mcp"), &["/cue/mcp"][..], true),
            (
                Some("/muse/mcp"),
                &["/cue/mcp", "/muse/mcp", "/instinct/mcp"][..],
                false,
            ),
            (Some("/muse/mcp"), &["/cue/mcp", "/muse/mcp"][..], true),
            (
                Some("/dot/mcp"),
                &["/cue/mcp", "/muse/mcp", "/dot/mcp"][..],
                false,
            ),
        ] {
            if let Some(route) = selected {
                assert_eq!(
                    saved_route_provider(home.path(), route).unwrap(),
                    Some(origin.clone())
                );
            }
            let (api, server) = operator_expecting_routes(
                home.path(),
                steps(paths),
                true,
                Some(selected.into_iter().collect()),
            );
            let result = enroll(
                home.path(),
                &origin,
                &api,
                Duration::ZERO,
                Duration::ZERO,
                OriginIntent::SelectableUnix,
                selected,
                |_| panic!("the installation is already approved"),
                |url, id, _, _| {
                    assert!(accepted);
                    assert_eq!((url, id), (PUBLIC, ID));
                    Ok(())
                },
            );
            assert_eq!(result.is_ok(), accepted);
            server.join().unwrap();
            assert!(load(&path).unwrap().unwrap().dot_oauth.is_none());
        }
        let issuer = "https://fixture.cloudflareaccess.com";
        for (team, audience, accepted) in [
            (
                "https://fixture.cloudflareaccess.com.example.test",
                "a".repeat(64),
                false,
            ),
            (issuer, "z".repeat(64), false),
            (issuer, "a".repeat(63), false),
            (issuer, "a".repeat(64), true),
        ] {
            let mut responses = steps(&["/cue/mcp", "/muse/mcp", "/dot/mcp"]);
            responses[2].1.as_mut().unwrap().1["dot_oauth"] =
                json!({"issuer":team,"audience":audience});
            let (api, server) =
                operator_expecting_routes(home.path(), responses, true, Some(vec!["/dot/mcp"]));
            let result = enroll(
                home.path(),
                &origin,
                &api,
                Duration::ZERO,
                Duration::ZERO,
                OriginIntent::SelectableUnix,
                Some("/dot/mcp"),
                |_| panic!("already approved"),
                |_, _, _, _| {
                    assert!(accepted);
                    Ok(())
                },
            );
            server.join().unwrap();
            assert_eq!(result.is_ok(), accepted);
            assert_eq!(load(&path).unwrap().unwrap().dot_oauth.is_some(), accepted);
        }
        // A failed earlier selection is not a prerequisite for reconfiguring Cue.
        let mut pending = load(&path).unwrap().unwrap();
        pending
            .requested_routes
            .as_mut()
            .unwrap()
            .push("/instinct/mcp".into());
        save(&path, &pending).unwrap();
        // Even a malformed unsolicited Dot field from an older provider must not
        // affect another peer or replace the binding already saved on this Mac.
        let mut responses = steps(&["/cue/mcp", "/muse/mcp", "/dot/mcp"]);
        responses[2].1.as_mut().unwrap().1["dot_oauth"] = json!({"issuer":false});
        let (api, server) =
            operator_expecting_routes(home.path(), responses, true, Some(vec!["/cue/mcp"]));
        enroll(
            home.path(),
            &origin,
            &api,
            Duration::ZERO,
            Duration::ZERO,
            OriginIntent::SelectableUnix,
            Some("/cue/mcp"),
            |_| panic!("already approved"),
            |_, _, _, _| Ok(()),
        )
        .unwrap();
        server.join().unwrap();
        let current = load(&path).unwrap().unwrap();
        assert!(
            !current
                .requested_routes
                .unwrap()
                .iter()
                .any(|p| p == "/instinct/mcp")
        );
        assert_eq!(current.dot_oauth.unwrap().audience, "a".repeat(64));
        assert_eq!(current.request_id, saved.request_id);
        assert_eq!(
            current.unix_descriptor.unwrap().mcp_paths,
            ["/cue/mcp", "/muse/mcp", "/dot/mcp"]
        );
    }

    #[test]
    fn selectable_routes_require_explicit_deactivation_and_can_recover() {
        let home = temp_home();
        let origin = https_origin(ORIGIN).unwrap();
        let path = home.path().join(FILE);
        let mut saved = new_enrollment(&origin);
        let nonce = hosted_origin_local::new_origin().unwrap();
        saved.unix_nonce = Some(nonce.nonce().to_owned());
        saved.requested_routes = Some(Vec::new());
        save(&path, &saved).unwrap();
        let oauth =
            json!({"issuer":"https://fixture.cloudflareaccess.com","audience":"a".repeat(64)});
        let finish = |selected,
                      active: &[&str],
                      inactive: Value,
                      binding: Value,
                      port: u16,
                      accepted: bool| {
            let mut steps = selectable_steps(&nonce, active);
            let response = &mut steps[2].1.as_mut().unwrap().1;
            response["inactive_routes"] = inactive;
            response["origin"]["hub_port"] = json!(port);
            response["dot_oauth"] = binding;
            let (api, server) =
                operator_expecting_routes(home.path(), steps, true, Some(vec![selected]));
            let result = enroll(
                home.path(),
                &origin,
                &api,
                Duration::ZERO,
                Duration::ZERO,
                OriginIntent::SelectableUnix,
                Some(selected),
                |_| panic!("already approved"),
                |url, id, token, _| {
                    assert!(accepted);
                    crate::hosted_connector::stage(home.path(), url, id, token)
                },
            );
            server.join().unwrap();
            assert_eq!(result.is_ok(), accepted);
        };
        let dot = "/dot/mcp";
        let cue = "/cue/mcp";
        finish(dot, &[dot], json!([]), oauth.clone(), 54843, true);

        for inactive in [
            json!([]),
            json!([dot, dot]),
            json!([dot, cue]),
            json!([dot, "/admin/mcp"]),
            json!([false]),
        ] {
            finish(cue, &[cue], inactive, Value::Null, 54843, false);
        }
        finish(cue, &[dot], json!([cue]), Value::Null, 54843, false);
        finish(cue, &[cue], json!([dot]), Value::Null, 54844, false);
        assert_eq!(
            staged_unix(home.path()).unwrap().unwrap().1.mcp_paths,
            [dot]
        );
        finish(
            cue,
            &[cue],
            json!([dot, "/muse/mcp"]),
            Value::Null,
            54843,
            true,
        );
        assert_eq!(
            load(&path).unwrap().unwrap().requested_routes.unwrap(),
            [cue, dot]
        );
        finish(
            cue,
            &[cue, "/muse/mcp"],
            json!([dot]),
            Value::Null,
            54843,
            false,
        );
        assert_eq!(
            staged_unix(home.path()).unwrap().unwrap().1.mcp_paths,
            [cue]
        );
        assert!(load(&path).unwrap().unwrap().dot_oauth.is_none());
        assert_eq!(
            saved_route_provider(home.path(), dot).unwrap(),
            Some(origin.clone())
        );

        finish(cue, &[cue, dot], json!([]), Value::Null, 54843, true);
        assert_eq!(
            staged_unix(home.path()).unwrap().unwrap().1.mcp_paths,
            [cue, dot]
        );
        for invalid in [
            json!({"issuer":false}),
            json!({"issuer":"invalid","audience":"a".repeat(64)}),
        ] {
            let mut state: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            state["dot_oauth"] = invalid;
            private_file::replace_private(&path, &serde_json::to_vec(&state).unwrap()).unwrap();
            finish(cue, &[cue, dot], json!([]), Value::Null, 54843, true);
            assert!(!configure_saved_dot(home.path(), None).unwrap());
        }
        finish(dot, &[cue, dot], json!([]), Value::Null, 54843, false);
        finish(dot, &[cue, dot], json!([]), oauth, 54843, true);
        assert!(load(&path).unwrap().unwrap().dot_oauth.unwrap().valid());
    }

    #[test]
    fn reissue_resumes_selectable_routes_after_fresh_approval_and_a_lost_finish() {
        let cue = "/cue/mcp";
        let muse = "/muse/mcp";
        for selected in [None, Some(muse)] {
            let home = temp_home();
            let path = home.path().join(FILE);
            let origin = https_origin(ORIGIN).unwrap();
            let nonce = hosted_origin_local::new_origin().unwrap();
            let mut saved = new_enrollment(&origin);
            saved.binding = Some(serde_json::from_value(json!({
                "installation_id": ID, "public_url": PUBLIC, "expires_at": "2019-01-01T00:00:00Z"
            })).unwrap());
            saved.unix_nonce = Some(nonce.nonce().to_owned());
            saved.unix_descriptor = Some(serde_json::from_value(json!({
                "kind": "unix_v2", "nonce": nonce.nonce(), "hub_port": 54843, "mcp_paths": [cue, muse]
            })).unwrap());
            saved.requested_routes = Some(vec![cue.into(), muse.into(), "/instinct/mcp".into()]);
            save(&path, &saved).unwrap();
            crate::hosted_connector::stage(home.path(), PUBLIC, ID, "old-fixture").unwrap();

            let handoff = URL_SAFE_NO_PAD.encode([19; 32]);
            let run = |steps, pending: bool, accepted: bool| {
                let (api, server) = operator_expecting_routes(
                    home.path(),
                    steps,
                    true,
                    Some(selected.into_iter().collect()),
                );
                let mut opened = false;
                let result = enroll(
                    home.path(),
                    &origin,
                    &api,
                    Duration::ZERO,
                    Duration::ZERO,
                    OriginIntent::SelectableUnix,
                    selected,
                    |link| {
                        assert!(link.fragment() == Some(handoff.as_str()));
                        opened = true;
                        Ok(())
                    },
                    |url, id, token, _| {
                        assert!(accepted);
                        crate::hosted_connector::stage(home.path(), url, id, token)
                    },
                );
                server.join().unwrap();
                assert_eq!(opened, pending);
                assert_eq!(result.is_ok(), accepted);
            };
            run(
                vec![
                    (BEGIN, Some((200, begin(ORIGIN, ID, Some(&handoff))))),
                    (
                        STATUS,
                        Some((200, json!({"state":"pending","public_url":PUBLIC}))),
                    ),
                ],
                true,
                false,
            );
            let pending = load(&path).unwrap().unwrap();
            assert!(pending.proof == saved.proof && pending.request_id == saved.request_id);
            assert!(pending.unix_descriptor.unwrap().mcp_paths.is_empty());
            assert_eq!(pending.requested_routes.unwrap(), [cue, muse]);

            let mut dropped = selectable_steps(&nonce, &[]);
            dropped[1].1.as_mut().unwrap().1["state"] = json!("approved");
            dropped[2].1 = None;
            run(dropped, false, false);
            run(
                selectable_steps(&nonce, &[muse, "/instinct/mcp"]),
                false,
                false,
            );
            let mut moved = selectable_steps(&nonce, selected.as_slice());
            moved[2].1.as_mut().unwrap().1["origin"]["hub_port"] = json!(54844);
            run(moved, false, false);
            run(selectable_steps(&nonce, selected.as_slice()), false, true);
            let recovered = staged_unix(home.path()).unwrap().unwrap().1;
            assert_eq!(recovered.mcp_paths, selected.as_slice());
            assert_eq!(
                load(&path).unwrap().unwrap().requested_routes.unwrap(),
                selected.as_slice()
            );
        }
    }

    #[test]
    fn upgraded_journals_resume_a_healthy_peer_without_authorizing_unknown_routes() {
        let cue = "/cue/mcp";
        let muse = "/muse/mcp";
        let dot = "/dot/mcp";
        let grok = "/grok/mcp";
        // Old cumulative clients kept every attempt. Later clients dropped a pending Dot
        // request when Muse succeeded, then rejected the registrar's inactive Dot history.
        for (old_active, old_requested, next_peer) in [
            (&[cue][..], &[cue, dot, muse][..], muse),
            (&[cue, dot][..], &[cue, dot, muse][..], muse),
            (&[cue, muse][..], &[cue, muse, grok][..], grok),
        ] {
            let home = temp_home();
            let origin = https_origin(ORIGIN).unwrap();
            let path = home.path().join(FILE);
            let nonce = hosted_origin_local::new_origin().unwrap();
            let mut saved = new_enrollment(&origin);
            saved.binding = Some(serde_json::from_value(json!({
                "installation_id":ID, "public_url":PUBLIC, "expires_at":begin(ORIGIN, ID, None)["expires_at"]
            })).unwrap());
            saved.unix_nonce = Some(nonce.nonce().to_owned());
            saved.unix_descriptor = Some(serde_json::from_value(json!({
                "kind":"unix_v2", "nonce":nonce.nonce(), "hub_port":54843, "mcp_paths":old_active
            })).unwrap());
            saved.requested_routes =
                Some(old_requested.iter().copied().map(String::from).collect());
            save(&path, &saved).unwrap();
            crate::hosted_connector::stage(home.path(), PUBLIC, ID, "fixture-token").unwrap();

            let attempt = |selected, paths: &[&str], status: u16, accepted: bool| {
                let mut steps = selectable_steps(&nonce, paths);
                let finish = steps[2].1.as_mut().unwrap();
                if status == 200 {
                    finish.1["inactive_routes"] = json!([dot]);
                } else {
                    *finish = (status, json!({"error":"route_withdrawn"}));
                }
                let (api, server) =
                    operator_expecting_routes(home.path(), steps, true, Some(vec![selected]));
                let result = enroll(
                    home.path(),
                    &origin,
                    &api,
                    Duration::ZERO,
                    Duration::ZERO,
                    OriginIntent::SelectableUnix,
                    Some(selected),
                    |_| panic!("already approved"),
                    |url, id, token, _| {
                        assert!(accepted);
                        crate::hosted_connector::stage(home.path(), url, id, token)
                    },
                );
                server.join().unwrap();
                assert_eq!(result.is_ok(), accepted);
                result
            };
            let mut active = old_active.to_vec();
            active.retain(|p| *p != dot);
            active.push(next_peer);
            attempt(next_peer, &active, 200, true).unwrap();
            let recovered = load(&path).unwrap().unwrap();
            assert_eq!(
                staged_unix(home.path()).unwrap().unwrap().1.mcp_paths,
                active
            );
            assert_eq!(
                recovered.requested_routes.unwrap().iter().any(|p| p == dot),
                old_requested.contains(&dot)
            );
            let before_withdrawal = fs::read(&path).unwrap();
            let error = attempt(dot, &[], 400, false).unwrap_err();
            assert!(error.contains("operator withdrew") && !error.contains("resume"));
            assert!(fs::read(&path).unwrap() == before_withdrawal);
            active.push("/instinct/mcp");
            assert!(
                attempt(next_peer, &active, 200, false)
                    .unwrap_err()
                    .contains("requested peer routes")
            );
        }
    }

    #[test]
    fn missing_registration_proof_keeps_staged_connection_and_skips_begin() {
        let home = temp_home();
        crate::hosted_connector::stage(home.path(), PUBLIC, ID, "fixture-token").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let api = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);

        let result = enroll(
            home.path(),
            &https_origin(ORIGIN).unwrap(),
            &api,
            Duration::ZERO,
            Duration::ZERO,
            OriginIntent::SelectableUnix,
            None,
            |_| panic!("the existing connection must be kept"),
            |_, _, _, _| panic!("a second connection must not be staged"),
        );
        assert_eq!(
            result.unwrap_err(),
            "Restore this hub's hosted-enrollment.json to reuse its existing hosted connection."
        );
        assert!(!home.path().join(FILE).exists());
        assert_eq!(
            crate::hosted_connector::load_connection(home.path()).unwrap(),
            Some((PUBLIC.into(), ID.into()))
        );
    }

    #[test]
    fn explicit_peer_setup_uses_the_enrollment_provider() {
        let home = temp_home();
        let origin = https_origin(ORIGIN).unwrap();
        let path = home.path().join(FILE);
        save(&path, &new_enrollment(&origin)).unwrap();
        assert_eq!(selected_provider(home.path(), "muse").unwrap(), origin);
    }

    #[test]
    fn expired_response_preserves_the_proof_for_a_staged_connection() {
        let home = temp_home();
        let path = home.path().join(FILE);
        let mut saved = new_enrollment(&https_origin(ORIGIN).unwrap());
        saved.binding = Some(Binding {
            installation_id: ID.into(),
            public_url: PUBLIC.into(),
            expires_at: "2026-11-27T00:00:00Z".into(),
        });
        save(&path, &saved).unwrap();
        crate::hosted_connector::stage(home.path(), PUBLIC, ID, "fixture-token").unwrap();
        let (api, server) = operator(
            home.path(),
            vec![(BEGIN, Some((410, json!({"error":"registration_expired"}))))],
        );
        let error = fixture(
            home.path(),
            &api,
            |_| panic!("unexpected opener"),
            |_, _, _, _| panic!("unexpected finalize"),
        )
        .unwrap_err();
        assert!(error.contains("docs/orca.md#switch-to-your-own-domain"));
        assert!(
            load(&path)
                .unwrap()
                .is_some_and(|record| record.proof == saved.proof)
        );
        server.join().unwrap();
    }

    #[test]
    fn dropped_begin_and_consumed_handoff_resume_same_binding() {
        let home = temp_home();
        let path = home.path().join(FILE);
        let secret = URL_SAFE_NO_PAD.encode([19; 32]);
        let (api, server) = operator(
            home.path(),
            vec![
                (BEGIN, None),
                (BEGIN, Some((200, begin(ORIGIN, ID, Some(&secret))))),
                (
                    STATUS,
                    Some((200, json!({"state":"pending","public_url":PUBLIC}))),
                ),
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"approved","public_url":PUBLIC}))),
                ),
                (
                    FINISH,
                    Some((
                        200,
                        json!({"state":"ready","public_url":PUBLIC,"connector_token":"fixture-token"}),
                    )),
                ),
            ],
        );
        let no_open = |_: &Url| panic!("unexpected opener");
        let no_finish = |_: &str, _: &str, _: &str, _: Option<bool>| panic!("unexpected finalize");
        let error = fixture(home.path(), &api, no_open, no_finish).unwrap_err();
        assert!(error.contains(RESUME), "{error}");
        let original = fs::read(&path).unwrap();
        let pending = fixture(
            home.path(),
            &api,
            |url| {
                assert_eq!(url.fragment(), Some(secret.as_str()));
                Ok(())
            },
            no_finish,
        )
        .unwrap_err();
        assert!(pending.starts_with("browser approval is pending"));
        assert!(!pending.contains(&secret));
        let captured = load(&path).unwrap().unwrap();
        let first: Enrollment = serde_json::from_slice(&original).unwrap();
        assert!(
            first.request_id == captured.request_id
                && first.proof == captured.proof
                && first.user_code == captured.user_code
        );
        assert!(!fs::read_to_string(&path).unwrap().contains(&secret));
        assert_eq!(
            fixture(
                home.path(),
                &api,
                |_| panic!("consumed link opened"),
                |url, id, token, _| {
                    assert_eq!((url, id, token), (PUBLIC, ID, "fixture-token"));
                    Ok(())
                }
            )
            .unwrap(),
            PUBLIC
        );
        server.join().unwrap();
    }

    #[test]
    fn same_installation_can_extend_its_approval_and_advertise_an_optional_relay() {
        let home = temp_home();
        let path = home.path().join(FILE);
        let mut native = begin(ORIGIN, ID, None);
        native["notify_supported"] = json!(false);
        let mut reissued = native.clone();
        reissued["expires_at"] = json!("2027-01-01T00:00:00Z");
        reissued["notify_supported"] = json!(true);
        let (api, server) = operator(
            home.path(),
            vec![
                (BEGIN, Some((200, native.clone()))),
                (
                    STATUS,
                    Some((200, json!({"state":"approved","public_url":PUBLIC}))),
                ),
                (
                    FINISH,
                    Some((
                        200,
                        json!({"state":"ready","public_url":PUBLIC,"connector_token":"fixture-token"}),
                    )),
                ),
                (BEGIN, Some((200, reissued))),
                (
                    STATUS,
                    Some((200, json!({"state":"approved","public_url":PUBLIC}))),
                ),
                (
                    FINISH,
                    Some((
                        200,
                        json!({"state":"ready","public_url":PUBLIC,"connector_token":"fixture-token"}),
                    )),
                ),
                (BEGIN, Some((200, native))),
            ],
        );
        let run = || {
            fixture(
                home.path(),
                &api,
                |_| panic!("unexpected opener"),
                |url, id, token, notify| {
                    crate::hosted_connector::stage_with_notify(home.path(), url, id, token, notify)
                },
            )
        };
        assert_eq!(run().unwrap(), PUBLIC);
        assert!(notify_provider(&path).unwrap().is_none());
        assert_eq!(run().unwrap(), PUBLIC);
        assert!(notify_provider(&path).unwrap().is_some());
        assert!(run().unwrap_err().contains("binding changed"));
        server.join().unwrap();
    }

    #[test]
    fn changed_binding_and_untrusted_link_never_open_or_finish() {
        let home = temp_home();
        let (api, server) = operator(
            home.path(),
            vec![
                (
                    BEGIN,
                    Some((200, begin("https://other.example.test", ID, None))),
                ),
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"pending","public_url":PUBLIC}))),
                ),
                (BEGIN, Some((200, begin(ORIGIN, OTHER, None)))),
            ],
        );
        let attempt = || {
            fixture(
                home.path(),
                &api,
                |_| panic!("unexpected opener"),
                |_, _, _, _| panic!("unexpected finalize"),
            )
            .unwrap_err()
        };
        assert!(attempt().starts_with("invalid hosted browser link"));
        assert!(attempt().starts_with("browser approval is pending"));
        assert!(attempt().starts_with("hosted enrollment binding changed"));
        server.join().unwrap();
    }

    #[test]
    fn only_authoritative_expiry_allows_new_begin() {
        let home = temp_home();
        let (api, server) = operator(
            home.path(),
            vec![
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (
                    STATUS,
                    Some((200, json!({"state":"pending","public_url":PUBLIC}))),
                ),
                (BEGIN, Some((200, begin(ORIGIN, ID, None)))),
                (STATUS, Some((410, json!({"error":"registration_expired"})))),
            ],
        );
        let attempt = || {
            fixture(
                home.path(),
                &api,
                |_| panic!("unexpected opener"),
                |_, _, _, _| panic!("unexpected finalize"),
            )
            .unwrap_err()
        };
        assert!(attempt().starts_with("browser approval is pending"));
        assert!(home.path().join(FILE).exists());
        assert!(attempt().starts_with("Registration expired"));
        assert!(!home.path().join(FILE).exists());
        server.join().unwrap();
    }
}
