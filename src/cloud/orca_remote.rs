//! Selected peer transport setup. A route probe cannot prove a peer replied.
use crate::{cloud_credentials, hosted_enrollment, stdio_mcp};
use serde_json::{Map, Value, json};
use std::{
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};
use url::Url;

const INVENTORY: &str = "orca-ingress.json";
const VERSION: &str = "2025-03-26";

pub(crate) struct Options<'a> {
    pub(crate) provider: Option<Url>,
    pub(crate) dot_email: Option<&'a str>,
    pub(crate) bearer_file: Option<&'a Path>,
}

fn endpoint(raw: &str, route: &str) -> Option<Url> {
    let url = Url::parse(raw).ok()?;
    let origin = url.origin().ascii_serialization();
    (raw == format!("{origin}{route}") && crate::cloud_transport::public_origin(&origin).is_ok())
        .then_some(url)
}

fn server_names(peer: &str) -> (&'static str, &'static str) {
    match peer {
        "muse" => ("999k-muse", "pigeonmq-muse"),
        "grok-bot" => ("999k-grok-bot", "pigeonmq-cloud-grok-bot"),
        "cue" => ("999k-cue", "pigeonmq-cue"),
        "instinct" => ("999k-instinct", "pigeonmq-instinct"),
        _ => ("", ""),
    }
}

fn credential(home: &Path, peer: &str, path: Option<&Path>) -> Option<String> {
    if let Some(path) = path {
        return stdio_mcp::bearer(path).ok();
    }
    if let Ok(path) = super::resolve_bearer_file(home, peer) {
        return stdio_mcp::bearer(&path).ok();
    }
    let profile = p_999k::mailbox_catalog::http_by_id(peer)?;
    let app = cloud_credentials::App::for_profile(profile)?;
    let bytes = cloud_credentials::read_keychain_bearer(home, app).ok()?;
    String::from_utf8(bytes).ok()
}

fn probe(endpoint: &Url, peer: &str, bearer: &str) -> bool {
    let Ok(client) = reqwest::blocking::Client::builder()
        .user_agent(concat!("p-999k/", env!("CARGO_PKG_VERSION")))
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
    else {
        return false;
    };
    let request = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
        "protocolVersion":VERSION,"capabilities":{},"clientInfo":{"name":"p-999k-setup","version":env!("CARGO_PKG_VERSION")}
    }});
    let initialize = || {
        client
            .post(endpoint.clone())
            .header("Accept", "application/json, text/event-stream")
            .json(&request)
    };
    if !initialize()
        .send()
        .is_ok_and(|response| matches!(response.status().as_u16(), 401 | 403))
    {
        return false;
    }
    let Some(reply) = initialize()
        .bearer_auth(bearer)
        .send()
        .ok()
        .and_then(mcp_response)
    else {
        return false;
    };
    let names = server_names(peer);
    if reply["id"] != 1
        || reply["result"]["protocolVersion"] != VERSION
        || !reply["result"]["serverInfo"]["name"]
            .as_str()
            .is_some_and(|name| name == names.0 || name == names.1)
    {
        return false;
    }
    client
        .post(endpoint.clone())
        .header("Accept", "application/json, text/event-stream")
        .header("Mcp-Protocol-Version", VERSION)
        .bearer_auth(bearer)
        .json(&json!({"jsonrpc":"2.0", "id":2, "method":"tools/list"}))
        .send()
        .ok()
        .and_then(mcp_response)
        .is_some_and(|reply| {
            reply["id"] == 2
                && reply["result"]["tools"].as_array().is_some_and(|tools| {
                    ["p-999k_read", "p-999k_reply"].iter().all(|expected| {
                        tools
                            .iter()
                            .filter_map(|tool| tool["name"].as_str())
                            .map(p_999k::mailbox_tools::canonical_tool_name)
                            .any(|name| name == *expected)
                    })
                })
        })
}

fn mcp_response(response: reqwest::blocking::Response) -> Option<Value> {
    if response.status() != reqwest::StatusCode::OK {
        return None;
    }
    // A built-in route's tool catalog can be larger than its handshake.
    const MAX_BYTES: u64 = 64 * 1024;
    let mut body = Vec::new();
    response.take(MAX_BYTES + 1).read_to_end(&mut body).ok()?;
    if body.len() as u64 > MAX_BYTES {
        return None;
    }
    let reply = p_999k::mcp_request::strict_json(&body).ok()?;
    (reply["jsonrpc"] == "2.0" && reply.get("error").is_none()).then_some(reply)
}

fn ingress_entries(home: &Path) -> Result<Map<String, Value>, String> {
    super::read_private_json(&home.join(INVENTORY))
        .map(Option::unwrap_or_default)
        .map_err(|_| "Check the owner-private orca-ingress.json file".into())
}

fn configured_endpoint(home: &Path, peer: &str, route: &str) -> Result<Option<Url>, String> {
    ingress_entries(home)?
        .get(peer)
        .map(|entry| {
            entry.as_str().and_then(|raw| endpoint(raw, route)).ok_or_else(|| {
                format!("The configured HTTPS endpoint for {peer} must match the exact MCP route {route}")
            })
        })
        .transpose()
}

const ATTACH_PEER: &str = "Select this peer in Orca setup to attach it to the reserved address.";

const CONFIGURE_ROUTE: &str = "For operator-hosted setup, repeat the selected-peer command with --orca-reserve-address. For your own HTTPS ingress, add the peer’s exact MCP endpoint to your private orca-ingress.json.";

// The one guidance for a missing or invalid hosted Dot login email. Both the
// terminal prompt and the hosted configuration path must print it unchanged.
pub(super) const DOT_LOGIN_EMAIL_ERROR: &str = "No valid Dot login email. Run your 999k init command again with --orca-dot-email <EMAIL>. Replace <EMAIL> with an address where you can receive a code.";

fn peer_endpoint(
    home: &Path,
    peer: &str,
    route: &str,
    provider: Option<&Url>,
) -> Result<Url, String> {
    if let Some(url) = configured_endpoint(home, peer, route)? {
        if provider.is_some() {
            println!(
                "Using the existing HTTPS endpoint for {peer} from orca-ingress.json. Skipping hosted registration."
            );
        }
        return Ok(url);
    }
    if hosted_enrollment::has_selectable_reservation(home)? {
        if let Some(provider) = provider {
            let origin = hosted_enrollment::reserve_selected_peer(home, provider, route)?;
            return endpoint(&format!("{}{route}", origin.trim_end_matches('/')), route)
                .ok_or_else(|| "The approved hosted address is invalid".into());
        }
        if let Some((_, scope, origin)) = hosted_enrollment::staged_unix(home)?
            && scope.mcp_paths.iter().any(|path| path == route)
        {
            return endpoint(&format!("{}{route}", origin.trim_end_matches('/')), route)
                .ok_or_else(|| "The approved hosted address is invalid".into());
        }
        return Err(ATTACH_PEER.into());
    }
    let origin = if let Some(provider) = provider {
        hosted_enrollment::reserve_selected_peer(home, provider, route)?
    } else if let Some((_, scope, approved_origin)) = hosted_enrollment::staged_unix(home)?
        && scope.mcp_paths.iter().any(|path| path == route)
    {
        approved_origin
    } else {
        return Err(CONFIGURE_ROUTE.into());
    };
    endpoint(&format!("{}{route}", origin.trim_end_matches('/')), route)
        .ok_or_else(|| "The approved hosted address is invalid".into())
}

pub(crate) fn verified_pairing_origin(
    home: &Path,
    peer: &str,
    bearer_file: &Path,
) -> std::io::Result<String> {
    use std::io::Error;
    let (route, pair) = crate::pairing::route(peer).ok_or_else(|| {
        Error::other("Pairing is available for muse, grok-bot, cue, and instinct")
    })?;
    let url = peer_endpoint(home, peer, route, None).map_err(Error::other)?;
    let bearer = stdio_mcp::bearer(bearer_file)
        .map_err(|_| Error::other("A private bearer for the selected peer is required"))?;
    stdio_mcp::verify_pairing_bearer(home, route, &bearer)?;
    if !probe(&url, peer, &bearer) {
        return Err(Error::other(
            "The selected peer's HTTPS ingress did not pass the authenticated MCP check",
        ));
    }
    if !pairing_route_available(url.origin().ascii_serialization().as_str(), pair) {
        return Err(Error::other(
            "The selected peer's pairing route is not published on the HTTPS ingress",
        ));
    }
    Ok(url.origin().ascii_serialization())
}

fn pairing_route_available(origin: &str, pair: &str) -> bool {
    let Ok(client) = reqwest::blocking::Client::builder()
        .user_agent(concat!("p-999k/", env!("CARGO_PKG_VERSION")))
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
    else {
        return false;
    };
    let Ok(response) = client
        .post(format!("{origin}{pair}"))
        .json(&json!({}))
        .send()
    else {
        return false;
    };
    if response.status() != reqwest::StatusCode::UNAUTHORIZED {
        return false;
    }
    let mut body = Vec::new();
    const MAX_BYTES: u64 = 4096;
    response.take(MAX_BYTES + 1).read_to_end(&mut body).is_ok()
        && body.len() as u64 <= MAX_BYTES
        && p_999k::mcp_request::strict_json(&body)
            .is_ok_and(|value| value["error"]["code"] == "pairing_denied")
}

pub(super) fn prepare_hosted_dot(home: &Path, options: &Options<'_>) -> Result<(), String> {
    let route = "/dot/mcp";
    let inventory = dot_oauth_endpoint(home, route)?;
    let staged = hosted_enrollment::staged_unix(home)?;
    if let Some(url) = &inventory
        && staged.as_ref().is_none_or(|(_, _, origin)| {
            url.origin().ascii_serialization() != origin.trim_end_matches('/')
        })
    {
        return Ok(()); // The operator configured a separate Dot ingress.
    }
    if let Some(provider) = options.provider.as_ref() {
        return hosted_enrollment::reserve_dot(home, provider, options.dot_email).map(|_| ());
    }
    let staged_dot = staged
        .as_ref()
        .is_some_and(|(_, scope, _)| scope.mcp_paths.iter().any(|p| p == route));
    if staged_dot && hosted_enrollment::configure_saved_dot(home, options.dot_email)? {
        if !crate::lifecycle::schedule_hosted_unix(home, Some(route))
            .map_err(|err| format!("The hosted credential is still staged: {err}"))?
        {
            return Err(
                "The hosted Dot route is staged. Start its managed profile and repeat setup."
                    .into(),
            );
        }
    } else if staged_dot || inventory.is_some() {
        return Err(
            "Repeat hosted Dot setup with --orca-reserve-address to request the Dot OAuth binding."
                .into(),
        );
    }
    Ok(())
}

pub(crate) fn hosted_dot_resolver(db: &Path, policy: &Path) -> Option<PathBuf> {
    use p_999k::events::runtime::{Config, validate_startup};

    std::env::current_exe()
        .ok()
        .and_then(|path| path.parent().map(Path::to_owned))
        .into_iter()
        .chain(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ))
        .filter(|dir| dir.is_absolute())
        .filter_map(|dir| dir.join("999k-dot-resolve").canonicalize().ok())
        .find(|resolver| {
            validate_startup(&Config {
                db: db.into(),
                policy: policy.into(),
                resolver: resolver.clone(),
                port: 0,
                lifetime: None,
                allow_nonexpiring_events: true,
            })
            .is_ok()
        })
}

pub(super) fn valid_dot_email(s: &str) -> bool {
    !s.chars().any(|c| c.is_whitespace() || c.is_control())
        && s.split_once('@')
            .is_some_and(|(l, r)| !l.is_empty() && !r.is_empty() && !r.contains('@'))
}

pub(super) fn has_saved_dot_email(home: &Path) -> bool {
    super::read_private_json::<Map<String, Value>>(&home.join("cloudflare-access.json"))
        .ok()
        .flatten()
        .and_then(|m| m.get("email").and_then(Value::as_str).map(valid_dot_email))
        .unwrap_or(false)
}

pub(crate) fn configure_hosted_dot(
    home: &Path,
    origin: &str,
    oauth: &crate::hosted_registration::HostedDotOauth,
    email: Option<&str>,
    prepare_events: impl FnOnce() -> std::io::Result<()>,
) -> Result<(), String> {
    use p_999k::private_file::replace_private;

    let url = endpoint(
        &format!("{}/dot/mcp", origin.trim_end_matches('/')),
        "/dot/mcp",
    )
    .ok_or("The approved hosted Dot address is invalid")?;
    let access = home.join("cloudflare-access.json");
    let mut settings = super::read_private_json::<Map<String, Value>>(&access)
        .map_err(|_| "Check the owner-private cloudflare-access.json file")?
        .unwrap_or_default();
    let saved_email = settings.get("email").and_then(Value::as_str);
    let email = email
        .or(saved_email)
        .filter(|s| valid_dot_email(s))
        .ok_or(DOT_LOGIN_EMAIL_ERROR)?
        .to_owned();
    if let Some(codex) = settings.get("codex").filter(|v| !v.is_null())
        && (settings.get("issuer") != Some(&json!(oauth.issuer))
            || saved_email != Some(&email)
            || codex["audience"] == oauth.audience)
    {
        return Err(
            "The hosted Dot identity conflicts with the existing Codex Access binding.".into(),
        );
    }
    let original_settings = settings.clone();
    settings.insert("issuer".into(), json!(oauth.issuer));
    settings.insert("email".into(), json!(email));
    settings.insert(
        "dot".into(),
        json!({"audience":oauth.audience,"bearer_file":crate::lifecycle::hosted_dot_bearer_name(home)}),
    );
    let inventory = home.join(INVENTORY);
    let mut entries = ingress_entries(home)?;
    // Publish the approved endpoint before changing live hub settings. A retry
    // can finish the Access update using the same staged enrollment.
    if entries.get("dot").and_then(Value::as_str) != Some(url.as_str()) {
        entries.insert("dot".into(), json!(url.as_str()));
        replace_private(&inventory, &serde_json::to_vec_pretty(&entries).unwrap())
            .map_err(|_| "Cannot write private ingress inventory")?;
    }
    prepare_events().map_err(|err| format!("Cannot prepare Dot Events: {err}"))?;
    if settings != original_settings {
        crate::lifecycle::mark_dot_reload(home).map_err(|_| "Cannot stage hosted Dot reload")?;
        replace_private(&access, &serde_json::to_vec_pretty(&settings).unwrap())
            .map_err(|_| "Cannot write private Access configuration")?;
    }
    Ok(())
}

pub(crate) fn dot_oauth_endpoint(home: &Path, route: &str) -> Result<Option<Url>, String> {
    configured_endpoint(home, "dot", route)
}

fn dot_oauth_discovery(endpoint: &Url, issuer: &str) -> bool {
    let check = || -> Option<bool> {
        let client = reqwest::blocking::Client::builder()
            .user_agent(concat!("p-999k/", env!("CARGO_PKG_VERSION")))
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .ok()?;
        let response = client.post(endpoint.clone())
            .header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
                "protocolVersion":VERSION,"capabilities":{},"clientInfo":{"name":"p-999k-setup","version":env!("CARGO_PKG_VERSION")}
            }}))
            .send().ok()?;
        if response.status().as_u16() != 401 {
            return Some(false);
        }
        let metadata = [
            "/.well-known/oauth-protected-resource",
            "/.well-known/cloudflare-access-protected-resource",
        ]
        .into_iter()
        .filter_map(|prefix| endpoint.join(&format!("{prefix}{}", endpoint.path())).ok())
        .find(|url| {
            let challenge = format!("resource_metadata=\"{url}\"");
            response
                .headers()
                .get_all(reqwest::header::WWW_AUTHENTICATE)
                .iter()
                .filter_map(|header| header.to_str().ok())
                .any(|value| {
                    value.split_once(' ').is_some_and(|(scheme, parameters)| {
                        scheme.eq_ignore_ascii_case("bearer")
                            && parameters.split(',').any(|p| p.trim() == challenge)
                    })
                })
        })?;
        let response = client.get(metadata).send().ok()?;
        if !response.status().is_success() {
            return Some(false);
        }
        const LIMIT: u64 = 16 * 1024;
        let mut body = Vec::new();
        response.take(LIMIT + 1).read_to_end(&mut body).ok()?;
        if body.len() as u64 > LIMIT {
            return Some(false);
        }
        let document = p_999k::mcp_request::strict_json(&body).ok()?;
        Some(
            document["resource"].as_str() == Some(endpoint.as_str())
                && document["authorization_servers"] == json!([issuer]),
        )
    };
    check().unwrap_or(false)
}

fn prepare_dot(
    home: &Path,
    route: &str,
    discover: impl FnOnce(&Url, &str) -> bool,
) -> Result<Option<&'static str>, String> {
    let Some(url) = dot_oauth_endpoint(home, route)? else {
        return Ok(None);
    };
    let config = super::read_private_json::<Value>(&home.join("cloudflare-access.json"))
        .map_err(|_| "Check the owner-private cloudflare-access.json file.")?
        .ok_or("Configure the dedicated Cloudflare Access OAuth binding for Dot.")?;
    let issuer = config["issuer"]
        .as_str()
        .filter(|_| config["dot"].is_object())
        .ok_or("Configure the dedicated Cloudflare Access OAuth binding for Dot.")?;
    if !discover(&url, issuer) {
        return Err("The configured Dot route did not expose matching OAuth discovery. Check the Cloudflare Access app, issuer, and published path.".into());
    }
    Ok(Some(concat!(
        "Remote transport for dot: OAuth discovery ready.\n",
        "Cloudflare Access handles sign-in and records login attempts. ",
        "999K checks your email and account identifier in the signed assertion during each request.\n",
        "Approval gives ChatGPT access to its 999K mailbox. The message queue stays on your Mac.\n",
        "Read the OAuth data notice at https://github.com/lazy9sascha/p-999k/blob/main/docs/configuration.md#oauth-sign-in-and-message-data\n",
        "In ChatGPT, add the dot value from your private orca-ingress.json as the private app URL. ",
        "When prompted for email, use the exact email saved in cloudflare-access.json. ",
        "For hosted Dot, this is the email you chose during setup. ",
        "Sign in, then approve the connection. ",
        "Verify authenticated tools and a linked reply in the original project."
    )))
}

pub(super) fn prepare(home: &Path, peer: &str, options: Options<'_>) -> Result<(), String> {
    let Some(profile) = p_999k::mailbox_catalog::http_by_id(peer) else {
        return Ok(());
    };
    let route = profile.route;
    let waiting = |reason: &str| {
        println!("Remote transport for {peer}: waiting. {reason}");
    };
    if peer == "dot" {
        match prepare_dot(home, route, dot_oauth_discovery) {
            Ok(Some(instructions)) => println!("{instructions}"),
            Ok(None) => waiting(
                "For direct OAuth, configure the protected Dot endpoint in owner-private orca-ingress.json. If you already use a private Secure MCP Tunnel, keep its existing connection.",
            ),
            Err(reason) => return Err(reason),
        }
        return Ok(());
    }
    let saved_provider = hosted_enrollment::saved_route_provider(home, route)?;
    let provider = options.provider.as_ref().or(saved_provider.as_ref());
    let url = match peer_endpoint(home, peer, route, provider) {
        Ok(url) => url,
        Err(reason) if matches!(reason.as_str(), ATTACH_PEER | CONFIGURE_ROUTE) => {
            waiting(&reason);
            return Ok(());
        }
        Err(reason) => return Err(reason),
    };
    if provider.is_none()
        && hosted_enrollment::staged_unix(home)?.is_some_and(|(_, scope, origin)| {
            scope.mcp_paths.iter().any(|path| path == route)
                && endpoint(&format!("{}{route}", origin.trim_end_matches('/')), route).as_ref()
                    == Some(&url)
        })
        && let Err(err) = crate::lifecycle::schedule_hosted_unix(home, Some(route))
    {
        return Err(format!("The hosted credential is still staged: {err}"));
    }
    let Some(bearer) = credential(home, peer, options.bearer_file) else {
        waiting(
            "The peer's private credential is unavailable. Pass --orca-remote-bearer-file with its owner-private bearer file.",
        );
        return Ok(());
    };
    if !probe(&url, peer, &bearer) {
        waiting(
            "The selected route did not prove authenticated MCP access. Review the ingress and matching peer credential, then repeat setup.",
        );
        return Ok(());
    }
    println!("Remote transport for {peer}: authenticated MCP route ready.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pairing_uses_only_a_staged_peer_route_without_new_enrollment() {
        use std::os::unix::fs::PermissionsExt;
        let home = tempfile::tempdir().unwrap();
        std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let lookup = |peer, route| peer_endpoint(home.path(), peer, route, None);
        assert!(lookup("cue", "/cue/mcp").is_err());
        assert!(!home.path().join("hosted-enrollment.json").exists());
        hosted_enrollment::stage_unix_fixture(
            home.path(),
            uuid::Uuid::new_v4(),
            54843,
            &["/cue/mcp"],
        );
        assert_eq!(
            lookup("cue", "/cue/mcp").unwrap().as_str(),
            "https://u-fixture.example.test/cue/mcp"
        );
        assert!(lookup("muse", "/muse/mcp").is_err());
    }

    #[test]
    fn configured_peer_endpoint_can_replace_an_address_first_reservation() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().canonicalize().unwrap();
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
        hosted_enrollment::stage_unix_fixture(&home, uuid::Uuid::new_v4(), 54843, &[]);
        let enrollment = home.join("hosted-enrollment.json");
        let before = std::fs::read(&enrollment).unwrap();
        let inventory = home.join(INVENTORY);
        p_999k::private_file::replace_private(
            &inventory,
            br#"{"muse":"https://radio.example.test/muse/mcp"}"#,
        )
        .unwrap();
        let provider = Url::parse("https://registration.example.test").unwrap();
        for hosted in [None, Some(&provider)] {
            assert_eq!(
                peer_endpoint(&home, "muse", "/muse/mcp", hosted)
                    .unwrap()
                    .as_str(),
                "https://radio.example.test/muse/mcp"
            );
        }
        assert_eq!(std::fs::read(&enrollment).unwrap(), before);
        assert!(peer_endpoint(&home, "cue", "/cue/mcp", None).is_err());
        p_999k::private_file::replace_private(
            &inventory,
            br#"{"muse":"https://radio.example.test/cue/mcp"}"#,
        )
        .unwrap();
        assert!(peer_endpoint(&home, "muse", "/muse/mcp", Some(&provider)).is_err());
    }

    #[test]
    fn malformed_dot_ingress_does_not_block_other_peer_endpoints() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();
        std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
        let file = home.join(INVENTORY);
        p_999k::private_file::replace_private(
            &file,
            br#"{"dot":false,"cue":"https://cue.example.test/cue/mcp","muse":"https://muse.example.test/muse/mcp"}"#,
        )
        .unwrap();
        for peer in ["cue", "muse"] {
            let route = format!("/{peer}/mcp");
            assert_eq!(
                peer_endpoint(home, peer, &route, None).unwrap().path(),
                route
            );
        }
        assert!(dot_oauth_endpoint(home, "/dot/mcp").is_err());
        p_999k::private_file::replace_private(&file, b"[]").unwrap();
        assert!(peer_endpoint(home, "cue", "/cue/mcp", None).is_err());
    }

    #[test]
    fn probe_requires_anonymous_denial_and_authenticated_selected_tools() {
        use std::{
            io::{BufRead, BufReader, Write},
            net::TcpListener,
        };

        for first_status in [401, 200] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let local_url = Url::parse(&format!(
                "http://{}/muse/mcp",
                listener.local_addr().unwrap()
            ))
            .unwrap();
            let server = std::thread::spawn(move || {
                let exchanges = if first_status == 401 { 3 } else { 1 };
                for index in 0..exchanges {
                    let (mut stream, _) = listener.accept().unwrap();
                    stream
                        .set_read_timeout(Some(Duration::from_secs(2)))
                        .unwrap();
                    let mut reader = BufReader::new(&mut stream);
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    assert_eq!(line, "POST /muse/mcp HTTP/1.1\r\n");
                    let mut auth = None;
                    let mut bytes = 0;
                    loop {
                        line.clear();
                        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                        if line == "\r\n" {
                            break;
                        }
                        let (key, value) = line.split_once(':').unwrap();
                        if key.eq_ignore_ascii_case("authorization") {
                            auth = Some(value.trim().to_owned());
                        }
                        if key.eq_ignore_ascii_case("content-length") {
                            bytes = value.trim().parse().unwrap();
                        }
                    }
                    assert_eq!(auth.as_deref(), (index > 0).then_some("Bearer fixture"));
                    let mut body = vec![0; bytes];
                    reader.read_exact(&mut body).unwrap();
                    let request = p_999k::mcp_request::strict_json(&body).unwrap();
                    let (status, body) = match index {
                        0 => {
                            assert_eq!(request["method"], "initialize");
                            (first_status, json!({}))
                        }
                        1 => {
                            assert_eq!(request["method"], "initialize");
                            (
                                200,
                                json!({"jsonrpc":"2.0","id":1,"result":{
                                    "protocolVersion":VERSION, "serverInfo":{"name":"999k-muse"}
                                }}),
                            )
                        }
                        _ => {
                            assert_eq!(request["method"], "tools/list");
                            (
                                200,
                                json!({"jsonrpc":"2.0","id":2,"result":{"tools":[
                                    {"name":"pigeonmq_read"},{"name":"p-999k_reply"}
                                ]}}),
                            )
                        }
                    };
                    let body = body.to_string();
                    write!(stream, "HTTP/1.1 {status} Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                }
            });
            // Production callers validate HTTPS and the exact route before this point.
            assert_eq!(probe(&local_url, "muse", "fixture"), first_status == 401);
            server.join().unwrap();
        }
    }

    #[test]
    fn dot_uses_explicit_https_ingress_without_changing_the_reservation() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().canonicalize().unwrap();
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
        hosted_enrollment::stage_unix_fixture(&home, uuid::Uuid::new_v4(), 54843, &["/cue/mcp"]);
        assert!(dot_oauth_endpoint(&home, "/dot/mcp").unwrap().is_none());
        assert!(
            prepare_dot(&home, "/dot/mcp", |_, _| panic!("No direct OAuth endpoint"))
                .unwrap()
                .is_none()
        );
        let inventory = home.join(INVENTORY);
        p_999k::private_file::replace_private(
            &inventory,
            br#"{"dot":"https://fixture.example/dot/mcp"}"#,
        )
        .unwrap();
        assert_eq!(
            dot_oauth_endpoint(&home, "/dot/mcp")
                .unwrap()
                .unwrap()
                .as_str(),
            "https://fixture.example/dot/mcp"
        );
        assert!(
            prepare_dot(&home, "/dot/mcp", |_, _| panic!("No Access binding"))
                .unwrap_err()
                .contains("Access OAuth binding")
        );
        p_999k::private_file::replace_private(
            &home.join("cloudflare-access.json"),
            br#"{"issuer":"https://fixture.cloudflareaccess.com","dot":{}}"#,
        )
        .unwrap();
        assert!(prepare_dot(&home, "/dot/mcp", |_, _| false).is_err());
        let instructions = prepare_dot(&home, "/dot/mcp", |url, issuer| {
            assert_eq!(url.as_str(), "https://fixture.example/dot/mcp");
            assert_eq!(issuer, "https://fixture.cloudflareaccess.com");
            true
        })
        .unwrap()
        .unwrap();
        assert!(instructions.starts_with("Remote transport for dot: OAuth discovery ready."));
        let (notice, _) = instructions.split_once("approve the connection").unwrap();
        assert!(notice.contains("Cloudflare Access handles sign-in"));
        assert!(notice.contains("email and account identifier"));
        assert!(notice.contains("The message queue stays on your Mac"));
        assert!(notice.contains("#oauth-sign-in-and-message-data"));
        // Shared guidance for hosted and own-domain Dot: name the two private
        // files, put sign-in before approval, and print neither saved value.
        assert!(notice.contains("dot value"));
        assert!(notice.contains("orca-ingress.json"));
        assert!(notice.contains("cloudflare-access.json"));
        assert!(notice.contains("For hosted Dot, this is the email you chose during setup."));
        assert!(notice.contains("Sign in"));
        assert!(!instructions.contains("fixture.example"));
        assert!(!instructions.contains("fixture.cloudflareaccess.com"));
        assert!(!instructions.contains('@'));
        assert!(!instructions.to_lowercase().contains("code"));
        p_999k::private_file::replace_private(
            &inventory,
            br#"{"dot":"https://fixture.example/codex/mcp"}"#,
        )
        .unwrap();
        assert!(dot_oauth_endpoint(&home, "/dot/mcp").is_err());
    }

    #[test]
    fn dot_login_email_error_is_actionable_and_carries_no_personal_data() {
        assert!(DOT_LOGIN_EMAIL_ERROR.starts_with("No valid Dot login email."));
        assert!(
            DOT_LOGIN_EMAIL_ERROR
                .contains("Run your 999k init command again with --orca-dot-email <EMAIL>.")
        );
        assert!(
            DOT_LOGIN_EMAIL_ERROR
                .contains("Replace <EMAIL> with an address where you can receive a code.")
        );
        assert!(!DOT_LOGIN_EMAIL_ERROR.contains("owner"));
        assert!(!DOT_LOGIN_EMAIL_ERROR.contains('@'));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn explicit_hosted_dot_reverifies_cached_missing_and_inactive_bindings() {
        use std::{io::Write, net::TcpListener, os::unix::fs::PermissionsExt};

        let active = &["/cue/mcp", "/dot/mcp"][..];
        for (paths, valid_cache) in [(active, true), (active, false), (&["/cue/mcp"], false)] {
            let tmp = tempfile::tempdir().unwrap();
            let home = tmp.path().canonicalize().unwrap();
            std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
            hosted_enrollment::stage_unix_fixture(&home, uuid::Uuid::new_v4(), 54843, paths);
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let provider =
                Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
            let journal = home.join(hosted_enrollment::FILE);
            let mut state: Value =
                serde_json::from_slice(&std::fs::read(&journal).unwrap()).unwrap();
            state["origin"] = json!(provider.as_str());
            state["requested_routes"] = json!(["/cue/mcp", "/dot/mcp"]);
            state["dot_oauth"] = if valid_cache {
                json!({"issuer":"https://previous.cloudflareaccess.com","audience":"a".repeat(64)})
            } else {
                json!({"issuer":false})
            };
            p_999k::private_file::replace_private(&journal, &serde_json::to_vec(&state).unwrap())
                .unwrap();
            let inventory = home.join(INVENTORY);
            let options = |provider| Options {
                provider,
                dot_email: None,
                bearer_file: None,
            };
            p_999k::private_file::replace_private(
                &inventory,
                br#"{"dot":"https://custom.example.test/dot/mcp"}"#,
            )
            .unwrap();
            prepare_hosted_dot(&home, &options(Some(provider.clone()))).unwrap();

            p_999k::private_file::replace_private(
                &inventory,
                br#"{"dot":"https://u-fixture.example.test/dot/mcp"}"#,
            )
            .unwrap();
            if !valid_cache {
                assert!(
                    prepare_hosted_dot(&home, &options(None))
                        .unwrap_err()
                        .contains("--orca-reserve-address")
                );
            }
            let id = state["binding"]["installation_id"].as_str().unwrap();
            let mut begin = state["binding"].clone();
            begin["login_url"] = json!(provider.join(&format!("/register/{id}")).unwrap().as_str());
            let status = json!({"state":"ready","public_url":begin["public_url"]});
            let exchanges = [
                ("POST /v1/enrollments HTTP/1.1".to_owned(), 200, begin),
                (format!("GET /v1/enrollments/{id} HTTP/1.1"), 200, status),
                (
                    format!("POST /v1/enrollments/{id}/finish-unix HTTP/1.1"),
                    400,
                    json!({"error":"route_withdrawn"}),
                ),
            ];
            let server = std::thread::spawn(move || {
                for (line, status, response) in exchanges {
                    let (mut stream, _) = listener.accept().unwrap();
                    let (request, _, body) = hosted_enrollment::tests::read_request(&stream);
                    assert_eq!(request, line);
                    if line.contains("/finish-unix") {
                        assert_eq!(
                            serde_json::from_slice::<Value>(&body).unwrap()["routes"],
                            json!(["/dot/mcp"])
                        );
                    }
                    write!(stream, "HTTP/1.1 {status} fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",response.to_string().len()).unwrap();
                }
            });
            let err = prepare_hosted_dot(&home, &options(Some(provider))).unwrap_err();
            assert!(
                err.contains("operator withdrew") && !err.contains("resume"),
                "{err}"
            );
            server.join().unwrap();
            assert!(
                serde_json::from_slice::<Value>(&std::fs::read(&journal).unwrap()).unwrap()
                    == state
            );
        }
    }

    #[test]
    fn dot_discovery_requires_the_selected_resource_and_issuer() {
        use std::{
            io::{BufRead, BufReader, Write},
            net::TcpListener,
        };
        let issuer = "https://fixture.cloudflareaccess.com";
        for (status, metadata_path, resource_path, response_issuer, ready) in [
            (
                401,
                "/.well-known/oauth-protected-resource/dot/mcp",
                "/dot/mcp",
                issuer,
                true,
            ),
            (
                401,
                "/.well-known/cloudflare-access-protected-resource/dot/mcp",
                "/dot/mcp",
                issuer,
                true,
            ),
            (
                200,
                "/.well-known/oauth-protected-resource/dot/mcp",
                "/dot/mcp",
                issuer,
                false,
            ),
            (
                401,
                "/.well-known/oauth-protected-resource/codex/mcp",
                "/dot/mcp",
                issuer,
                false,
            ),
            (
                401,
                "/.well-known/oauth-protected-resource/dot/mcp",
                "/codex/mcp",
                issuer,
                false,
            ),
            (
                401,
                "/.well-known/oauth-protected-resource/dot/mcp",
                "/dot/mcp",
                "https://other.cloudflareaccess.com",
                false,
            ),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let origin = format!("http://{}", listener.local_addr().unwrap());
            let url = Url::parse(&format!("{origin}/dot/mcp")).unwrap();
            let server = std::thread::spawn(move || {
                let mut exchanges = vec![(
                    "POST /dot/mcp HTTP/1.1".to_owned(),
                    format!(
                        "HTTP/1.1 {status} Response\r\nWWW-Authenticate: Bearer resource_metadata=\"{origin}{metadata_path}\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    ),
                )];
                if status == 401 && metadata_path.ends_with("/dot/mcp") {
                    let body = json!({"resource":format!("{origin}{resource_path}"),"authorization_servers":[response_issuer]});
                    exchanges.push((
                        format!("GET {metadata_path} HTTP/1.1"),
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.to_string().len()),
                    ));
                }
                for (request_line, response) in exchanges {
                    let (mut stream, _) = listener.accept().unwrap();
                    stream
                        .set_read_timeout(Some(Duration::from_secs(2)))
                        .unwrap();
                    let mut reader = BufReader::new(&mut stream);
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    assert_eq!(line.trim_end(), request_line);
                    let mut length = 0;
                    loop {
                        line.clear();
                        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                        if line == "\r\n" {
                            break;
                        }
                        let (name, value) = line.split_once(':').unwrap();
                        assert!(!name.eq_ignore_ascii_case("authorization"));
                        if name.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    reader.read_exact(&mut vec![0; length]).unwrap();
                    stream.write_all(response.as_bytes()).unwrap();
                }
            });
            assert_eq!(dot_oauth_discovery(&url, issuer), ready);
            server.join().unwrap();
        }
    }

    #[test]
    fn owner_ingress_must_match_the_selected_https_path_exactly() {
        let route = "/muse/mcp";
        assert!(endpoint("https://fixture.example/muse/mcp", route).is_some());
        for url in [
            "http://fixture.example/muse/mcp",
            "https://fixture.example",
            "https://fixture.example/grok/mcp",
            "https://fixture.example/muse/mcp/",
            "https://fixture.example/muse/mcp?x=1",
            "https://user@fixture.example/muse/mcp",
            "https://fixture.example:444/muse/mcp",
            "https://fixture.example/muse/../muse/mcp",
        ] {
            assert!(endpoint(url, route).is_none(), "{url}");
        }
    }
}
#[cfg(test)]
mod pairing_route_tests {
    use super::pairing_route_available;

    #[test]
    fn accepts_structured_denial_only() {
        use std::{io::Read, io::Write, net::TcpListener};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 256];
            let _ = stream.read(&mut buf);
            let body = r#"{"error":{"code":"pairing_denied"}}"#;
            write!(
                stream,
                "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        assert!(pairing_route_available(&origin, "/muse/pair"));
        server.join().unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 256];
            let _ = stream.read(&mut buf);
            let body = "not found";
            write!(
                stream,
                "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        assert!(!pairing_route_available(&origin, "/muse/pair"));
        server.join().unwrap();
    }
}
