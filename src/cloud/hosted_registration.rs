//! Local HTTP client for the hosted registration service.
use crate::hosted_origin::{OriginLayout, UnixOrigin};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone)]
pub struct Registration {
    pub installation_id: String,
    pub public_url: String,
    pub login_url: String,
    pub expires_at: String,
    pub(crate) notify_supported: Option<bool>,
}

impl std::fmt::Debug for Registration {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Registration")
            .field("installation_id", &self.installation_id)
            .field("login_url", &"[private handoff]")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Deserialize)]
struct BeginResponse {
    installation_id: String,
    public_url: String,
    login_url: String,
    expires_at: String,
    notify_supported: Option<bool>,
}

#[derive(Deserialize)]
pub(crate) struct StatusResponse {
    pub(crate) state: String,
    pub(crate) lifecycle: Option<String>,
    pub(crate) public_url: String,
}

#[derive(Deserialize)]
struct FinishResponse {
    state: String,
    public_url: String,
    connector_token: String,
}

/// Scope returned under the same installation proof as the connector credential.
#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct OriginDescriptor {
    kind: String,
    nonce: String,
    pub(crate) hub_port: u16,
    pub(crate) mcp_paths: Vec<String>,
}

impl OriginDescriptor {
    pub(crate) fn validate(
        &self,
        expected: &UnixOrigin,
        inactive_routes: &[String],
    ) -> Result<(), String> {
        let mut unique = std::collections::HashSet::new();
        // The registrar must answer in the layout this client asked for.
        if self.kind != expected.kind()
            || self.nonce != expected.nonce()
            || self.hub_port == 0
            || !self.mcp_paths.iter().chain(inactive_routes).all(|route| {
                p_999k::mailbox_catalog::valid_mcp_route(route)
                    && !matches!(route.as_str(), "/receiver/mcp" | "/admin/mcp" | "/rpc/mcp")
                    && unique.insert(route)
            })
        {
            return Err("hosted Unix origin binding changed or is unsafe".into());
        }
        Ok(())
    }

    pub(crate) fn same_origin(&self, previous: &Self) -> bool {
        self.kind == previous.kind
            && self.nonce == previous.nonce
            && self.hub_port == previous.hub_port
    }

    pub(crate) fn origin(&self) -> Result<UnixOrigin, String> {
        // The saved kind decides the directory, so an installation made by 0.3.18
        // keeps its old socket path and the local and remote ingress agree.
        let origin =
            UnixOrigin::parse_kind(&self.kind, &self.nonce).ok_or("invalid hosted Unix origin")?;
        self.validate(&origin, &[])?;
        Ok(origin)
    }
}

pub(crate) use crate::hosted_origin::HostedDotOauth;

#[derive(Deserialize)]
pub(crate) struct FinishUnixResponse {
    state: String,
    pub(crate) public_url: String,
    pub(crate) connector_token: String,
    pub(crate) origin: OriginDescriptor,
    #[serde(default)]
    pub(crate) inactive_routes: Vec<String>,
    pub(crate) dot_oauth: Option<HostedDotOauth>,
}

/// Ask for the current layout. Before the rename, a registrar rejected any kind but
/// `unix_v1` while validating the body, before it changed any state. The same
/// answer comes from an installation that is pinned to the older layout. In both
/// cases retry the same origin once in the layout that registrar can serve.
pub(crate) fn finish_unix(
    base: &str,
    id: &str,
    proof: &str,
    origin: &UnixOrigin,
    routes: Option<&[&str]>,
) -> Result<FinishUnixResponse, String> {
    match finish_unix_as(base, id, proof, origin, routes) {
        Err(reason) if reason == "http_400" && origin.layout() == OriginLayout::Current => {
            finish_unix_as(base, id, proof, &origin.legacy(), routes)
        }
        result => result,
    }
}

fn finish_unix_as(
    base: &str,
    id: &str,
    proof: &str,
    origin: &UnixOrigin,
    routes: Option<&[&str]>,
) -> Result<FinishUnixResponse, String> {
    if !uuid::Uuid::parse_str(id).is_ok_and(|parsed| parsed.to_string() == id) {
        return Err("invalid_installation_id".into());
    }
    let mut payload = json!({"kind":origin.kind(), "nonce":origin.nonce()});
    if let Some(routes) = routes {
        payload["routes"] = json!(routes);
    }
    let response = client()
        .post(format!(
            "{}/v1/enrollments/{id}/finish-unix",
            base.trim_end_matches('/')
        ))
        .bearer_auth(proof)
        .json(&payload)
        .send()
        .map_err(|_| "registration_service_unavailable".to_owned())?;
    let status = response.status();
    let body = read_body(response)?;
    if !status.is_success() {
        return Err(map_error(status, &body));
    }
    let mut value: serde_json::Value =
        serde_json::from_str(&body).map_err(|_| "invalid hosted Unix finish response")?;
    // Older providers may include Dot's binding when a different peer is selected.
    let accepts_dot = match routes {
        Some(selected) => selected.contains(&"/dot/mcp"),
        None => value["origin"]["mcp_paths"] == json!(["/dot/mcp"]),
    };
    if !accepts_dot && let Some(fields) = value.as_object_mut() {
        fields.remove("dot_oauth");
    }
    let response: FinishUnixResponse =
        serde_json::from_value(value).map_err(|_| "invalid hosted Unix finish response")?;
    if response.state != "ready" {
        return Err("unexpected_state".into());
    }
    response
        .origin
        .validate(origin, &response.inactive_routes)?;
    if routes.is_none()
        && (response.origin.mcp_paths.is_empty() || !response.inactive_routes.is_empty())
    {
        return Err("hosted Unix origin binding changed or is unsafe".into());
    }
    if response.dot_oauth.as_ref().is_some_and(|oauth| {
        !oauth.valid()
            || !response
                .origin
                .mcp_paths
                .iter()
                .any(|path| path == "/dot/mcp")
    }) {
        return Err("invalid hosted Dot OAuth binding".into());
    }
    Ok(response)
}

fn client() -> reqwest::blocking::Client {
    reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("http client")
}

fn read_body(response: reqwest::blocking::Response) -> Result<String, String> {
    use std::io::Read;
    const LIMIT: u64 = 16 * 1024;
    let mut body = String::new();
    response
        .take(LIMIT + 1)
        .read_to_string(&mut body)
        .map_err(|_| "registration_service_unavailable".to_owned())?;
    if body.len() as u64 > LIMIT {
        return Err("invalid registration response".into());
    }
    Ok(body)
}

fn map_error(status: reqwest::StatusCode, body: &str) -> String {
    let value = serde_json::from_str::<serde_json::Value>(body).ok();
    match (
        status.as_u16(),
        value.as_ref().and_then(|v| v["error"].as_str()),
    ) {
        (400, Some("route_withdrawn")) => return "route_withdrawn".into(),
        (410, Some("registration_expired")) => return "registration_expired".into(),
        (410, Some("registration_revoked")) => return "registration_revoked".into(),
        (409, Some("login_pending")) => return "login_pending".into(),
        (409, Some("active_hosted_address")) => return "active_hosted_address".into(),
        (503, Some("hosted_capacity")) => return "hosted_capacity".into(),
        _ => {}
    }
    format!("http_{}", status.as_u16())
}

pub fn begin(
    base_url: &str,
    request_id: &str,
    user_code: &str,
    proof: &str,
) -> Result<Registration, String> {
    let url = format!("{}/v1/enrollments", base_url.trim_end_matches('/'));
    let resp = client()
        .post(&url)
        .header("Authorization", format!("Bearer {}", proof))
        .json(&json!({ "request_id": request_id, "user_code": user_code }))
        .send()
        .map_err(|_| "registration_service_unavailable".to_owned())?;
    let status = resp.status();
    let body = read_body(resp)?;
    if !status.is_success() {
        return Err(map_error(status, &body));
    }
    let parsed: BeginResponse =
        serde_json::from_str(&body).map_err(|_| "registration_service_unavailable".to_owned())?;
    Ok(Registration {
        installation_id: parsed.installation_id,
        public_url: parsed.public_url,
        login_url: parsed.login_url,
        expires_at: parsed.expires_at,
        notify_supported: parsed.notify_supported,
    })
}

pub fn status(
    base_url: &str,
    installation_id: &str,
    proof: &str,
) -> Result<StatusResponse, String> {
    // Validate installation_id to prevent path injection.
    if uuid::Uuid::parse_str(installation_id).is_err() {
        return Err("invalid_installation_id".to_string());
    }
    let url = format!(
        "{}/v1/enrollments/{}",
        base_url.trim_end_matches('/'),
        installation_id
    );
    let resp = client()
        .get(&url)
        .header("Authorization", format!("Bearer {}", proof))
        .send()
        .map_err(|_| "registration_service_unavailable".to_owned())?;
    let status = resp.status();
    let body = read_body(resp)?;
    if !status.is_success() {
        return Err(map_error(status, &body));
    }
    let parsed: StatusResponse =
        serde_json::from_str(&body).map_err(|_| "registration_service_unavailable".to_owned())?;
    Ok(parsed)
}

pub fn finish(
    base_url: &str,
    installation_id: &str,
    proof: &str,
) -> Result<(String, String), String> {
    // Validate installation_id to prevent path injection.
    if uuid::Uuid::parse_str(installation_id).is_err() {
        return Err("invalid_installation_id".to_string());
    }
    let url = format!(
        "{}/v1/enrollments/{}/finish",
        base_url.trim_end_matches('/'),
        installation_id
    );
    let resp = client()
        .post(&url)
        .header("Authorization", format!("Bearer {}", proof))
        .send()
        .map_err(|_| "registration_service_unavailable".to_owned())?;
    let status = resp.status();
    let body = read_body(resp)?;
    if !status.is_success() {
        return Err(map_error(status, &body));
    }
    let parsed: FinishResponse =
        serde_json::from_str(&body).map_err(|_| "registration_service_unavailable".to_owned())?;
    if parsed.state != "ready" {
        return Err("unexpected_state".to_string());
    }
    Ok((parsed.public_url, parsed.connector_token))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    fn mock_server(response: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
            }
        });
        format!("http://{}", addr)
    }

    #[test]
    fn begin_parses_fixture_shape() {
        let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nCache-Control: no-store\r\n\r\n{\"installation_id\":\"11111111-1111-4111-8111-111111111111\",\"public_url\":\"https://u-fixture.example.com\",\"login_url\":\"https://init.example.com/register/11111111-1111-4111-8111-111111111111\",\"expires_at\":\"2030-01-01T00:15:00Z\"}";
        let base = mock_server(resp);
        let reg = begin(&base, "req-1", "CODE", "proof").unwrap();
        assert_eq!(reg.installation_id, "11111111-1111-4111-8111-111111111111");
        assert_eq!(reg.public_url, "https://u-fixture.example.com");
    }

    #[test]
    fn status_returns_state() {
        let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"state\":\"approved\",\"public_url\":\"https://u-fixture.example.com\"}";
        let base = mock_server(resp);
        // Need installation_id in URL; mock ignores path.
        let state = status(&base, "11111111-1111-4111-8111-111111111111", "proof").unwrap();
        assert_eq!(state.state, "approved");
    }

    #[test]
    fn finish_returns_token() {
        let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"state\":\"ready\",\"public_url\":\"https://u-fixture.example.com\",\"connector_token\":\"tok-123\"}";
        let base = mock_server(resp);
        let (url, token) = finish(&base, "11111111-1111-4111-8111-111111111111", "proof").unwrap();
        assert_eq!(url, "https://u-fixture.example.com");
        assert_eq!(token, "tok-123");
    }

    /// Serve each response in turn and report the JSON body of every request.
    fn scripted(
        responses: Vec<(u16, serde_json::Value)>,
    ) -> (String, thread::JoinHandle<Vec<serde_json::Value>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let mut bodies = Vec::new();
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut data = Vec::new();
                let mut chunk = [0u8; 4096];
                let end = loop {
                    let read = stream.read(&mut chunk).unwrap();
                    data.extend_from_slice(&chunk[..read]);
                    if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        break at + 4;
                    }
                };
                let head = String::from_utf8_lossy(&data[..end]).to_lowercase();
                let length: usize = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length:"))
                    .map_or(0, |value| value.trim().parse().unwrap());
                while data.len() < end + length {
                    let read = stream.read(&mut chunk).unwrap();
                    data.extend_from_slice(&chunk[..read]);
                }
                bodies.push(serde_json::from_slice(&data[end..end + length]).unwrap());
                let text = body.to_string();
                write!(
                    stream,
                    "HTTP/1.1 {status} fixture\r\nContent-Length: {}\r\nConnection: close\r\nContent-Type: application/json\r\n\r\n{text}",
                    text.len()
                )
                .unwrap();
            }
            bodies
        });
        (base, server)
    }

    const NONCE: &str = "0123456789abcdef0123456789abcdef";
    const INSTALLATION: &str = "11111111-1111-4111-8111-111111111111";

    fn ready(kind: &str) -> serde_json::Value {
        json!({"state":"ready","public_url":"https://u-fixture.example.com","connector_token":"fixture",
            "origin":{"kind":kind,"nonce":NONCE,"hub_port":54843,"mcp_paths":["/muse/mcp"]}})
    }

    #[test]
    fn a_new_client_asks_for_unix_v2_first() {
        let (base, server) = scripted(vec![(200, ready("unix_v2"))]);
        let current = UnixOrigin::parse(NONCE).unwrap();
        let response = finish_unix(&base, INSTALLATION, "proof", &current, None).unwrap();
        assert_eq!(
            server.join().unwrap(),
            [json!({"kind":"unix_v2","nonce":NONCE})]
        );
        let origin = response.origin.origin().unwrap();
        assert_eq!(
            origin.socket_path(),
            format!("/private/tmp/p999k-{NONCE}/hub.sock")
        );
    }

    #[test]
    fn a_registrar_that_predates_unix_v2_gets_one_unix_v1_retry_and_keeps_the_old_directory() {
        // The deployed registrar rejects an unknown kind while it validates the body,
        // so nothing was changed by the first request.
        let (base, server) = scripted(vec![
            (400, json!({"error":"invalid_request"})),
            (200, ready("unix_v1")),
        ]);
        let current = UnixOrigin::parse(NONCE).unwrap();
        let response = finish_unix(&base, INSTALLATION, "proof", &current, None).unwrap();
        assert_eq!(
            server.join().unwrap(),
            [
                json!({"kind":"unix_v2","nonce":NONCE}),
                json!({"kind":"unix_v1","nonce":NONCE})
            ]
        );
        // The descriptor names the layout. Local custody follows it, and so does the ingress.
        let origin = response.origin.origin().unwrap();
        assert_eq!(
            origin.socket_path(),
            format!("/private/tmp/pmq-{NONCE}/hub.sock")
        );
    }

    #[test]
    fn only_a_rejected_new_layout_is_retried_and_only_once() {
        // A legacy origin, a transient failure and a second rejection are never retried.
        for (origin, responses, requests) in [
            (
                UnixOrigin::parse_kind("unix_v1", NONCE).unwrap(),
                vec![(400, json!({"error":"invalid_request"}))],
                1,
            ),
            (
                UnixOrigin::parse(NONCE).unwrap(),
                vec![(503, json!({"error":"temporarily_unavailable"}))],
                1,
            ),
            (
                UnixOrigin::parse(NONCE).unwrap(),
                vec![(410, json!({"error":"registration_revoked"}))],
                1,
            ),
            (
                UnixOrigin::parse(NONCE).unwrap(),
                vec![
                    (400, json!({"error":"invalid_request"})),
                    (400, json!({"error":"invalid_request"})),
                ],
                2,
            ),
        ] {
            let (base, server) = scripted(responses);
            assert!(finish_unix(&base, INSTALLATION, "proof", &origin, None).is_err());
            assert_eq!(server.join().unwrap().len(), requests);
        }
    }

    #[test]
    fn a_registrar_cannot_answer_in_another_layout_than_the_one_requested() {
        for (asked, answered) in [("unix_v1", "unix_v2"), ("unix_v2", "unix_v1")] {
            let (base, server) = scripted(vec![(200, ready(answered))]);
            let origin = UnixOrigin::parse_kind(asked, NONCE).unwrap();
            assert_eq!(
                finish_unix(&base, INSTALLATION, "proof", &origin, None).err(),
                Some("hosted Unix origin binding changed or is unsafe".into())
            );
            server.join().unwrap();
        }
    }

    #[test]
    fn maps_login_pending() {
        let resp = "HTTP/1.1 409 Conflict\r\nContent-Type: application/json\r\n\r\n{\"error\":\"login_pending\"}";
        let base = mock_server(resp);
        let err = begin(&base, "req-1", "CODE", "proof").unwrap_err();
        assert_eq!(err, "login_pending");
    }
}
