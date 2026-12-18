use super::*;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const ACCOUNT: &str = "11111111111111111111111111111111";
const ZONE: &str = "22222222222222222222222222222222";
const ZONE_NAME: &str = "example.test";
const ID: &str = "bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb";
const DNS_ID: &str = "33333333333333333333333333333333";
const HOST: &str = "pilot.example.test";
const INSTALLATION: &str = "aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa";
const API: &str = "synthetic-test-management-token";
const CONNECTOR: &str = "synthetic-test-connector-token";
const DOT_ACCESS_ID: &str = "dddddddd-dddd-4ddd-dddd-dddddddddddd";

fn installation() -> Uuid {
    Uuid::parse_str(INSTALLATION).unwrap()
}

fn tunnel() -> serde_json::Value {
    tunnel_as(ResourceNames::Current)
}

fn tunnel_as(names: ResourceNames) -> serde_json::Value {
    json!({"id":ID, "name":names.tunnel(installation()),
           "account_tag":ACCOUNT,"config_src":"cloudflare"})
}

fn dns(comment: &str) -> serde_json::Value {
    json!({"id":DNS_ID,"type":"CNAME","name":HOST,
           "content":format!("{ID}.cfargotunnel.com"),"proxied":true,"comment":comment})
}

fn marker() -> String {
    ResourceNames::Current.marker(installation())
}

fn marker_as(names: ResourceNames) -> String {
    names.marker(installation())
}

struct Step {
    method: &'static str,
    path: String,
    status: u16,
    result: serde_json::Value,
    payload: Option<serde_json::Value>,
    result_info: Option<serde_json::Value>,
    drop_response: bool,
}

impl Step {
    fn result(method: &'static str, path: String, result: serde_json::Value) -> Self {
        Self {
            method,
            path,
            status: 200,
            result,
            payload: None,
            result_info: None,
            drop_response: false,
        }
    }

    fn for_installation(self, operator: &crate::Operator, id: Uuid) -> Self {
        let replace = |value: &str| {
            value
                .replace(ACCOUNT, &operator.account_id)
                .replace(ZONE, &operator.zone_id)
                .replace(INSTALLATION, &id.to_string())
                .replace(HOST, &operator.hostname(id))
        };
        let replace_json =
            |value: serde_json::Value| serde_json::from_str(&replace(&value.to_string())).unwrap();
        Self {
            path: replace(&self.path),
            result: replace_json(self.result),
            payload: self.payload.map(replace_json),
            ..self
        }
    }

    fn body(mut self, payload: serde_json::Value) -> Self {
        self.payload = Some(payload);
        self
    }

    fn status(mut self, status: u16) -> Self {
        self.status = status;
        self
    }
}

fn dns_path() -> String {
    format!("/client/v4/zones/{ZONE}/dns_records")
}

fn tunnels_path() -> String {
    format!("/client/v4/accounts/{ACCOUNT}/cfd_tunnel")
}

fn dot_access_step(method: &'static str) -> Step {
    let domain = format!("{HOST}/dot/mcp");
    Step::result(
        method,
        format!("/client/v4/accounts/{ACCOUNT}/access/apps/{DOT_ACCESS_ID}"),
        json!({
            "id": DOT_ACCESS_ID, "type": "self_hosted", "domain": domain,
            "self_hosted_domains": [domain], "destinations": [{"uri":domain}],
            "oauth_configuration": {"enabled":true},
        }),
    )
}

fn lookup_dns(result: serde_json::Value) -> Step {
    Step::result(
        "GET",
        format!("{}?name.exact={HOST}&page=1&per_page=100", dns_path()),
        result,
    )
}

fn lookup_tunnel(result: serde_json::Value) -> Step {
    lookup_tunnel_as(ResourceNames::Current, result)
}

/// The second lookup that finds a tunnel made before the rename.
fn lookup_legacy_tunnel(result: serde_json::Value) -> Step {
    lookup_tunnel_as(ResourceNames::Legacy, result)
}

fn lookup_tunnel_as(names: ResourceNames, result: serde_json::Value) -> Step {
    Step::result(
        "GET",
        format!(
            "{}?name={}&is_deleted=false&page=1&per_page=100",
            tunnels_path(),
            names.tunnel(installation()),
        ),
        result,
    )
}

fn create_tunnel() -> Step {
    Step::result("POST", tunnels_path(), tunnel()).body(
        json!({"name":ResourceNames::Current.tunnel(installation()),"config_src":"cloudflare"}),
    )
}

fn configure() -> Step {
    Step::result(
        "PUT",
        format!("{}/{ID}/configurations", tunnels_path()),
        json!({}),
    )
    .body(json!({"config":{"ingress":[
        {"hostname":HOST,"path":"^/muse/mcp$","service":"http://127.0.0.1:54843",
         "originRequest":{"httpHostHeader":"127.0.0.1:54843"}},
        {"service":"http_status:404"}
    ]}}))
}

fn configure_unix(nonce: &str, paths: &[&str]) -> Step {
    let mut ingress: Vec<_> = paths
        .iter()
        .map(|path| {
            json!({
                "hostname": HOST, "path": format!("^{path}$"),
                "service": format!("unix:/private/tmp/p999k-{nonce}/hub.sock"),
                "originRequest": {"httpHostHeader": "127.0.0.1:54843"}
            })
        })
        .collect();
    ingress.push(json!({"service":"http_status:404"}));
    Step::result(
        "PUT",
        format!("{}/{ID}/configurations", tunnels_path()),
        json!({}),
    )
    .body(json!({"config":{"ingress": ingress}}))
}

fn zone_count(info: serde_json::Value) -> Step {
    Step {
        result_info: Some(info),
        ..Step::result("GET", format!("{}?per_page=1", dns_path()), json!([{}]))
    }
}

fn create_dns() -> Step {
    create_dns_as(ResourceNames::Current)
}

fn create_dns_as(names: ResourceNames) -> Step {
    Step::result("POST", dns_path(), dns(&marker_as(names))).body(json!({
        "type":"CNAME","name":HOST,"content":format!("{ID}.cfargotunnel.com"),
        "proxied":true,"ttl":1,"comment":marker_as(names)
    }))
}

fn get_token() -> Step {
    Step::result(
        "GET",
        format!("{}/{ID}/token", tunnels_path()),
        json!(CONNECTOR),
    )
}

async fn exchange(mut incoming: TcpStream, step: Step) {
    let mut data = Vec::new();
    let (header_end, body_len) = loop {
        if let Some(index) = data.windows(4).position(|b| b == b"\r\n\r\n") {
            let head = std::str::from_utf8(&data[..index]).unwrap();
            let mut lines = head.lines();
            let path = format!("{} {} HTTP/1.1", step.method, step.path);
            assert_eq!(lines.next(), Some(path.as_str()));
            let headers = lines
                .map(|line| line.split_once(':').unwrap())
                .map(|(name, value)| (name.to_ascii_lowercase(), value.trim()))
                .collect::<std::collections::HashMap<_, _>>();
            assert_eq!(
                headers.get("authorization"),
                Some(&format!("Bearer {API}").as_str())
            );
            let body_len = headers
                .get("content-length")
                .map_or(0, |len| len.parse().unwrap());
            break (index + 4, body_len);
        }
        assert!(data.len() < 8192);
        assert!(incoming.read_buf(&mut data).await.unwrap() > 0);
    };
    while data.len() < header_end + body_len {
        assert!(incoming.read_buf(&mut data).await.unwrap() > 0);
    }
    if let Some(expected) = step.payload {
        let actual: serde_json::Value =
            serde_json::from_slice(&data[header_end..header_end + body_len]).unwrap();
        assert_eq!(actual, expected);
    } else {
        assert_eq!(body_len, 0);
    }
    if step.drop_response {
        return;
    }
    let mut response = json!({"success":step.status==200,"result":step.result});
    if let Some(info) = step.result_info {
        response["result_info"] = info;
    } else if let Some(records) = response["result"].as_array() {
        response["result_info"] =
            json!({"page":1,"per_page":100,"count":records.len(),"total_count":2000});
    }
    let response = response.to_string();
    let bytes = format!(
        "HTTP/1.1 {} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
        step.status,
        response.len(),
    );
    incoming.write_all(bytes.as_bytes()).await.unwrap();
}

async fn fixture(steps: Vec<Step>) -> (CloudflareProvisioner, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut provider = CloudflareProvisioner::new(ACCOUNT, ZONE, ZONE_NAME, API).unwrap();
    provider.api = Url::parse(&format!(
        "http://{}/client/v4/",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let server = tokio::spawn(async move {
        for step in steps {
            tokio::time::timeout(Duration::from_secs(3), async {
                let (incoming, _) = listener.accept().await.unwrap();
                exchange(incoming, step).await;
            })
            .await
            .expect("did not receive the expected Cloudflare request");
        }
    });
    (provider, server)
}

#[tokio::test]
async fn reconciles_definite_and_uncertain_dns_outcomes_without_duplicate_creates() {
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
        create_tunnel(),
        get_token(),
        configure(),
        zone_count(json!({"total_count":199})),
        create_dns().status(429),
        lookup_dns(json!([])),
        lookup_tunnel(json!([tunnel()])),
        get_token(),
        configure(),
        zone_count(json!({"total_count":199})),
        create_dns().status(503),
        lookup_dns(json!([dns(&marker())])),
        lookup_tunnel(json!([tunnel()])),
        get_token(),
        configure(),
        lookup_dns(json!([dns(&marker())])),
        lookup_tunnel(json!([tunnel()])),
        get_token(),
        configure(),
    ])
    .await;

    let mut state = CloudflareResources::default();
    assert!(matches!(
        provider
            .provision(
                installation(),
                HOST,
                54843,
                &["/muse/mcp"],
                &mut state,
                |_| Ok(())
            )
            .await,
        Err(ProvisionError::Http(429))
    ));
    assert_eq!(state.tunnel, ResourceState::Known(ID.to_owned()));
    assert_eq!(state.dns_record, ResourceState::New);

    assert!(matches!(
        provider
            .provision(
                installation(),
                HOST,
                54843,
                &["/muse/mcp"],
                &mut state,
                |_| Ok(())
            )
            .await,
        Err(ProvisionError::Http(503))
    ));
    assert_eq!(state.dns_record, ResourceState::Attempted);

    for _ in 0..2 {
        let result = provider
            .provision(
                installation(),
                HOST,
                54843,
                &["/muse/mcp"],
                &mut state,
                |_| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(state.dns_record, ResourceState::Known(DNS_ID.to_owned()));
        assert_eq!(result.origin, format!("https://{HOST}"));
        assert_eq!(result.into_connector_token(), CONNECTOR);
    }
    server.await.unwrap();
}

#[tokio::test]
async fn refuses_dns_owned_by_a_different_installation_before_any_write() {
    let (provider, server) = fixture(vec![lookup_dns(json!([dns("another installation")]))]).await;
    let mut state = CloudflareResources::default();
    assert!(matches!(
        provider
            .provision(
                installation(),
                HOST,
                54843,
                &["/muse/mcp"],
                &mut state,
                |_| Ok(())
            )
            .await,
        Err(ProvisionError::Conflict)
    ));
    assert_eq!(state, CloudflareResources::default());
    server.await.unwrap();
}

#[tokio::test]
async fn keeps_an_unknown_tunnel_create_pending_when_the_list_is_empty() {
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
        create_tunnel().status(503),
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
    ])
    .await;
    let mut state = CloudflareResources::default();
    assert!(matches!(
        provider
            .provision(
                installation(),
                HOST,
                54843,
                &["/muse/mcp"],
                &mut state,
                |_| Ok(())
            )
            .await,
        Err(ProvisionError::Http(503))
    ));
    assert_eq!(state.tunnel, ResourceState::Attempted);
    assert!(matches!(
        provider
            .provision(
                installation(),
                HOST,
                54843,
                &["/muse/mcp"],
                &mut state,
                |_| Ok(())
            )
            .await,
        Err(ProvisionError::Uncertain)
    ));
    assert_eq!(state.tunnel, ResourceState::Attempted);
    server.await.unwrap();
}

#[tokio::test]
async fn never_creates_a_tunnel_without_saving_the_attempt() {
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
    ])
    .await;
    let mut state = CloudflareResources::default();
    assert!(matches!(
        provider
            .provision(
                installation(),
                HOST,
                54843,
                &["/muse/mcp"],
                &mut state,
                |next| {
                    assert_eq!(next.tunnel, ResourceState::Attempted);
                    Err(io::Error::other("fixture save failure"))
                }
            )
            .await,
        Err(ProvisionError::Persist)
    ));
    assert_eq!(state, CloudflareResources::default());
    server.await.unwrap();
}

#[tokio::test]
async fn invalid_addresses_or_non_mcp_paths_fail_before_provider_calls() {
    let (provider, server) = fixture(vec![]).await;
    for (host, route) in [
        ("one.two.example.test", "/muse/mcp"),
        ("pilot.example.net", "/muse/mcp"),
        (HOST, "/receiver"),
        (HOST, "/receiver/mcp"),
        (HOST, "/admin/mcp"),
        (HOST, "/muse/mcp.*"),
    ] {
        let mut resources = CloudflareResources::default();
        assert!(matches!(
            provider
                .provision(
                    installation(),
                    host,
                    54843,
                    &[route],
                    &mut resources,
                    |_| Ok(())
                )
                .await,
            Err(ProvisionError::Settings)
        ));
        assert_eq!(resources, CloudflareResources::default());
    }
    server.await.unwrap();
}

#[tokio::test]
async fn refuses_dns_creation_at_quota_or_with_invalid_count() {
    let limit = 7;
    for info in [
        json!({"total_count":7}),
        json!({"total_count":8}),
        json!({}),
        json!({"total_count":"unknown"}),
    ] {
        let expected_count = info["total_count"].as_u64();
        let (mut provider, server) = fixture(vec![
            lookup_dns(json!([])),
            lookup_tunnel(json!([])),
            lookup_legacy_tunnel(json!([])),
            create_tunnel(),
            get_token(),
            configure(),
            zone_count(info),
        ])
        .await;
        provider.max_dns_records = limit;
        let mut state = CloudflareResources::default();
        let result = provider
            .provision(
                installation(),
                HOST,
                54843,
                &["/muse/mcp"],
                &mut state,
                |_| Ok(()),
            )
            .await;
        match expected_count {
            Some(expected) => assert!(
                matches!(result, Err(ProvisionError::DnsQuotaExceeded { count, limit: 7 }) if count as u64 == expected)
            ),
            None => assert!(matches!(result, Err(ProvisionError::Response))),
        }
        assert_eq!(state.dns_record, ResourceState::New);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn provisions_with_one_record_left_and_reprovisions_at_quota() {
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
        create_tunnel(),
        get_token(),
        configure(),
        zone_count(json!({"total_count":199})),
        create_dns(),
        Step {
            result_info: Some(json!({"per_page":100,"total_count":200})),
            ..lookup_dns(json!([dns(&marker())]))
        },
        lookup_tunnel(json!([tunnel()])),
        get_token(),
        configure(),
    ])
    .await;

    let mut state = CloudflareResources::default();
    let mut persisted = Vec::new();
    let result = provider
        .provision(
            installation(),
            HOST,
            54843,
            &["/muse/mcp"],
            &mut state,
            |next| {
                persisted.push(next.clone());
                Ok(())
            },
        )
        .await
        .unwrap();
    assert_eq!(persisted.len(), 4);
    assert_eq!(persisted[0].tunnel, ResourceState::Attempted);
    assert_eq!(persisted[1].tunnel, ResourceState::Known(ID.to_owned()));
    assert_eq!(persisted[2].dns_record, ResourceState::Attempted);
    assert_eq!(
        persisted[3].dns_record,
        ResourceState::Known(DNS_ID.to_owned())
    );
    assert_eq!(state, persisted[3]);
    assert_eq!(result.origin, format!("https://{HOST}"));
    assert_eq!(result.into_connector_token(), CONNECTOR);
    provider
        .provision(
            installation(),
            HOST,
            54843,
            &["/muse/mcp"],
            &mut state,
            |_| Ok(()),
        )
        .await
        .unwrap();
    server.await.unwrap();
}

#[path = "hosted_cloudflare_lifecycle_tests.rs"]
mod lifecycle_tests;

#[tokio::test]
async fn reserves_a_hostname_without_publishing_a_peer_route() {
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
        create_tunnel(),
        get_token(),
        configure().body(json!({"config":{"ingress":[{"service":"http_status:404"}]}})),
        zone_count(json!({"total_count":199})),
        create_dns(),
    ])
    .await;
    let reserved = provider
        .provision(
            installation(),
            HOST,
            54843,
            &[] as &[&str],
            &mut CloudflareResources::default(),
            |_| Ok(()),
        )
        .await
        .unwrap();
    assert_eq!(reserved.origin, format!("https://{HOST}"));
    server.await.unwrap();
}

#[tokio::test]
async fn publishes_explicit_paths_on_one_tunnel_and_keeps_default_denial() {
    let route = |path| {
        json!({"hostname":HOST,"path":path,"service":"http://127.0.0.1:54843",
               "originRequest":{"httpHostHeader":"127.0.0.1:54843"}})
    };
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
        create_tunnel(),
        get_token(),
        configure().body(json!({"config":{"ingress":[
            route("^/dot/mcp$"),
            route(r"^/\.well-known/oauth-protected-resource/dot/mcp$"),
            route("^/codex/mcp$"),
            route(r"^/\.well-known/oauth-protected-resource/codex/mcp$"),
            {"service":"http_status:404"}
        ]}})),
        zone_count(json!({"total_count":199})),
        create_dns(),
    ])
    .await;

    let result = provider
        .provision(
            installation(),
            HOST,
            54843,
            &["/dot/mcp", "/codex/mcp"],
            &mut CloudflareResources::default(),
            |_| Ok(()),
        )
        .await
        .unwrap();
    assert_eq!(result.origin, format!("https://{HOST}"));
    server.await.unwrap();
}

#[tokio::test]
async fn unix_ingress_uses_only_opaque_socket_and_deny_default() {
    use crate::hosted_origin::UnixOrigin;
    let origin = UnixOrigin::parse("0123456789abcdef0123456789abcdef").unwrap();
    let configure = Step::result(
        "PUT",
        format!("{}/{ID}/configurations", tunnels_path()),
        json!({}),
    )
    .body(json!({"config":{"ingress":[
        {"hostname":HOST,"path":"^/dot/mcp$",
         "service":"unix:/private/tmp/p999k-0123456789abcdef0123456789abcdef/hub.sock",
         "originRequest":{"httpHostHeader":"127.0.0.1:54843"}},
        {"hostname":HOST,"path":r"^/\.well-known/oauth-protected-resource/dot/mcp$",
         "service":"unix:/private/tmp/p999k-0123456789abcdef0123456789abcdef/hub.sock",
         "originRequest":{"httpHostHeader":"127.0.0.1:54843"}},
        {"hostname":HOST,"path":"^/muse/mcp$",
         "service":"unix:/private/tmp/p999k-0123456789abcdef0123456789abcdef/hub.sock",
         "originRequest":{"httpHostHeader":"127.0.0.1:54843"}},
        {"hostname":HOST,"path":"^/muse/pair$",
         "service":"unix:/private/tmp/p999k-0123456789abcdef0123456789abcdef/hub.sock",
         "originRequest":{"httpHostHeader":"127.0.0.1:54843"}},
        {"service":"http_status:404"}
    ]}}));
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
        create_tunnel(),
        get_token(),
        configure,
        zone_count(json!({"total_count":199})),
        create_dns(),
    ])
    .await;
    let mut resources = CloudflareResources::default();
    provider
        .provision_at(
            installation(),
            HOST,
            54843,
            Some(&origin),
            &["/dot/mcp", "/muse/mcp"],
            None,
            &mut resources,
            |_| Ok(()),
        )
        .await
        .unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn ingress_names_the_directory_of_the_requested_layout_and_verifies_a_live_legacy_rule() {
    use crate::hosted_origin::UnixOrigin;
    let nonce = "0123456789abcdef0123456789abcdef";
    for (kind, prefix) in [("unix_v1", "pmq-"), ("unix_v2", "p999k-")] {
        let origin = UnixOrigin::parse_kind(kind, nonce).unwrap();
        assert_eq!(
            origin.socket_path(),
            format!("/private/tmp/{prefix}{nonce}/hub.sock")
        );
        let rules = ingress_rules(HOST, 54843, Some(&origin), &["/muse/mcp"]);
        assert!(rules.iter().take(2).all(|rule| {
            rule["service"] == json!(format!("unix:/private/tmp/{prefix}{nonce}/hub.sock"))
        }));
        // Published rules are verified in the layout that was requested. The other layout
        // never matches, so an installation cannot silently move its directory.
        let live = Step::result(
            "GET",
            format!("{}/{ID}/configurations", tunnels_path()),
            json!({"config":{"ingress":rules}}),
        );
        let resources = CloudflareResources {
            tunnel: ResourceState::Known(ID.to_owned()),
            dns_record: ResourceState::Known(DNS_ID.to_owned()),
            selected_routes: Some(vec!["/muse/mcp".into()]),
            ..Default::default()
        };
        let other = if kind == "unix_v1" {
            UnixOrigin::parse_kind("unix_v2", nonce).unwrap()
        } else {
            origin.legacy()
        };
        let (provider, server) = fixture(vec![live]).await;
        let (_, published) = provider
            .published_routes(&resources, HOST, 54843, Some(&origin), &[])
            .await
            .unwrap();
        assert_eq!(published, ["/muse/mcp"]);
        server.await.unwrap();
        let (provider, server) = fixture(vec![Step::result(
            "GET",
            format!("{}/{ID}/configurations", tunnels_path()),
            json!({"config":{"ingress":ingress_rules(HOST, 54843, Some(&origin), &["/muse/mcp"])}}),
        )])
        .await;
        assert!(matches!(
            provider
                .published_routes(&resources, HOST, 54843, Some(&other), &[])
                .await,
            Err(ProvisionError::Conflict)
        ));
        server.await.unwrap();
    }
}

#[tokio::test]
async fn operator_reopens_sqlite_and_reconciles_a_lost_tunnel_create_response() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use http::StatusCode;

    let (home, operator) = crate::tests::fixture();
    let proof = URL_SAFE_NO_PAD.encode([7; 32]);
    let (status, initial) = crate::tests::call(
        &operator,
        Method::POST,
        "/v1/enrollments",
        &proof,
        Some(json!({"request_id": Uuid::new_v4().to_string(), "user_code": "A1B2C3D4"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let id = Uuid::parse_str(initial["installation_id"].as_str().unwrap()).unwrap();
    let now = crate::epoch_seconds().unwrap();
    operator
        .record(|registry| registry.approve_for_test(id, &proof, now))
        .unwrap();

    let mut lost_tunnel = create_tunnel();
    lost_tunnel.drop_response = true;
    let (provider, server) = fixture(
        vec![
            lookup_dns(json!([])),
            lookup_tunnel(json!([])),
            lookup_legacy_tunnel(json!([])),
            lost_tunnel,
            lookup_dns(json!([])),
            lookup_tunnel(json!([tunnel()])),
            get_token(),
            configure(),
            zone_count(json!({"total_count":199})),
            create_dns(),
            lookup_dns(json!([dns(&marker())])),
            lookup_tunnel(json!([tunnel()])),
            get_token(),
            configure(),
        ]
        .into_iter()
        .map(|step| step.for_installation(&operator, id))
        .collect(),
    )
    .await;
    let api = provider.api;
    // Use the same synthetic management token that the provider fixture expects.
    p_999k::private_file::replace_private(&home.path().join("cloudflare.key"), API.as_bytes())
        .unwrap();
    let mut operator = crate::Operator::from_home(home.path()).unwrap();
    operator.cloudflare.api = api.clone();
    let path = format!("/v1/enrollments/{id}/finish");
    let (status, _) = crate::tests::call(&operator, Method::POST, &path, &proof, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    for recovered in [false, true] {
        drop(operator);
        operator = crate::Operator::from_home(home.path()).unwrap();
        operator.cloudflare.api = api.clone();
        let record = operator
            .record(|registry| registry.get(id, &proof, crate::epoch_seconds().unwrap()))
            .unwrap();
        let checkpoint = operator
            .bound_resources(record.resources.as_deref())
            .unwrap();
        let expected = if recovered {
            CloudflareResources {
                tunnel: ResourceState::Known(ID.into()),
                dns_record: ResourceState::Known(DNS_ID.into()),
                selected_routes: None,
                pending_requests: Default::default(),
                withdrawn_pending_routes: Default::default(),
                pending_dot_oauth: None,
                pending_routes: Vec::new(),
                hub_port: Some(54843),
                dot_access_app: None,
                verified_dot_oauth: None,
            }
        } else {
            CloudflareResources {
                tunnel: ResourceState::Attempted,
                dns_record: ResourceState::New,
                selected_routes: None,
                pending_requests: Default::default(),
                withdrawn_pending_routes: Default::default(),
                pending_dot_oauth: None,
                pending_routes: Vec::new(),
                hub_port: Some(54843),
                dot_access_app: None,
                verified_dot_oauth: None,
            }
        };
        assert_eq!(checkpoint, expected);

        let (status, result) =
            crate::tests::call(&operator, Method::POST, &path, &proof, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["public_url"], initial["public_url"]);
        assert_eq!(result["connector_token"], CONNECTOR);
    }
    server.await.unwrap();
}

#[tokio::test]
async fn approved_reservation_attaches_peers_to_the_same_owned_tunnel() {
    use crate::tests::{call, fixture as operator_fixture};
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use http::StatusCode;

    let (home, mut operator) = operator_fixture();
    let proof = URL_SAFE_NO_PAD.encode([7; 32]);
    let (status, enrollment) = call(
        &operator,
        Method::POST,
        "/v1/enrollments",
        &proof,
        Some(json!({"request_id": Uuid::new_v4().to_string(), "user_code": "A1B2C3D4"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let id = Uuid::parse_str(enrollment["installation_id"].as_str().unwrap()).unwrap();
    let now = crate::epoch_seconds().unwrap();
    operator
        .record(|registry| registry.approve_for_test(id, &proof, now))
        .unwrap();
    let nonce = "0123456789abcdef0123456789abcdef";
    let configure = |paths: &[&str]| configure_unix(nonce, paths);
    let peers = [
        ("/muse/mcp", "/muse/pair"),
        ("/grok/mcp", "/grok/pair"),
        ("/instinct/mcp", "/instinct/pair"),
    ];
    let dot = [
        "/dot/mcp",
        r"/\.well-known/oauth-protected-resource/dot/mcp",
    ];
    let mut steps = vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
        create_tunnel(),
        get_token(),
        configure(&dot),
        zone_count(json!({"total_count":199})),
        create_dns().status(503),
        lookup_dns(json!([dns(&marker())])),
        lookup_tunnel(json!([tunnel()])),
        get_token(),
        configure(&[]),
    ];
    let mut ready_tunnel = tunnel();
    ready_tunnel["status"] = json!("healthy");
    steps.extend([
        Step::result("GET", format!("{}/{ID}", tunnels_path()), ready_tunnel),
        Step::result("GET", format!("{}/{DNS_ID}", dns_path()), dns(&marker())),
        dot_access_step("GET"),
    ]);
    let mut published = Vec::new();
    let ready = |steps: &mut Vec<Step>, access: Option<Step>, paths: &[&str], token: Step| {
        let received_token = token.status == 200;
        steps.extend(access);
        steps.extend([
            lookup_dns(json!([dns(&marker())])),
            lookup_tunnel(json!([tunnel()])),
            token,
        ]);
        if received_token {
            steps.push(configure(paths));
        }
    };
    let current = |paths: &[&str]| {
        let put = configure(paths);
        Step::result("GET", put.path, put.payload.unwrap())
    };
    for (mcp, pairing) in peers {
        steps.push(current(&published));
        published.extend([mcp, pairing]);
        ready(&mut steps, None, &published, get_token());
    }
    let with_dot = [published.as_slice(), &dot].concat();
    // An older tunnel can have a published Dot family before explicit client selection.
    steps.push(current(&with_dot));
    ready(&mut steps, None, &with_dot, get_token());
    steps.push(current(&with_dot));
    ready(
        &mut steps,
        Some(dot_access_step("GET")),
        &with_dot,
        get_token().status(503),
    );
    steps.push(current(&with_dot)); // Missing binding on explicit Dot setup.
    steps.push(current(&with_dot));
    ready(
        &mut steps,
        Some(dot_access_step("GET")),
        &with_dot,
        get_token(),
    );
    steps.push(current(&with_dot)); // Cumulative retry after losing the first Dot response.
    ready(&mut steps, None, &with_dot, get_token());
    let cue = ["/cue/mcp", "/cue/pair"];
    let all = [with_dot.as_slice(), &cue].concat();
    let without_dot = [published.as_slice(), &cue].concat();
    // Only Cue's reply is lost. Muse must be able to proceed after the registrar restarts.
    steps.push(current(&with_dot));
    ready(&mut steps, None, &all, get_token());
    steps.last_mut().unwrap().drop_response = true;
    steps.push(current(&all));
    ready(&mut steps, None, &all, get_token());
    steps.push(current(&all)); // Explicit Dot rejects damaged app ID locally.
    for _ in 0..3 {
        steps.push(current(&all));
        ready(&mut steps, None, &all, get_token());
    }
    let mut shared = dot_access_step("GET");
    shared.result["destinations"] = json!([{"uri":"other.example.test/dot/mcp"}]);
    steps.extend([current(&all), shared]); // Explicit Dot checks Access; Cue never does.
    steps.push(current(&all));
    ready(&mut steps, None, &all, get_token());
    steps.push(current(&all).status(503));
    steps.push(current(&all));
    ready(&mut steps, None, &without_dot, get_token()); // Operator withdraws Dot.
    steps.push(current(&without_dot));
    ready(&mut steps, None, &without_dot, get_token()); // Cumulative retry after reallow.
    let remaining = ["/muse/mcp", "/muse/pair", "/cue/mcp", "/cue/pair"];
    steps.push(current(&without_dot));
    ready(&mut steps, None, &remaining, get_token());
    steps.push(current(&remaining)); // Missing binding on explicit Dot repair.
    steps.push(current(&remaining));
    ready(&mut steps, None, &remaining, get_token());
    steps.push(current(&remaining));
    ready(
        &mut steps,
        Some(dot_access_step("GET")),
        &[&remaining[..2], &dot, &remaining[2..]].concat(),
        get_token(),
    );
    let restored = [&remaining[..2], &dot, &remaining[2..]].concat();
    for _ in 0..2 {
        steps.push(current(&restored));
        ready(&mut steps, None, &restored, get_token());
    }
    let (provider, server) = fixture(
        steps
            .into_iter()
            .map(|step| step.for_installation(&operator, id))
            .collect(),
    )
    .await;
    p_999k::private_file::replace_private(&home.path().join("cloudflare.key"), API.as_bytes())
        .unwrap();
    let settings = home.path().join("settings.json");
    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&settings).unwrap()).unwrap();
    let binding =
        json!({"issuer":"https://fixture.cloudflareaccess.com","audience":"a".repeat(64)});
    let rotated =
        json!({"issuer":"https://replacement.cloudflareaccess.com","audience":"b".repeat(64)});
    config["dot_oauth"] = binding.clone();
    p_999k::private_file::replace_private(&settings, &serde_json::to_vec(&config).unwrap())
        .unwrap();
    let open = || {
        let mut instance = crate::Operator::from_home(home.path()).unwrap();
        instance.cloudflare.api = provider.api.clone();
        instance.selectable_mcp_paths = peers.iter().map(|(mcp, _)| (*mcp).into()).collect();
        instance
            .selectable_mcp_paths
            .extend(["/dot/mcp".into(), "/cue/mcp".into()]);
        instance
    };
    operator = open();
    let endpoint = format!("/v1/enrollments/{id}/finish-unix");
    let payload = |routes: &[&str]| Some(json!({"kind":"unix_v2", "nonce":nonce, "routes":routes}));
    let finish = async |operator: &crate::Operator, routes: &[&str]| {
        call(operator, Method::POST, &endpoint, &proof, payload(routes)).await
    };
    let wrong_proof = URL_SAFE_NO_PAD.encode([8; 32]);
    assert_eq!(
        call(
            &operator,
            Method::POST,
            &endpoint,
            &wrong_proof,
            payload(&[])
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        finish(&operator, &["/admin/mcp"]).await.0,
        StatusCode::BAD_REQUEST
    );
    // An uncertain DNS create preserves the allocated resources. Dot still
    // requires a valid first enrollment after the registrar reopens.
    assert_eq!(
        finish(&operator, &["/dot/mcp"]).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    operator = open();
    operator.dot_oauth = None;
    assert_eq!(
        finish(&operator, &["/dot/mcp", "/cue/mcp"]).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    operator = open();
    let mut expected = Vec::new();
    let requested_routes = [None]
        .into_iter()
        .chain(peers.iter().map(|(mcp, _)| Some(*mcp)))
        .chain([None, Some("/dot/mcp"), Some("/cue/mcp"), Some("/cue/mcp")]);
    for (index, requested) in requested_routes.enumerate() {
        let requested: Vec<_> = requested.into_iter().collect();
        if requested.contains(&"/muse/mcp") {
            operator.selectable_mcp_paths.retain(|p| p != "/dot/mcp");
        }
        if requested.contains(&"/cue/mcp") && !expected.contains(&"/cue/mcp") {
            let set_tracking = |operator: &crate::Operator, app: &str, port: Option<u16>| {
                let snapshot = operator
                    .record(|reg| reg.lifecycle(id))
                    .unwrap()
                    .resources
                    .unwrap();
                let mut saved = operator.bound_resources(Some(&snapshot)).unwrap();
                saved.dot_access_app = Some(app.into());
                saved.hub_port = port;
                operator
                    .persist_route_resources(id, &saved, Some(&snapshot))
                    .unwrap();
            };
            set_tracking(&operator, "damaged-id", None);
            operator.hub_port = 54844;
            assert_eq!(
                finish(&operator, &["/cue/mcp"]).await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
            operator = open();
            operator.hub_port = 54844;
            let (status, retry) = finish(&operator, &["/muse/mcp"]).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(retry["origin"]["hub_port"], 54843);
            assert_eq!(
                retry["origin"]["mcp_paths"],
                json!([expected.as_slice(), &["/cue/mcp"]].concat())
            );
            assert_eq!(
                finish(&operator, &["/dot/mcp"]).await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
            let snapshot = operator
                .record(|reg| reg.lifecycle(id))
                .unwrap()
                .resources
                .unwrap();
            assert_eq!(
                operator.bound_resources(Some(&snapshot)).unwrap().hub_port,
                Some(54843)
            );
            set_tracking(&operator, DOT_ACCESS_ID, Some(54843));
        }
        if requested.contains(&"/cue/mcp") {
            operator.dot_oauth = if expected.contains(&"/cue/mcp") {
                Some(json!({"issuer":false}))
            } else {
                Some(rotated.clone())
            };
        }
        for route in &requested {
            if !expected.contains(route) {
                expected.push(*route);
            }
        }
        if requested.contains(&"/dot/mcp") {
            assert_eq!(
                finish(&operator, &["/dot/mcp", "/cue/mcp"]).await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
            operator = open();
            operator.dot_oauth = None;
            assert_eq!(
                finish(&operator, &expected).await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
            operator = open();
        }
        // 0.3.10 sends every route when adding Cue and on each retry.
        let wire_routes = if requested.contains(&"/cue/mcp") || requested.contains(&"/dot/mcp") {
            expected.as_slice()
        } else {
            requested.as_slice()
        };
        let (status, result) = finish(&operator, wire_routes).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["public_url"], enrollment["public_url"]);
        assert_eq!(result["connector_token"], CONNECTOR);
        assert_eq!(result["origin"]["nonce"], nonce);
        assert_eq!(result["origin"]["mcp_paths"], json!(expected));
        assert!(result.get("inactive_routes").is_none());
        assert_eq!(
            result.get("dot_oauth"),
            wire_routes.contains(&"/dot/mcp").then_some(&binding)
        );
        operator = open();
        if requested.contains(&"/dot/mcp") {
            operator.dot_oauth = Some(rotated.clone());
            let (status, replay) = finish(&operator, wire_routes).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(replay["dot_oauth"], binding);
            operator = open();
        }
        if index == 0 {
            operator.track_dot_access(id, DOT_ACCESS_ID).await.unwrap();
            operator = open();
        }
    }
    let (status, result) = finish(&operator, &expected).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["dot_oauth"], binding);
    assert_eq!(result["origin"]["mcp_paths"], json!(expected));
    assert!(result.get("inactive_routes").is_none());

    assert_eq!(
        finish(&operator, &["/dot/mcp"]).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let (status, result) = finish(&operator, &["/cue/mcp"]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["origin"]["mcp_paths"], json!(expected));
    assert!(result.get("inactive_routes").is_none());
    assert_eq!(
        finish(&operator, &expected).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    // A withdrawn route also cancels a verified but uncommitted binding rotation.
    let before = operator
        .record(|r| r.lifecycle(id))
        .unwrap()
        .resources
        .unwrap();
    let mut pending = operator.bound_resources(Some(&before)).unwrap();
    pending.pending_dot_oauth = serde_json::from_value(rotated.clone()).unwrap();
    operator
        .persist_route_resources(id, &pending, Some(&before))
        .unwrap();
    operator.selectable_mcp_paths.retain(|p| p != "/dot/mcp");
    for requested in [&["/cue/mcp"][..], expected.as_slice()] {
        let (status, result) = finish(&operator, requested).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["inactive_routes"], json!(["/dot/mcp"]));
        assert_eq!(
            result["origin"]["mcp_paths"],
            json!(["/muse/mcp", "/grok/mcp", "/instinct/mcp", "/cue/mcp"])
        );
        assert!(result.get("dot_oauth").is_none());
        operator = open();
        let row = operator.record(|r| r.lifecycle(id)).unwrap();
        assert!(
            operator
                .bound_resources(row.resources.as_deref())
                .unwrap()
                .pending_dot_oauth
                .is_none()
        );
    }
    operator
        .selectable_mcp_paths
        .retain(|p| p == "/cue/mcp" || p == "/muse/mcp");
    assert_eq!(
        finish(&operator, &["/cue/mcp", "/new/mcp"]).await.0,
        StatusCode::BAD_REQUEST
    );
    let (status, result) = finish(&operator, &expected).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        result["origin"]["mcp_paths"],
        json!(["/muse/mcp", "/cue/mcp"])
    );
    assert_eq!(
        result["inactive_routes"],
        json!(["/grok/mcp", "/instinct/mcp", "/dot/mcp"])
    );
    assert!(result.get("dot_oauth").is_none());

    operator = open();
    operator.dot_oauth = None;
    assert_eq!(
        finish(&operator, &["/dot/mcp"]).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    operator = open();
    let (status, result) = finish(&operator, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        result["origin"]["mcp_paths"],
        json!(["/muse/mcp", "/cue/mcp"])
    );
    assert_eq!(
        result["inactive_routes"],
        json!(["/grok/mcp", "/instinct/mcp", "/dot/mcp"])
    );
    operator.dot_oauth = Some(rotated.clone());
    let (status, result) = finish(&operator, &["/dot/mcp"]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        result["origin"]["mcp_paths"],
        json!(["/muse/mcp", "/dot/mcp", "/cue/mcp"])
    );
    assert_eq!(result["dot_oauth"], rotated);
    operator = open();
    let (status, replay) = finish(&operator, &expected).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replay["dot_oauth"], rotated);

    // Older installations have no verified binding snapshot to replay.
    let snapshot = operator
        .record(|reg| reg.lifecycle(id))
        .unwrap()
        .resources
        .unwrap();
    let mut old = operator.bound_resources(Some(&snapshot)).unwrap();
    old.verified_dot_oauth = None;
    operator
        .persist_route_resources(id, &old, Some(&snapshot))
        .unwrap();
    let (status, result) = finish(&operator, &expected).await;
    assert_eq!(status, StatusCode::OK);
    assert!(result.get("dot_oauth").is_none());
    assert_eq!(result["origin"]["mcp_paths"], replay["origin"]["mcp_paths"]);
    let legacy = format!("/v1/enrollments/{id}/finish");
    assert_eq!(
        call(&operator, Method::POST, &legacy, &proof, None).await.0,
        StatusCode::BAD_REQUEST
    );
    server.await.unwrap();
}

#[tokio::test]
async fn fixed_unix_registration_requires_its_implicit_tracked_dot_app() {
    use crate::hosted_origin::UnixOrigin;
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use http::StatusCode;

    let (_home, mut operator) = crate::tests::fixture();
    let proof = URL_SAFE_NO_PAD.encode([7; 32]);
    let now = crate::epoch_seconds().unwrap();
    let record = operator
        .record(|r| r.begin(Uuid::new_v4(), &proof, "A1B2C3D4", now))
        .unwrap();
    let id = record.id;
    let nonce = "0123456789abcdef0123456789abcdef";
    let origin = UnixOrigin::parse(nonce).unwrap();
    operator
        .record(|r| r.approve_for_test(id, &proof, now))
        .unwrap();
    operator
        .record(|r| r.bind_origin(id, &proof, now, Some(&origin)))
        .unwrap();
    let resources = CloudflareResources {
        tunnel: ResourceState::Known(ID.into()),
        dns_record: ResourceState::Known(DNS_ID.into()),
        selected_routes: None,
        pending_requests: Default::default(),
        withdrawn_pending_routes: Default::default(),
        pending_dot_oauth: None,
        pending_routes: Vec::new(),
        hub_port: None,
        dot_access_app: Some(DOT_ACCESS_ID.into()),
        verified_dot_oauth: None,
    };
    operator.persist_resources(id, &resources).unwrap();
    operator.record(|r| r.mark_ready(id, now, false)).unwrap();
    let current = || {
        let live = configure_unix(nonce, &["/muse/mcp", "/muse/pair"]);
        Step::result("GET", live.path, live.payload.unwrap())
    };
    let (provider, server) = fixture(
        [
            current(),
            dot_access_step("GET").status(404),
            current(),
            dot_access_step("GET"),
            lookup_dns(json!([dns(&marker())])),
            lookup_tunnel(json!([tunnel()])),
            get_token(),
            configure_unix(
                nonce,
                &[
                    "/muse/mcp",
                    "/muse/pair",
                    "/dot/mcp",
                    r"/\.well-known/oauth-protected-resource/dot/mcp",
                ],
            ),
        ]
        .into_iter()
        .map(|step| step.for_installation(&operator, id))
        .collect(),
    )
    .await;
    operator.hub_port = 54844;
    operator.cloudflare.api = provider.api;
    operator.cloudflare.authorization = provider.authorization;
    let path = format!("/v1/enrollments/{id}/finish-unix");
    let payload = Some(json!({"kind":"unix_v2","nonce":nonce}));
    assert_eq!(
        crate::tests::call(&operator, Method::POST, &path, &proof, payload.clone())
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let (status, result) =
        crate::tests::call(&operator, Method::POST, &path, &proof, payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["origin"]["mcp_paths"], json!(["/muse/mcp"]));
    assert!(result.get("inactive_routes").is_none());
    assert_eq!(result["origin"]["hub_port"], 54843);
    let row = operator.record(|r| r.lifecycle(id)).unwrap();
    assert_eq!(
        operator
            .bound_resources(row.resources.as_deref())
            .unwrap()
            .hub_port,
        Some(54843)
    );
    server.await.unwrap();
}

#[tokio::test]
async fn failed_dot_request_can_retry_after_other_cumulative_requests_succeed() {
    use crate::hosted_origin::UnixOrigin;
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use http::StatusCode;

    let (home, operator) = crate::tests::fixture();
    let proof = URL_SAFE_NO_PAD.encode([7; 32]);
    let now = crate::epoch_seconds().unwrap();
    let id = operator
        .record(|r| r.begin(Uuid::new_v4(), &proof, "B1C2D3E4", now))
        .unwrap()
        .id;
    let nonce = "0123456789abcdef0123456789abcdef";
    let origin = UnixOrigin::parse(nonce).unwrap();
    operator
        .record(|r| r.approve_for_test(id, &proof, now))
        .unwrap();
    operator
        .record(|r| r.bind_origin(id, &proof, now, Some(&origin)))
        .unwrap();
    let cue = "/cue/mcp";
    let dot = "/dot/mcp";
    let muse = "/muse/mcp";
    let grok = "/grok/mcp";
    let instinct = "/instinct/mcp";
    let cancelled = "/codex/mcp";
    operator
        .persist_resources(
            id,
            &CloudflareResources {
                tunnel: ResourceState::Known(ID.into()),
                dns_record: ResourceState::Known(DNS_ID.into()),
                // Old registrars could copy an absent pending peer into selected history.
                selected_routes: Some(vec![cue.into(), cancelled.into()]),
                pending_routes: vec![cancelled.into()],
                dot_access_app: Some(DOT_ACCESS_ID.into()),
                ..Default::default()
            },
        )
        .unwrap();
    operator.record(|r| r.mark_ready(id, now, false)).unwrap();
    let cue_rules = [cue, "/cue/pair"];
    let dot_rules = [dot, r"/\.well-known/oauth-protected-resource/dot/mcp"];
    let cue_dot = [&cue_rules[..], &dot_rules].concat();
    let cue_muse = [&cue_rules[..], &[muse, "/muse/pair"]].concat();
    let other_rules = [grok, "/grok/pair", instinct, "/instinct/pair"];
    let siblings = [&cue_muse[..], &other_rules].concat();
    let all = [&cue_dot[..], &[muse, "/muse/pair"], &other_rules].concat();
    let mut steps = Vec::new();
    for (before, after, verify_dot, status) in [
        (&cue_rules[..], &cue_dot[..], true, Some(503)),
        (&cue_rules, &cue_rules, false, Some(200)),
        (&cue_rules, &cue_rules, false, Some(200)),
        (&cue_rules, &cue_muse, false, Some(200)),
        (&cue_muse, &cue_muse, false, Some(200)),
        (&cue_muse, &siblings, false, Some(503)),
        (&cue_muse, &siblings, false, Some(200)),
        (&siblings, &all, true, Some(503)),
        (&all, &all, false, Some(200)),
        (&all, &all, false, None),
        (&all, &all, false, Some(200)),
        (&all, &all, false, Some(200)),
        // An old journal still needs verification after a sibling succeeds.
        (&all, &all, false, Some(200)),
        (&all, &all, false, None),
        (&all, &all, true, Some(200)),
    ] {
        let live = configure_unix(nonce, before);
        steps.push(Step::result("GET", live.path, live.payload.unwrap()));
        let Some(status) = status else {
            continue;
        };
        if verify_dot {
            steps.push(dot_access_step("GET"));
        }
        steps.extend([
            lookup_dns(json!([dns(&marker())])),
            lookup_tunnel(json!([tunnel()])),
            get_token(),
            configure_unix(nonce, after).status(status),
        ]);
    }
    let (provider, server) = fixture(
        steps
            .into_iter()
            .map(|step| step.for_installation(&operator, id))
            .collect(),
    )
    .await;
    let binding =
        json!({"issuer":"https://fixture.cloudflareaccess.com","audience":"a".repeat(64)});
    for (requested, status, active, inactive) in [
        (
            vec![cue, dot],
            StatusCode::SERVICE_UNAVAILABLE,
            vec![],
            vec![],
        ),
        (vec![cancelled], StatusCode::BAD_REQUEST, vec![], vec![]),
        (vec![cue, cancelled], StatusCode::OK, vec![cue], vec![]),
        (vec![cue], StatusCode::OK, vec![cue], vec![]),
        (
            vec![cue, dot, muse],
            StatusCode::OK,
            vec![cue, muse],
            vec![dot],
        ),
        (
            vec![muse, dot, cue],
            StatusCode::OK,
            vec![cue, muse],
            vec![dot],
        ),
        (
            vec![cue, dot, muse, grok, instinct],
            StatusCode::SERVICE_UNAVAILABLE,
            vec![],
            vec![],
        ),
        (
            vec![instinct, grok, muse, dot, cue],
            StatusCode::OK,
            vec![cue, muse, grok, instinct],
            vec![dot],
        ),
        // The provider applied this retry before reporting a failure. Muse can proceed
        // without consulting Dot, and the original request can recover its verified binding.
        (
            vec![cue, dot],
            StatusCode::SERVICE_UNAVAILABLE,
            vec![],
            vec![],
        ),
        (
            vec![muse],
            StatusCode::OK,
            vec![cue, dot, muse, grok, instinct],
            vec![],
        ),
        (vec![dot], StatusCode::SERVICE_UNAVAILABLE, vec![], vec![]),
        (
            vec![dot, cue],
            StatusCode::OK,
            vec![cue, dot, muse, grok, instinct],
            vec![],
        ),
        (
            vec![cue, dot],
            StatusCode::OK,
            vec![cue, dot, muse, grok, instinct],
            vec![],
        ),
    ] {
        let mut reopened = crate::Operator::from_home(home.path()).unwrap();
        reopened.cloudflare.api = provider.api.clone();
        reopened.cloudflare.authorization = provider.authorization.clone();
        reopened.selectable_mcp_paths = [cue, dot, muse, grok, instinct].map(str::to_string).into();
        if requested == [cue, cancelled] {
            reopened.selectable_mcp_paths.push(cancelled.into());
        }
        if requested != [dot] && requested != [dot, cue] && requested != [muse] {
            reopened.dot_oauth = Some(binding.clone());
        }
        let (actual, response) = crate::tests::call(
            &reopened,
            Method::POST,
            &format!("/v1/enrollments/{id}/finish-unix"),
            &proof,
            Some(json!({"kind":"unix_v2","nonce":nonce,"routes":requested})),
        )
        .await;
        assert_eq!(actual, status, "request {requested:?}");
        if status == StatusCode::BAD_REQUEST {
            assert_eq!(response["error"], "route_withdrawn");
        }
        if status.is_success() {
            assert_eq!(response["origin"]["mcp_paths"], json!(active));
            assert_eq!(
                response
                    .get("inactive_routes")
                    .cloned()
                    .unwrap_or(json!([])),
                json!(inactive)
            );
            assert_eq!(
                response.get("dot_oauth"),
                (active.contains(&dot) && requested.contains(&dot)).then_some(&binding)
            );
        }
    }
    let mut reopened = crate::Operator::from_home(home.path()).unwrap();
    reopened.cloudflare.api = provider.api.clone();
    reopened.cloudflare.authorization = provider.authorization.clone();
    reopened.selectable_mcp_paths = [cue, dot, muse, grok, instinct].map(str::to_string).into();
    reopened.dot_oauth = None;
    let before = reopened
        .record(|r| r.lifecycle(id))
        .unwrap()
        .resources
        .unwrap();
    let mut legacy = reopened.bound_resources(Some(&before)).unwrap();
    assert!(legacy.verified_dot_oauth.is_some() && legacy.pending_dot_oauth.is_none());
    legacy.pending_routes.push(dot.into());
    legacy
        .pending_requests
        .insert(dot.into(), [cue.into(), dot.into()].into());
    reopened
        .persist_route_resources(id, &legacy, Some(&before))
        .unwrap();
    let finish = async |operator: &crate::Operator, routes: &[&str]| {
        crate::tests::call(
            operator,
            Method::POST,
            &format!("/v1/enrollments/{id}/finish-unix"),
            &proof,
            Some(json!({"kind":"unix_v2","nonce":nonce,"routes":routes})),
        )
        .await
    };
    assert_eq!(finish(&reopened, &[muse]).await.0, StatusCode::OK);
    assert_eq!(
        finish(&reopened, &[cue, dot]).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let current =
        json!({"issuer":"https://replacement.cloudflareaccess.com","audience":"b".repeat(64)});
    reopened.dot_oauth = Some(current.clone());
    let (status, response) = finish(&reopened, &[cue, dot]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["dot_oauth"], current);
    server.await.unwrap();
}

async fn provision_once(
    provider: &CloudflareProvisioner,
    state: &mut CloudflareResources,
) -> Result<ProvisionedTunnel, ProvisionError> {
    provider
        .provision(installation(), HOST, 54843, &["/muse/mcp"], state, |_| {
            Ok(())
        })
        .await
}

#[tokio::test]
async fn a_new_installation_creates_only_the_current_names() {
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
        create_tunnel(),
        get_token(),
        configure(),
        zone_count(json!({"total_count":10})),
        create_dns_as(ResourceNames::Current),
    ])
    .await;
    let mut state = CloudflareResources::default();
    provision_once(&provider, &mut state).await.unwrap();
    assert_eq!(state.tunnel, ResourceState::Known(ID.to_owned()));
    assert_eq!(state.dns_record, ResourceState::Known(DNS_ID.to_owned()));
    assert_eq!(
        ResourceNames::Current.tunnel(installation()),
        format!("p-999k-{INSTALLATION}")
    );
    assert_eq!(marker(), format!("p-999k installation {INSTALLATION}"));
    server.await.unwrap();
}

#[tokio::test]
async fn a_legacy_installation_is_reused_and_retried_without_a_second_resource() {
    let legacy = ResourceNames::Legacy;
    let saved = || CloudflareResources {
        tunnel: ResourceState::Known(ID.to_owned()),
        dns_record: ResourceState::Known(DNS_ID.to_owned()),
        ..Default::default()
    };
    // Reuse and a retry. Neither writes anything but the idempotent ingress.
    let pass = || {
        vec![
            lookup_dns(json!([dns(&marker_as(legacy))])),
            lookup_tunnel(json!([])),
            lookup_legacy_tunnel(json!([tunnel_as(legacy)])),
            get_token(),
            configure(),
        ]
    };
    let mut steps = pass();
    steps.extend(pass());
    let (provider, server) = fixture(steps).await;
    let mut state = saved();
    for _ in 0..2 {
        provision_once(&provider, &mut state).await.unwrap();
        assert_eq!(state, saved());
    }
    server.await.unwrap();

    // The DNS record still to be created follows the tunnel's form.
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([tunnel_as(legacy)])),
        get_token(),
        configure(),
        zone_count(json!({"total_count":10})),
        create_dns_as(legacy),
    ])
    .await;
    let mut state = CloudflareResources {
        tunnel: ResourceState::Known(ID.to_owned()),
        ..Default::default()
    };
    provision_once(&provider, &mut state).await.unwrap();
    assert_eq!(state.dns_record, ResourceState::Known(DNS_ID.to_owned()));
    server.await.unwrap();
}

#[tokio::test]
async fn a_tunnel_attempt_from_before_the_rename_is_adopted_not_duplicated() {
    let legacy = ResourceNames::Legacy;
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([tunnel_as(legacy)])),
        get_token(),
        configure(),
        zone_count(json!({"total_count":10})),
        create_dns_as(legacy),
    ])
    .await;
    let mut state = CloudflareResources {
        tunnel: ResourceState::Attempted,
        ..Default::default()
    };
    provision_once(&provider, &mut state).await.unwrap();
    assert_eq!(state.tunnel, ResourceState::Known(ID.to_owned()));
    server.await.unwrap();
}

#[tokio::test]
async fn a_legacy_tunnel_without_saved_state_is_a_conflict_not_a_second_tunnel() {
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([tunnel_as(ResourceNames::Legacy)])),
    ])
    .await;
    let mut state = CloudflareResources::default();
    assert!(matches!(
        provision_once(&provider, &mut state).await,
        Err(ProvisionError::Conflict)
    ));
    assert_eq!(state, CloudflareResources::default());
    server.await.unwrap();
}

#[tokio::test]
async fn a_saved_tunnel_that_is_missing_in_both_forms_fails_closed() {
    let (provider, server) = fixture(vec![
        lookup_dns(json!([])),
        lookup_tunnel(json!([])),
        lookup_legacy_tunnel(json!([])),
    ])
    .await;
    let mut state = CloudflareResources {
        tunnel: ResourceState::Known(ID.to_owned()),
        ..Default::default()
    };
    assert!(matches!(
        provision_once(&provider, &mut state).await,
        Err(ProvisionError::Conflict)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn a_look_alike_tunnel_or_marker_is_refused_and_a_mixed_pair_is_a_conflict() {
    let other = Uuid::new_v4();
    let known = || CloudflareResources {
        tunnel: ResourceState::Known(ID.to_owned()),
        dns_record: ResourceState::Known(DNS_ID.to_owned()),
        ..Default::default()
    };
    // The DNS comment must be exactly one of the two forms for this installation.
    for comment in [
        format!("pigeonmq installation {other}"),
        format!("p-999k installation {other}"),
        format!("pigeonmq installation {INSTALLATION} "),
        format!("pigeonmq installation {INSTALLATION}x"),
        format!("pigeonmq-installation {INSTALLATION}"),
        format!("P-999K installation {INSTALLATION}"),
        format!("p-999k  installation {INSTALLATION}"),
        format!("p999k installation {INSTALLATION}"),
        INSTALLATION.to_owned(),
        String::new(),
    ] {
        let (provider, server) = fixture(vec![lookup_dns(json!([dns(&comment)]))]).await;
        let mut state = known();
        assert!(
            matches!(
                provision_once(&provider, &mut state).await,
                Err(ProvisionError::Conflict)
            ),
            "{comment:?}"
        );
        assert_eq!(state, known());
        server.await.unwrap();
    }
    // A mixed pair never passes. The tunnel and the record must use one form.
    for (tunnel_form, marker_form) in [
        (ResourceNames::Current, ResourceNames::Legacy),
        (ResourceNames::Legacy, ResourceNames::Current),
    ] {
        let mut steps = vec![lookup_dns(json!([dns(&marker_as(marker_form))]))];
        steps.push(lookup_tunnel(json!(match tunnel_form {
            ResourceNames::Current => vec![tunnel()],
            ResourceNames::Legacy => vec![],
        })));
        if tunnel_form == ResourceNames::Legacy {
            steps.push(lookup_legacy_tunnel(json!([tunnel_as(tunnel_form)])));
        }
        let (provider, server) = fixture(steps).await;
        let mut state = known();
        assert!(matches!(
            provision_once(&provider, &mut state).await,
            Err(ProvisionError::Conflict)
        ));
        server.await.unwrap();
    }
    // A tunnel with another installation's name, or another tenant, is not owned.
    for foreign in [
        json!({"id":ID,"name":format!("pigeonmq-{other}"),"account_tag":ACCOUNT,"config_src":"cloudflare"}),
        json!({"id":ID,"name":format!("p-999k-{INSTALLATION}"),"account_tag":"4".repeat(32),"config_src":"cloudflare"}),
        json!({"id":ID,"name":format!("p-999k-{INSTALLATION}"),"account_tag":ACCOUNT,"config_src":"local"}),
    ] {
        // Another name is not even listed under this one, so the legacy name is tried next.
        let listed = foreign["name"] == json!(ResourceNames::Current.tunnel(installation()));
        let mut steps = vec![lookup_dns(json!([])), lookup_tunnel(json!([foreign]))];
        if !listed {
            steps.push(lookup_legacy_tunnel(json!([])));
        }
        let (provider, server) = fixture(steps).await;
        let mut state = known();
        state.dns_record = ResourceState::New;
        let result = provision_once(&provider, &mut state).await;
        assert!(matches!(result, Err(ProvisionError::Conflict)));
        server.await.unwrap();
    }
}
