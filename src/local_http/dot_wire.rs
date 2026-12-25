use super::*;
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::PermissionsExt, path::Path};

fn private_json(path: &Path, value: Value) {
    fs::write(path, value.to_string()).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

const TOKEN: &str = "synthetic-dot-wire-only";

fn fixture() -> (tempfile::TempDir, Queue, Arc<HubState>) {
    let temp = tempfile::tempdir().unwrap();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let db = temp.path().join("queue.sqlite3");
    let queue = Queue::open(&db).unwrap();
    fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
    let registration = temp.path().join("p999k-cloud-dot-registration.json");
    private_json(
        &registration,
        json!({
            "dot":{"mailbox":"dot","revoked":false},
            "test-peer":{"mailbox":"test-peer","revoked":false}
        }),
    );
    let policy = temp.path().join("999k-cloud-dot-policy.json");
    let digest: String = Sha256::digest(TOKEN)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    private_json(
        &policy,
        json!({"principal":"pigeonmq-cloud-dot","mailbox":"dot","enabled":true,
        "registration":registration,"token_sha256":digest}),
    );
    p_999k::dot_profile::check(&db, &policy, true).unwrap();
    let mut routes = HubRoutes::default();
    let descriptor = catalog::by_adapter(catalog::Adapter::Dot);
    routes
        .mount(
            descriptor.route,
            descriptor.body_limit(MAX_HEADERS),
            RouteHandler::Dot(p_999k::dot_profile::DotBackend::host(db.clone(), policy)),
        )
        .unwrap();
    let state = Arc::new(HubState {
        db: db.clone(),
        routes,
        deadline: None,
    });
    (temp, queue, state)
}

fn post(state: &Arc<HubState>, token: &str, id: Value, name: &str, args: Value) -> (u16, Value) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let state = state.clone();
    let worker = std::thread::spawn(move || {
        handle_hub_connection(listener.accept().unwrap().0, &addr.to_string(), &state);
    });
    let mut client = TcpStream::connect(addr).unwrap();
    // Longer than the lock wait of an inbox page.
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let body = json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
        "params":{"name":name,"arguments":args}})
    .to_string();
    write!(client, "POST /dot/mcp HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nAuthorization: Bearer {token}\r\nMcp-Method: tools/call\r\nMcp-Name: {name}\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    let mut response = String::new();
    client.read_to_string(&mut response).unwrap();
    worker.join().unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap())
}

fn success((status, response): (u16, Value)) -> Value {
    assert_eq!(status, 200, "{response}");
    assert!(response.get("error").is_none(), "{response}");
    let result = &response["result"];
    if let Some(value) = result.get("structuredContent") {
        value.clone()
    } else {
        serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap()
    }
}

#[test]
fn hosted_cue_rotates_its_bearer_with_an_invalid_muse_profile() {
    use std::os::unix::net::UnixStream;
    let home = tempfile::Builder::new()
        .prefix("hc")
        .tempdir_in("/tmp")
        .unwrap();
    fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let db = home.path().join(crate::mailbox_startup::QUEUE);
    drop(Queue::open(&db).unwrap());
    fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
    let local = "test-local-cue";
    let policy = home.path().join("999k-cloud-cue-policy.json");
    let registration = home.path().join("999k-cloud-registration.json");
    let digest: String = Sha256::digest(local)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    private_json(
        &policy,
        json!({"principals":[{
            "id":"cue","token_sha256":digest,"operations":["read","reply"],
            "send_to":[],"mailboxes":["cue"],"revoked":false
        }]}),
    );
    private_json(
        &registration,
        json!({"cue":{"mailbox":"cue","revoked":false}}),
    );
    let root = tempfile::Builder::new()
        .prefix("hp")
        .tempdir_in("/tmp")
        .unwrap();
    let origin = crate::hosted_origin_local::new_origin().unwrap();
    let socket = root.path().join(origin.directory_name()).join("hub.sock");
    let stdio = crate::stdio_mcp::socket_path(home.path());
    let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let installation = uuid::Uuid::new_v4();
    let life = home.path().join(".999k-lifecycle");
    fs::create_dir(&life).unwrap();
    fs::set_permissions(&life, fs::Permissions::from_mode(0o700)).unwrap();
    let state = life.join("profiles.json");
    let baseline =
        json!({"port":port,"registration":registration,"relay_command":null,"profiles":{}});
    private_json(&state, baseline.clone());
    let descriptor: crate::hosted_registration::OriginDescriptor = serde_json::from_value(json!({
        "kind":"unix_v2","nonce":origin.nonce(),"hub_port":port,"mcp_paths":["/muse/mcp", "/cue/mcp"],
    }))
    .unwrap();
    let cue = Binding::bundled(
        catalog::http_by_id("cue").unwrap(),
        policy.clone(),
        home.path(),
    );
    let muse = Binding::bundled(
        catalog::by_adapter(Adapter::Muse),
        home.path().join("bad-muse-policy.json"),
        home.path(),
    );
    private_json(&muse.policy, json!({"invalid": true}));
    let root_path = root.path().to_owned();
    let worker = std::thread::spawn(move || {
        serve_hub_on(
            db,
            None,
            vec![muse, cue],
            Vec::new(),
            Some("managed"),
            (port, Some(4), HubMode::Managed),
            true,
            None,
            Some(HostedSocket {
                installation,
                scope: &descriptor,
                public_authority: "u-fixture.example.test",
                fixture_root: Some(&root_path),
            }),
        )
    });
    let ready = Instant::now() + Duration::from_secs(2);
    while !(socket.exists() && stdio.exists()) && Instant::now() < ready {
        std::thread::sleep(Duration::from_millis(10));
    }
    let request = |socket: &Path, host: &str, route: &str, extra: &str, body: &str| {
        let mut client = UnixStream::connect(socket).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(client, "POST {route} HTTP/1.1\r\nHost: {host}\r\n{extra}Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
        let mut response = String::new();
        match client.read_to_string(&mut response) {
            Ok(_) => {}
            Err(error)
                if error.kind() == std::io::ErrorKind::ConnectionReset && !response.is_empty() => {}
            Err(error) => panic!("unexpected read error: {error}"),
        }
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        (
            head.split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<u16>()
                .unwrap(),
            serde_json::from_str::<Value>(body).unwrap(),
        )
    };
    let post = |socket: &Path, host: &str, route: &str, bearer: &str| {
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#;
        request(
            socket,
            host,
            route,
            &format!("Authorization: Bearer {bearer}\r\n"),
            body,
        )
        .0
    };
    let public = "u-fixture.example.test";
    let authority = format!("127.0.0.1:{port}");
    let hosted = |token| post(&socket, public, "/cue/mcp", token);
    let local_post = |token| post(&stdio, crate::stdio_mcp::AUTHORITY, "/cue/mcp", token);
    assert_eq!(post(&socket, public, "/muse/mcp", local), 404);
    assert_eq!(
        post(&stdio, crate::stdio_mcp::AUTHORITY, "/muse/mcp", local),
        404
    );
    assert_eq!(hosted(local), 200); // Legacy installations have not enabled C22.
    assert_eq!(post(&socket, &authority, "/cue/mcp", local), 200);
    assert_eq!(post(&stdio, public, "/cue/mcp", local), 403);
    assert_eq!(local_post(local), 200);
    let mut tcp = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    write!(tcp, "POST /cue/pair HTTP/1.1\r\nHost: {public}\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{{}}").unwrap();
    let mut response = String::new();
    tcp.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 403 "));
    let bearer_file = home.path().join("synthetic-cue.key");
    p_999k::private_file::replace_private(&bearer_file, local.as_bytes()).unwrap();
    let code = crate::pairing::issue(home.path(), "cue", &bearer_file).unwrap();
    let body = json!({"code": code}).to_string();
    let pair = |host, route, extra| request(&socket, host, route, extra, &body);
    assert_eq!(pair("another.example.test", "/cue/pair", "").0, 403);
    assert_eq!(
        pair(public, "/cue/pair", "Host: u-fixture.example.test\r\n").0,
        403
    );
    assert_eq!(
        pair(
            public,
            "/cue/pair",
            "Origin: https://u-fixture.example.test\r\n"
        )
        .0,
        403
    );
    assert_eq!(
        pair(public, "/cue/pair", "Sec-Fetch-Site: same-origin\r\n").0,
        403
    );
    assert_eq!(pair(public, "/muse/pair", "").0, 404);
    let (status, redeemed) = pair(public, "/cue/pair", "");
    assert_eq!(status, 200);
    assert!(redeemed["access_token"] == local);
    assert_eq!(pair(public, "/cue/pair", "").0, 401);
    let scope = crate::hosted_mailbox_bearer::Scope::new(home.path(), installation);
    let transfer = tempfile::tempdir().unwrap();
    fs::set_permissions(transfer.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let first = transfer.path().join("remote-first");
    let second = transfer.path().join("remote-second");
    {
        let _write = scope.lock(true).unwrap();
        scope
            .rotate_locked(60, &first, || {
                let mut state_data = baseline.clone();
                state_data["finite_cue_installation"] = json!(installation.to_string());
                private_json(&state, state_data);
                Ok(())
            })
            .unwrap();
    }
    let older = fs::read_to_string(&first).unwrap();
    assert_eq!(hosted(local), 401);
    assert_eq!(hosted(&older), 200);
    assert_eq!(local_post(&older), 401);
    assert_eq!(post(&socket, &authority, "/instinct/mcp", &older), 404);
    {
        let _write = scope.lock(true).unwrap();
        scope.rotate_locked(60, &second, || Ok(())).unwrap();
    }
    let newer = fs::read_to_string(&second).unwrap();
    assert_eq!(hosted(&older), 401);
    assert_eq!(hosted(&newer), 200);
    {
        let _write = scope.lock(true).unwrap();
        scope.revoke_locked().unwrap();
    }
    assert_eq!(hosted(&newer), 401);
    assert_eq!(hosted(local), 401);
    fs::remove_file(home.path().join("hosted-cue-bearer.json")).unwrap();
    assert_eq!(hosted(local), 401);
    assert_eq!(local_post(local), 200);
    worker.join().unwrap().unwrap();
}

#[test]
fn hosted_unix_uses_same_queue_and_auth_without_targeting_tcp() {
    check_hosted_dot(|_, scope| scope);
}

#[test]
fn hosted_unix_serves_dot_after_instinct_retires() {
    check_hosted_dot(|home, mut scope| {
        let lifecycle = home.join(".999k-lifecycle");
        fs::create_dir(&lifecycle).unwrap();
        fs::set_permissions(&lifecycle, fs::Permissions::from_mode(0o700)).unwrap();
        let profile = |name: &str, phase: &str| {
            let descriptor = catalog::http_by_id(name).unwrap();
            let policy = home.join(descriptor.policy_file);
            json!({"source":{"route":descriptor.route,"policy":policy},"policy":policy,"phase":phase})
        };
        private_json(
            &lifecycle.join("profiles.json"),
            json!({
                "port":scope.hub_port, "registration":home.join("p999k-cloud-dot-registration.json"),
                "profiles":{"dot":profile("dot","active"), "instinct":profile("instinct","retired")}
            }),
        );
        scope.mcp_paths.push("/instinct/mcp".into());
        crate::lifecycle::scoped_for_test(home, scope).unwrap()
    });
}

fn check_hosted_dot(
    select: impl FnOnce(
        &Path,
        crate::hosted_registration::OriginDescriptor,
    ) -> crate::hosted_registration::OriginDescriptor,
) {
    use std::os::unix::net::UnixStream;
    let (home, _, state) = fixture();
    let root = tempfile::Builder::new()
        .prefix("po")
        .tempdir_in("/tmp")
        .unwrap();
    let root_path = root.path().to_owned();
    let origin = crate::hosted_origin_local::new_origin().unwrap();
    let socket = root_path.join(origin.directory_name()).join("hub.sock");
    let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let installation = uuid::Uuid::new_v4();
    let scope: crate::hosted_registration::OriginDescriptor = serde_json::from_value(json!({
        "kind":"unix_v2", "nonce":origin.nonce(), "hub_port":port, "mcp_paths":["/dot/mcp"],
    }))
    .unwrap();
    let scope = select(home.path(), scope);
    let dot = Binding::bundled(
        catalog::by_adapter(catalog::Adapter::Dot),
        home.path().join("999k-cloud-dot-policy.json"),
        home.path(),
    );
    let database = state.db.clone();
    let worker = std::thread::spawn(move || {
        serve_hub_on(
            database,
            None,
            vec![dot],
            Vec::new(),
            Some("managed"),
            (port, Some(2), HubMode::Managed),
            false,
            None,
            Some(HostedSocket {
                installation,
                scope: &scope,
                public_authority: "u-fixture.example.test",
                fixture_root: Some(&root_path),
            }),
        )
    });
    let authority = format!("127.0.0.1:{port}");
    let post = |route: &str, host: &str, bearer: &str| {
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut client = loop {
            match UnixStream::connect(&socket) {
                Ok(client) => break client,
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(err) => panic!("test hub did not accept a connection: {err}"),
            }
        };
        client
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"p-999k_recipients","arguments":{}}}"#;
        write!(
            client,
            "POST {route} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nAuthorization: Bearer {bearer}\r\nMcp-Method: tools/call\r\nMcp-Name: p-999k_recipients\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut response = String::new();
        match client.read_to_string(&mut response) {
            Ok(_) => {}
            Err(error)
                if error.kind() == std::io::ErrorKind::ConnectionReset && !response.is_empty() => {}
            Err(error) => panic!("unexpected read error: {error}"),
        }
        let (header, body) = response.split_once("\r\n\r\n").unwrap();
        (
            header
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<u16>()
                .unwrap(),
            serde_json::from_str::<Value>(body).unwrap(),
        )
    };
    assert_eq!(
        post("/dot/mcp", &authority, "fixture-connector-token").0,
        401
    );
    assert_eq!(post("/dot/mcp", "wrong.example.test", TOKEN).0, 403);
    assert_eq!(post("/instinct/mcp", &authority, TOKEN).0, 404);
    assert_eq!(
        post("/instinct/pair", "u-fixture.example.test", TOKEN).0,
        404
    );
    assert_eq!(post("/dot/mcp", "u-fixture.example.test", TOKEN).0, 200);
    let (status, response) = post("/dot/mcp", &authority, TOKEN);
    assert_eq!(status, 200);
    assert!(response.get("result").is_some());
    assert!(lock_hub_queue(&state.db).is_err());
    worker.join().unwrap().unwrap();

    let foreign = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).unwrap();
    foreign.set_nonblocking(true).unwrap();
    assert_eq!(
        UnixStream::connect(&socket).err().unwrap().kind(),
        io::ErrorKind::ConnectionRefused
    );
    assert_eq!(
        foreign.accept().err().unwrap().kind(),
        io::ErrorKind::WouldBlock
    );
}

#[test]
fn managed_access_configuration_disables_only_the_affected_routes() {
    let valid = json!({"audience": "b".repeat(64), "bearer_file": "codex.key"});
    for (dot, codex_enabled) in [
        (
            json!({"audience":"malformed", "bearer_file":"dot.key"}),
            true,
        ),
        (json!({"audience":"a".repeat(64)}), true),
        (valid.clone(), false),
    ] {
        let (home, _, mut state) = fixture();
        let hub = Arc::get_mut(&mut state).unwrap();
        for profile in [catalog::codex_http(), catalog::http_by_id("cue").unwrap()] {
            let binding =
                Binding::bundled(profile, home.path().join(profile.policy_file), home.path());
            hub.routes
                .mount(
                    profile.route,
                    MAX_MUSE_ENVELOPE,
                    RouteHandler::Mailbox(binding.mailbox(&hub.db).unwrap(), None),
                )
                .unwrap();
        }
        private_json(
            &home.path().join("cloudflare-access.json"),
            json!({
                "issuer":"https://fixture.cloudflareaccess.com", "email":"user@example.test",
                "dot":dot, "codex":valid,
            }),
        );
        assert!(access::mount(&hub.db, &mut hub.routes, false, false).is_err());
        access::mount(&hub.db, &mut hub.routes, false, true).unwrap();
        assert!(matches!(
            hub.routes.get(DOT_MCP_PATH).unwrap().handler,
            RouteHandler::Disabled
        ));
        let codex = hub.routes.get("/codex/mcp").unwrap();
        assert_eq!(
            matches!(codex.handler, RouteHandler::Mailbox(_, _)),
            codex_enabled
        );
        assert_eq!(codex.access.is_some(), codex_enabled);
        assert!(matches!(
            hub.routes.get("/cue/mcp").unwrap().handler,
            RouteHandler::Mailbox(_, _)
        ));
    }
}

#[test]
fn cloudflare_access_projects_only_the_configured_dot_mailbox() {
    use super::cloudflare_access::tests::{signed, verifier_with_claims, verifier_with_email};
    let (temp, _, mut state) = fixture();
    let bearer_file = temp.path().join("dot-mailbox.key");
    p_999k::private_file::replace_private(&bearer_file, format!("Bearer {TOKEN}\n").as_bytes())
        .unwrap();
    let (verifier, mut claims) = verifier_with_claims();
    Arc::get_mut(&mut state)
        .unwrap()
        .routes
        .by_path
        .get_mut("/dot/mcp")
        .unwrap()
        .access = Some(access::MailboxAccess {
        verifier,
        bearer_file,
    });
    let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"p-999k_recipients","arguments":{}}}"#;
    let authority = "127.0.0.1:1234";
    let call = |token: &str, assertions: &[Vec<u8>]| {
        let mut head = format!(
            "POST /dot/mcp HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nAuthorization: Bearer {token}\r\nContent-Length: {}\r\n",
            body.len()
        );
        for assertion in assertions {
            head.push_str(&format!(
                "Cf-Access-Jwt-Assertion: {}\r\n",
                std::str::from_utf8(assertion).unwrap()
            ));
        }
        head.push_str("\r\n");
        let input = transport::parse_head(head.as_bytes(), authority, None, |path| {
            state.routes.get(path).map(|route| route.body_limit)
        })
        .unwrap();
        dispatch_hub_request(&state, authority, &input, body, &|| false, None)
    };
    let valid = signed(&claims);
    let WireResponse::Sdk(response) = call("opaque-fixture", std::slice::from_ref(&valid)) else {
        panic!("expected authorized MCP response");
    };
    assert_eq!(
        success((
            response.status().as_u16(),
            serde_json::from_slice(response.body()).unwrap()
        ))["recipients"],
        json!(["test-peer"])
    );
    assert!(matches!(
        call(TOKEN, &[valid.clone(), valid.clone()]),
        WireResponse::Json((Err((403, _)), _))
    ));
    claims["aud"] = json!(["unrelated-mailbox-fixture"]);
    assert!(matches!(
        call(TOKEN, &[signed(&claims)]),
        WireResponse::Json((Err((403, _)), _))
    ));
    assert!(matches!(call(TOKEN, &[]), WireResponse::Sdk(response) if response.status() == 200));

    use std::os::unix::net::UnixStream;
    let public = "u-fixture.example.test";
    let installation = uuid::Uuid::new_v4();
    let call_hosted = |state: &HubState,
                       ingress: HostedIngress<'_>,
                       path: &str,
                       host: &str,
                       assertion: Option<&[u8]>| {
        let (mut client, server) = UnixStream::pair().unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(
            client,
            "POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: {}\r\n",
            body.len(),
        )
        .unwrap();
        if let Some(assertion) = assertion {
            client.write_all(b"Cf-Access-Jwt-Assertion: ").unwrap();
            client.write_all(assertion).unwrap();
            client.write_all(b"\r\n").unwrap();
        }
        client.write_all(b"\r\n").unwrap();
        client.write_all(body).unwrap();
        handle_hub_routes(
            ProfileStream::Unix(server),
            authority,
            state,
            Some(&[]),
            Some(ingress),
            false,
        );
        let mut response = String::new();
        match client.read_to_string(&mut response) {
            Ok(_) => {}
            Err(error)
                if error.kind() == std::io::ErrorKind::ConnectionReset && !response.is_empty() => {}
            Err(error) => panic!("unexpected read error: {error}"),
        }
        response
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<u16>()
            .unwrap()
    };
    let ingress = HostedIngress {
        installation,
        authority: public,
        dot_oauth_only: true,
    };
    let hosted = |path, host, assertion| call_hosted(&state, ingress, path, host, assertion);
    assert_eq!(
        call_hosted(
            &state,
            HostedIngress {
                dot_oauth_only: false,
                ..ingress
            },
            DOT_MCP_PATH,
            public,
            Some(&valid)
        ),
        404
    );
    assert_eq!(hosted(DOT_MCP_PATH, public, None), 401);
    assert_eq!(
        call_hosted(
            &state,
            ingress,
            DOT_MCP_PATH,
            public,
            Some(&signed(&claims))
        ),
        403
    );
    assert_eq!(
        hosted(DOT_MCP_PATH, "wrong.example.test", Some(&valid)),
        403
    );
    assert_eq!(hosted("/muse/mcp", public, Some(&valid)), 404);
    assert_eq!(hosted(DOT_MCP_PATH, public, Some(&valid)), 200);

    // A second Mac uses the same Access app and key set, with its own owner and queue.
    let (second_home, _, mut second_state) = fixture();
    let second_ingress = HostedIngress {
        installation: uuid::Uuid::new_v4(),
        authority: "u-second.example.test",
        dot_oauth_only: true,
    };
    let second_host = second_ingress.authority;
    let (verifier, second_claims) = verifier_with_email("second@example.invalid");
    let second_valid = signed(&second_claims);
    assert_eq!(
        call_hosted(
            &second_state,
            second_ingress,
            DOT_MCP_PATH,
            second_host,
            Some(&second_valid)
        ),
        403
    );
    let bearer_file = second_home.path().join("dot-mailbox.key");
    p_999k::private_file::replace_private(&bearer_file, TOKEN.as_bytes()).unwrap();
    Arc::get_mut(&mut second_state)
        .unwrap()
        .routes
        .by_path
        .get_mut(DOT_MCP_PATH)
        .unwrap()
        .access = Some(access::MailboxAccess {
        verifier,
        bearer_file,
    });
    assert_eq!(
        call_hosted(
            &second_state,
            second_ingress,
            DOT_MCP_PATH,
            second_host,
            Some(&second_valid)
        ),
        200
    );
    assert_eq!(
        call_hosted(
            &second_state,
            second_ingress,
            DOT_MCP_PATH,
            second_host,
            Some(&valid)
        ),
        403
    );
    assert_eq!(
        call_hosted(&state, ingress, DOT_MCP_PATH, public, Some(&second_valid)),
        403
    );
}

#[test]
fn dot_can_list_and_address_registered_codex_sessions() {
    let (temp, mut queue, state) = fixture();
    let registration = temp.path().join("p999k-cloud-dot-registration.json");
    private_json(
        &registration,
        json!({
            "dot":{"mailbox":"dot","revoked":false},
            "codex-local1":{"mailbox":"codex-local1","revoked":false},
            "codex-local-abcdef012345":{"mailbox":"codex-local-abcdef012345","revoked":false},
            "codex-local2":{"mailbox":"codex-local2","revoked":true},
            "test-peer":{"mailbox":"test-peer","revoked":false},
        }),
    );
    let call = |tool, args| success(post(&state, TOKEN, json!(1), tool, args));
    let listed = call("p-999k_recipients", json!({}));
    assert_eq!(
        listed["recipients"],
        json!(["codex-local-abcdef012345", "codex-local1", "test-peer"])
    );
    assert_eq!(listed["connection_status"], "unknown");
    call(
        "p-999k_send",
        json!({"recipient":"codex-local1","body":"first","idempotency_key":"session-one"}),
    );
    call(
        "p-999k_send",
        json!({"recipient":"codex-local-abcdef012345","body":"second","idempotency_key":"session-two"}),
    );
    for (recipient, body) in [
        ("codex-local1", "first"),
        ("codex-local-abcdef012345", "second"),
    ] {
        let delivery = queue
            .receive(recipient, Duration::from_secs(30))
            .unwrap()
            .unwrap();
        assert_eq!(delivery.message.envelope.body, body);
    }
}

#[test]
fn dot_native_post_queues_reads_and_completes_atomically() {
    let (_temp, mut queue, state) = fixture();
    let db = &state.db;
    let call = |name: &str, args: Value| success(post(&state, TOKEN, json!(1), name, args));
    let outbound = call(
        "p-999k_send",
        json!({"recipient":"test-peer","body":"hello","idempotency_key":"wire-send"}),
    );
    let outbound_id = outbound["message_id"].as_str().unwrap();
    assert_eq!(
        queue
            .observe_ordinary(outbound_id, "test-peer")
            .unwrap()
            .envelope
            .sender,
        "dot"
    );
    let request = queue
        .send(Envelope {
            sender: "test-peer".into(),
            recipient: "dot".into(),
            body: "request".into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap()
        .message;
    let read = call("p-999k_read", json!({"message_id":request.id}));
    assert_eq!(read["body"], "request");
    assert_eq!(read["state"], "pending");
    let answer = call(
        "p-999k_reply",
        json!({"message_id":request.id,"body":"answer"}),
    );
    let replay = call(
        "p-999k_reply",
        json!({"message_id":request.id,"body":"answer"}),
    );
    assert_eq!(answer["reply_id"], replay["reply_id"]);
    assert_eq!(replay["duplicate"], true);
    let ack: Option<i64> = rusqlite::Connection::open(db)
        .unwrap()
        .query_row(
            "SELECT acknowledged_at_ms FROM messages WHERE id=?1",
            [&request.id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(ack.is_some());
    let terminal = queue
        .reply_unclaimed_checked(
            "test-peer",
            outbound_id,
            Envelope {
                sender: "test-peer".into(),
                recipient: "dot".into(),
                body: "terminal".into(),
                in_reply_to: Some(outbound_id.into()),
                correlation_id: Some(outbound_id.into()),
                idempotency_key: Some(format!("gw-reply-{outbound_id}")),
            },
            || Ok(()),
        )
        .unwrap();
    let observed = call("p-999k_read", json!({"message_id":terminal.id}));
    assert_eq!(observed["state"], "reply_received");
    let confirmed = call("p-999k_confirm_terminal", json!({"message_id":terminal.id}));
    assert_eq!(confirmed["state"], "acknowledged");
    let repeated = call("p-999k_confirm_terminal", json!({"message_id":terminal.id}));
    assert_eq!(repeated["duplicate"], true);
    let connection = rusqlite::Connection::open(db).unwrap();
    let (ack, replies): (Option<i64>, i64) = connection.query_row(
        "SELECT acknowledged_at_ms,(SELECT COUNT(*) FROM messages r WHERE r.in_reply_to=m.id) FROM messages m WHERE m.id=?1",
        [&terminal.id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert!(ack.is_some());
    assert_eq!(replies, 0);
}
/// The form of a failed tool call, as on each other route.
fn refused(id: Value, reason: &str) -> (u16, Value) {
    let text = json!({"error":reason}).to_string();
    let result = json!({"content":[{"type":"text","text":text}],"isError":true});
    (200, json!({"jsonrpc":"2.0","id":id,"result":result}))
}

#[test]
fn a_held_lock_is_a_storage_fault_for_the_other_dot_tools() {
    let (_temp, _queue, state) = fixture();
    let lock = rusqlite::Connection::open(&state.db).unwrap();
    lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let send = json!({"recipient":"test-peer","body":"synthetic","idempotency_key":"busy"});
    std::thread::scope(|scope| {
        for (name, arguments) in [
            ("p-999k_read", json!({"message_id":"any"})),
            ("p-999k_reply", json!({"message_id":"any","body":"answer"})),
            ("p-999k_confirm_terminal", json!({"message_id":"any"})),
            ("p-999k_send", send),
            ("p-999k_read_thread", json!({"conversation_id":"any"})),
        ] {
            let state = &state;
            scope.spawn(move || {
                let (status, response) = post(state, TOKEN, json!(name), name, arguments);
                assert_eq!(
                    (status, response),
                    refused(json!(name), "storage_unavailable")
                );
            });
        }
    });
}
#[test]
fn dot_storage_faults_are_tool_failures_and_correlated() {
    let (_temp, mut queue, state) = fixture();
    let call = |id: Value, name: &str, args: Value| post(&state, TOKEN, id, name, args);
    let question = queue
        .send(Envelope {
            sender: "dot".into(),
            recipient: "test-peer".into(),
            body: "synthetic question".into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap()
        .message;
    let filtered = |timeout_ms| json!({"timeout_ms":timeout_ms,"in_reply_to":question.id});

    assert_eq!(
        success(call(json!(2), "p-999k_wait", filtered(0))),
        json!({"state":"timeout","message":null})
    );

    // A held rollback-journal lock makes reads fail without depending on timing.
    let lock = rusqlite::Connection::open(&state.db).unwrap();
    lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
    for (id, arguments) in [
        (json!("zero-budget"), filtered(0)),
        (json!("bounded-wait"), filtered(10)),
        (json!(3), json!({"timeout_ms":0})),
    ] {
        let result = call(id.clone(), "p-999k_wait", arguments);
        assert_eq!(result, refused(id, "storage_unavailable"));
    }
    assert_eq!(
        post(
            &state,
            "invalid-fixture-token",
            json!(4),
            "p-999k_wait",
            filtered(0)
        ),
        (401, json!({"error":{"code":"unauthorized"}}))
    );
    assert_eq!(
        call(json!("inbox-read"), "p-999k_inbox", json!({})),
        refused(json!("inbox-read"), "storage_unavailable")
    );
    lock.execute_batch("ROLLBACK").unwrap();

    let message = queue
        .send(Envelope {
            sender: "test-peer".into(),
            recipient: "dot".into(),
            body: "synthetic message".into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap()
        .message;
    lock.execute_batch(
        "CREATE TRIGGER fail_reply_binding BEFORE INSERT ON dot_event_replies
         BEGIN SELECT RAISE(ABORT, 'private fixture diagnostic'); END;",
    )
    .unwrap();
    assert_eq!(
        call(
            json!("reply-write"),
            "p-999k_reply",
            json!({"message_id":message.id,"body":"answer"})
        ),
        refused(json!("reply-write"), "storage_unavailable")
    );
    let observation = success(call(
        json!(5),
        "p-999k_read",
        json!({"message_id":message.id}),
    ));
    assert_eq!(observation["state"], "pending");
    assert_eq!(
        call(json!(6), "p-999k_read", json!({"message_id":"missing"})),
        refused(json!(6), "message_not_available")
    );
    assert_eq!(
        call(
            json!(7),
            "p-999k_send",
            json!({
                "recipient":"test-peer, unregistered","body":"fixture","idempotency_key":"test-subset"
            })
        ),
        refused(json!(7), "subset_recipient_not_authorized")
    );
    // Each refused call counts as one failure of its tool.
    let route = state.routes.get(DOT_MCP_PATH).unwrap();
    let counts = route.tool_failures.lock().unwrap().clone();
    let failures = |tool| (counts[tool].failures, counts[tool].consecutive);
    assert_eq!(failures("p-999k_wait"), (3, 3));
    assert_eq!(failures("p-999k_inbox"), (1, 1));
    assert_eq!(failures("p-999k_reply"), (1, 1));
    assert_eq!(failures("p-999k_read"), (1, 1));
    assert_eq!(failures("p-999k_send"), (1, 1));
}

/// The caller closes its side during a wait. The answer keeps the code of a cancellation, and
/// the call changes no failure count.
#[test]
fn a_cancelled_dot_wait_is_not_a_failure() {
    let (_temp, _queue, state) = fixture();
    let counts = || {
        let route = state.routes.get(DOT_MCP_PATH).unwrap();
        route.tool_failures.lock().unwrap().clone()
    };
    let refused = json!({"timeout_ms":0,"cursor":"unknown"});
    post(&state, TOKEN, json!(1), "p-999k_wait", refused);
    let before = counts();
    let count = before["p-999k_wait"];
    assert_eq!((count.failures, count.consecutive), (1, 1));

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let started = Instant::now();
    let response = std::thread::scope(|scope| {
        scope.spawn(|| {
            handle_hub_connection(listener.accept().unwrap().0, &addr.to_string(), &state);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let body = json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
            "params":{"name":"p-999k_wait","arguments":{"timeout_ms":9000}}})
        .to_string();
        write!(client, "POST /dot/mcp HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
        std::thread::sleep(Duration::from_millis(400));
        client.shutdown(std::net::Shutdown::Write).unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        response
    });
    assert!(started.elapsed() < Duration::from_secs(4));
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    let body: Value = serde_json::from_str(body).unwrap();
    assert_eq!(
        body["error"],
        json!({"code":-32021,"message":"wait_cancelled","data":{"reason":"wait_cancelled"}})
    );
    assert_eq!(counts(), before);
    // The route has room for the next wait.
    let next = post(
        &state,
        TOKEN,
        json!(3),
        "p-999k_wait",
        json!({"timeout_ms":1}),
    );
    assert_eq!(success(next), json!({"state":"timeout","message":null}));
}
