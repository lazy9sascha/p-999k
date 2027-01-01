use super::*;
use p_999k::mailbox_engine as engine;
use std::cell::Cell;

#[test]
fn built_in_dispatch_cannot_cross_a_mailbox_generation() {
    let temp = tempfile::tempdir().unwrap();
    let db = temp.path().join("queue.sqlite3");
    drop(Queue::open(&db).unwrap());
    for descriptor in catalog::http_profiles()
        .iter()
        .filter(|descriptor| descriptor.adapter != Adapter::Receiver)
    {
        let mailbox = descriptor.id;
        let mut binding = Binding::bundled(
            descriptor,
            temp.path().join(descriptor.policy_file),
            temp.path(),
        );
        let generation = BoundGeneration::load(&db, &binding).unwrap().unwrap();
        let request = format!(
            "POST {} HTTP/1.1\r\nHost: 127.0.0.1:1234\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n",
            binding.route
        );
        let input = parse_head(request.as_bytes(), "127.0.0.1:1234").unwrap();
        let mut routes = HubRoutes::default();
        routes
            .mount_bound(
                &binding.route,
                descriptor.body_limit(MAX_HEADERS),
                RouteHandler::Disabled,
                Some(generation.clone()),
            )
            .unwrap();
        let state = HubState {
            db: db.clone(),
            routes,
            deadline: None,
        };
        let dispatch =
            || dispatch_hub_request(&state, "127.0.0.1:1234", &input, b"{}", &|| false, None);
        assert!(matches!(
            dispatch(),
            WireResponse::Json((Err((404, "profile_disabled")), 200))
        ));
        let guard = generation.enter(&db).unwrap().unwrap();
        assert!(mailbox_generation::retire(&db, mailbox).is_err());
        drop(guard);
        mailbox_generation::retire(&db, mailbox).unwrap();
        assert!(matches!(
            dispatch(),
            WireResponse::Json((Err((403, "mailbox_generation_retired")), 200))
        ));
        mailbox_generation::reactivate(&db, mailbox).unwrap();
        assert!(matches!(
            dispatch(),
            WireResponse::Json((Err((403, "mailbox_generation_retired")), 200))
        ));
        assert!(BoundGeneration::load(&db, &binding).is_err());
        binding.generation = mailbox_generation::active_storage(&db, mailbox).unwrap();
        let replacement = BoundGeneration::load(&db, &binding).unwrap().unwrap();
        assert!(replacement.enter(&db).unwrap().is_some());
    }
}

#[test]
fn legacy_queue_binding_stays_valid_without_a_generation_lock() {
    let temp = tempfile::tempdir().unwrap();
    let db = temp.path().join("queue.sqlite3");
    drop(Queue::open(&db).unwrap());
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute("DROP TABLE p999k_mailbox_generations", [])
        .unwrap();
    let binding = Binding::bundled(
        catalog::by_adapter(Adapter::Dot),
        temp.path().join("dot-policy.json"),
        temp.path(),
    );
    let generation = BoundGeneration::load(&db, &binding).unwrap().unwrap();
    assert!(generation.enter(&db).unwrap().is_none());
    assert!(!mailbox_generation::lock_path(&db).exists());
}

#[test]
fn dormant_managed_listener_serves_no_routes_and_preserves_queue() {
    use std::{fs, os::unix::fs::PermissionsExt};

    let home = tempfile::tempdir().unwrap();
    fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let db = home.path().join("queue.sqlite3");
    drop(Queue::open(&db).unwrap());
    fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
    let before = fs::read(&db).unwrap();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    assert_eq!(
        serve_hub_on(
            db.clone(),
            None,
            Vec::new(),
            Vec::new(),
            None,
            (addr.port(), Some(1), HubMode::Explicit),
            false,
            Some(listener.try_clone().unwrap()),
            None,
        )
        .unwrap_err()
        .to_string(),
        "explicit policy, port and lifetime limit required"
    );

    let queue = db.clone();
    let serving = std::thread::spawn(move || {
        serve_hub_on(
            queue,
            None,
            Vec::new(),
            Vec::new(),
            Some("managed"),
            (addr.port(), Some(1), HubMode::Managed),
            false,
            Some(listener),
            None,
        )
    });
    for route in ["/dot/mcp", "/mcp", "/receiver", "/rpc/request"] {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        write!(
            stream,
            "POST {route} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{{}}"
        ).unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).unwrap();
        assert_eq!(reply.split_whitespace().nth(1), Some("404"), "{reply}");
        assert!(reply.contains("route_not_found"), "{reply}");
    }
    serving.join().unwrap().unwrap();
    assert_eq!(fs::read(&db).unwrap(), before);
    assert!(!mailbox_generation::lock_path(&db).exists());
}

#[test]
fn catalog_routes_stay_disabled_without_configured_profiles() {
    let temp = tempfile::tempdir().unwrap();
    let mut routes = HubRoutes::default();
    // Even generic auth must not provide fallback access to a disabled profile.
    routes
        .mount_generic(temp.path().join("absent-policy.json"))
        .unwrap();
    for definition in catalog::http_profiles() {
        routes
            .mount(
                definition.route,
                definition.body_limit(MAX_HEADERS),
                RouteHandler::Disabled,
            )
            .unwrap();
    }
    let state = HubState {
        db: temp.path().join("absent.db"),
        routes,
        deadline: None,
    };
    for definition in catalog::http_profiles() {
        let head = format!(
            "POST {} HTTP/1.1\r\nHost: 127.0.0.1:1234\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n",
            definition.route
        );
        let input = parse_head(head.as_bytes(), "127.0.0.1:1234").unwrap();
        assert!(matches!(
            dispatch_hub_request(&state, "127.0.0.1:1234", &input, b"{}", &|| false, None),
            transport::WireResponse::Json((Err((404, "profile_disabled")), 200))
        ));
    }
}

#[test]
fn generic_dlq_http_is_opt_in_scoped_and_read_only() {
    use sha2::{Digest, Sha256};
    use std::{fs, os::unix::fs::PermissionsExt};

    let temp = tempfile::tempdir().unwrap();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let db = temp.path().canonicalize().unwrap().join("queue.db");
    let mut queue = Queue::open(&db).unwrap();
    fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
    let envelope = |recipient: &str, in_reply_to: Option<String>| Envelope {
        sender: "synthetic-sender".into(),
        recipient: recipient.into(),
        body: "private synthetic body".into(),
        correlation_id: None,
        in_reply_to,
        idempotency_key: None,
    };
    let first = queue.send(envelope("first", None)).unwrap().message.id;
    let second = queue.send(envelope("second", None)).unwrap().message.id;
    let hidden = queue.send(envelope("hidden", None)).unwrap().message.id;
    let pending = queue.send(envelope("first", None)).unwrap().message.id;
    let terminal = queue
        .send(envelope("first", Some(first.clone())))
        .unwrap()
        .message
        .id;
    let mut visible = vec![first.clone(), second.clone()];
    for i in 0..50 {
        let recipient = if i % 2 == 0 { "first" } else { "second" };
        visible.push(queue.send(envelope(recipient, None)).unwrap().message.id);
    }
    drop(queue);
    let conn = rusqlite::Connection::open(&db).unwrap();
    for id in visible.iter().chain([&hidden, &terminal]) {
        conn.execute(
            "UPDATE messages SET attempts=5,dead_lettered_at_ms=123 WHERE id=?1",
            [id],
        )
        .unwrap();
    }
    drop(conn);

    let policy = temp.path().join("generic.json");
    let principals: Vec<_> = [
        ("inspect-token", "inspect_dlq", vec!["first", "second"]),
        ("read-token", "read", vec!["first"]),
        ("empty-token", "inspect_dlq", vec![]),
    ]
    .into_iter()
    .map(|(token, op, mailboxes)| {
        json!({
            "id": token, "token_sha256": Sha256::digest(token)
                .iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
            "operations": [op], "mailboxes": mailboxes, "send_to": [], "revoked": false,
        })
    })
    .collect();
    fs::write(&policy, json!({"principals": principals}).to_string()).unwrap();
    fs::set_permissions(&policy, fs::Permissions::from_mode(0o600)).unwrap();
    let mut state = HubState {
        db: db.clone(),
        routes: HubRoutes::default(),
        deadline: None,
    };
    let call = |state: &HubState, token: &str, body: Value| -> Result<Value, Fault> {
        let authority = "127.0.0.1:1234";
        let body = body.to_string();
        let head = format!(
            "POST /messages/dlq HTTP/1.1\r\nHost: {authority}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        let input = transport::parse_head(head.as_bytes(), authority, None, |p| {
            state.routes.get(p).map(|route| route.body_limit)
        })?;
        match dispatch_hub_request(state, authority, &input, body.as_bytes(), &|| false, None) {
            transport::WireResponse::Json((result, 200)) => result.map(Option::unwrap),
            _ => panic!("expected generic JSON response"),
        }
    };
    assert_eq!(
        call(&state, "inspect-token", json!({})),
        Err((404, "route_not_found"))
    );
    state.routes.mount_generic(policy).unwrap();
    assert_eq!(
        call(&state, "invalid-token", json!({})),
        Err((401, "unauthorized"))
    );
    assert_eq!(
        call(&state, "read-token", json!({})),
        Err((403, "forbidden"))
    );
    assert_eq!(
        call(&state, "empty-token", json!({})).unwrap(),
        json!({"entries":[],"next_continuation":null})
    );
    let before = fs::read(&db).unwrap();
    let entry =
        |id| json!({"id":id,"state":"dead_lettered","attempts":5,"dead_lettered_at_ms":123});
    let first_page = call(&state, "inspect-token", json!({})).unwrap();
    let cursor = first_page["next_continuation"].as_str().unwrap();
    assert_eq!(
        first_page,
        json!({"entries":visible[..50].iter().map(entry).collect::<Vec<_>>(),
               "next_continuation":visible[49]})
    );
    assert_eq!(
        call(&state, "inspect-token", json!({"continuation":cursor})).unwrap(),
        json!({"entries":visible[50..].iter().map(entry).collect::<Vec<_>>(),
               "next_continuation":null})
    );
    for cursor in [hidden.as_str(), pending.as_str(), "absent"] {
        assert_eq!(
            call(&state, "inspect-token", json!({"continuation":cursor})),
            Err((400, "invalid_continuation"))
        );
    }
    assert_eq!(
        call(&state, "empty-token", json!({"continuation":cursor})),
        Err((400, "invalid_continuation"))
    );
    assert_eq!(
        call(
            &state,
            "inspect-token",
            json!({"id":second,"continuation":cursor})
        ),
        Err((400, "invalid_json_or_fields"))
    );
    assert_eq!(
        call(&state, "inspect-token", json!({"id": second})).unwrap(),
        entry(&second)
    );
    for id in [
        hidden.as_str(),
        pending.as_str(),
        terminal.as_str(),
        "absent",
    ] {
        assert_eq!(
            call(&state, "inspect-token", json!({"id":id})).unwrap(),
            json!({"state":"not_dead_lettered_or_missing"})
        );
    }
    assert_eq!(
        call(&state, "inspect-token", json!({"recipient":"hidden"})),
        Err((400, "invalid_json_or_fields"))
    );
    assert_eq!(fs::read(&db).unwrap(), before);
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 2);
}

#[test]
fn catalog_routes_enforce_exact_body_limits() {
    // Pin the current wire limits independently of the route lookup and the caps it uses.
    for (route, limit) in [
        ("/muse/mcp", 106_496),
        ("/grok/mcp", 106_496),
        ("/dot/mcp", 106_496),
        ("/codex/mcp", 106_496),
        ("/receiver", 106_496),
    ] {
        let head = |length| {
            format!(
                "POST {route} HTTP/1.1\r\nHost: 127.0.0.1:1234\r\nContent-Type: application/json\r\nContent-Length: {length}\r\n\r\n"
            )
        };
        assert!(
            parse_head(head(limit).as_bytes(), "127.0.0.1:1234").is_ok(),
            "{route}"
        );
        assert!(
            matches!(
                parse_head(head(limit + 1).as_bytes(), "127.0.0.1:1234"),
                Err((413, "body_too_large"))
            ),
            "{route}"
        );
    }
}

fn head(extra: &str) -> Vec<u8> {
    format!("POST /rpc/status HTTP/1.1\r\nHost: 127.0.0.1:1234\r\nContent-Type: application/json\r\nContent-Length: 2\r\n{extra}\r\n").into_bytes()
}
#[test]
fn rejects_browser_duplicate_framing_and_bad_host() {
    for extra in [
        "Origin: null\r\n",
        "Sec-Fetch-Site: same-origin\r\n",
        "Host: attacker.invalid\r\n",
        "Transfer-Encoding: chunked\r\n",
        "Content-Length: 2\r\n",
    ] {
        assert!(parse_head(&head(extra), "127.0.0.1:1234").is_err());
    }
    assert!(parse_head(&head(""), "127.0.0.1:1234").is_ok());
    assert!(parse_head(&head(""), "localhost:1234").is_err());
}
#[test]
fn grok_and_muse_framing_accept_escaped_16_kib_text() {
    assert_eq!(p_999k::grok_mailbox::MAX_TEXT, 16384);
    assert_eq!(p_999k::muse_mailbox::MAX_REQUEST_BYTES, 16384);
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"p-999k_send","arguments":{{"recipient":"muse","body":"{}","idempotency_key":"framing-fixture"}}}}}}"#,
        "\\u0061".repeat(p_999k::grok_mailbox::MAX_TEXT)
    );
    let decoded: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        decoded["params"]["arguments"]["body"]
            .as_str()
            .unwrap()
            .len(),
        p_999k::grok_mailbox::MAX_TEXT
    );
    for path in ["/grok/mcp", "/muse/mcp"] {
        let request = |length| {
            format!(
                "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:1234\r\nContent-Type: application/json\r\nContent-Length: {length}\r\n\r\n"
            )
        };
        assert!(parse_head(request(body.len()).as_bytes(), "127.0.0.1:1234").is_ok());
        assert_eq!(
            parse_head(
                request(6 * 16384 + MAX_HEADERS + 1).as_bytes(),
                "127.0.0.1:1234"
            )
            .err(),
            Some((413, "body_too_large"))
        );
    }
}
#[test]
fn missing_oauth_metadata_preserves_host_and_origin_checks() {
    for path in [
        "/.well-known/oauth-protected-resource/codex/mcp",
        "/.well-known/oauth-protected-resource",
        "/.well-known/oauth-authorization-server",
    ] {
        let request = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:1234\r\n\r\n");
        assert_eq!(
            parse_head(request.as_bytes(), "127.0.0.1:1234").err(),
            Some((404, "route_not_found"))
        );
        assert_eq!(
            parse_head(request.as_bytes(), "attacker.invalid").err(),
            Some((403, "loopback_host_required"))
        );
        let browser = request.replace("\r\n\r\n", "\r\nOrigin: null\r\n\r\n");
        assert_eq!(
            parse_head(browser.as_bytes(), "127.0.0.1:1234").err(),
            Some((403, "browser_requests_forbidden"))
        );
    }
    assert_eq!(
        parse_head(
            b"GET /codex/mcp HTTP/1.1\r\nHost: 127.0.0.1:1234\r\n\r\n",
            "127.0.0.1:1234"
        )
        .err(),
        Some((405, "post_required"))
    );
}
struct GenericFixture {
    _dir: tempfile::TempDir,
    state: HubState,
}

impl GenericFixture {
    fn new() -> Self {
        use sha2::{Digest, Sha256};
        use std::{fs, os::unix::fs::PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let db = dir.path().join("generic.sqlite3");
        drop(Queue::open(&db).unwrap());
        fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
        let policy = dir.path().join("generic.json");
        let principals: Vec<_> = [
            (
                "sender",
                vec!["send", "request", "status"],
                vec!["worker"],
                vec![],
            ),
            ("worker", vec!["receive", "respond"], vec![], vec!["worker"]),
            ("observer", vec!["read"], vec![], vec!["worker"]),
        ]
        .into_iter()
        .map(|(id, operations, send_to, mailboxes)| {
            let token_sha256 = Sha256::digest(format!("{id}-fixture"))
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>();
            json!({"id":id,"token_sha256":token_sha256,"operations":operations,
                "send_to":send_to,"mailboxes":mailboxes,"revoked":false})
        })
        .collect();
        fs::write(&policy, json!({"principals":principals}).to_string()).unwrap();
        fs::set_permissions(&policy, fs::Permissions::from_mode(0o600)).unwrap();
        let mut routes = HubRoutes::default();
        routes.mount_generic(policy).unwrap();
        Self {
            _dir: dir,
            state: HubState {
                db,
                routes,
                deadline: None,
            },
        }
    }

    fn post(&self, path: &str, token: &str, headers: &str, body: &str) -> (u16, Vec<u8>) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let authority = address.to_string();
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let (stream, _) = listener.accept().unwrap();
                handle_hub_connection(stream, &authority, &self.state);
            });
            let mut stream = TcpStream::connect(address).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            write!(
                stream, "POST {path} HTTP/1.1\r\nHost: {authority}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{headers}\r\n{body}",
                body.len(),
            ).unwrap();
            let mut wire = Vec::new();
            stream.read_to_end(&mut wire).unwrap();
            worker.join().unwrap();
            let offset = wire.windows(4).position(|v| v == b"\r\n\r\n").unwrap();
            let status = std::str::from_utf8(&wire[..offset])
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse()
                .unwrap();
            (status, wire.split_off(offset + 4))
        })
    }

    fn rpc(&self, token: &str, method: &str, params: Value) -> (u16, Value) {
        let body = json!({"jsonrpc":"2.0","id":"generic-test","method":method,"params":params});
        let (status, reply) = self.post("/mcp", token, ACCEPT_MCP, &body.to_string());
        (
            status,
            serde_json::from_slice(&reply)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&reply).into_owned())),
        )
    }

    fn http(&self, path: &str, token: &str, body: Value) -> (u16, Value) {
        let (status, reply) = self.post(path, token, "", &body.to_string());
        (status, serde_json::from_slice(&reply).unwrap())
    }

    fn tool(&self, token: &str, name: &str, arguments: Value) -> (u16, Value) {
        self.rpc(
            token,
            "tools/call",
            json!({"name":name,"arguments":arguments}),
        )
    }
}
const ACCEPT_MCP: &str = "Accept: application/json, text/event-stream\r\n";

fn unpack((status, response): (u16, Value)) -> Value {
    assert_eq!(status, 200, "{response}");
    assert_eq!(response["jsonrpc"], "2.0");
    assert_eq!(response["id"], "generic-test");
    assert_eq!(response["result"]["isError"], false);
    assert_eq!(response["result"]["content"][0]["type"], "text");
    serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
}

#[test]
fn generic_mcp_uses_streamable_http_without_an_alias_or_fallback() {
    let f = GenericFixture::new();
    let ping = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    for (path, token, headers, status) in [
        ("/mcp", "wrong", "", 401),
        ("/mcp", "sender-fixture", "", 406),
        (
            "/mcp",
            "sender-fixture",
            "Accept: application/json\r\n",
            406,
        ),
        (
            "/mcp",
            "sender-fixture",
            "Origin: http://localhost\r\n",
            403,
        ),
        ("/mcp", "sender-fixture", ACCEPT_MCP, 200),
        ("/mailbox/mcp", "sender-fixture", ACCEPT_MCP, 404),
    ] {
        assert_eq!(f.post(path, token, headers, ping).0, status);
    }

    let (status, reply) = f.rpc("sender-fixture", "initialize", json!({
        "protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}
    }));
    assert_eq!(status, 200);
    assert_eq!(reply["id"], "generic-test");
    assert_eq!(reply["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(reply["result"]["serverInfo"]["name"], "999k");
    assert!(reply["result"]["capabilities"].get("events").is_none());

    let initialized = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
    assert_eq!(
        f.post("/mcp", "sender-fixture", ACCEPT_MCP, initialized),
        (202, Vec::new())
    );
    let (status, listed) = f.rpc("sender-fixture", "tools/list", json!({}));
    assert_eq!(status, 200);
    let tools = listed["result"]["tools"].as_array().unwrap();
    assert!(tools.iter().any(|tool| tool["name"] == "p-999k_request"));
    let find = |name: &str| tools.iter().find(|tool| tool["name"] == name).unwrap();
    let schema = &find("p-999k_send")["inputSchema"];
    assert_eq!(schema["required"], json!(["sender", "recipient", "body"]));
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        find("p-999k_receive")["inputSchema"]["required"],
        json!(["recipient"])
    );
    for method in ["resources/list", "events/list"] {
        let (status, response) = f.rpc("sender-fixture", method, json!({}));
        assert_eq!(status, 200);
        assert_eq!(response["error"]["code"], -32601);
    }

    assert_eq!(
        f.post(
            "/mcp",
            "sender-fixture",
            ACCEPT_MCP,
            r#"{"jsonrpc":"2.0","id":1,"method":"ping","method":"tools/list"}"#
        )
        .0,
        400
    );
    for arguments in [json!(["sender", "worker"]), json!(false), json!("bad")] {
        let (status, response) = f.tool("sender-fixture", "p-999k_request", arguments);
        assert!(
            matches!(status, 400 | 415) || response.get("error").is_some(),
            "invalid arguments accepted: {status} {response}"
        );
    }
    let (status, unknown) = f.tool("sender-fixture", "not_a_tool", json!({}));
    assert_eq!(status, 200);
    assert_eq!(unknown["error"]["code"], -32602);
    let (status, invalid) = f.tool(
        "worker-fixture",
        "p-999k_receive",
        json!({"lease_seconds":30}),
    );
    assert_eq!(status, 200);
    assert_eq!(invalid["error"]["code"], -32602);
}

#[test]
fn generic_mcp_rpc_preserves_identity_operation_mailbox_and_receipt_guards() {
    let f = GenericFixture::new();
    let request = json!({"sender":"sender","recipient":"worker","body":"synthetic RPC"});
    let forbidden = (403, json!({"error":{"code":"forbidden"}}));
    assert_eq!(
        f.tool("observer-fixture", "p-999k_request", request.clone()),
        forbidden
    );
    for args in [
        json!({"sender":"observer","recipient":"worker","body":"spoof"}),
        json!({"sender":"sender","recipient":"outside","body":"outside target"}),
    ] {
        assert_eq!(f.tool("sender-fixture", "p-999k_request", args), forbidden);
    }
    let queued = unpack(f.tool("sender-fixture", "p-999k_request", request));
    let id = &queued["message"]["id"];
    assert_eq!(
        f.tool(
            "worker-fixture",
            "p-999k_receive",
            json!({"recipient":"outside"})
        ),
        forbidden
    );
    let receive = unpack(f.tool(
        "worker-fixture",
        "p-999k_receive",
        json!({"recipient":"worker"}),
    ));
    assert_eq!(&receive["message"]["id"], id);
    let answer = json!({"outcome":"success","value":{"ok":true}});
    assert_eq!(
        f.tool(
            "worker-fixture",
            "p-999k_respond",
            json!({"recipient":"worker","id":id,"receipt":"wrong","result":answer})
        ),
        (409, json!({"error":{"code":"stale_receipt"}})),
    );
    let completed = unpack(f.tool(
        "worker-fixture",
        "p-999k_respond",
        json!({"recipient":"worker","id":id,"receipt":receive["receipt"],"result":answer}),
    ));
    assert_eq!(completed, answer);
    assert_eq!(
        f.tool(
            "sender-fixture",
            "p-999k_status",
            json!({"requester":"worker","id":id})
        ),
        forbidden
    );
    let status = unpack(f.tool(
        "sender-fixture",
        "p-999k_status",
        json!({"requester":"sender","id":id}),
    ));
    assert_eq!(status["state"], "answered");
}

#[test]
fn generic_raw_http_and_mcp_keep_their_operations_and_authority_separate() {
    let f = GenericFixture::new();
    let send = json!({"sender":"sender","recipient":"worker","body":"synthetic send"});
    assert_eq!(
        f.http("/messages/send", "sender-fixture", send.clone()).0,
        200
    );
    assert_eq!(f.http("/messages/send", "observer-fixture", send).0, 403);
    assert_eq!(
        f.tool("sender-fixture", "p-999k_send", json!({"sender":"sender","recipient":"worker,observer","body":"synthetic","idempotency_key":"subset"})),
        (503, json!({"error":{"code":"recipient_preflight_unavailable"}})),
    );
    let rows: i64 = rusqlite::Connection::open(&f.state.db)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 1);

    for invalid in [
        json!(0),
        Value::Null,
        json!(u64::MAX),
        json!(-1),
        json!(1.5),
        json!("30"),
    ] {
        let args = json!({"recipient":"worker","lease_seconds":invalid});
        assert_eq!(
            f.http("/rpc/receive", "worker-fixture", args.clone()).0,
            400
        );
        let (status, response) = f.tool("worker-fixture", "p-999k_receive", args);
        assert!(status == 400 || response["error"]["code"] == -32602);
    }
    for (mcp, args, seconds) in [
        (true, json!({"recipient":"worker"}), 30),
        (false, json!({"recipient":"worker"}), 30),
        (true, json!({"recipient":"worker","lease_seconds":75}), 75),
        (false, json!({"recipient":"worker","lease_seconds":75}), 75),
    ] {
        let (status, queued) = f.http(
            "/rpc/request",
            "sender-fixture",
            json!({"sender":"sender","recipient":"worker","body":"synthetic RPC"}),
        );
        assert_eq!(status, 200);
        let now = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
        };
        let before = now();
        let delivery = if mcp {
            unpack(f.tool("worker-fixture", "p-999k_receive", args))
        } else {
            let (status, result) = f.http("/rpc/receive", "worker-fixture", args);
            assert_eq!(status, 200);
            result
        };
        let after = now();
        assert_eq!(delivery["message"]["id"], queued["message"]["id"]);
        let until = delivery["lease_until_ms"].as_i64().unwrap();
        assert!((before + seconds * 1000..=after + seconds * 1000).contains(&until));
    }
    assert_eq!(
        f.http(
            "/rpc/receive",
            "worker-fixture",
            json!({"recipient":"worker"})
        ),
        (200, Value::Null)
    );
}

#[test]
fn request_fields_and_error_mapping_are_safe() {
    assert!(decode::<StatusBody>(br#"{"requester":"a","id":"x","identity":"admin"}"#).is_err());
    assert_eq!(
        mapped(Error::Invalid("private data")),
        (400, "invalid_input")
    );
    assert_eq!(mapped(Error::StaleReceipt), (409, "stale_receipt"));
}

/// Change the route at one of the checks that start with [`engine::Adapter::check_open`].
pub(super) struct Changing<'a, R> {
    pub(super) route: R,
    pub(super) seen: Cell<usize>,
    pub(super) at: usize,
    pub(super) change: &'a dyn Fn(),
}
impl<R: engine::Adapter> engine::Adapter for Changing<'_, R> {
    fn authorize(&self, operations: &[engine::Operation]) -> Result<engine::Authority, Fault> {
        self.route.authorize(operations)
    }
    fn check_open(&self) -> Result<(), Fault> {
        self.seen.set(self.seen.get() + 1);
        if self.seen.get() == self.at {
            (self.change)();
        }
        self.route.check_open()
    }
    fn waits(&self) -> &p_999k::mailbox_waits::WaitRooms {
        self.route.waits()
    }
}

/// Each value in the messages and in the reply table.
fn stored(db: &std::path::Path, table: &str) -> Vec<String> {
    let connection = rusqlite::Connection::open(db).unwrap();
    let mut found = Vec::new();
    for table in ["messages", table] {
        let mut statement = connection
            .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
            .unwrap();
        let columns = statement.column_count();
        let mut rows = statement.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            found.extend((0..columns).map(|column| format!("{:?}", row.get_ref(column).unwrap())));
        }
    }
    found
}

/// Revoke the peer `hermes` before the read of its request, and between that read and the
/// commit, for a new reply and for a repeat. The queue must not change.
pub(super) fn revoke_during_a_reply<R: engine::Adapter>(
    db: &std::path::Path,
    mailbox: &str,
    profile: &engine::Profile,
    registry: &dyn Fn(bool),
    route: impl Fn(Instant) -> R,
) {
    let table = if mailbox == "muse" {
        "muse_mailbox_replies"
    } else {
        "grok_mailbox_replies"
    };
    let id = Queue::open_existing(db)
        .unwrap()
        .send(Envelope {
            sender: "hermes".into(),
            recipient: mailbox.into(),
            body: "synthetic request".into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap()
        .message
        .id;
    let reply = |at: usize| {
        registry(false);
        let deadline = Instant::now() + Duration::from_secs(5);
        let adapter = Changing {
            route: route(deadline),
            seen: Cell::new(0),
            at,
            change: &|| registry(true),
        };
        let arguments = json!({"message_id":id,"body":"synthetic reply"});
        let result = engine::call(&adapter, profile, db, deadline, "p-999k_reply", arguments);
        (result, adapter.seen.get())
    };
    for duplicate in [false, true] {
        let before = stored(db, table);
        // Check 1 starts the call. The next ones are before the queue opens, under the write
        // lock before the read of the request, and after that read before the commit.
        for at in 2..=4 {
            let (result, checks) = reply(at);
            assert_eq!(
                result,
                Err((404, "message_not_available")),
                "{duplicate} {at}"
            );
            assert_eq!(checks, at.max(3), "{duplicate} {at}");
            assert_eq!(stored(db, table), before, "{duplicate} {at}");
        }
        let (result, checks) = reply(0);
        assert_eq!(checks, 4);
        assert_eq!(result.unwrap()["duplicate"], duplicate);
        assert_ne!(stored(db, table).len(), 0);
    }
}
