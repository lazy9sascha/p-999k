//! Real-binary comparison of built-in defaults and explicit synthetic route/policy mounts.
use p_999k::{Envelope, Queue, mailbox_catalog as catalog};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, Write},
    net::{TcpListener, TcpStream},
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::LazyLock,
    time::Duration,
};

const BIN: &str = env!("CARGO_BIN_EXE_999k");
const DB: &str = "999k-cloud-queue.sqlite3";
const REG: &str = "999k-cloud-registration.json";
static ROLES: LazyLock<[(&catalog::HttpProfile, &str, &str); 5]> = LazyLock::new(|| {
    [
        (
            catalog::by_adapter(catalog::Adapter::Muse),
            "/fixture-muse/mcp",
            "test-muse",
        ),
        (
            catalog::by_adapter(catalog::Adapter::Dot),
            "/fixture-dot/mcp",
            "test-dot",
        ),
        (
            catalog::by_adapter(catalog::Adapter::Grok),
            "/fixture-grok-extraordinary-long-but-valid-lowercase-slug/mcp",
            "test-grok",
        ),
        (
            catalog::codex_http(),
            "/fixture-codex/mcp",
            "test-codex-cloud",
        ),
        (
            catalog::by_adapter(catalog::Adapter::Receiver),
            "/receiver",
            "test-codex-local",
        ),
    ]
});

fn private(path: &Path, payload: &Value) {
    fs::write(path, payload.to_string()).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn role_file(role: &catalog::HttpProfile) -> String {
    if role == catalog::by_adapter(catalog::Adapter::Grok) {
        format!("fixture-{}-{}.json", role.id, "section".repeat(15))
    } else {
        format!("fixture-{}.json", role.id)
    }
}

struct Fixture {
    home: tempfile::TempDir,
    db: PathBuf,
    manifest: PathBuf,
    _dot_home: tempfile::TempDir,
    dot_policy: PathBuf,
    muse_policy: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let dot_home = tempfile::tempdir().unwrap();
        fs::set_permissions(dot_home.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let muse_home = home.path().join("muse-private");
        fs::create_dir(&muse_home).unwrap();
        fs::set_permissions(&muse_home, fs::Permissions::from_mode(0o700)).unwrap();
        let dot_policy = dot_home
            .path()
            .join(role_file(catalog::by_adapter(catalog::Adapter::Dot)));
        let muse_policy = muse_home.join(role_file(catalog::by_adapter(catalog::Adapter::Muse)));
        let db = home.path().join(DB);
        let registry = home.path().join(REG);
        let manifest = home.path().join("profiles.json");
        drop(Queue::open(&db).unwrap());
        fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
        let registrations: serde_json::Map<String, Value> = ROLES
            .iter()
            .map(|(role, _, _)| (role.id.into(), json!({"mailbox":role.id,"revoked":false})))
            .collect();
        private(&registry, &Value::Object(registrations));
        let mut entries = Vec::new();
        for (role, route, token) in &*ROLES {
            let hash: String = Sha256::digest(token)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let payload = match role.adapter {
                catalog::Adapter::Receiver | catalog::Adapter::SharedMailbox => {
                    json!({"principals":[{"id":role.id,"token_sha256":hash,
                        "operations":if role.adapter == catalog::Adapter::Receiver {
                            vec!["receive", "reply"]
                        } else { vec!["read", "wait", "reply", "send"] },
                        "send_to":[],"mailboxes":[role.id],"revoked":false}]})
                }
                catalog::Adapter::Dot => json!({"principal":"999k-cloud-dot",
                    "mailbox":"dot","token_sha256":hash,"enabled":true,"registration":registry}),
                _ => json!({"principal":role.id,"mailbox":role.id,"token_sha256":hash,
                    "operations":["read","wait","reply","send"],"enabled":true,
                    "expires_at_ms":u64::MAX,"registration":registry}),
            };
            let selected = match role.adapter {
                catalog::Adapter::Dot => dot_policy.clone(),
                catalog::Adapter::Muse => muse_policy.clone(),
                _ => PathBuf::from(role_file(role)),
            };
            private(&home.path().join(&selected), &payload);
            private(&home.path().join(role.policy_file), &payload);
            entries.push(json!({"adapter":role.id,"route":route,"policy":selected}));
        }
        private(&manifest, &json!({"profiles":entries}));
        p_999k::muse_mailbox::prepare(&db).unwrap();
        p_999k::grok_mailbox::prepare(&db).unwrap();
        p_999k::dot_profile::check(&db, &dot_policy, true).unwrap();
        Self {
            home,
            db,
            manifest,
            _dot_home: dot_home,
            dot_policy,
            muse_policy,
        }
    }
    fn command(&self, port: u16) -> Command {
        let mut command = Command::new(BIN);
        command
            .env_clear()
            .args(["serve-hub", "--queue"])
            .arg(&self.db)
            .args(["--port", &port.to_string(), "--seconds", "20"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }
    fn start(&self, explicit: bool) -> Hub {
        let port = Hub::available_port();
        let mut command = self.command(port);
        if explicit {
            command.arg("--profiles-file").arg(&self.manifest);
        } else {
            command.arg("--bundled-profiles");
        }
        let (hub, ready) = Hub::launch(port, &mut command);
        assert_eq!(ready["profiles_fingerprint"].is_string(), explicit);
        assert_eq!(ready["generic_enabled"], false);
        for (role, _, _) in &*ROLES {
            assert_eq!(ready[role.enabled_key], true);
        }
        hub
    }
}

struct Hub {
    child: Child,
    port: u16,
}
impl Drop for Hub {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Hub {
    fn available_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    fn launch(port: u16, command: &mut Command) -> (Self, Value) {
        let mut diagnostics = tempfile::tempfile().unwrap();
        command.stderr(diagnostics.try_clone().unwrap());
        let mut hub = Self {
            child: command.spawn().unwrap(),
            port,
        };
        let mut line = String::new();
        BufReader::new(hub.child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        if line.is_empty() {
            let mut diagnostic = String::new();
            diagnostics.rewind().unwrap();
            diagnostics.read_to_string(&mut diagnostic).unwrap();
            panic!("synthetic hub failed: {diagnostic}");
        }
        let ready = serde_json::from_str(&line).unwrap();
        (hub, ready)
    }

    fn request(&self, route: &str, token: &str, body: &Value) -> (u16, Value) {
        let body = body.to_string();
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(4)))
            .unwrap();
        write!(stream, "POST {route} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\n\r\n{body}", self.port, body.len()).unwrap();
        let mut bytes = String::new();
        stream.read_to_string(&mut bytes).unwrap();
        let (hdr, body) = bytes.split_once("\r\n\r\n").unwrap();
        (
            hdr.split_whitespace().nth(1).unwrap().parse().unwrap(),
            serde_json::from_str(body).unwrap_or_else(|_| Value::String(body.into())),
        )
    }
}

#[test]
fn managed_restart_serves_cue_while_muse_policy_is_broken() {
    let fixture = Fixture::new();
    let home = fixture.home.path();
    let registrations = home.join(REG);
    let mut peers: Value = serde_json::from_slice(&fs::read(&registrations).unwrap()).unwrap();
    peers["cue"] = json!({"mailbox":"cue","revoked":false});
    private(&registrations, &peers);
    let cue_policy = home.join("cue-policy.json");
    let cue_digest: String = Sha256::digest(b"test-cue")
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    private(
        &cue_policy,
        &json!({"principals":[{
            "id":"cue","token_sha256":cue_digest,"operations":["read","wait","reply"],
            "send_to":[],"mailboxes":["cue"],"revoked":false
        }]}),
    );
    let dir = home.join(".999k-lifecycle");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    let row = |route: &str, policy: &Path| {
        json!({
            "phase":"active","source":{"route":route,"policy":policy},"policy":policy
        })
    };
    let port = Hub::available_port();
    private(
        &dir.join("profiles.json"),
        &json!({
            "port":port, "registration":registrations, "profiles":{
                "muse":row("/muse/mcp", &fixture.muse_policy), "cue":row("/cue/mcp", &cue_policy)
            }
        }),
    );
    let restart = || {
        let mut command = Command::new(BIN);
        command
            .env_clear()
            .args(["serve-managed", "--home"])
            .arg(home)
            .stdin(Stdio::null())
            .stdout(Stdio::piped());
        Hub::launch(port, &mut command)
    };
    let tools = json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}});
    let original = fs::read(&fixture.muse_policy).unwrap();
    for broken in [false, true, false] {
        fs::write(
            &fixture.muse_policy,
            if broken { b"{".as_slice() } else { &original },
        )
        .unwrap();
        let (hub, ready) = restart();
        assert_eq!(ready["muse_enabled"], !broken);
        assert_eq!(ready["cue_enabled"], true);
        assert!(hub.request("/cue/mcp", "test-cue", &tools).1["result"]["tools"].is_array());
        let muse = hub.request("/muse/mcp", "test-muse", &tools);
        assert_eq!(muse.1["result"]["tools"].is_array(), !broken);
        if broken {
            assert!(muse.0 >= 400 || muse.1.get("error").is_some());
        }
        let (status, reply) = hub.request("/cue/mcp", "test-muse", &tools);
        assert!(status >= 400 || reply.get("error").is_some());
    }
}

#[test]
fn renamed_policy_and_route_preserve_each_real_adapters_authority_and_tools() {
    let fixture = Fixture::new();
    OpenOptions::new()
        .append(true)
        .open(&fixture.manifest)
        .unwrap()
        .write_all(&[b' '; 8192])
        .unwrap();
    fs::set_permissions(&fixture.manifest, fs::Permissions::from_mode(0o400)).unwrap();
    let tools = json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}});
    let receiver = json!({"recipient":"codex-local","session_id":"fixture","profile_id":"fixture",
        "action":{"operation":"authorize","message_id":null}});
    let body_for = |role: &catalog::HttpProfile| {
        if role.adapter == catalog::Adapter::Receiver {
            &receiver
        } else {
            &tools
        }
    };
    let stock = fixture.start(false);
    let stock_replies = ROLES
        .iter()
        .map(|(role, _, token)| {
            let body = body_for(role);
            (
                stock.request(role.route, token, body),
                stock.request(role.route, "test-foreign", body),
            )
        })
        .collect::<Vec<_>>();
    drop(stock);
    let remapped = fixture.start(true);
    for ((role, route, token), (old, old_denial)) in ROLES.iter().zip(stock_replies) {
        let body = body_for(role);
        let new = remapped.request(route, token, body);
        assert_eq!(old.0, 200, "{}: {:?}", role.id, old);
        assert_eq!(old, new, "{}", role.id);
        if role.adapter != catalog::Adapter::Receiver {
            assert!(!old.1["result"]["tools"].as_array().unwrap().is_empty());
            assert_eq!(remapped.request(role.route, token, body).0, 404);
        }
        let new_denial = remapped.request(route, "test-foreign", body);
        assert!(old_denial.0 >= 400 || old_denial.1.get("error").is_some());
        assert_eq!(old_denial, new_denial, "{}", role.id);
    }
    assert_eq!(remapped.request("/mcp", "test-muse", &tools).0, 404);
    // The mounted external policy is still reopened and checked on each request.
    fs::set_permissions(&fixture.dot_policy, fs::Permissions::from_mode(0o644)).unwrap();
    let blocked = remapped.request("/fixture-dot/mcp", "test-dot", &tools);
    assert_eq!(
        blocked,
        (503, json!({"error":{"code":"policy_unavailable"}}))
    );
    drop(remapped);
    let stock = fixture.start(false);
    assert_eq!(
        stock
            .request(
                catalog::by_adapter(catalog::Adapter::Dot).route,
                "test-dot",
                &tools
            )
            .0,
        200
    );
    let help = Command::new(BIN).args(["run", "--help"]).output().unwrap();
    assert!(
        String::from_utf8(help.stdout)
            .unwrap()
            .contains("[default: 54843]")
    );
}

#[test]
fn inbox_schema_and_filters_match_across_registered_mcp_routes() {
    let fixture = Fixture::new();
    let hub = fixture.start(false);
    let mut queue = Queue::open_existing(&fixture.db).unwrap();
    for (role, _, token) in &ROLES[..4] {
        check_inbox_surface(&hub, role.route, token, &mut queue, role.id, "codex-local");
    }

    let local_home = fixture.home.path().join("registered-local");
    let name = "fixture-local";
    let init = Command::new(BIN)
        .env_clear()
        .args(["init", name, "--home"])
        .arg(&local_home)
        .output()
        .unwrap();
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let profile: Value = serde_json::from_slice(&init.stdout).unwrap();
    let token = fs::read_to_string(profile["token_file"].as_str().unwrap()).unwrap();
    let port = Hub::available_port();
    let (local_hub, ready) = Hub::launch(
        port,
        Command::new(BIN)
            .env_clear()
            .args(["serve-hub", "--mailbox-home"])
            .arg(&local_home)
            .args(["--port", &port.to_string(), "--seconds", "20"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    );
    assert_eq!(ready["local_mailbox_enabled"], true);
    let mut local_queue =
        Queue::open_existing(local_home.join("local-mailboxes/mailboxes.sqlite3")).unwrap();
    // A staged local profile has read authority for self-messages only.
    check_inbox_surface(
        &local_hub,
        profile["route"].as_str().unwrap(),
        &token,
        &mut local_queue,
        name,
        name,
    );
}

fn check_inbox_surface(
    hub: &Hub,
    route: &str,
    token: &str,
    queue: &mut Queue,
    mailbox: &str,
    peer: &str,
) {
    let request = |method, params| {
        let (status, response) = hub.request(
            route,
            token,
            &json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
        );
        assert_eq!(status, 200, "{route}: {response}");
        response
    };
    let listed = request("tools/list", json!({}));
    let listing = listed["result"]["tools"].as_array().unwrap();
    assert!(
        listing.iter().all(|tool| tool["name"]
            .as_str()
            .is_some_and(|name| name.starts_with("p-999k_"))),
        "unexpected public tool name on {route}"
    );
    let mut inbox = listing.iter().filter(|tool| tool["name"] == "p-999k_inbox");
    let tool = inbox
        .next()
        .unwrap_or_else(|| panic!("missing inbox on {route}"));
    assert!(inbox.next().is_none(), "duplicate inbox on {route}");
    assert_eq!(
        tool["inputSchema"],
        p_999k::mailbox_tools::inbox_tool()["inputSchema"],
        "{route}"
    );
    let properties = &tool["inputSchema"]["properties"];
    assert_eq!(properties["scope"]["default"], "inbox");
    assert_eq!(properties["query"]["type"], "string");
    assert_eq!(properties["order"]["default"], "newest");
    assert_eq!(tool["annotations"]["readOnlyHint"], true);

    let call_tool = |name, arguments| {
        let response = request("tools/call", json!({"name":name,"arguments":arguments}));
        assert!(response.get("error").is_none(), "{route}: {response}");
        assert_ne!(response["result"]["isError"], true, "{route}: {response}");
        serde_json::from_str::<Value>(response["result"]["content"][0]["text"].as_str().unwrap())
            .unwrap()
    };
    let mut send = |sender: &str, recipient: &str, body: &str| {
        queue
            .send(Envelope {
                sender: sender.into(),
                recipient: recipient.into(),
                body: body.into(),
                correlation_id: None,
                in_reply_to: None,
                idempotency_key: None,
            })
            .unwrap()
            .message
            .id
    };
    let oldest = send(peer, mailbox, "oldest marker 10%_");
    let outgoing = if mailbox == peer {
        send(mailbox, peer, "sent marker 10%_")
    } else {
        let sent = call_tool(
            "p-999k_send",
            json!({"recipient":peer,"body":"sent marker 10%_","idempotency_key":"inbox-parity","continue_from_message_id":oldest}),
        );
        sent["message_id"]
            .as_str()
            .or_else(|| sent["message"]["id"].as_str())
            .unwrap()
            .to_owned()
    };
    let nonmatch = send(peer, mailbox, "similar marker 10zz");
    let newest = send(peer, mailbox, "newest marker 10%_");
    send("unregistered-peer", mailbox, "hidden incoming marker 10%_");
    send(mailbox, "unregistered-peer", "hidden outgoing marker 10%_");
    send(
        "unregistered-peer",
        "outside-mailbox",
        "unrelated marker 10%_",
    );

    let call = |arguments| call_tool("p-999k_inbox", arguments);
    let ids = |page: &Value| {
        assert_eq!(page["metadata_only"], true);
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| {
                assert!(message.get("body").is_none());
                assert!(message.get("envelope").is_none());
                assert!(message.get("receipt").is_none());
                message["id"].as_str().unwrap().to_owned()
            })
            .collect::<Vec<_>>()
    };

    let mut inbox_matches = vec![newest.clone()];
    if mailbox == peer {
        inbox_matches.push(outgoing.clone());
    }
    inbox_matches.push(oldest.clone());
    let mut default_order = inbox_matches.clone();
    default_order.insert(1, nonmatch);
    assert_eq!(
        ids(&call(json!({}))),
        default_order,
        "default inbox at {route}"
    );
    assert_eq!(
        ids(&call(json!({"query":"MARKER 10%_"}))),
        inbox_matches,
        "filtered inbox at {route}"
    );
    let first = call(json!({"scope":"all","query":"10%_","order":"oldest","limit":1}));
    assert_eq!(
        ids(&first),
        std::slice::from_ref(&oldest),
        "first filtered page at {route}"
    );
    assert!(first["next_continuation"].is_string(), "{route}: {first}");
    let next = call(
        json!({"scope":"all","query":"10%_","order":"oldest","continuation":first["next_continuation"]}),
    );
    assert_eq!(
        ids(&next),
        [outgoing.clone(), newest],
        "second filtered page at {route}"
    );
    assert!(next["next_continuation"].is_null(), "{route}: {next}");
    let conversation = &next["messages"][0]["conversation_id"];
    assert_eq!(
        conversation,
        if mailbox == peer { &outgoing } else { &oldest }
    );
    let thread = call_tool(
        "p-999k_read_thread",
        json!({"conversation_id":conversation}),
    );
    let sent = thread["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["message_id"] == outgoing)
        .unwrap();
    assert_eq!(sent["body"], "sent marker 10%_");
}

#[test]
fn explicit_manifest_rejects_collisions_paths_and_pinned_content_drift() {
    let fixture = Fixture::new();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let linked_policy = fixture.home.path().join("linked-policy.json");
    symlink(&fixture.muse_policy, &linked_policy).unwrap();
    let linked_parent = fixture.home.path().join("linked-parent");
    symlink(fixture.muse_policy.parent().unwrap(), &linked_parent).unwrap();
    let filename = fixture.muse_policy.file_name().unwrap();
    let bare = role_file(catalog::by_adapter(catalog::Adapter::Grok));
    for entries in [
        json!([{"adapter":"vooy","route":"/vooy/mcp","policy":fixture.muse_policy}]),
        json!([{"adapter":"muse","route":"/dot/mcp","policy":fixture.muse_policy}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":"../fixture-muse.json"}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":"muse-private/fixture-muse.json"}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":fixture.home.path().join("muse-private/../muse-private").join(filename)}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":fixture.home.path().join("muse-private/.").join(filename)}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":linked_policy}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":linked_parent.join(filename)}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":"missing.json"}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":fixture.muse_policy},
               {"adapter":"dot","route":"/fixture/mcp","policy":fixture.dot_policy}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":fixture.muse_policy},
               {"adapter":"muse","route":"/other/mcp","policy":fixture.dot_policy}]),
        json!([{"adapter":"muse","route":"/fixture/mcp","policy":bare},
               {"adapter":"dot","route":"/other/mcp","policy":fixture.home.path().join(&bare)}]),
        json!([{"adapter":"codex-local","route":"/fixture-receiver/mcp","policy":"fixture-codex-local.json"}]),
    ] {
        private(&fixture.manifest, &json!({"profiles":entries}));
        let mut command = fixture.command(port);
        let result = command
            .arg("--profiles-file")
            .arg(&fixture.manifest)
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
    }
    private(
        &fixture.manifest,
        &json!({"profiles":[{"adapter":"muse","route":"/fixture/mcp",
        "policy":fixture.muse_policy}]}),
    );
    let original = fs::read(&fixture.manifest).unwrap();
    for (contents, mode) in [
        (original.clone(), 0o644),
        (
            [
                original.clone(),
                vec![b' '; p_999k::private_file::MAX_PRIVATE_CONFIG_BYTES as usize],
            ]
            .concat(),
            0o600,
        ),
    ] {
        fs::write(&fixture.manifest, contents).unwrap();
        fs::set_permissions(&fixture.manifest, fs::Permissions::from_mode(mode)).unwrap();
        let result = fixture
            .command(port)
            .arg("--profiles-file")
            .arg(&fixture.manifest)
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
    }
    fs::write(&fixture.manifest, original).unwrap();
    let result = fixture
        .command(port)
        .arg("--profiles-file")
        .arg(&fixture.manifest)
        .args(["--profiles-fingerprint", &"0".repeat(64)])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&result.stderr).contains("manifest changed before hub startup")
    );
}

#[test]
fn registered_send_admits_only_readable_idempotent_ordinary_requests() {
    let fixture = Fixture::new();
    let hub = fixture.start(true);
    let (muse, dot, grok, codex) = (ROLES[0], ROLES[1], ROLES[2], ROLES[3]);
    let request = |role: (&catalog::HttpProfile, &str, &str), method: &str, params: Value| {
        let (status, value) = hub.request(
            role.1,
            role.2,
            &json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
        );
        assert_eq!(status, 200);
        value
    };
    let tool = |role, name, arguments| {
        request(
            role,
            "tools/call",
            json!({"name":name,"arguments":arguments}),
        )
    };
    let content = |response: &Value| -> Value {
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
    };
    let accepted = |response: Value| {
        assert!(response.get("error").is_none(), "{response}");
        assert_ne!(response["result"]["isError"], true, "{response}");
        content(&response)
    };
    let rejected = |response: Value, reason| {
        if reason == "invalid_fields" {
            assert_eq!(response["error"]["code"], -32602);
            assert_eq!(response["error"]["message"], reason);
        } else {
            assert_eq!(response["result"]["isError"], true);
            assert_eq!(content(&response), json!({"error":reason}));
        }
    };
    let count = || {
        rusqlite::Connection::open(&fixture.db)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM messages", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };
    let common = p_999k::MAX_REQUEST_WRITE_BYTES;
    let deferred = p_999k::muse_mailbox::MAX_REQUEST_BYTES;
    for (sender, deferred_recipient) in [(muse, grok), (grok, muse)] {
        let tools = request(sender, "tools/list", json!({}));
        let send = tools["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "p-999k_send")
            .unwrap();
        let schema = &send["inputSchema"];
        assert!(
            schema["required"]
                .as_array()
                .unwrap()
                .contains(&json!("idempotency_key"))
        );
        assert!(schema["properties"].get("in_reply_to").is_none());

        let recipient = deferred_recipient.0.id;
        let valid = json!({"recipient":recipient,"body":"test","idempotency_key":"test"});
        let mut missing = valid.clone();
        missing.as_object_mut().unwrap().remove("idempotency_key");
        rejected(tool(sender, "p-999k_send", missing), "invalid_fields");
        for (field, value, reason) in [
            ("idempotency_key", Value::Null, "invalid_fields"),
            ("idempotency_key", json!(" \n\u{1c}"), "invalid_fields"),
            ("idempotency_key", json!("é".repeat(65)), "invalid_fields"),
            ("in_reply_to", json!("unbound"), "invalid_fields"),
            ("body", json!("\t \u{1c}"), "invalid_body"),
            (
                "body",
                json!("é".repeat(deferred / 2) + "x"),
                "invalid_body",
            ),
            ("correlation_id", json!("café"), "invalid_fields"),
            ("correlation_id", json!("x".repeat(129)), "invalid_fields"),
        ] {
            let mut invalid = valid.clone();
            invalid[field] = value;
            rejected(tool(sender, "p-999k_send", invalid), reason);
        }
        rejected(
            tool(
                sender,
                "p-999k_send",
                json!({"recipient":dot.0.id,"body":"é".repeat(common / 2) + "x","idempotency_key":"test"}),
            ),
            "invalid_body",
        );
    }
    rejected(
        tool(
            codex,
            "p-999k_send",
            json!({
                "recipient":muse.0.id,"body":"test","idempotency_key":"test","correlation_id":"café"
            }),
        ),
        "invalid_fields",
    );
    rejected(
        tool(
            codex,
            "p-999k_send",
            json!({
                "recipient":dot.0.id,"body":" \u{1c}","idempotency_key":"test"
            }),
        ),
        "invalid_body",
    );
    let denied = tool(
        dot,
        "p-999k_send",
        json!({
            "recipient":grok.0.id,"body":"test","idempotency_key":"test",
            "conversation":{"conversation_id":"café","participants":[{"mailbox":grok.0.id,"role":"to"}]}
        }),
    );
    rejected(denied, "invalid_conversation_identifier");
    assert_eq!(count(), 0);

    for (sender, recipient, limit) in [
        (muse, grok, deferred),
        (grok, muse, deferred),
        (muse, dot, common),
        (grok, codex, common),
    ] {
        let body = "é".repeat(limit / 2);
        let key = "é".repeat(64);
        let correlation = "c".repeat(128);
        let send = json!({"recipient":recipient.0.id,"body":body,"idempotency_key":key,"correlation_id":correlation});
        let first = accepted(tool(sender, "p-999k_send", send.clone()));
        assert_eq!(first["duplicate"], false);
        let id = &first["message"]["id"];
        let replay = accepted(tool(sender, "p-999k_send", send.clone()));
        assert_eq!(replay["duplicate"], true);
        assert_eq!(&replay["message"]["id"], id);
        let mut changed = send;
        changed["body"] = json!("different request");
        rejected(tool(sender, "p-999k_send", changed), "conflict");

        let read = accepted(tool(recipient, "p-999k_read", json!({"message_id":id})));
        let observed = read.get("envelope").unwrap_or(&read);
        assert_eq!(observed["body"], body);
        assert_eq!(observed["correlation_id"], correlation);

        let answer = if recipient.0.adapter == catalog::Adapter::Dot {
            "answer".to_owned()
        } else {
            "é".repeat(p_999k::muse_mailbox::MAX_REPLY_BYTES / 2)
        };
        let complete = accepted(tool(
            recipient,
            "p-999k_reply",
            json!({"message_id":id,"body":answer}),
        ));
        let reply = accepted(tool(
            sender,
            "p-999k_read",
            json!({"message_id":complete["reply_id"]}),
        ));
        assert_eq!(reply["body"], answer);
        assert_eq!(reply["correlation_id"], correlation);
    }
    assert_eq!(count(), 8);

    // Mixed recipients keep existing per-copy results. Rejected means no row was inserted.
    let subset = accepted(tool(
        muse,
        "p-999k_send",
        json!({
            "recipient":format!("{},{}", grok.0.id, dot.0.id),
            "body":"x".repeat(common + 1),
            "idempotency_key":"subset-test"
        }),
    ));
    assert_eq!(subset["accepted"], 1);
    assert_eq!(subset["recipients"][0]["state"], "accepted");
    assert_eq!(subset["recipients"][1]["state"], "rejected");
    assert_eq!(subset["recipients"][1]["error"], "invalid_body");
    assert_eq!(count(), 9);
}

#[test]
fn muse_and_grok_continuations_require_both_read_and_send() {
    let fixture = Fixture::new();
    let hub = fixture.start(true);
    let mut queue = Queue::open_existing(&fixture.db).unwrap();
    for index in [0, 2] {
        let (role, route, token) = ROLES[index];
        let policy_path = if index == 0 {
            fixture.muse_policy.clone()
        } else {
            fixture.home.path().join(role_file(role))
        };
        let mut policy: Value = serde_json::from_slice(&fs::read(&policy_path).unwrap()).unwrap();
        let parent = queue
            .send(p_999k::Envelope {
                sender: "dot".into(),
                recipient: role.id.into(),
                body: "fixture parent".into(),
                correlation_id: None,
                in_reply_to: None,
                idempotency_key: None,
            })
            .unwrap()
            .message;
        let args = json!({
            "recipient":"dot", "body":"fixture continuation", "idempotency_key":"continued",
            "continue_from_message_id":parent.id
        });
        let call = |arguments| {
            let (status, response) = hub.request(
                route,
                token,
                &json!({
                    "jsonrpc":"2.0","id":1,"method":"tools/call",
                    "params":{"name":"p-999k_send","arguments":arguments}
                }),
            );
            assert_eq!(status, 200, "{response}");
            let result = &response["result"];
            let detail: Value =
                serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
            (result["isError"].clone(), detail)
        };
        for grant in ["send", "read"] {
            policy["operations"] = json!([grant]);
            private(&policy_path, &policy);
            assert_eq!(
                call(args.clone()),
                (json!(true), json!({"error":"forbidden"}))
            );
        }
        policy["operations"] = json!(["send", "read"]);
        private(&policy_path, &policy);
        let (error, receipt) = call(args.clone());
        assert_eq!(error, false);
        assert_eq!(
            receipt["message"]["conversation_id"],
            parent.conversation_id
        );
        assert_eq!(receipt["duplicate"], false);
        assert_eq!(call(args).1["duplicate"], true);
    }
}

#[test]
fn thread_reads_are_per_mailbox_even_after_an_authorized_continuation() {
    let fixture = Fixture::new();
    let hub = fixture.start(true);
    let tool = |role: usize, name: &str, args: Value| {
        let (_, route, token) = ROLES[role];
        let (status, value) = hub.request(
            route,
            token,
            &json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":name,"arguments":args}}),
        );
        (status, value)
    };
    let call = |role, name, args| {
        let (status, value) = tool(role, name, args);
        assert_eq!(status, 200, "{value}");
        let result = &value["result"];
        assert_ne!(result["isError"], true, "role {role}, {name}: {value}");
        serde_json::from_str::<Value>(result["content"][0]["text"].as_str().unwrap()).unwrap()
    };
    let thread = |role, conversation: &str, cursor: Option<&str>| {
        let mut args = json!({"conversation_id":conversation});
        if let Some(cursor) = cursor {
            args["cursor"] = json!(cursor);
        }
        call(role, "p-999k_read_thread", args)
    };
    let (a, b, c, outsider) = (1, 0, 2, 3); // Dot, Muse, Grok and Codex fixtures.
    let root = call(
        a,
        "p-999k_send",
        json!({"recipient":"muse","body":"A to B","idempotency_key":"root"}),
    );
    let root_id = root["message_id"].as_str().unwrap();
    assert_eq!(root["conversation_id"], root_id);
    assert_eq!(thread(c, root_id, None), thread(c, "unknown-fixture", None));
    assert_eq!(
        thread(outsider, root_id, None),
        thread(c, "unknown-fixture", None)
    );
    let observed = call(b, "p-999k_read", json!({"message_id":root_id}));
    assert_eq!(observed["message_id"], root_id);
    assert_eq!(observed["conversation_id"], root_id);
    let reply = call(
        b,
        "p-999k_reply",
        json!({"message_id":root_id,"body":"B to A terminal"}),
    );
    let reply_id = reply["reply_id"].as_str().unwrap();
    let continued = call(
        a,
        "p-999k_send",
        json!({"recipient":"grok-bot","body":"A to C, no old bodies","idempotency_key":"new","continue_from_message_id":reply_id}),
    );
    let continued_id = continued["message_id"].as_str().unwrap();
    assert_eq!(continued["conversation_id"], root_id);
    let visible = thread(c, root_id, None);
    assert_eq!(visible["messages"].as_array().unwrap().len(), 1);
    assert_eq!(visible["messages"][0]["message_id"], continued_id);
    assert_eq!(
        thread(b, root_id, None)["messages"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let denied = |parent| {
        tool(
            b,
            "p-999k_send",
            json!({
                "recipient":"dot","body":"denied","idempotency_key":"deny","continue_from_message_id":parent
            }),
        )
    };
    assert_eq!(denied(continued_id), denied("missing-fixture"));
    let new_root = call(
        b,
        "p-999k_send",
        json!({"recipient":"dot","body":"raw collision",
        "idempotency_key":"collision","correlation_id":root_id}),
    );
    assert_eq!(
        new_root["message"]["conversation_id"],
        new_root["message"]["id"]
    );
    assert_ne!(new_root["message"]["conversation_id"], root_id);

    let mut expected = vec![
        root_id.to_owned(),
        reply_id.to_owned(),
        continued_id.to_owned(),
    ];
    for i in 0..20 {
        let result = call(
            a,
            "p-999k_send",
            json!({"recipient":"muse","body":"later A to B",
            "idempotency_key":format!("later-{i}"),"continue_from_message_id":root_id}),
        );
        expected.push(result["message_id"].as_str().unwrap().into());
        assert_eq!(result["conversation_id"], root_id);
    }
    let before = fs::read(&fixture.db).unwrap();
    let ids = |page: &Value| {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["message_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let latest = thread(a, root_id, None);
    assert_eq!(ids(&latest), expected[3..]);
    let older = thread(a, root_id, latest["next_cursor"].as_str());
    assert_eq!(ids(&older), expected[..3]);
    assert!(older["next_cursor"].is_null());
    assert_eq!(older["messages"][1]["in_reply_to"], root_id);
    assert!(older["messages"][2]["in_reply_to"].is_null());
    let cursor_error = |cursor| {
        tool(
            c,
            "p-999k_read_thread",
            json!({
                "conversation_id":root_id,"cursor":cursor
            }),
        )
    };
    assert_eq!(cursor_error(root_id), cursor_error("missing-fixture"));
    assert_eq!(fs::read(&fixture.db).unwrap(), before);
}

#[test]
fn standalone_has_one_profile_manifest_option_and_no_per_app_flags() {
    let help = Command::new(BIN)
        .args(["serve-hub", "--help"])
        .output()
        .unwrap();
    assert!(help.status.success());
    let help = String::from_utf8(help.stdout).unwrap();
    assert!(help.contains("--profiles-file"));
    assert!(!help.contains("--bundled-profiles"));
    for removed in [
        "--muse-auth-policy",
        "--dot-auth-policy",
        "--grok-auth-policy",
        "--codex-auth-policy",
        "--codex-registration",
        "--receiver-auth-policy",
        "--receiver-registration",
    ] {
        assert!(!help.contains(removed), "{removed}");
        let result = Command::new(BIN)
            .arg("serve-hub")
            .arg(removed)
            .arg("policy.json")
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(2));
        assert!(
            String::from_utf8(result.stderr)
                .unwrap()
                .contains("unexpected argument")
        );
    }
}

#[test]
fn terminal_confirmation_reports_only_in_scope_domain_errors_over_rmcp() {
    let fixture = Fixture::new();
    let hub = fixture.start(true);
    let mut queue = Queue::open_existing(&fixture.db).unwrap();
    let conn = rusqlite::Connection::open(&fixture.db).unwrap();
    let ordinary = |sender: &str, recipient: &str| Envelope {
        sender: sender.into(),
        recipient: recipient.into(),
        body: "synthetic message".into(),
        correlation_id: None,
        in_reply_to: None,
        idempotency_key: None,
    };

    for role in [0, 2, 3] {
        let (profile, route, token) = ROLES[role];
        let hidden = "message_not_available";
        let call = |id: &str| {
            let (status, response) = hub.request(
                route,
                token,
                &json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
                    "name":"p-999k_confirm_terminal","arguments":{"message_id":id}}}),
            );
            assert_eq!(status, 200, "{response}");
            let result = &response["result"];
            let text = result["content"][0]["text"].as_str().unwrap();
            (
                result["isError"].as_bool().unwrap(),
                serde_json::from_str::<Value>(text).unwrap(),
            )
        };
        let state = |id: &str| -> (i64, Option<i64>) {
            conn.query_row(
                "SELECT attempts,acknowledged_at_ms FROM messages WHERE id=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
        };
        let incoming = queue.send(ordinary("dot", profile.id)).unwrap().message.id;
        let outgoing = queue.send(ordinary(profile.id, "dot")).unwrap().message.id;
        let foreign = queue
            .send(ordinary("dot", "codex-local"))
            .unwrap()
            .message
            .id;
        let unregistered = queue
            .send(ordinary("not-registered", profile.id))
            .unwrap()
            .message
            .id;
        let rpc = queue
            .request(ordinary("dot", profile.id))
            .unwrap()
            .message
            .id;
        let terminal = |parent: &str, correlation: &str| Envelope {
            correlation_id: Some(correlation.into()),
            in_reply_to: Some(parent.into()),
            ..ordinary("dot", profile.id)
        };
        let invalid = queue
            .send(terminal(&outgoing, "wrong-link"))
            .unwrap()
            .message
            .id;
        let answer = queue
            .send(terminal(&outgoing, &outgoing))
            .unwrap()
            .message
            .id;
        let claimed = queue
            .send(terminal(&outgoing, &outgoing))
            .unwrap()
            .message
            .id;
        let previous = queue
            .send(terminal(&outgoing, &outgoing))
            .unwrap()
            .message
            .id;
        conn.execute(
            "UPDATE messages SET attempts=1,lease_until_ms=?1,receipt='synthetic' WHERE id=?2",
            rusqlite::params![i64::MAX, claimed],
        )
        .unwrap();
        conn.execute(
            "UPDATE messages SET attempts=1,lease_until_ms=0 WHERE id=?1",
            [&previous],
        )
        .unwrap();
        conn.execute(
            "UPDATE messages SET acknowledged_at_ms=1 WHERE id=?1",
            [&outgoing],
        )
        .unwrap();
        conn.execute(
            "UPDATE messages SET conversation_id=(SELECT conversation_id FROM messages WHERE id=?1) WHERE id=?2",
            rusqlite::params![&outgoing, &answer],
        )
        .unwrap();

        assert_eq!(
            call(&incoming),
            (true, json!({"error":"terminal_answer_required"})),
            "{}",
            profile.id
        );
        if profile.adapter != catalog::Adapter::SharedMailbox {
            let wide = queue
                .send(Envelope {
                    body: "x".repeat(9000),
                    ..ordinary("dot", profile.id)
                })
                .unwrap()
                .message
                .id;
            assert_eq!(
                call(&wide),
                (true, json!({"error":"terminal_answer_required"})),
                "{}",
                profile.id
            );
            assert_eq!(state(&wide), (0, None));
        }
        for id in [
            &outgoing,
            &foreign,
            &unregistered,
            &rpc,
            &invalid,
            "nonexistent",
        ] {
            assert_eq!(
                call(id),
                (true, json!({"error":hidden})),
                "{}: {id}",
                profile.id
            );
        }
        for id in [&claimed, &previous] {
            assert_eq!(
                call(id),
                (true, json!({"error":"reconciliation_required"})),
                "{}",
                profile.id
            );
            assert_eq!(state(id), (1, None));
        }
        assert_eq!(state(&incoming), (0, None));
        assert_eq!(state(&answer), (0, None));
        assert_eq!(
            call(&answer),
            (
                false,
                json!({"duplicate":false,"message_id":answer,"state":"acknowledged"})
            )
        );
        let acknowledged = state(&answer);
        assert!(acknowledged.1.is_some());
        assert_eq!(
            call(&answer),
            (
                false,
                json!({"duplicate":true,"message_id":answer,"state":"acknowledged"})
            )
        );
        assert_eq!(state(&answer), acknowledged);
        assert_eq!(state(&outgoing), (0, Some(1)));

        let (status, rejected) = hub.request(
            route,
            "wrong-test-token",
            &json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
                "name":"p-999k_confirm_terminal","arguments":{"message_id":answer}}}),
        );
        assert_eq!(status, 401, "{rejected}");

        // Rotate the same registry while the hub is running. The next
        // confirmation must not reuse the earlier authorized snapshot.
        let registry = fixture.home.path().join(REG);
        let mut entries: Value = serde_json::from_slice(&fs::read(&registry).unwrap()).unwrap();
        entries["dot"]["revoked"] = json!(true);
        private(&registry, &entries);
        let unread = queue
            .send(terminal(&outgoing, &outgoing))
            .unwrap()
            .message
            .id;
        conn.execute(
            "UPDATE messages SET conversation_id=(SELECT conversation_id FROM messages WHERE id=?1) WHERE id=?2",
            rusqlite::params![&outgoing, &unread],
        )
        .unwrap();
        assert_eq!(call(&unread), (true, json!({"error":hidden})));
        assert_eq!(state(&unread), (0, None));
        entries["dot"]["revoked"] = json!(false);
        private(&registry, &entries);
        assert!(!call(&unread).0);

        // A reply-only credential cannot probe for any inbox IDs.
        let policy_path = if profile.adapter == catalog::Adapter::Muse {
            fixture.muse_policy.clone()
        } else {
            fixture.home.path().join(role_file(profile))
        };
        let mut policy: Value = serde_json::from_slice(&fs::read(&policy_path).unwrap()).unwrap();
        if profile.adapter == catalog::Adapter::SharedMailbox {
            policy["principals"][0]["operations"] = json!(["reply"]);
        } else {
            policy["operations"] = json!(["reply"]);
        }
        private(&policy_path, &policy);
        for id in [&incoming, &answer, "nonexistent"] {
            assert_eq!(
                call(id),
                (true, json!({"error":"forbidden"})),
                "{}",
                profile.id
            );
        }
    }
}

#[test]
fn stdio_uses_the_existing_hub_and_is_not_its_owner() {
    let help = Command::new(BIN).args(["init", "--help"]).output().unwrap();
    assert!(help.status.success());
    assert!(
        String::from_utf8(help.stdout)
            .unwrap()
            .contains("--stdio-socket")
    );
    let missing_apply = Command::new(BIN)
        .args(["init", "cue", "--stdio-socket"])
        .output()
        .unwrap();
    assert_eq!(missing_apply.status.code(), Some(2));
    assert!(
        String::from_utf8(missing_apply.stderr)
            .unwrap()
            .contains("--apply")
    );
    let fixture = Fixture::new();
    let port = Hub::available_port();
    let mut command = fixture.command(port);
    command.args(["--bundled-profiles", "--stdio-socket"]);
    let (hub, ready) = Hub::launch(port, &mut command);
    assert_eq!(ready["local_stdio_socket"], true);
    let token_path = |name: &str, token: &str| {
        let path = fixture.home.path().join(name);
        fs::write(&path, token).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    };
    let dot_token = token_path("dot.key", "test-dot");
    let muse_token = token_path("muse.key", "test-muse");
    let run = |mailbox: &str, token: &Path, peer: Option<&str>, inputs: &[Value]| {
        let mut command = Command::new(BIN);
        command.arg("stdio-mcp");
        if let Some(peer) = peer {
            command.args(["--peer", peer]);
        }
        let mut child = command
            .env_clear()
            .args(["--mailbox", mailbox, "--home"])
            .arg(fixture.home.path())
            .arg("--bearer-file")
            .arg(token)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        for frame in inputs {
            serde_json::to_writer(&mut input, frame).unwrap();
            input.write_all(b"\n").unwrap();
        }
        drop(input);
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
        let diagnostics = String::from_utf8(out.stderr).unwrap();
        assert!(!diagnostics.contains("test-dot") && !diagnostics.contains("test-muse"));
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(!text.contains("test-dot") && !text.contains("test-muse"));
        text.lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>()
    };
    let ping = json!({"jsonrpc":"2.0","id":"ping-before-init","method":"ping"});
    let reply = run("unmounted", &dot_token, None, &[ping]);
    assert_eq!(
        reply,
        [json!({"jsonrpc":"2.0","id":"ping-before-init","result":{}})]
    );
    let init = json!({"jsonrpc":"2.0","id":"init","method":"initialize","params":{
        "protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}
    }});
    assert_eq!(
        run(
            "dot",
            &muse_token,
            Some("muse"),
            std::slice::from_ref(&init)
        )[0]["error"]["code"],
        -32000
    );
    assert_eq!(
        run("unmounted", &dot_token, None, std::slice::from_ref(&init))[0]["error"]["code"],
        -32000
    );
    let scoped = run("dot", &dot_token, Some("muse"), std::slice::from_ref(&init));
    assert!(
        scoped[0]["result"]["instructions"]
            .as_str()
            .unwrap()
            .contains("999K relay for muse.")
    );
    let rpc = |id, name, args| json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":args}});
    let extract = |reply: &Value| {
        let result = &reply["result"];
        assert_ne!(result["isError"], true, "{reply}");
        result.get("structuredContent").cloned().unwrap_or_else(|| {
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap()
        })
    };
    let exchange = |recipient, key| {
        let (status, reply) = hub.request(
            "/muse/mcp",
            "test-muse",
            &rpc(
                "send",
                "p-999k_send",
                json!({"recipient":recipient,"body":"fixture request","idempotency_key":key}),
            ),
        );
        assert_eq!(status, 200);
        extract(&reply)["message"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let original = exchange("dot", "fixture-original");
    let other = exchange("grok-bot", "fixture-another-mailbox");
    let frames = run(
        "dot",
        &dot_token,
        None,
        &[
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            init.clone(),
            json!({"jsonrpc":"2.0","id":"early","method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            json!({"jsonrpc":"2.0","id":"list","method":"tools/list","params":{}}),
            rpc("read", "p-999k_read", json!({"message_id":original})),
            rpc("outside", "p-999k_read", json!({"message_id":other})),
            rpc(
                "reply",
                "p-999k_reply",
                json!({"message_id":original,"body":"stdio fixture reply"}),
            ),
        ],
    );
    assert_eq!(frames.len(), 6);
    assert!(
        !frames[0]["result"]["instructions"]
            .as_str()
            .unwrap_or_default()
            .contains("999K relay for")
    );
    assert_eq!(frames[0]["result"]["protocolVersion"], "2025-03-26");
    assert!(frames[0]["result"]["capabilities"]["events"].is_null());
    assert_eq!(frames[1]["id"], "early");
    assert_eq!(
        frames[1]["error"]["message"],
        "Invalid initialization state"
    );
    assert!(
        frames[2]["result"]["tools"]
            .as_array()
            .unwrap_or_else(|| panic!("invalid list response: {}", frames[2]))
            .iter()
            .any(|tool| tool["name"] == "p-999k_reply")
    );
    let read = extract(&frames[3]);
    assert_eq!(
        read.get("envelope").unwrap_or(&read)["body"],
        "fixture request"
    );
    assert!(
        frames[4]["error"].is_object() || frames[4]["result"]["isError"] == true,
        "cross-mailbox request must fail"
    );
    let reply = extract(&frames[5]);
    let reply_id = reply["reply_id"].as_str().unwrap();
    let (status, result) = hub.request(
        "/muse/mcp",
        "test-muse",
        &rpc("linked", "p-999k_read", json!({"message_id":reply_id})),
    );
    assert_eq!(status, 200); // Hub still responds after stdio EOF.
    let linked = extract(&result);
    assert_eq!(linked["body"], "stdio fixture reply");
    assert_eq!(linked["in_reply_to"], original);
    let db = rusqlite::Connection::open_with_flags(
        &fixture.db,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let ack: Option<i64> = db
        .query_row(
            "SELECT acknowledged_at_ms FROM messages WHERE id=?1",
            [&original],
            |row| row.get(0),
        )
        .unwrap();
    assert!(ack.is_some());
    drop(db);

    // A foreign listener on the expected pathname must receive no credential or request.
    drop(hub);
    let socket = fixture.home.path().join("mcp.sock");
    fs::remove_file(&socket).unwrap();
    let impostor = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    impostor.set_nonblocking(true).unwrap();
    assert_eq!(
        run("dot", &dot_token, None, &[init])[0]["error"]["code"],
        -32000
    );
    match impostor.accept() {
        Err(err) => assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock),
        Ok((mut stream, _)) => {
            stream
                .set_read_timeout(Some(Duration::from_secs(1)))
                .unwrap();
            assert_eq!(stream.read(&mut [0]).unwrap(), 0);
        }
    }
}

/// One new stdio session per call, so each wait also proves that a reopened
/// session resumes from the original ID alone.
fn scoped_stdio(
    fixture: &Fixture,
    mailbox: &str,
    token: &str,
    peer: &str,
    method: &str,
    params: Value,
) -> Value {
    let token_file = fixture.home.path().join(format!("{mailbox}.key"));
    fs::write(&token_file, token).unwrap();
    fs::set_permissions(&token_file, fs::Permissions::from_mode(0o600)).unwrap();
    let mut child = Command::new(BIN)
        .env_clear()
        .args(["stdio-mcp", "--peer", peer, "--mailbox", mailbox, "--home"])
        .arg(fixture.home.path())
        .arg("--bearer-file")
        .arg(&token_file)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    for frame in [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
            "protocolVersion":"2025-03-26","capabilities":{},
            "clientInfo":{"name":"fixture","version":"1"}
        }}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":2,"method":method,"params":params}),
    ] {
        serde_json::to_writer(&mut input, &frame).unwrap();
        input.write_all(b"\n").unwrap();
    }
    drop(input);
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(!text.contains(token));
    serde_json::from_str(text.lines().nth(1).unwrap()).unwrap()
}

fn tool_text(reply: &Value) -> Value {
    serde_json::from_str(
        reply["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("no tool text: {reply}")),
    )
    .unwrap()
}

fn wait_schema(listing: &Value) -> Value {
    listing["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "p-999k_wait")
        .unwrap()["inputSchema"]
        .clone()
}

#[test]
fn recovery_loop_filtered_wait_resumes_in_a_new_session_for_deferred_senders() {
    let fixture = Fixture::new();
    let port = Hub::available_port();
    let mut command = fixture.command(port);
    command.args(["--bundled-profiles", "--stdio-socket"]);
    let (hub, _) = Hub::launch(port, &mut command);
    let muse = catalog::by_adapter(catalog::Adapter::Muse);
    let grok = catalog::by_adapter(catalog::Adapter::Grok);
    let codex = catalog::codex_http();
    let call = |route: &str, token: &str, name: &str, args: Value| {
        let body = json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
            "params":{"name":name,"arguments":args}});
        let (status, reply) = hub.request(route, token, &body);
        assert_eq!(status, 200, "{reply}");
        match reply["error"]["message"].as_str() {
            Some(reason) => (true, json!({"error":reason})),
            None => (reply["result"]["isError"] == true, tool_text(&reply)),
        }
    };
    let peer_reply = |route: &str, token: &str, original: &str, body: &str| {
        let (failed, reply) = call(
            route,
            token,
            "p-999k_reply",
            json!({"message_id":original,"body":body}),
        );
        assert!(!failed, "{route} {body}: {reply}");
        reply["reply_id"].as_str().unwrap().to_owned()
    };
    let mut queue = Queue::open(&fixture.db).unwrap();
    let mut queued = |sender: &str, recipient: &str, parent: Option<&str>, corr: Option<&str>| {
        queue
            .send(Envelope {
                sender: sender.into(),
                recipient: recipient.into(),
                body: "forged or unrelated body".into(),
                correlation_id: corr.map(str::to_owned),
                in_reply_to: parent.map(str::to_owned),
                idempotency_key: None,
            })
            .unwrap()
            .message
            .id
    };
    let mut earlier_targets: Vec<String> = Vec::new();
    for (sender, token, other, other_token) in [
        (muse, "test-muse", grok, "test-grok"),
        (grok, "test-grok", muse, "test-muse"),
    ] {
        let peer = codex.id;
        let scoped = |selected: &str, method: &str, params: Value| {
            scoped_stdio(&fixture, sender.id, token, selected, method, params)
        };
        let tool = |selected: &str, name: &str, args: Value| {
            scoped(
                selected,
                "tools/call",
                json!({"name":name,"arguments":args}),
            )
        };
        let wait = |selected: &str, original: &str, timeout: u64| {
            tool(
                selected,
                "p-999k_wait",
                json!({"in_reply_to":original,"timeout_ms":timeout}),
            )
        };
        let pending = |reply: Value| {
            assert_ne!(reply["result"]["isError"], true, "{reply}");
            let value = tool_text(&reply);
            assert_eq!(value["state"], "pending", "{value}");
            assert!(value["message"].is_null(), "{value}");
        };
        let refused = |reply: Value| {
            assert_eq!(reply["result"]["isError"], true, "{reply}");
            assert_eq!(tool_text(&reply), json!({"error":"message_not_available"}));
        };
        let send = |key: &str| {
            tool_text(&tool(
                peer,
                "p-999k_send",
                json!({"recipient":peer,"body":"fixture question","idempotency_key":key}),
            ))
        };

        // The advertised schemas match what each side accepts.
        let listed = wait_schema(&scoped(peer, "tools/list", json!({})));
        assert_eq!(listed["required"], json!(["timeout_ms", "in_reply_to"]));
        let list = json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}});
        let direct = wait_schema(&hub.request(sender.route, token, &list).1);
        assert_eq!(direct["required"], json!(["timeout_ms"]));
        assert_eq!(direct["properties"]["in_reply_to"]["maxLength"], 128);
        assert_eq!(listed["properties"], direct["properties"]);

        // Send once, retry, and keep the same original.
        let receipt = send("target");
        let target = receipt["message"]["id"].as_str().unwrap().to_owned();
        assert_eq!(
            receipt["next_wait"]["direct_chat"]["arguments"],
            json!({"in_reply_to":target,"timeout_ms":10000})
        );
        let retried = send("target");
        assert_eq!(retried["duplicate"], true);
        assert_eq!(retried["message"]["id"], target.as_str());
        pending(wait(peer, &target, 0));

        // Unrelated traffic: another answer, forged answers and many requests.
        let earlier = send("earlier")["message"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        peer_reply(codex.route, "test-codex-cloud", &earlier, "earlier answer");
        let (failed, elsewhere) = call(
            sender.route,
            token,
            "p-999k_send",
            json!({"recipient":other.id,"body":"fixture","idempotency_key":"elsewhere"}),
        );
        assert!(!failed, "{elsewhere}");
        let elsewhere = elsewhere["message"]["id"].as_str().unwrap().to_owned();
        peer_reply(other.route, other_token, &elsewhere, "other peer answer");
        let decoy = send("decoy")["message"]["id"].as_str().unwrap().to_owned();
        queued(peer, sender.id, Some(&decoy), Some("wrong-correlation"));
        queued(other.id, sender.id, Some(&decoy), Some(&decoy));
        for _ in 0..105 {
            queued(peer, sender.id, None, None);
        }
        // Unrelated requests do not consume the filtered reply-scan budget.
        pending(wait(peer, &target, 0));
        pending(wait(peer, &target, 300));

        let answer = peer_reply(codex.route, "test-codex-cloud", &target, "target answer");
        for _ in 0..2 {
            let observed = tool_text(&wait(peer, &target, 3000));
            assert_eq!(observed["message"]["id"], answer.as_str(), "{observed}");
            assert_eq!(observed["message"]["body"], "target answer");
            assert_eq!(observed["message"]["sender"], peer);
            assert_eq!(observed["message"]["recipient"], sender.id);
            assert_eq!(observed["message"]["in_reply_to"], target.as_str());
        }
        let claims: (i64, Option<String>, Option<i64>) = rusqlite::Connection::open(&fixture.db)
            .unwrap()
            .query_row(
                "SELECT attempts,receipt,acknowledged_at_ms FROM messages WHERE id=?1",
                [&answer],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(claims, (0, None, None));

        // Another original returns only its own answer.
        let observed = tool_text(&wait(peer, &earlier, 3000));
        assert_eq!(observed["message"]["body"], "earlier answer");
        // Wrong peer, another peer's original, unknown and other-sender originals.
        pending(wait(peer, &decoy, 300));
        pending(wait(other.id, &target, 300));
        pending(wait(peer, &elsewhere, 300));
        refused(wait(peer, "unknown-original", 0));
        for foreign in &earlier_targets {
            refused(wait(peer, foreign, 0));
        }
        earlier_targets.push(target.clone());

        // Invalid arguments fail on both sides.
        for invalid in [
            json!(""),
            json!("a".repeat(129)),
            json!("has\nline"),
            json!(5),
        ] {
            let (failed, reply) = call(
                sender.route,
                token,
                "p-999k_wait",
                json!({"timeout_ms":0,"in_reply_to":invalid}),
            );
            assert!(failed, "{reply}");
            assert_eq!(reply["error"], "invalid_fields");
        }
        let (failed, reply) = call(
            sender.route,
            token,
            "p-999k_wait",
            json!({"timeout_ms":0,"in_reply_to":target,"peer":peer}),
        );
        assert!(failed && reply["error"] == "invalid_fields", "{reply}");
        let unfiltered = tool(peer, "p-999k_wait", json!({"timeout_ms":0}));
        assert_eq!(unfiltered["error"]["code"], -32602);

        // The unfiltered wait still offers the pending request first.
        let (failed, legacy) = call(
            sender.route,
            token,
            "p-999k_wait",
            json!({"timeout_ms":2000}),
        );
        assert!(!failed, "{legacy}");
        assert_eq!(legacy["state"], "message");
        assert!(legacy["message"]["in_reply_to"].is_null(), "{legacy}");

        // Current permissions apply to an answer that was visible before.
        let registry = fixture.home.path().join(REG);
        let original_registry = fs::read(&registry).unwrap();
        let mut entries: Value = serde_json::from_slice(&original_registry).unwrap();
        entries[peer]["revoked"] = json!(true);
        private(&registry, &entries);
        refused(wait(peer, &target, 300));
        fs::write(&registry, &original_registry).unwrap();
        let policy_path = fixture.home.path().join(sender.policy_file);
        let original_policy = fs::read(&policy_path).unwrap();
        let mut policy: Value = serde_json::from_slice(&original_policy).unwrap();
        policy["operations"] = json!(["read", "reply", "send"]);
        private(&policy_path, &policy);
        let denied = wait(peer, &target, 0);
        assert_eq!(tool_text(&denied)["error"], "forbidden", "{denied}");
        assert!(!denied.to_string().contains("target answer"));
        fs::write(&policy_path, &original_policy).unwrap();
    }
}

#[test]
fn zero_time_wait_is_empty_past_a_deep_unrelated_queue() {
    let fixture = Fixture::new();
    let port = Hub::available_port();
    let mut command = fixture.command(port);
    command.args(["--bundled-profiles", "--stdio-socket"]);
    let (hub, _) = Hub::launch(port, &mut command);
    let muse = catalog::by_adapter(catalog::Adapter::Muse);
    let grok = catalog::by_adapter(catalog::Adapter::Grok);
    let codex = catalog::codex_http();
    let call = |route: &str, token: &str, name: &str, args: Value| {
        let body = json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
            "params":{"name":name,"arguments":args}});
        let (status, reply) = hub.request(route, token, &body);
        assert_eq!(status, 200, "{reply}");
        match reply["error"]["message"].as_str() {
            Some(reason) => (true, json!({"error":reason})),
            None => (reply["result"]["isError"] == true, tool_text(&reply)),
        }
    };
    let mut queue = Queue::open(&fixture.db).unwrap();
    let peer = codex.id;
    for (mailbox, token) in [(muse, "test-muse"), (grok, "test-grok")] {
        for _ in 0..150 {
            queue
                .send(Envelope {
                    sender: mailbox.id.into(),
                    recipient: peer.into(),
                    body: "unrelated traffic".into(),
                    correlation_id: None,
                    in_reply_to: None,
                    idempotency_key: None,
                })
                .unwrap();
        }
        let wait = |args: Value| call(mailbox.route, token, "p-999k_wait", args);
        let (failed, empty) = wait(json!({"timeout_ms":0}));
        assert!(!failed, "{empty}");
        assert_eq!(empty["state"], "timeout", "{empty}");
        assert!(empty["message"].is_null(), "{empty}");
        let request = queue
            .send(Envelope {
                sender: peer.into(),
                recipient: mailbox.id.into(),
                body: "zero-time request".into(),
                correlation_id: None,
                in_reply_to: None,
                idempotency_key: None,
            })
            .unwrap()
            .message
            .id;
        let (failed, observed) = wait(json!({"timeout_ms":0}));
        assert!(!failed, "{observed}");
        assert_eq!(observed["state"], "message", "{observed}");
        assert_eq!(observed["message"]["id"], request.as_str(), "{observed}");
    }
}

#[test]
fn sender_mailboxes_answer_on_the_private_socket_only() {
    let fixture = Fixture::new();
    let home = fixture.home.path();
    let registry = home.join(REG);
    let mut peers: Value = serde_json::from_slice(&fs::read(&registry).unwrap()).unwrap();
    let mut manifest: Value =
        serde_json::from_slice(&fs::read(&fixture.manifest).unwrap()).unwrap();
    let senders = [
        ("project-cli", "/project-cli/mcp", "test-project-cli"),
        ("orca-relay", "/orca-relay/mcp", "test-orca-relay"),
    ];
    for (mailbox, route, token) in senders {
        peers[mailbox] = json!({"mailbox":mailbox,"revoked":false});
        let digest: String = Sha256::digest(token)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let policy = format!("999k-cloud-{mailbox}-policy.json");
        private(
            &home.join(&policy),
            &json!({"principals":[{"id":mailbox,"token_sha256":digest,
                "operations":["read","wait","reply","send"],"send_to":[],
                "mailboxes":[mailbox],"revoked":false}]}),
        );
        manifest["profiles"]
            .as_array_mut()
            .unwrap()
            .push(json!({"adapter":mailbox,"route":route,"policy":policy}));
    }
    private(&registry, &peers);
    private(&fixture.manifest, &manifest);

    let port = Hub::available_port();
    let mut command = fixture.command(port);
    command
        .arg("--profiles-file")
        .arg(&fixture.manifest)
        .arg("--stdio-socket");
    let (hub, ready) = Hub::launch(port, &mut command);
    assert_eq!(ready["project_cli_enabled"], true);
    assert_eq!(ready["orca_relay_enabled"], true);

    let tools = json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}});
    for (_, route, token) in senders {
        assert_eq!(hub.request(route, token, &tools).0, 404, "{route}");
    }
    let call = |route: &str, token: &str, name: &str, args: Value| {
        let body = json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
            "params":{"name":name,"arguments":args}});
        hub.request(route, token, &body).1
    };
    let failed = |reply: &Value| reply["error"].is_object() || reply["result"]["isError"] == true;
    let peers: Vec<_> = ROLES
        .iter()
        .filter(|(role, _, _)| role.adapter != catalog::Adapter::Receiver)
        .collect();
    for (role, route, token) in &peers {
        let listed = tool_text(&call(route, token, "p-999k_recipients", json!({})));
        let listed = listed["recipients"].as_array().unwrap();
        for (mailbox, _, _) in senders {
            assert!(!listed.contains(&json!(mailbox)), "{}: {listed:?}", role.id);
            let unsolicited = call(
                route,
                token,
                "p-999k_send",
                json!({"recipient":mailbox,"body":"unrelated","idempotency_key":"unsolicited"}),
            );
            assert!(failed(&unsolicited), "{}: {unsolicited}", role.id);
        }
    }

    let stdio = |mailbox: &str, token: &str, peer: &str, name: &str, args: Value| {
        let params = json!({"name":name,"arguments":args});
        scoped_stdio(&fixture, mailbox, token, peer, "tools/call", params)
    };
    for (index, (mailbox, _, token)) in senders.into_iter().enumerate() {
        // Every app adapter can still answer the exact original.
        for (role, route, peer_token) in &peers {
            let sent = tool_text(&stdio(
                mailbox,
                token,
                role.id,
                "p-999k_send",
                json!({"recipient":role.id,"body":"synthetic question","idempotency_key":"same-key"}),
            ));
            assert_eq!(sent["message"]["envelope"]["sender"], mailbox, "{sent}");
            let original = sent["message"]["id"].as_str().unwrap();
            let replied = call(
                route,
                peer_token,
                "p-999k_reply",
                json!({"message_id":original,"body":"synthetic answer"}),
            );
            assert!(!failed(&replied), "{}: {replied}", role.id);
            let waited = tool_text(&stdio(
                mailbox,
                token,
                role.id,
                "p-999k_wait",
                json!({"in_reply_to":original,"timeout_ms":1000}),
            ));
            assert!(waited.to_string().contains("synthetic answer"), "{waited}");
        }
        // The peer scope allows send, so only the credential can refuse it.
        let other = senders[1 - index].2;
        let denied = stdio(
            mailbox,
            other,
            "dot",
            "p-999k_send",
            json!({"recipient":"dot","body":"unrelated","idempotency_key":"wrong-bearer"}),
        );
        assert!(failed(&denied), "{denied}");
    }
    let database = rusqlite::Connection::open_with_flags(
        &fixture.db,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let unsolicited: i64 = database
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE body='unrelated'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(unsolicited, 0);
}
