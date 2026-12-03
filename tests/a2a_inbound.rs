#[allow(dead_code)]
#[path = "../src/auth.rs"]
mod auth;
#[path = "../src/local_http/a2a_inbound.rs"]
mod inbound;

use inbound::{InboundConfig, MAX_BODY_BYTES, agent_card, handle};
use radio999k::{Envelope, Queue};
use rusqlite::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};

struct Fixture {
    _home: tempfile::TempDir,
    cfg: InboundConfig,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = InboundConfig::new(
            dir.path().join("policy"),
            dir.path().join("queue"),
            "private-inbox".into(),
            "https://example.invalid/a2a",
        )
        .unwrap();
        Queue::open(&cfg.queue_path).unwrap();
        let grants = [
            ("client", "private-inbox", vec!["send", "read"]),
            ("other", "second", vec!["send", "read"]),
            ("reader", "private-inbox", vec!["read"]),
            ("writer", "private-inbox", vec!["send"]),
        ];
        let principals: Vec<_> = grants
            .into_iter()
            .map(|(id, mailbox, operations)| {
                let digest: String = Sha256::digest(format!("test-{id}"))
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect();
                json!({"id":id, "token_sha256":digest, "revoked":false, "operations":operations,
                "send_to":[mailbox], "mailboxes":if id=="client" {vec![]} else {vec![mailbox]}})
            })
            .collect();
        fs::write(
            &cfg.policy_path,
            json!({"principals":principals}).to_string(),
        )
        .unwrap();
        fs::set_permissions(&cfg.policy_path, fs::Permissions::from_mode(0o600)).unwrap();
        Self { _home: dir, cfg }
    }
    fn call(&self, who: &str, method: &str, params: Value) -> (u16, Value) {
        let headers = if who.is_empty() {
            vec![]
        } else {
            vec![format!("Bearer test-{who}").into_bytes()]
        };
        handle(
            &self.cfg,
            &headers,
            &serde_json::to_vec(&json!({"jsonrpc":"2.0","id":7,"method":method,"params":params}))
                .unwrap(),
        )
    }
    fn send(&self, key: &str) -> (u16, Value) {
        self.call("client", "SendMessage", message(key))
    }
    fn count(&self) -> i64 {
        Connection::open(&self.cfg.queue_path)
            .unwrap()
            .query_row("SELECT count(*) FROM messages", [], |r| r.get(0))
            .unwrap()
    }
}
fn message(key: &str) -> Value {
    json!({"message":{"messageId":key,"parts":[{"text":"hello"}]}})
}

#[test]
fn methods_require_bearer_mailbox_and_operation() {
    let f = Fixture::new();
    for method in ["SendMessage", "GetTask"] {
        for who in ["", "invalid"] {
            assert_eq!(f.call(who, method, message("x")).0, 401);
        }
        assert_eq!(f.call("other", method, message("x")).0, 403);
    }
    assert_eq!(f.call("reader", "SendMessage", message("x")).0, 403);
    assert_eq!(f.call("writer", "GetTask", json!({"id":"x"})).0, 403);
    assert_eq!(
        f.call("client", "tasks/cancel", json!({})).1["error"]["code"],
        -32601
    );
    for legacy in ["message/send", "tasks/get"] {
        assert_eq!(
            f.call("client", legacy, message("x")).1["error"]["code"],
            -32601
        );
    }
    assert_eq!(f.count(), 0);
}
#[test]
fn foreign_task_is_indistinguishable_from_missing() {
    let mut f = Fixture::new();
    let id = f.send("x").1["result"]["task"]["id"].clone();
    assert!(id.is_string());
    f.cfg.mailbox = "second".into();
    let foreign = f.call("other", "GetTask", json!({"id":id}));
    assert_eq!(foreign, f.call("other", "GetTask", json!({"id":"missing"})));
    assert_eq!(
        foreign.1["error"],
        json!({"code":-32001,"message":"task_not_found"})
    );
}
#[test]
fn callback_configuration_rejected_before_queue_access() {
    let f = Fixture::new();
    for configuration in [
        json!({"configuration":{"pushNotificationConfig":{"url":"http://127.0.0.1"}}}),
        json!({"pushNotificationConfig":null}),
    ] {
        let mut p = message("x");
        p.as_object_mut()
            .unwrap()
            .extend(configuration.as_object().unwrap().clone());
        assert_eq!(
            f.call("client", "SendMessage", p).1["error"],
            json!({"code":-32003,"message":"push_notifications_unsupported"})
        );
    }
    assert_eq!(f.count(), 0);
}
#[test]
fn only_bounded_text_is_accepted() {
    let f = Fixture::new();
    for parts in [
        json!([{"kind":"file","text":"decoy"}]),
        json!([{"data":{}}]),
        json!([{"text":"decoy","raw":"AAAA"}]),
        json!([{"text":"é".repeat(MAX_BODY_BYTES/2+1)}]),
        json!([{"text":"a".repeat(MAX_BODY_BYTES)},{"text":"b"}]),
    ] {
        assert_eq!(
            f.call("client", "SendMessage", json!({"message":{"parts":parts}}))
                .1["error"]["code"],
            -32602
        );
    }
    assert_eq!(f.count(), 0);
    assert!(
        f.call(
            "client",
            "SendMessage",
            json!({"message":{"parts":[{"text":"a".repeat(MAX_BODY_BYTES)}]}})
        )
        .1["result"]["task"]["id"]
            .is_string()
    );
}
#[test]
fn backlog_counts_leased_tasks_and_allows_replay_at_capacity() {
    let mut f = Fixture::new();
    f.cfg.max_pending_per_mailbox = 2;
    radio999k::mailbox_generation::retire(&f.cfg.queue_path, &f.cfg.mailbox).unwrap();
    radio999k::mailbox_generation::reactivate(&f.cfg.queue_path, &f.cfg.mailbox).unwrap();
    let first = f.send("one");
    assert!(first.1["result"]["task"]["id"].is_string());
    assert!(f.send("two").1["result"]["task"]["id"].is_string());
    let mut q = Queue::open_existing(&f.cfg.queue_path).unwrap();
    let lease = q
        .receive(&f.cfg.mailbox, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let (status, full) = f.send("three");
    assert_eq!(status, 429);
    assert_eq!(full["error"]["code"], -32000);
    assert_eq!(f.send("one"), first);
    assert_eq!(f.count(), 2);
    q.ack(&f.cfg.mailbox, &lease.message.id, &lease.receipt)
        .unwrap();
    assert!(f.send("three").1["result"]["task"]["id"].is_string());
}
#[test]
fn concurrent_sends_cannot_overbook() {
    let mut f = Fixture::new();
    f.cfg.max_pending_per_mailbox = 2;
    let barrier = std::sync::Barrier::new(8);
    let f = &f;
    let barrier = &barrier;
    std::thread::scope(|s| {
        let workers: Vec<_> = (0..8)
            .map(|i| {
                s.spawn(move || {
                    barrier.wait();
                    f.send(&i.to_string()).0
                })
            })
            .collect();
        let mut statuses: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        statuses.sort();
        assert_eq!(statuses, [200, 200, 429, 429, 429, 429, 429, 429]);
    });
    assert_eq!(f.count(), 2);
}
#[test]
fn linked_local_reply_completes_task() {
    let f = Fixture::new();
    let mut params = message("one");
    params["message"]["contextId"] = json!("shared-context");
    let req = f.call("client", "SendMessage", params).1;
    let id = req["result"]["task"]["id"].as_str().unwrap();
    assert_eq!(
        req["result"]["task"],
        json!({"id":id,"contextId":"shared-context","status":{"state":"TASK_STATE_SUBMITTED"}})
    );
    let get = || f.call("client", "GetTask", json!({"id":id})).1;
    assert_eq!(get()["result"], req["result"]["task"]);
    let mut q = Queue::open_existing(&f.cfg.queue_path).unwrap();
    let lease = q
        .receive(&f.cfg.mailbox, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    assert_eq!(lease.message.envelope.sender, "client");
    q.reply_and_ack(
        &f.cfg.mailbox,
        id,
        &lease.receipt,
        Envelope {
            sender: f.cfg.mailbox.clone(),
            recipient: "client".into(),
            body: "exact\nreply".into(),
            correlation_id: Some("shared-context".into()),
            in_reply_to: Some(id.into()),
            idempotency_key: None,
        },
    )
    .unwrap();
    assert_eq!(
        get()["result"],
        json!({"id":id,"contextId":"shared-context","status":{"state":"TASK_STATE_COMPLETED"},"artifacts":[{"artifactId":q.acknowledged_reply_id(id,&f.cfg.mailbox).unwrap().unwrap(),"parts":[{"text":"exact\nreply"}]}]})
    );
    Connection::open(&f.cfg.queue_path)
        .unwrap()
        .execute(
            "UPDATE messages SET acknowledged_at_ms=NULL WHERE id=?1",
            [id],
        )
        .unwrap();
    assert_eq!(get()["result"], req["result"]["task"]);
    // Another principal authorized on the same mailbox must not read this caller's task.
    let (status, denied) = f.call("reader", "GetTask", json!({"id":id}));
    assert_eq!(status, 200);
    assert_eq!(denied["error"]["code"], -32001);
    assert_eq!(denied["error"]["message"], "task_not_found");
}
#[test]
fn card_exposes_only_public_identity() {
    let f = Fixture::new();
    let card = agent_card(&f.cfg);
    assert_eq!(
        card["capabilities"],
        json!({"pushNotifications":false,"streaming":false})
    );
    assert_eq!(
        card["supportedInterfaces"][0]["url"],
        "https://example.invalid/a2a"
    );
    assert!(card.get("authentication").is_none() && card.get("url").is_none());
    assert_eq!(f.cfg.max_pending_per_mailbox, 64);
    for private in [
        &f.cfg.mailbox,
        "test-client",
        f._home.path().to_str().unwrap(),
    ] {
        assert!(!card.to_string().contains(private));
    }
}

#[test]
fn dead_letter_without_reply_fails_task() {
    let f = Fixture::new();
    let task = f.send("expired").1;
    let id = task["result"]["task"]["id"].as_str().unwrap();
    let mut q = Queue::open_existing(&f.cfg.queue_path).unwrap();
    q.receive(&f.cfg.mailbox, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    Connection::open(&f.cfg.queue_path)
        .unwrap()
        .execute(
            "UPDATE messages SET attempts=5, lease_until_ms=1 WHERE id=?1",
            [id],
        )
        .unwrap();
    assert!(
        q.receive(&f.cfg.mailbox, Duration::from_secs(30))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.call("client", "GetTask", json!({"id":id})).1["result"],
        json!({"id":id,"contextId":id,"status":{"state":"TASK_STATE_FAILED"}})
    );
}

#[test]
fn opted_in_hub_serves_card_and_tasks() {
    check_mount("--auth-policy");
}

#[test]
fn standalone_policy_only_mounts_a2a() {
    check_mount("--a2a-auth-policy");
}

fn check_mount(policy_flag: &str) {
    use std::{
        io::{BufRead, BufReader},
        net::TcpListener,
        process::{Command, Stdio},
    };
    let f = Fixture::new();
    fs::set_permissions(&f.cfg.queue_path, fs::Permissions::from_mode(0o600)).unwrap();
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_999k"))
        .env_clear()
        .env("HOME", f._home.path())
        .args(["serve-hub", "--queue"])
        .arg(&f.cfg.queue_path)
        .arg(policy_flag)
        .arg(&f.cfg.policy_path)
        .args([
            "--port",
            &addr.port().to_string(),
            "--seconds",
            "5",
            "--a2a-inbound-mailbox",
            &f.cfg.mailbox,
            "--a2a-public-url",
            "https://example.invalid/a2a",
        ])
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut ready = String::new();
    assert!(
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap()
            > 0
    );
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    if policy_flag == "--a2a-auth-policy" {
        for path in ["/mcp", "/rpc/request", "/messages/send"] {
            assert_eq!(
                client
                    .post(format!("http://{addr}{path}"))
                    .json(&json!({}))
                    .send()
                    .unwrap()
                    .status(),
                404
            );
        }
    }
    let card = client
        .get(format!("http://{addr}{}", inbound::CARD_PATH))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .unwrap();
    assert_eq!(
        card["supportedInterfaces"][0]["url"],
        "https://example.invalid/a2a"
    );
    let card_url = format!("http://{addr}{}", inbound::CARD_PATH);
    assert_eq!(
        client
            .get(&card_url)
            .header("Origin", "https://example.invalid")
            .send()
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        client
            .get(&card_url)
            .header("Host", "example.invalid")
            .send()
            .unwrap()
            .status(),
        403
    );
    let endpoint = format!("http://{addr}/a2a");
    assert_eq!(
        client
            .post(&endpoint)
            .json(&json!({}))
            .send()
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .post(&endpoint)
            .header("Content-Type", "application/json")
            .body(vec![b' '; inbound::MAX_WIRE_BYTES + 1])
            .send()
            .unwrap()
            .status(),
        413
    );
    let call = |method, params: Value| {
        client
            .post(format!("http://{addr}/a2a"))
            .bearer_auth("test-client")
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .unwrap()
    };
    let sent = call("SendMessage", message("http"));
    assert_eq!(
        sent["result"]["task"]["status"]["state"],
        "TASK_STATE_SUBMITTED"
    );
    assert_eq!(
        call("GetTask", json!({"id":sent["result"]["task"]["id"]}))["result"],
        sent["result"]["task"]
    );
    child.kill().unwrap();
    child.wait().unwrap();
}
