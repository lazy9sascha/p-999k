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
                "send_to":[mailbox], "mailboxes":[mailbox]})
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
        self.call("client", "message/send", message(key))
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
    for method in ["message/send", "tasks/get"] {
        for who in ["", "invalid"] {
            assert_eq!(f.call(who, method, message("x")).0, 401);
        }
        assert_eq!(f.call("other", method, message("x")).0, 403);
    }
    assert_eq!(f.call("reader", "message/send", message("x")).0, 403);
    assert_eq!(f.call("writer", "tasks/get", json!({"id":"x"})).0, 403);
    assert_eq!(
        f.call("client", "tasks/cancel", json!({})).1["error"]["code"],
        -32601
    );
    assert_eq!(f.count(), 0);
}
#[test]
fn foreign_task_is_indistinguishable_from_missing() {
    let mut f = Fixture::new();
    let id = f.send("x").1["result"]["id"].clone();
    assert!(id.is_string());
    f.cfg.mailbox = "second".into();
    let foreign = f.call("other", "tasks/get", json!({"id":id}));
    assert_eq!(
        foreign,
        f.call("other", "tasks/get", json!({"id":"missing"}))
    );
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
            f.call("client", "message/send", p).1["error"],
            json!({"code":-32602,"message":"push_notifications_unsupported"})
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
            f.call("client", "message/send", json!({"message":{"parts":parts}}))
                .1["error"]["code"],
            -32602
        );
    }
    assert_eq!(f.count(), 0);
    assert!(
        f.call(
            "client",
            "message/send",
            json!({"message":{"parts":[{"kind":"text","text":"a".repeat(MAX_BODY_BYTES)}]}})
        )
        .1["result"]["id"]
            .is_string()
    );
}
#[test]
fn backlog_counts_leased_tasks_and_allows_replay_at_capacity() {
    let mut f = Fixture::new();
    f.cfg.max_pending_per_mailbox = 2;
    let first = f.send("one");
    assert!(first.1["result"]["id"].is_string());
    assert!(f.send("two").1["result"]["id"].is_string());
    let mut q = Queue::open_existing(&f.cfg.queue_path).unwrap();
    let lease = q
        .receive(&f.cfg.mailbox, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    assert_eq!(f.send("three").0, 429);
    assert_eq!(f.send("one"), first);
    assert_eq!(f.count(), 2);
    q.ack(&f.cfg.mailbox, &lease.message.id, &lease.receipt)
        .unwrap();
    assert!(f.send("three").1["result"]["id"].is_string());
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
    let req = f.send("one").1;
    let id = req["result"]["id"].as_str().unwrap();
    assert_eq!(
        req["result"],
        json!({"id":id,"status":{"state":"submitted"}})
    );
    let get = || f.call("client", "tasks/get", json!({"id":id})).1;
    assert_eq!(get(), req);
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
            correlation_id: Some(id.into()),
            in_reply_to: Some(id.into()),
            idempotency_key: None,
        },
    )
    .unwrap();
    assert_eq!(
        get()["result"],
        json!({"id":id,"status":{"state":"completed"},"artifacts":[{"parts":[{"kind":"text","text":"exact\nreply"}]}]})
    );
    // Another principal authorized on the same mailbox must not read this caller's task.
    let (status, denied) = f.call("reader", "tasks/get", json!({"id":id}));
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
        json!({"pushNotifications":false,"streaming":false,"stateTransitionHistory":false})
    );
    assert_eq!(card["url"], "https://example.invalid/a2a");
    assert_eq!(f.cfg.max_pending_per_mailbox, 64);
    for private in [
        &f.cfg.mailbox,
        "test-client",
        f._home.path().to_str().unwrap(),
    ] {
        assert!(!card.to_string().contains(private));
    }
}
