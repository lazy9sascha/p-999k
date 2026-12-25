//! Offline fixtures only. Callback transport is injected and never reaches a provider.
use base64::Engine;
use p_999k::{
    Envelope, Queue,
    dot_profile::{self, DotBackend, DotHost, events::Runtime},
    events::{
        callback_transport::{CallbackError, CallbackResponse, SignedCallback, signed_headers},
        policy::EventsPolicy,
        runtime::InstanceLock,
    },
    mcp_request::Context,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
const TOKEN: &str = "PUBLIC_DOT_EVENTS_FIXTURE_NOT_A_CREDENTIAL";
fn put(p: &Path, v: &Value) {
    std::fs::write(p, v.to_string()).unwrap();
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600)).unwrap();
}
fn context() -> Context<'static> {
    Context::new(Instant::now() + Duration::from_secs(20), &|| false)
}
fn rpc(host: &DotHost, token: &str, method: &str, params: Value) -> (u16, Value) {
    let authority = "127.0.0.1:54843";
    let headers = [
        ("Host".into(), authority.as_bytes().to_vec()),
        ("Content-Type".into(), b"application/json".to_vec()),
        (
            "Accept".into(),
            b"application/json, text/event-stream".to_vec(),
        ),
    ];
    let body = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string();
    match host.dispatch_streamable_http(
        (authority, "/dot/mcp"),
        &headers,
        token,
        body.as_bytes(),
        &context(),
    ) {
        Ok(response) => (
            response.status().as_u16(),
            serde_json::from_slice(response.body()).unwrap(),
        ),
        Err((status, reason)) => (status, json!({"error":reason})),
    }
}
fn grant(recipient: &str) -> Value {
    json!({"name":"p-999k.message.created","arguments":{"recipient":recipient},"delivery":{"mode":"webhook","url":"https://callback.example.com/events","secret":format!("whsec_{}",base64::engine::general_purpose::STANDARD.encode([7;32]))}})
}
fn echo(_: &EventsPolicy, req: SignedCallback<'_>) -> Result<CallbackResponse, CallbackError> {
    assert!(
        signed_headers(&req)
            .unwrap()
            .contains_key("webhook-signature")
    );
    let b: Value = serde_json::from_slice(req.body).unwrap();
    assert_eq!(b["type"], "verification");
    Ok(CallbackResponse {
        status: 200,
        body: serde_json::to_vec(&json!({"challenge":b["challenge"]})).unwrap(),
    })
}
struct Fixture {
    _dir: tempfile::TempDir,
    db: PathBuf,
    policy: PathBuf,
    registry: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let db = dir.path().join("queue.db");
        let policy = dir.path().join("dot.json");
        let registry = dir.path().join("registry.json");
        drop(Queue::open(&db).unwrap());
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
        put(
            &registry,
            &json!({"dot":{"mailbox":"dot","revoked":false},"muse":{"mailbox":"muse","revoked":false},"grok-bot":{"mailbox":"grok-bot","revoked":false}}),
        );
        put(
            &policy,
            &json!({"principal":"999k-cloud-dot","mailbox":"dot","enabled":true,"token_sha256":Sha256::digest(TOKEN).iter().map(|b| format!("{b:02x}")).collect::<String>(),"registration":registry,"events":{"callback_hosts":["callback.example.com"],"resolver":std::env::current_exe().unwrap()}}),
        );
        Self {
            _dir: dir,
            db,
            policy,
            registry,
        }
    }
    fn runtime(&self) -> Runtime {
        Runtime::new(&self.db, &self.policy).unwrap().unwrap()
    }
    fn prepared(&self) -> Runtime {
        dot_profile::check(&self.db, &self.policy, true).unwrap();
        let r = self.runtime();
        r.check().unwrap();
        r
    }
    fn conn(&self) -> Connection {
        Connection::open(&self.db).unwrap()
    }
    fn envelope(sender: &str, recipient: &str) -> Envelope {
        Envelope {
            sender: sender.into(),
            recipient: recipient.into(),
            body: "synthetic fixture body".into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        }
    }
    fn send(&self, sender: &str, recipient: &str) -> String {
        Queue::open_existing(&self.db)
            .unwrap()
            .send(Self::envelope(sender, recipient))
            .unwrap()
            .message
            .id
    }
    fn terminal(&self) -> (String, String) {
        let parent = self.send("dot", "muse");
        let mut e = Self::envelope("muse", "dot");
        e.in_reply_to = Some(parent.clone());
        e.correlation_id = Some(parent.clone());
        e.idempotency_key = Some(format!("reply-{parent}"));
        let id = Queue::open_existing(&self.db)
            .unwrap()
            .reply_unclaimed_checked("muse", &parent, e, || Ok(()))
            .unwrap()
            .id;
        (parent, id)
    }
    fn state(&self, id: &str) -> (i64, Option<i64>) {
        self.conn()
            .query_row(
                "SELECT attempts,acknowledged_at_ms FROM messages WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
    }
}
#[test]
fn dot_inbox_pages_exact_read_metadata_without_claiming_or_acknowledging() {
    let f = Fixture::new();
    f.prepared();
    let host = DotBackend::host(f.db.clone(), f.policy.clone());
    let first = f.send("muse", "dot");
    f.send("muse", "elsewhere");
    f.send("unregistered", "dot");
    let (_, terminal) = f.terminal();
    let (_, tools) = rpc(&host, TOKEN, "tools/list", json!({}));
    assert!(
        tools["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "p-999k_inbox")
    );

    let list = |token, args| {
        rpc(
            &host,
            token,
            "tools/call",
            json!({"name":"p-999k_inbox","arguments":args}),
        )
    };
    let data = |response: Value| {
        assert_eq!(response["result"]["isError"], false, "{response}");
        serde_json::from_str::<Value>(response["result"]["content"][0]["text"].as_str().unwrap())
            .unwrap()
    };
    assert_eq!(list("wrong", json!({})).0, 401);
    let page = data(list(TOKEN, json!({"limit":1,"order":"oldest"})).1);
    assert_eq!(page["metadata_only"], true);
    assert_eq!(page["messages"][0]["id"], first);
    assert_eq!(page["messages"][0]["state"], "pending");
    assert!(page["messages"][0].get("body").is_none());
    let next = data(
        list(
            TOKEN,
            json!({"continuation":page["next_continuation"],"order":"oldest"}),
        )
        .1,
    );
    assert_eq!(next["messages"].as_array().unwrap().len(), 1);
    assert_eq!(next["messages"][0]["id"], terminal);
    assert_eq!(next["messages"][0]["state"], "reply_received");
    assert!(next["messages"][0].get("body").is_none());
    assert!(next["next_continuation"].is_null());
    assert_eq!(f.state(&first), (0, None));
    assert_eq!(f.state(&terminal), (0, None));
    assert!(
        list(TOKEN, json!({"recipient":"elsewhere"}))
            .1
            .get("error")
            .is_some()
    );

    put(
        &f.registry,
        &json!({"dot":{"mailbox":"dot","revoked":false},
        "muse":{"mailbox":"muse","revoked":true}}),
    );
    assert_eq!(data(list(TOKEN, json!({})).1)["messages"], json!([]));
}
#[test]
fn dot_event_auth_discovery_and_exact_recipient_are_fail_closed() {
    let f = Fixture::new();
    let r = Arc::new(f.prepared());
    let host = DotBackend::host_with_events(
        f.db.clone(),
        f.policy.clone(),
        Some(r.clone()),
        Arc::default(),
    );
    assert_eq!(rpc(&host, "wrong", "events/list", json!({})).0, 401);
    let (status, d) = rpc(
        &host,
        TOKEN,
        "initialize",
        json!({"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}}),
    );
    assert_eq!(status, 200);
    assert_eq!(d["result"]["capabilities"]["events"], json!({}));
    let (_, defs) = rpc(&host, TOKEN, "events/list", json!({}));
    assert_eq!(
        defs["result"]["events"][0]["inputSchema"]["properties"]["recipient"]["enum"],
        json!(["dot"])
    );
    assert_eq!(
        defs["result"]["events"][0]["payloadSchema"]["properties"]["terminal"]["const"],
        true
    );
    for (token, recipient) in [("wrong", "dot"), (TOKEN, "codex-cloud"), (TOKEN, "muse")] {
        assert!(
            r.event_with(
                token,
                "events/subscribe",
                &grant(recipient),
                &context(),
                |_, _| panic!("unauthorized callback")
            )
            .is_err()
        );
    }
    let mut retired = grant("dot");
    retired["name"] = json!("unsupported.message.created");
    let fault = r
        .event_with(TOKEN, "events/subscribe", &retired, &context(), |_, _| {
            panic!("retired event challenged")
        })
        .unwrap_err();
    assert_eq!(fault.code, -32602);
    let mut foreign = grant("dot");
    foreign["delivery"]["url"] = json!("https://other.example.com/events");
    assert!(
        r.event_with(
            TOKEN,
            "events/subscribe",
            &foreign,
            &context(),
            |_, _| panic!("unapproved callback host")
        )
        .is_err()
    );
    let g = r
        .event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
        .unwrap();
    let owner: String = f
        .conn()
        .query_row(
            "SELECT owner FROM dot_event_subscriptions WHERE id=?1",
            [g["id"].as_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(owner, "999k-cloud-dot");
    let expires: f64 = f
        .conn()
        .query_row(
            "SELECT expires FROM dot_event_subscriptions WHERE owner='999k-cloud-dot'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(expires, 0.0);

    put(
        &f.registry,
        &json!({"dot":{"mailbox":"dot","revoked":true},"muse":{"mailbox":"muse","revoked":false}}),
    );
    assert!(
        r.event_with(
            TOKEN,
            "events/list",
            &json!({}),
            &context(),
            |_, _| panic!()
        )
        .is_err()
    );
    assert_ne!(
        rpc(&host, TOKEN, "events/list", json!({})).1["error"],
        Value::Null
    );
}
#[test]
fn tick_retires_a_subscription_for_an_obsolete_event_before_delivery() {
    let f = Fixture::new();
    let r = f.prepared();
    r.event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
        .unwrap();
    f.conn()
        .execute("UPDATE dot_event_subscriptions SET id='sub_OLD'", [])
        .unwrap();
    f.send("muse", "dot");
    r.tick_with(&context(), |_, _| {
        panic!("retired subscription received a callback")
    })
    .unwrap();
    let state: (bool, i64) = f.conn().query_row("SELECT active, (SELECT count(*) FROM dot_event_outbox) FROM dot_event_subscriptions WHERE id='sub_OLD'", [], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
    assert_eq!(state, (false, 0));
}

#[test]
fn ordinary_and_terminal_wakes_keep_signed_metadata_and_the_existing_subscription() {
    let f = Fixture::new();
    let r = f.prepared();
    let old_ordinary = f.send("muse", "dot");
    f.send("muse", "grok-bot");
    let (_, old_reply) = f.terminal();
    let subscription = r
        .event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
        .unwrap();
    r.tick_with(&context(), |_, _| {
        panic!("pre-subscription message delivered")
    })
    .unwrap();
    let cutoff: i64 = f
        .conn()
        .query_row("SELECT after_seq FROM dot_subscription_cutoffs", [], |r| {
            r.get(0)
        })
        .unwrap();
    let ordinary = f.send("muse", "dot");
    f.send("muse", "grok-bot");
    f.send("unregistered", "dot");
    let (parent, reply) = f.terminal();
    let (_, acked) = f.terminal();
    f.conn()
        .execute(
            "UPDATE messages SET acknowledged_at_ms=1 WHERE id=?1",
            [acked],
        )
        .unwrap();
    let (_, invalid) = f.terminal();
    f.conn()
        .execute(
            "UPDATE messages SET correlation_id='wrong' WHERE id=?1",
            [invalid],
        )
        .unwrap();
    // Refresh retains the initial boundary and does not drop the new pending reply.
    let refreshed = r
        .event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
        .unwrap();
    assert_eq!(subscription["id"], refreshed["id"]);
    assert_eq!(
        f.conn()
            .query_row("SELECT after_seq FROM dot_subscription_cutoffs", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap(),
        cutoff
    );
    let mut delivered = Vec::new();
    for _ in 0..2 {
        r.tick_with(&context(), |_, req| {
            assert!(
                signed_headers(&req)
                    .unwrap()
                    .contains_key("webhook-signature")
            );
            let body: Value = serde_json::from_slice(req.body).unwrap();
            assert_eq!(body["name"], "p-999k.message.created");
            delivered.push(body["data"].clone());
            Ok(CallbackResponse {
                status: 200,
                body: vec![],
            })
        })
        .unwrap();
    }
    assert_eq!(
        delivered,
        vec![
            json!({"recipient":"dot","message_id":ordinary,"conversation_id":ordinary,"sender":"muse","correlation_id":ordinary}),
            json!({"recipient":"dot","message_id":reply,"conversation_id":parent,"sender":"muse","correlation_id":parent,"in_reply_to":parent,"terminal":true}),
        ]
    );
    assert_eq!(f.state(&old_ordinary), (0, None));
    assert_eq!(f.state(&reply), (0, None));
    assert_eq!(f.state(&ordinary), (0, None));
    assert_eq!(f.state(&old_reply), (0, None));
    assert_eq!(
        f.conn()
            .query_row(
                "SELECT count(*) FROM dot_event_outbox WHERE message_id=?1",
                [&old_reply],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    assert!(f.state(&parent).1.is_some());
    drop(r);
    f.runtime()
        .tick_with(&context(), |_, _| {
            panic!("delivered reply repeated after restart")
        })
        .unwrap();
    let host = DotBackend::host(f.db.clone(), f.policy.clone());
    let (status, result) = rpc(
        &host,
        TOKEN,
        "tools/call",
        json!({"name":"p-999k_reply","arguments":{"message_id":reply,"body":"must not auto reply"}}),
    );
    assert_eq!(status, 200);
    assert_eq!(result["result"]["isError"], true);
    assert_eq!(
        result["result"]["content"][0]["text"],
        r#"{"error":"reply_is_terminal"}"#
    );
    assert_eq!(f.state(&reply), (0, None));
}
/// A wake covers each request that Dot can read, and no other one.
#[test]
fn a_wake_covers_each_request_that_dot_can_read() {
    let f = Fixture::new();
    let r = f.prepared();
    r.event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
        .unwrap();
    let ids = [8192, 8193, 16384, 16385].map(|bytes| {
        let id = f.send("muse", "dot");
        f.conn()
            .execute(
                "UPDATE messages SET body=printf('%.*c',?1,'x') WHERE id=?2",
                rusqlite::params![bytes, id],
            )
            .unwrap();
        id
    });
    let mut woken = Vec::new();
    for _ in &ids {
        r.tick_with(&context(), |_, req| {
            let body: Value = serde_json::from_slice(req.body).unwrap();
            woken.push(body["data"]["message_id"].as_str().unwrap().to_owned());
            Ok(CallbackResponse {
                status: 200,
                body: vec![],
            })
        })
        .unwrap();
    }
    assert_eq!(woken, ids[..3]);
}
#[test]
fn events_are_opt_in_expiring_and_use_a_separate_dot_lock() {
    let f = Fixture::new();
    let r = f.prepared();
    let worker = Arc::new(r)
        .start(Some(Instant::now() + Duration::from_secs(2)))
        .unwrap();
    assert!(InstanceLock::acquire(&f.db).is_err());
    let codex = InstanceLock::acquire_codex(&f.db).unwrap();
    drop(worker);
    drop(codex);
    let mut p: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
    p["principal"] = json!("codex-cloud");
    put(&f.policy, &p);
    assert!(Runtime::new(&f.db, &f.policy).is_err());
    p["principal"] = json!("999k-cloud-dot");
    p.as_object_mut().unwrap().remove("events");
    put(&f.policy, &p);
    assert!(Runtime::new(&f.db, &f.policy).unwrap().is_none());
    let host = DotBackend::host(f.db.clone(), f.policy.clone());
    let (_, response) = rpc(&host, TOKEN, "events/list", json!({}));
    assert_eq!(response["error"]["data"]["reason"], "events_disabled");
    let (status, response) = rpc(
        &host,
        TOKEN,
        "initialize",
        json!({"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}}),
    );
    assert_eq!(status, 200);
    assert!(response["result"]["capabilities"].get("events").is_none());
}

#[test]
fn invalid_events_preparation_makes_no_schema_change() {
    let f = Fixture::new();
    let mut policy: Value = serde_json::from_slice(&std::fs::read(&f.policy).unwrap()).unwrap();
    policy["events"]["resolver"] = json!("relative-resolver");
    put(&f.policy, &policy);
    assert!(dot_profile::check(&f.db, &f.policy, true).is_err());
    let count: i64 = f
        .conn()
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name LIKE 'dot_event_%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
    let old = Fixture::new();
    let runtime = Arc::new(old.prepared());
    old.conn().pragma_update(None, "user_version", 2).unwrap();
    let before = std::fs::read(&old.db).unwrap();
    assert_eq!(
        runtime.check().unwrap_err().reason,
        "requires_current_schema_queue"
    );
    assert!(runtime.start(None).is_err());
    assert_eq!(std::fs::read(&old.db).unwrap(), before);
}

#[test]
fn omitted_ttl_watch_delivers_after_an_hour() {
    let f = Fixture::new();
    let runtime = Arc::new(f.prepared());
    let authority = runtime.clone();
    let store = p_999k::events::subscriptions::SubscriptionStore::with_policy(
        &f.db,
        Arc::new(move || Ok(authority.authorize().unwrap())),
        true,
    );
    let granted_at = p_999k::events::runtime::wall_time() - 3601.0;
    let owner = runtime.authorize().unwrap().principal().to_owned();
    store
        .subscribe(&owner, TOKEN, &grant("dot"), || granted_at, echo)
        .unwrap();
    let message = f.send("muse", "dot");
    let mut delivered = Vec::new();
    runtime
        .tick_with(&context(), |_, req| {
            let body: Value = serde_json::from_slice(req.body).unwrap();
            delivered.push(body["data"]["message_id"].clone());
            Ok(CallbackResponse {
                status: 200,
                body: vec![],
            })
        })
        .unwrap();
    assert_eq!(delivered, vec![json!(message)]);
}

#[test]
fn watch_health_uses_the_grant_boundary_and_keeps_history() {
    let f = Fixture::new();
    let runtime = f.prepared();
    let subscribe = || {
        runtime
            .event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
            .unwrap()
    };
    let tick = |status| {
        let id = f.send("muse", "dot");
        let mut sent = false;
        runtime
            .tick_with(&context(), |_, req| {
                let body: Value = serde_json::from_slice(req.body).unwrap();
                assert_eq!(body["data"]["message_id"], id);
                sent = true;
                Ok(CallbackResponse {
                    status,
                    body: vec![],
                })
            })
            .unwrap();
        assert!(sent);
    };
    let health = || {
        Queue::inspect_peer_activity(&f.db)
            .unwrap()
            .dot_events
            .unwrap()
    };
    let id = subscribe()["id"].clone();
    tick(400);
    assert_eq!(health().outbox_stopped, 1);
    // Refreshing an active Watch must not hide a real failure.
    assert_eq!(subscribe()["id"], id);
    assert_eq!(health().outbox_stopped, 1);
    tick(410);
    assert_eq!(health().active_subscriptions, 0);
    assert_eq!(subscribe()["id"], id);
    tick(200);
    assert_eq!(health().active_subscriptions, 1);
    assert_eq!(health().outbox_stopped, 0);
    assert_eq!(
        f.conn()
            .query_row(
                "SELECT count(*) FROM dot_event_outbox WHERE state='stopped'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        2
    );
}

#[test]
fn unsubscribe_before_dispatch_cancels_the_reserved_callback() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let f = Fixture::new();
    let runtime = f.prepared();
    let subscribe = || {
        runtime
            .event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
            .unwrap()
    };
    let unsubscribe = || {
        let mut args = grant("dot");
        args["delivery"].as_object_mut().unwrap().remove("secret");
        runtime
            .event_with(TOKEN, "events/unsubscribe", &args, &context(), echo)
            .unwrap();
    };
    subscribe();
    let original = f.send("muse", "dot");
    let cancelled = AtomicBool::new(false);
    let hook = || {
        let reserved = f.conn().query_row(
            "SELECT EXISTS(SELECT 1 FROM dot_event_outbox WHERE attempts=1 AND state='pending')",
            [], |row| row.get::<_,bool>(0)).unwrap();
        if reserved && !cancelled.swap(true, Ordering::SeqCst) {
            unsubscribe();
        }
        false
    };
    runtime
        .tick_with(&Context::unbounded(&hook), |_, _| {
            panic!("sent after unsubscribe")
        })
        .unwrap();
    assert!(cancelled.load(Ordering::SeqCst));
    assert_eq!(f.state(&original), (0, None));

    // Once a callback has started, allow its outcome to be recorded.
    subscribe();
    let next = f.send("muse", "dot");
    runtime
        .tick_with(&context(), |_, req| {
            let body: Value = serde_json::from_slice(req.body).unwrap();
            assert_eq!(body["data"]["message_id"], next);
            unsubscribe();
            Ok(CallbackResponse {
                status: 200,
                body: vec![],
            })
        })
        .unwrap();
    assert_eq!(
        f.conn()
            .query_row(
                "SELECT state FROM dot_event_outbox WHERE message_id=?1",
                [next],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        "accepted"
    );
}

#[test]
fn dispatch_checks_reservation_generation_expiry_and_state() {
    use p_999k::events::{delivery::EventDelivery, runtime::wall_time};
    let f = Fixture::new();
    let runtime = Arc::new(f.prepared());
    let authority = runtime.clone();
    let ledger = EventDelivery::with_policy(
        &f.db,
        Arc::new(move || Ok(authority.authorize().unwrap())),
        true,
    );
    let subscribe = || {
        runtime
            .event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
            .unwrap()
    };
    subscribe();
    f.send("muse", "dot");
    let sid = ledger.enqueue(wall_time).unwrap().pop().unwrap();
    let reserve = || ledger.reserve(&sid, wall_time).unwrap().unwrap();
    let first = reserve();
    assert!(ledger.still_current(&first).unwrap());
    f.conn()
        .execute("UPDATE dot_subscription_cutoffs SET after_seq=1", [])
        .unwrap();
    assert!(!ledger.still_current(&first).unwrap());
    f.conn()
        .execute("UPDATE dot_subscription_cutoffs SET after_seq=0", [])
        .unwrap();
    subscribe();
    let second = reserve();
    assert_eq!(first.attempt(), second.attempt());
    assert!(!ledger.still_current(&first).unwrap());
    assert!(ledger.still_current(&second).unwrap());
    f.conn()
        .execute("UPDATE dot_event_outbox SET next_at=0", [])
        .unwrap();
    let retry = reserve();
    assert!(!ledger.still_current(&second).unwrap());
    assert!(ledger.still_current(&retry).unwrap());
    f.conn()
        .execute("UPDATE dot_event_subscriptions SET expires=1", [])
        .unwrap();
    assert!(!ledger.still_current(&retry).unwrap());
    f.conn()
        .execute("UPDATE dot_event_subscriptions SET expires=0", [])
        .unwrap();
    ledger.finish(&retry, 200).unwrap();
    assert!(!ledger.still_current(&retry).unwrap());
}

#[test]
fn missing_or_invalid_watch_cutoff_blocks_dispatch_and_warns_until_reconnected() {
    use p_999k::events::{delivery::EventDelivery, runtime::wall_time};
    let f = Fixture::new();
    let runtime = Arc::new(f.prepared());
    let authority = runtime.clone();
    let ledger = EventDelivery::with_policy(
        &f.db,
        Arc::new(move || Ok(authority.authorize().unwrap())),
        true,
    );
    let subscribe = || {
        runtime
            .event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
            .unwrap()
    };
    let health = || {
        Queue::inspect_peer_activity(&f.db)
            .unwrap()
            .dot_events
            .unwrap()
    };
    subscribe();
    f.send("muse", "dot");
    let sid = ledger.enqueue(wall_time).unwrap().pop().unwrap();
    let attempt = ledger.reserve(&sid, wall_time).unwrap().unwrap();
    assert_eq!(health().outbox_pending, 1);
    for change in [
        "UPDATE dot_subscription_cutoffs SET after_seq=-1",
        "DELETE FROM dot_subscription_cutoffs",
    ] {
        f.conn().execute(change, []).unwrap();
        assert!(ledger.still_current(&attempt).is_err());
        assert_eq!(health().invalid_active_cutoffs, 1);
    }
    subscribe();
    assert_eq!(health().invalid_active_cutoffs, 0);
    assert_eq!(health().outbox_pending, 0);
    assert!(!ledger.still_current(&attempt).unwrap());
}

#[test]
fn fresh_cutoff_is_fail_closed_and_reactivation_starts_fresh() {
    let f = Fixture::new();
    let r = f.prepared();
    let subscribe = || {
        r.event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
            .unwrap()
    };
    let grant_result = subscribe();
    let sid = grant_result["id"].as_str().unwrap();
    assert_eq!(
        f.conn()
            .query_row("SELECT after_seq FROM dot_subscription_cutoffs", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap(),
        0
    );
    let (_, old) = f.terminal();
    f.conn()
        .execute("UPDATE dot_event_subscriptions SET expires=1", [])
        .unwrap();
    subscribe();
    // A stale pending item cannot block a newer eligible reply at reservation.
    f.conn().execute("INSERT INTO dot_event_outbox(subscription_id,message_id,event_id) VALUES (?1,?2,'stale-fixture')", rusqlite::params![sid,old]).unwrap();
    let (_, fresh) = f.terminal();
    let mut delivered = vec![];
    r.tick_with(&context(), |_, req| {
        let v: Value = serde_json::from_slice(req.body).unwrap();
        delivered.push(v["data"]["message_id"].as_str().unwrap().to_owned());
        Ok(CallbackResponse {
            status: 200,
            body: vec![],
        })
    })
    .unwrap();
    assert_eq!(delivered, vec![fresh]);
    assert_eq!(
        Queue::inspect_peer_activity(&f.db)
            .unwrap()
            .dot_events
            .unwrap()
            .outbox_pending,
        0
    );
    assert_eq!(f.state(&old), (0, None));
    let mut unsubscribe = grant("dot");
    unsubscribe["delivery"]
        .as_object_mut()
        .unwrap()
        .remove("secret");
    r.event_with(
        TOKEN,
        "events/unsubscribe",
        &unsubscribe,
        &context(),
        |_, _| panic!(),
    )
    .unwrap();
    let (_, gap) = f.terminal();
    subscribe();
    r.tick_with(&context(), |_, _| panic!("replayed inactive interval"))
        .unwrap();
    assert_eq!(f.state(&gap), (0, None));
    let (_, pending) = f.terminal();
    // Corruption or absence must not turn fresh-only into backlog delivery.
    f.conn()
        .execute("UPDATE dot_subscription_cutoffs SET after_seq=-1", [])
        .unwrap();
    assert!(
        r.tick_with(&context(), |_, _| panic!("invalid cutoff callback"))
            .is_err()
    );
    f.conn()
        .execute("DELETE FROM dot_subscription_cutoffs", [])
        .unwrap();
    assert!(
        r.tick_with(&context(), |_, _| panic!("missing cutoff callback"))
            .is_err()
    );
    assert_eq!(f.state(&pending), (0, None));
}

#[test]
fn replacement_generation_uses_a_new_grant_and_never_wakes_old_messages() {
    const NEW_TOKEN: &str = "PUBLIC_REPLACEMENT_DOT_FIXTURE_NOT_A_CREDENTIAL";
    let fixture = Fixture::new();
    let runtime = fixture.prepared();
    let original = runtime
        .event_with(TOKEN, "events/subscribe", &grant("dot"), &context(), echo)
        .unwrap();
    fixture.send("muse", "dot");
    fixture.terminal();
    runtime
        .tick_with(&context(), |_, _| {
            Ok(CallbackResponse {
                status: 503,
                body: vec![],
            })
        })
        .unwrap();

    let dispatch_lock = p_999k::mailbox_generation::lock_dispatch(&fixture.db).unwrap();
    assert!(p_999k::mailbox_generation::retire(&fixture.db, "dot").is_err());
    drop(dispatch_lock);
    p_999k::mailbox_generation::retire(&fixture.db, "dot").unwrap();
    p_999k::mailbox_generation::reactivate(&fixture.db, "dot").unwrap();

    let mut policy: Value =
        serde_json::from_slice(&std::fs::read(&fixture.policy).unwrap()).unwrap();
    policy["token_sha256"] = json!(
        Sha256::digest(NEW_TOKEN)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
    put(&fixture.policy, &policy);
    assert!(
        runtime
            .event_with(
                TOKEN,
                "events/subscribe",
                &grant("dot"),
                &context(),
                |_, _| panic!("retired bearer reached callback verification")
            )
            .is_err()
    );

    assert_eq!(
        runtime
            .tick_with(&context(), |_, _| panic!(
                "retired runtime entered callback"
            ))
            .unwrap_err()
            .reason,
        "mailbox_generation_retired"
    );
    assert_eq!(
        runtime
            .event_with(NEW_TOKEN, "events/list", &json!({}), &context(), echo)
            .unwrap_err()
            .reason,
        "mailbox_generation_retired"
    );

    let storage = p_999k::mailbox_generation::active_storage(&fixture.db, "dot")
        .unwrap()
        .unwrap();
    let runtime = Runtime::new_with_generation(&fixture.db, &fixture.policy, Some(&storage))
        .unwrap()
        .unwrap();
    let replacement = runtime
        .event_with(
            NEW_TOKEN,
            "events/subscribe",
            &grant("dot"),
            &context(),
            echo,
        )
        .unwrap();
    assert_ne!(original["id"], replacement["id"]);
    let health = Queue::inspect_peer_activity(&fixture.db)
        .unwrap()
        .dot_events
        .unwrap();
    assert_eq!(health.active_subscriptions, 1);
    assert_eq!(health.outbox_pending, 0);
    runtime
        .tick_with(&context(), |_, _| {
            panic!("prior generation callback repeated")
        })
        .unwrap();
    let ordinary = fixture.send("muse", "dot");
    let (_, terminal) = fixture.terminal();
    let mut delivered = Vec::new();
    for _ in 0..2 {
        runtime
            .tick_with(&context(), |_, request| {
                assert_eq!(Some(request.subscription_id), replacement["id"].as_str());
                let event: Value = serde_json::from_slice(request.body).unwrap();
                delivered.push(event["data"]["message_id"].as_str().unwrap().to_owned());
                Ok(CallbackResponse {
                    status: 200,
                    body: vec![],
                })
            })
            .unwrap();
    }
    assert_eq!(delivered, [ordinary, terminal]);
}
