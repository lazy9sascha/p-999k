//! The time limits of one mailbox check.
use p_999k::{
    Envelope, Queue,
    dot_mcp_host::{Backend, Context, Fault, Host},
    dot_profile,
    grok_mailbox::{self, GrokScope},
    mailbox_generation,
    muse_mailbox::{self, MuseScope},
    open_mail::{self, Select},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

fn soon(ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(ms)
}

fn private(path: &Path, text: &str) {
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn dot_wait<B: Backend>(host: &Host<B>, bearer: &str, deadline: Instant) -> Option<(u16, Value)> {
    dot_wait_while(host, bearer, deadline, &|| false)
}

/// One `p-999k_wait` with no wait time, as the hub passes it to the Dot host. `closed` is
/// the look at the connection of the caller.
fn dot_wait_while<B: Backend>(
    host: &Host<B>,
    bearer: &str,
    deadline: Instant,
    closed: &(dyn Fn() -> bool + Sync),
) -> Option<(u16, Value)> {
    dot_call_while(
        host,
        bearer,
        deadline,
        closed,
        "wait",
        json!({"timeout_ms":0}),
    )
}

/// One tool call, as the hub passes it to the Dot host.
fn dot_call_while<B: Backend>(
    host: &Host<B>,
    bearer: &str,
    deadline: Instant,
    closed: &(dyn Fn() -> bool + Sync),
    tool: &str,
    arguments: Value,
) -> Option<(u16, Value)> {
    let authority = "127.0.0.1:1234";
    let headers = [
        ("Host", authority),
        ("Content-Type", "application/json"),
        ("Accept", "application/json, text/event-stream"),
    ]
    .map(|(name, value)| (name.to_owned(), value.as_bytes().to_vec()));
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":format!("p-999k_{tool}"),"arguments":arguments}})
    .to_string();
    let context = Context::new(deadline, closed);
    let response = host
        .dispatch_streamable_http(
            (authority, "/dot/mcp"),
            &headers,
            bearer,
            body.as_bytes(),
            &context,
        )
        .ok()?;
    let reply = serde_json::from_slice(response.body()).unwrap();
    Some((response.status().as_u16(), reply))
}

/// A queue that each mailbox can use, and a Dot host on it.
fn dot_host() -> (tempfile::TempDir, PathBuf, dot_profile::DotHost) {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let db = dir.path().join("999k-cloud-queue.sqlite3");
    drop(Queue::open(&db).unwrap());
    muse_mailbox::prepare(&db).unwrap();
    grok_mailbox::prepare(&db).unwrap();
    fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
    let registration = dir.path().join("registration.json");
    private(
        &registration,
        &json!({"dot":{"mailbox":"dot","revoked":false},"peer":{"mailbox":"peer","revoked":false}})
            .to_string(),
    );
    let digest: String = Sha256::digest("token")
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let policy = dir.path().join("dot-policy.json");
    private(
        &policy,
        &json!({"principal":"999k-cloud-dot","mailbox":"dot","token_sha256":digest,
            "enabled":true,"registration":registration})
        .to_string(),
    );
    dot_profile::check(&db, &policy, true).unwrap();
    let dot = dot_profile::DotBackend::host(db.clone(), policy);
    assert_eq!(dot_wait(&dot, "token", soon(5000)).unwrap().0, 200);
    (dir, db, dot)
}

fn request(db: &Path, recipient: &str) {
    Queue::open_existing(db)
        .unwrap()
        .send(Envelope {
            sender: "peer".into(),
            recipient: recipient.into(),
            body: "synthetic".into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap();
}

/// The last look at the connection takes longer than the request.
#[test]
fn a_late_last_look_at_the_caller_gives_no_dot_result() {
    let (_dir, db, dot) = dot_host();
    for mail in [false, true] {
        if mail {
            request(&db, "dot");
        }
        let looks = AtomicUsize::new(0);
        let count = || {
            looks.fetch_add(1, Ordering::Relaxed);
            false
        };
        let (status, reply) = dot_wait_while(&dot, "token", soon(5000), &count).unwrap();
        assert_eq!(status, 200, "{reply}");
        assert_eq!(reply.to_string().contains("synthetic"), mail, "{reply}");
        let last = looks.swap(0, Ordering::Relaxed);
        let deadline = soon(1000);
        let late = || {
            if looks.fetch_add(1, Ordering::Relaxed) + 1 == last {
                let left = deadline.saturating_duration_since(Instant::now());
                std::thread::sleep(left + Duration::from_millis(20));
            }
            false
        };
        let (status, reply) = dot_wait_while(&dot, "token", deadline, &late).unwrap();
        assert_eq!(looks.load(Ordering::Relaxed), last);
        assert_eq!(
            (status, &reply["error"]["data"]),
            (503, &json!({"reason":"check_incomplete","retryable":true})),
            "mail: {mail}, {reply}"
        );
    }
}

/// A write of another peer can start at each look at the caller, also between two rows.
#[test]
fn a_dot_inbox_page_waits_for_a_short_write() {
    let (_dir, db, dot) = dot_host();
    request(&db, "dot");
    request(&db, "dot");
    let looks = AtomicUsize::new(0);
    let page = |closed: &(dyn Fn() -> bool + Sync)| {
        let (status, reply) =
            dot_call_while(&dot, "token", soon(5000), closed, "inbox", json!({})).unwrap();
        (status, reply["result"]["content"][0]["text"].clone(), reply)
    };
    let quiet = page(&|| {
        looks.fetch_add(1, Ordering::Relaxed);
        false
    });
    assert_eq!(quiet.1.as_str().unwrap().matches("\"id\"").count(), 2);
    for at in 1..=looks.load(Ordering::Relaxed) {
        looks.store(0, Ordering::Relaxed);
        let release = std::sync::Mutex::new(None);
        let found = page(&|| {
            if looks.fetch_add(1, Ordering::Relaxed) + 1 == at {
                let writer = Connection::open(&db).unwrap();
                writer.busy_timeout(Duration::from_secs(5)).unwrap();
                writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
                *release.lock().unwrap() = Some(std::thread::spawn(move || {
                    // Longer than the lock wait of one exact read.
                    std::thread::sleep(Duration::from_millis(120));
                    writer.execute_batch("ROLLBACK").unwrap();
                }));
            }
            false
        });
        release.into_inner().unwrap().unwrap().join().unwrap();
        assert_eq!(found, quiet, "look {at}");
    }
}

/// The queue was open before another writer took the lock.
#[test]
fn a_lock_on_an_open_queue_that_ends_too_late_gives_no_mail() {
    let (_dir, db, _dot) = dot_host();
    request(&db, "muse");
    let senders = ["peer".to_owned()];
    let mut queue = Queue::open_existing(&db).unwrap();
    let mut check = |deadline| queue.open_mail("muse", &senders, Select::Requests, deadline);
    assert!(matches!(check(soon(5000)), Ok(Some(_))));
    let writer = Connection::open(&db).unwrap();
    writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            std::thread::sleep(Duration::from_millis(150));
            writer.execute_batch("ROLLBACK").unwrap();
        });
        let result = check(soon(45));
        assert!(
            matches!(result, Err(open_mail::Fault::Incomplete)),
            "{result:?}"
        );
    });
    assert!(matches!(check(soon(5000)), Ok(Some(_))));
}

/// Another writer holds the queue for longer than the request.
#[test]
fn a_lock_wait_ends_with_the_request() {
    let (_dir, db, dot) = dot_host();
    let writer = Connection::open(&db).unwrap();
    writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let senders = vec!["peer".to_owned()];
    let in_time = |name: &str, check: &dyn Fn() -> bool| {
        let started = Instant::now();
        assert!(check(), "{name}: a locked queue is not an empty mailbox");
        let took = started.elapsed();
        assert!((100..600).contains(&took.as_millis()), "{name}: {took:?}");
    };
    in_time("muse", &|| {
        let scope = MuseScope {
            allowed_senders: senders.clone(),
        };
        muse_mailbox::check(&db, &scope, None, soon(100)).is_err()
    });
    in_time("grok-bot", &|| {
        let scope = GrokScope {
            allowed_senders: senders.clone(),
        };
        grok_mailbox::check(&db, &scope, None, soon(100)).is_err()
    });
    in_time("shared", &|| {
        Queue::open_existing_until(&db, soon(100)).is_err()
    });
    // Dot names the fault, and a client can repeat the call.
    in_time("dot", &|| {
        let (status, reply) = dot_wait(&dot, "token", soon(100)).expect("no response from Dot");
        let data = &reply["error"]["data"];
        let retryable = status == 503
            && data["retryable"] == true
            && (data["reason"] == "storage_busy" || data["reason"] == "check_incomplete");
        assert!(retryable, "dot: HTTP {status} {reply}");
        retryable
    });
}

/// The checks of a request before its mailbox check also end with the request.
#[test]
fn the_generation_checks_end_with_the_request() {
    let (_dir, db, _dot) = dot_host();
    let storage = || mailbox_generation::active_storage_until(&db, "muse", soon(100));
    let dispatch = || mailbox_generation::lock_dispatch_until(&db, soon(100));
    assert_eq!(storage().unwrap().as_deref(), Some("muse"));
    assert!(dispatch().unwrap().is_some());
    let writer = Connection::open(&db).unwrap();
    writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let in_time = |name: &str, failed: &dyn Fn() -> bool| {
        let started = Instant::now();
        assert!(failed(), "{name}: the queue is locked");
        let took = started.elapsed().as_millis();
        assert!((100..600).contains(&took), "{name}: {took} ms");
    };
    in_time("active_storage_until", &|| storage().is_err());
    in_time("lock_dispatch_until", &|| dispatch().is_err());
    // A request that already ended waits for no lock.
    let started = Instant::now();
    assert!(mailbox_generation::lock_dispatch_until(&db, started).is_err());
    assert!(mailbox_generation::active_storage_until(&db, "muse", started).is_err());
    assert!(started.elapsed() < Duration::from_millis(90));
    writer.execute_batch("ROLLBACK").unwrap();
    assert!(dispatch().unwrap().is_some());
}

struct Incomplete;
impl Backend for Incomplete {
    fn authorize(&self, _: &str) -> Result<String, Fault> {
        Ok("owner".into())
    }
    fn validate_owner(&self, _: &str) -> Result<(), Fault> {
        Ok(())
    }
    fn call_tool(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &Value,
        _: &Context<'_>,
    ) -> Result<Value, Fault> {
        Err(Fault::new(-32603, "check_incomplete"))
    }
}

/// A client repeats a call that has `retryable`.
#[test]
fn a_dot_incomplete_check_has_the_form_of_a_storage_fault() {
    let (status, reply) = dot_wait(&Host::new(Incomplete), "token", soon(5000)).unwrap();
    assert_eq!(
        (status, &reply["error"]["data"]),
        (503, &json!({"reason":"check_incomplete","retryable":true}))
    );
}
