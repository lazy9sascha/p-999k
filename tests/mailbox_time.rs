//! The time limits of one mailbox check.
use p_999k::{
    Queue,
    dot_mcp_host::{Backend, Context, Fault, Host},
    dot_profile,
    grok_mailbox::{self, GrokScope},
    muse_mailbox::{self, MuseScope},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    time::{Duration, Instant},
};

fn soon(ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(ms)
}

fn private(path: &Path, text: &str) {
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

/// One `p-999k_wait` with no wait time, as the hub passes it to the Dot host.
fn dot_wait<B: Backend>(host: &Host<B>, bearer: &str, deadline: Instant) -> Option<(u16, Value)> {
    let authority = "127.0.0.1:1234";
    let headers = [
        ("Host", authority),
        ("Content-Type", "application/json"),
        ("Accept", "application/json, text/event-stream"),
    ]
    .map(|(name, value)| (name.to_owned(), value.as_bytes().to_vec()));
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"p-999k_wait","arguments":{"timeout_ms":0}}})
    .to_string();
    let open = || false;
    let context = Context::new(deadline, &open);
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

/// Another writer holds the queue for longer than the request.
#[test]
fn a_lock_wait_ends_with_the_request() {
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
    in_time("dot", &|| {
        dot_wait(&dot, "token", soon(100)).is_none_or(|(_, reply)| {
            reply["result"].is_null() || reply["result"]["isError"] == true
        })
    });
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
