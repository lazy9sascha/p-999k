use radio999k::{Envelope, Queue};
use serde_json::Value;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::time::Duration;
use tempfile::TempDir;

fn trace_json(queue: &std::path::Path, id: &str) -> (bool, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_999k"))
        .args(["trace", "--queue", &queue.to_string_lossy(), "--id", id])
        .output()
        .expect("run 999k trace");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
    )
}

#[test]
fn trace_reports_lifecycle_states_without_leaking_bodies() {
    let dir = TempDir::new().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let queue_path = dir.path().join("pigeonmq-cloud-queue.sqlite3");
    let mut queue = Queue::open(&queue_path).unwrap();
    std::fs::set_permissions(&queue_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let secret_body = "SYNTHETIC_SECRET_BODY_DO_NOT_LEAK";
    let sent = queue
        .send(Envelope {
            sender: "codex-cloud".into(),
            recipient: "dot".into(),
            body: secret_body.into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: Some("trace-test-1".into()),
        })
        .unwrap();
    let original_id = sent.message.id.clone();

    // 1. Before any lease: pending_never_leased, body never printed.
    let (ok, out) = trace_json(&queue_path, &original_id);
    assert!(ok, "trace failed: {out}");
    assert!(!out.contains(secret_body), "body leaked in trace output");
    let parsed: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(parsed["state"], "pending_never_leased");
    assert_eq!(parsed["attempts"], 0);
    assert_eq!(parsed["linked_replies"].as_array().unwrap().len(), 0);

    // 2. While leased: leased_waiting_reply.
    let leased = queue
        .receive("dot", Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let (ok, out) = trace_json(&queue_path, &original_id);
    assert!(ok);
    let parsed: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(parsed["state"], "leased_waiting_reply");
    assert_eq!(parsed["attempts"], 1);

    // 3. After atomic reply + ACK: answered_and_acked, reply body also never printed.
    let reply_secret = "SYNTHETIC_REPLY_BODY_DO_NOT_LEAK";
    let replied = queue
        .reply_and_ack(
            "dot",
            &original_id,
            &leased.receipt,
            Envelope {
                sender: "dot".into(),
                recipient: "codex-cloud".into(),
                body: reply_secret.into(),
                correlation_id: Some(original_id.clone()),
                in_reply_to: Some(original_id.clone()),
                idempotency_key: Some("trace-reply-1".into()),
            },
        )
        .unwrap();
    let (ok, out) = trace_json(&queue_path, &original_id);
    assert!(ok);
    assert!(!out.contains(secret_body));
    assert!(!out.contains(reply_secret));
    let parsed: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(parsed["state"], "answered_and_acked");
    assert_eq!(parsed["linked_replies"].as_array().unwrap().len(), 1);
    assert_eq!(parsed["linked_replies"][0]["id"], replied.id);

    // 4. Unknown ID exits non-zero.
    let (ok, _) = trace_json(&queue_path, "missing-id-0000");
    assert!(!ok);
}
