//! The rules of the GrokBot mailbox, through the mailbox engine.
mod engine_route;
use engine_route::Result;
use p_999k::{Envelope, Queue, grok_mailbox as m};
use rusqlite::{Connection, params};
use serde_json::Value;
use std::{
    fs::Permissions,
    os::unix::fs::PermissionsExt,
    path::Path,
    time::{Duration, Instant},
};

fn scope() -> m::GrokScope {
    m::GrokScope {
        allowed_senders: vec!["alice".into()],
    }
}

fn peers() -> Vec<String> {
    scope().allowed_senders
}

fn check(path: &Path) -> Result<Option<Value>> {
    let deadline = Instant::now() + Duration::from_secs(5);
    engine_route::check("grok-bot", path, &peers(), None, deadline)
}

fn read(path: &Path, id: &str) -> Result<Value> {
    engine_route::read("grok-bot", path, id, &peers())
}

fn reply(path: &Path, id: &str, body: &str) -> Result<Value> {
    engine_route::reply("grok-bot", path, id, body, || Ok(peers()))
}

fn envelope(sender: &str, recipient: &str) -> Envelope {
    Envelope {
        sender: sender.into(),
        recipient: recipient.into(),
        body: "synthetic fixture".into(),
        correlation_id: None,
        in_reply_to: None,
        idempotency_key: None,
    }
}

#[test]
fn request_and_reply_accept_16384_utf8_bytes_and_reject_one_more() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.db");
    let mut queue = Queue::open(&path).unwrap();
    engine_route::private(&path);
    m::prepare(&path).unwrap();
    let body = "é".repeat(8192);
    assert_eq!(body.len(), 16384);
    let id = queue
        .send(Envelope {
            sender: "alice".into(),
            recipient: "grok-bot".into(),
            body: body.clone(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap()
        .message
        .id;
    assert_eq!(read(&path, &id).unwrap()["body"], body);
    assert_eq!(check(&path).unwrap().unwrap()["body"], body);
    let db = Connection::open(&path).unwrap();
    let oversized = format!("{body}x");
    db.execute(
        "UPDATE messages SET body=? WHERE id=?",
        params![oversized, id],
    )
    .unwrap();
    assert_eq!(read(&path, &id).unwrap_err(), "message_not_available");
    db.execute("UPDATE messages SET body=? WHERE id=?", params![body, id])
        .unwrap();
    assert_eq!(reply(&path, &id, &oversized).unwrap_err(), "invalid_body");
    let untouched: (i64, Option<i64>) = db
        .query_row(
            "SELECT attempts,acknowledged_at_ms FROM messages WHERE id=?",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(untouched, (0, None));
    let first = reply(&path, &id, &body).unwrap();
    let retry = reply(&path, &id, &body).unwrap();
    assert_eq!(retry["duplicate"], true);
    assert_eq!(first["reply_id"], retry["reply_id"]);
}

#[test]
fn old_mail_does_not_hide_a_pending_request() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.db");
    let mut queue = Queue::open(&path).unwrap();
    engine_route::private(&path);
    m::prepare(&path).unwrap();
    for _ in 0..150 {
        queue.send(envelope("alice", "elsewhere")).unwrap();
    }
    for _ in 0..150 {
        let id = queue
            .send(envelope("alice", "grok-bot"))
            .unwrap()
            .message
            .id;
        reply(&path, &id, "answer").unwrap();
    }
    for _ in 0..10 {
        queue.request(envelope("alice", "grok-bot")).unwrap();
    }
    let pending = queue
        .send(envelope("alice", "grok-bot"))
        .unwrap()
        .message
        .id;
    assert_eq!(check(&path).unwrap().unwrap()["id"], pending);
    let untouched: (i64, Option<String>, Option<i64>) = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT attempts,receipt,acknowledged_at_ms FROM messages WHERE id=?",
            [&pending],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(untouched, (0, None, None));
}

#[test]
fn grok_wake_accepts_pending_ordinary_and_valid_terminal_in_the_same_scope() {
    let dir = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let db = dir.path().join("queue.db");
    let mut queue = Queue::open(&db).unwrap();
    engine_route::private(&db);
    m::prepare(&db).unwrap();
    let ordinary = queue.send(envelope("alice", "grok-bot")).unwrap().message;
    let parent = queue.send(envelope("grok-bot", "alice")).unwrap().message;
    let mut answer = envelope("alice", "grok-bot");
    answer.in_reply_to = Some(parent.id.clone());
    answer.correlation_id = Some(parent.id.clone());
    let terminal = queue
        .reply_unclaimed_checked("alice", &parent.id, answer, || Ok(()))
        .unwrap();
    let denied = queue.send(envelope("mallory", "grok-bot")).unwrap().message;
    let ids = p_999k::grok_wake::pending(&db, i64::MAX).unwrap();
    for (id, conversation) in [
        (&ordinary.id, &ordinary.conversation_id),
        (&terminal.id, &parent.conversation_id),
    ] {
        assert!(ids.contains(id));
        assert_eq!(
            m::wake_candidate(&db, id, &scope()).unwrap(),
            Some(("alice".into(), conversation.clone()))
        );
        let body = p_999k::grok_wake::wake_body(id, conversation);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"message_id":id,"conversation_id":conversation,"mailbox":"grok-bot"})
        );
    }
    assert!(m::wake_candidate(&db, &denied.id, &scope()).is_err());
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "UPDATE messages SET acknowledged_at_ms=1 WHERE id=?",
        [&terminal.id],
    )
    .unwrap();
    assert_eq!(
        m::wake_candidate(&db, &terminal.id, &scope()).unwrap(),
        None
    );
    conn.execute(
        "UPDATE messages SET acknowledged_at_ms=NULL, correlation_id='wrong' WHERE id=?",
        [&terminal.id],
    )
    .unwrap();
    assert!(m::wake_candidate(&db, &terminal.id, &scope()).is_err());
    let state = dir.path().join(p_999k::grok_wake::STATE_FILE);
    let mut ledger = p_999k::grok_wake::WakeState::load(state.clone());
    ledger.delivered(&ordinary.id);
    ledger.delivered(&terminal.id);
    ledger.save().unwrap();
    let restarted = p_999k::grok_wake::WakeState::load(state);
    assert!(!restarted.due(&ordinary.id));
    assert!(!restarted.due(&terminal.id));
    assert!(restarted.due(&denied.id));
}
