//! The rules of the Muse mailbox, through the mailbox engine.
mod engine_route;
use engine_route::Result;
use p_999k::{Envelope, Queue, muse_mailbox as m};
use rusqlite::{Connection, params};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    db: Connection,
}
fn scope() -> Vec<String> {
    vec!["alice".into()]
}
fn check(path: &Path, peers: &[String]) -> Result<Option<Value>> {
    let deadline = Instant::now() + Duration::from_secs(5);
    engine_route::check("muse", path, peers, None, deadline)
}
/// The answer to `original`. A wait without it gives only requests.
fn answer_to(path: &Path, original: &str, peers: &[String]) -> Result<Option<Value>> {
    let deadline = Instant::now() + Duration::from_secs(5);
    engine_route::check("muse", path, peers, Some(original), deadline)
}
fn read(path: &Path, id: &str, peers: &[String]) -> Result<Value> {
    engine_route::read("muse", path, id, peers)
}
fn reply(
    path: &Path,
    id: &str,
    text: &str,
    authorize: impl FnMut() -> Result<Vec<String>>,
) -> Result<Value> {
    engine_route::reply("muse", path, id, text, authorize)
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.db");
        drop(Queue::open(&path).unwrap());
        engine_route::private(&path);
        assert!(!m::is_prepared(&path).unwrap());
        m::prepare(&path).unwrap();
        assert!(m::is_prepared(&path).unwrap());
        let db = Connection::open(&path).unwrap();
        Self {
            _dir: dir,
            path,
            db,
        }
    }
    fn send(
        &self,
        sender: &str,
        recipient: &str,
        parent: Option<String>,
        correlation: Option<String>,
        rpc: bool,
    ) -> String {
        let mut q = Queue::open(&self.path).unwrap();
        let e = Envelope {
            sender: sender.into(),
            recipient: recipient.into(),
            body: "question".into(),
            correlation_id: correlation,
            in_reply_to: parent,
            idempotency_key: None,
        };
        if rpc { q.request(e) } else { q.send(e) }
            .unwrap()
            .message
            .id
    }
    /// A question of Muse that Alice acknowledged, and the answer in its conversation.
    fn question_and_answer(&self) -> (String, String) {
        let question = self.send("muse", "alice", None, None, false);
        let link = Some(question.clone());
        let answer = self.send("alice", "muse", link.clone(), link, false);
        self.db
            .execute(
                "UPDATE messages SET acknowledged_at_ms=1 WHERE id=?",
                [&question],
            )
            .unwrap();
        self.db
            .execute(
                "UPDATE messages SET conversation_id=? WHERE id=?",
                params![question, answer],
            )
            .unwrap();
        (question, answer)
    }
    fn request(&self) -> String {
        self.send("alice", "muse", None, None, false)
    }
    fn reply(&self, id: &str, text: &str) -> Result<Value> {
        reply(&self.path, id, text, || Ok(scope()))
    }
    fn count(&self) -> i64 {
        self.db
            .query_row("SELECT count(*) FROM messages", [], |r| r.get(0))
            .unwrap()
    }
    fn untouched(&self, id: &str) {
        let row: (i64, Option<String>, Option<i64>) = self
            .db
            .query_row(
                "SELECT attempts,receipt,acknowledged_at_ms FROM messages WHERE id=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(row, (0, None, None));
    }
}
#[test]
fn observation_never_advances_or_claims() {
    let f = Fixture::new();
    let first = f.request();
    let second = f.request();
    for _ in 0..2 {
        assert_eq!(check(&f.path, &scope()).unwrap().unwrap()["id"], first);
    }
    assert_eq!(
        read(&f.path, &second, &scope()).unwrap()["state"],
        "pending"
    );
    f.untouched(&first);
    f.untouched(&second);
    f.reply(&first, "answer").unwrap();
    assert_eq!(check(&f.path, &scope()).unwrap().unwrap()["id"], second);
}
#[test]
fn atomic_reply_exact_replay_and_conflict() {
    let f = Fixture::new();
    let id = f.request();
    let a = f.reply(&id, "answer").unwrap();
    let b = f.reply(&id, "answer").unwrap();
    assert_eq!(a["duplicate"], false);
    assert_eq!(b["duplicate"], true);
    assert_eq!(a["reply_id"], b["reply_id"]);
    assert_eq!(f.reply(&id, "different").unwrap_err(), "reply_conflict");
    assert_eq!(f.count(), 2);
    let row: (String,String,String,String,String) = f.db.query_row("SELECT sender,recipient,correlation_id,in_reply_to,idempotency_key FROM messages WHERE id=?",[a["reply_id"].as_str().unwrap()],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
    assert_eq!(
        row,
        (
            "muse".into(),
            "alice".into(),
            id.clone(),
            id.clone(),
            format!("gw-reply-{id}")
        )
    );
    assert_eq!(read(&f.path, &id, &scope()).unwrap()["state"], "replied");
}
#[test]
fn rpc_sender_mailbox_and_unrelated_replies_are_excluded() {
    let f = Fixture::new();
    for id in [
        f.send("alice", "muse", None, None, true),
        f.send("mallory", "muse", None, None, false),
        f.send("alice", "dot", None, None, false),
        f.send("alice", "muse", Some("missing".into()), None, false),
    ] {
        assert_eq!(
            read(&f.path, &id, &scope()).unwrap_err(),
            "message_not_available"
        );
        assert_eq!(f.reply(&id, "answer").unwrap_err(), "message_not_available");
        f.untouched(&id);
    }
    assert!(check(&f.path, &scope()).unwrap().is_none());
}
#[test]
fn terminal_observation_does_not_ack_or_reply() {
    let f = Fixture::new();
    let (parent, id) = f.question_and_answer();
    assert_eq!(
        read(&f.path, &id, &scope()).unwrap()["state"],
        "reply_received"
    );
    let found = answer_to(&f.path, &parent, &scope()).unwrap().unwrap();
    assert_eq!(found["id"], id);
    assert_eq!(f.reply(&id, "answer").unwrap_err(), "reply_is_terminal");
    f.untouched(&id);
}
#[test]
fn expired_claims_and_orphan_receipts_require_reconciliation() {
    for mutation in [
        "attempts=1,lease_until_ms=0",
        "receipt='synthetic-receipt'",
        "lease_until_ms=9223372036854775807",
    ] {
        let f = Fixture::new();
        let id = f.request();
        f.db.execute(&format!("UPDATE messages SET {mutation} WHERE id=?"), [&id])
            .unwrap();
        assert!(check(&f.path, &scope()).unwrap().is_none());
        assert_eq!(
            read(&f.path, &id, &scope()).unwrap()["state"],
            "reconciliation_required"
        );
        assert_eq!(
            f.reply(&id, "answer").unwrap_err(),
            "reconciliation_required"
        );
        assert_eq!(f.count(), 1);
    }
}
#[test]
fn authorization_is_rechecked_under_write_lock_including_replays() {
    for completed in [false, true] {
        let f = Fixture::new();
        let id = f.request();
        if completed {
            f.reply(&id, "answer").unwrap();
        }
        let before = f.count();
        let mut calls = 0;
        let result = reply(&f.path, &id, "answer", || {
            calls += 1;
            if calls == 2 {
                let c = Connection::open(&f.path).unwrap();
                c.busy_timeout(std::time::Duration::ZERO).unwrap();
                assert!(c.execute_batch("BEGIN IMMEDIATE").is_err());
                return Err("forbidden");
            }
            Ok(scope())
        });
        assert_eq!(result.unwrap_err(), "forbidden");
        assert_eq!(calls, 2);
        assert_eq!(f.count(), before);
    }
}
#[test]
fn changed_sender_scope_after_lock_blocks_completion() {
    let f = Fixture::new();
    let id = f.request();
    let mut calls = 0;
    let e = reply(&f.path, &id, "answer", || {
        calls += 1;
        Ok(if calls == 1 {
            scope()
        } else {
            vec!["bob".into()]
        })
    })
    .unwrap_err();
    assert_eq!(e, "message_not_available");
    f.untouched(&id);
}
#[test]
fn storage_failure_rolls_back_reply_and_ack() {
    let f = Fixture::new();
    let id = f.request();
    f.db.execute_batch("CREATE TRIGGER stop_binding BEFORE INSERT ON muse_mailbox_replies BEGIN SELECT RAISE(ABORT,'synthetic'); END;").unwrap();
    assert_eq!(f.reply(&id, "answer").unwrap_err(), "storage_unavailable");
    assert_eq!(f.count(), 1);
    f.untouched(&id);
}
#[test]
fn prior_unmatched_reply_requires_reconciliation() {
    let f = Fixture::new();
    let id = f.request();
    f.send("muse", "alice", Some(id.clone()), Some(id.clone()), false);
    assert_eq!(
        f.reply(&id, "answer").unwrap_err(),
        "reconciliation_required"
    );
    assert_eq!(f.count(), 2);
    f.untouched(&id);
}
#[test]
fn input_and_scope_bounds_are_enforced() {
    let f = Fixture::new();
    let id = f.request();
    for body in [" ".to_owned(), "\u{1c}".to_owned(), "é".repeat(8193)] {
        assert_eq!(f.reply(&id, &body).unwrap_err(), "invalid_body");
    }
    for scope in [vec!["muse".into()], vec!["bad sender".into()]] {
        assert_eq!(check(&f.path, &scope).unwrap_err(), "forbidden");
    }
    assert_eq!(
        read(&f.path, "bad id", &scope()).unwrap_err(),
        "message_not_available"
    );
    f.db.execute(
        "UPDATE messages SET body=? WHERE id=?",
        params!["é".repeat(8193), id],
    )
    .unwrap();
    assert!(check(&f.path, &scope()).unwrap().is_none());
    f.untouched(&id);
}
#[test]
fn prepare_requires_existing_marked_queue() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("missing.db");
    assert!(m::prepare(&p).is_err());
    assert!(!p.exists());
    let c = Connection::open(&p).unwrap();
    assert_eq!(
        m::prepare(&p).unwrap_err().reason,
        "requires_current_schema_queue"
    );
    let count: i64 = c
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='table'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn malformed_rows_do_not_hide_pending_requests() {
    let f = Fixture::new();
    for _ in 0..101 {
        let id = f.request();
        f.db.execute("UPDATE messages SET body='' WHERE id=?", [id])
            .unwrap();
    }
    assert!(check(&f.path, &scope()).unwrap().is_none());
    let good = f.request();
    for _ in 0..2 {
        assert_eq!(check(&f.path, &scope()).unwrap().unwrap()["id"], good);
    }
    f.untouched(&good);
}

#[test]
fn a_check_that_the_deadline_stops_is_never_an_empty_result() {
    let mut f = Fixture::new();
    let tx = f.db.transaction().unwrap();
    for i in 0..2000 {
        tx.execute(
            "INSERT INTO messages(id,conversation_id,sender,recipient,body,created_at_ms)
             VALUES (?1,?1,'alice','elsewhere','old',1)",
            [i.to_string()],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let stopped = engine_route::check("muse", &f.path, &scope(), None, Instant::now());
    assert_eq!(stopped.unwrap_err(), "check_incomplete");
    assert!(check(&f.path, &scope()).unwrap().is_none());
}

#[test]
fn a_plain_wait_gives_no_terminal_and_a_filtered_one_repeats_it_without_ack() {
    let f = Fixture::new();
    let (parent, terminal) = f.question_and_answer();
    let pending = f.request();
    assert_eq!(check(&f.path, &scope()).unwrap().unwrap()["id"], pending);
    f.reply(&pending, "answer").unwrap();
    for _ in 0..2 {
        assert!(check(&f.path, &scope()).unwrap().is_none());
        let found = answer_to(&f.path, &parent, &scope()).unwrap().unwrap();
        assert_eq!(found["id"], terminal);
        f.untouched(&terminal);
    }
}

fn old_rows(f: &Fixture) {
    for _ in 0..150 {
        f.send("alice", "elsewhere", None, None, false);
    }
    for _ in 0..150 {
        let id = f.request();
        f.reply(&id, "answer").unwrap();
    }
    for _ in 0..10 {
        f.send("alice", "muse", None, None, true);
    }
}

#[test]
fn old_mail_does_not_hide_a_pending_request() {
    let f = Fixture::new();
    old_rows(&f);
    assert!(check(&f.path, &scope()).unwrap().is_none());
    let pending = f.request();
    assert_eq!(check(&f.path, &scope()).unwrap().unwrap()["id"], pending);
    f.untouched(&pending);
}

#[test]
fn old_requests_do_not_hide_an_answer() {
    let f = Fixture::new();
    for _ in 0..150 {
        f.request();
    }
    let (original, answer) = f.question_and_answer();
    let deadline = Instant::now() + Duration::from_secs(5);
    let found = engine_route::check("muse", &f.path, &scope(), Some(&original), deadline).unwrap();
    assert_eq!(found.unwrap()["id"], answer);
    f.untouched(&answer);
}

#[test]
fn final_authorization_failure_rolls_back_new_completion_and_blocks_replay() {
    for completed in [false, true] {
        for revoke_sender in [false, true] {
            let f = Fixture::new();
            let id = f.request();
            if completed {
                f.reply(&id, "answer").unwrap();
            }
            let before = f.count();
            let mut calls = 0;
            let error = reply(&f.path, &id, "answer", || {
                calls += 1;
                if calls == 3 {
                    if revoke_sender {
                        return Ok(vec!["bob".into()]);
                    }
                    return Err("forbidden");
                }
                Ok(scope())
            })
            .unwrap_err();
            assert_eq!(calls, 3);
            assert_eq!(
                error,
                if revoke_sender {
                    "message_not_available"
                } else {
                    "forbidden"
                }
            );
            assert_eq!(f.count(), before);
            if !completed {
                f.untouched(&id);
                let bindings: i64 =
                    f.db.query_row("SELECT count(*) FROM muse_mailbox_replies", [], |r| {
                        r.get(0)
                    })
                    .unwrap();
                assert_eq!(bindings, 0);
            }
        }
    }
}

#[test]
fn request_and_reply_accept_16384_utf8_bytes_and_reject_one_more() {
    let f = Fixture::new();
    let id = f.request();
    let answer = "é".repeat(8192);
    assert_eq!(answer.len(), 16384);
    assert_eq!(
        f.reply(&id, &format!("{answer}x")).unwrap_err(),
        "invalid_body"
    );
    f.untouched(&id);
    let first = f.reply(&id, &answer).unwrap();
    let retry = f.reply(&id, &answer).unwrap();
    assert_eq!(retry["duplicate"], true);
    assert_eq!(first["reply_id"], retry["reply_id"]);
    let request = f.request();
    f.db.execute(
        "UPDATE messages SET body=? WHERE id=?",
        params![answer, request],
    )
    .unwrap();
    assert_eq!(read(&f.path, &request, &scope()).unwrap()["body"], answer);
    assert_eq!(check(&f.path, &scope()).unwrap().unwrap()["body"], answer);
    f.untouched(&request);
    f.db.execute(
        "UPDATE messages SET body=? WHERE id=?",
        params![format!("{answer}x"), request],
    )
    .unwrap();
    assert_eq!(
        read(&f.path, &request, &scope()).unwrap_err(),
        "message_not_available"
    );
    f.untouched(&request);
}

#[test]
fn terminal_read_and_check_accept_16384_utf8_bytes_without_ack() {
    let f = Fixture::new();
    let (parent, terminal) = f.question_and_answer();
    let answer = "é".repeat(8192);
    f.db.execute(
        "UPDATE messages SET body=? WHERE id=?",
        params![answer, terminal],
    )
    .unwrap();
    assert_eq!(read(&f.path, &terminal, &scope()).unwrap()["body"], answer);
    let found = answer_to(&f.path, &parent, &scope()).unwrap().unwrap();
    assert_eq!(found["body"], answer);
    f.untouched(&terminal);
    f.db.execute(
        "UPDATE messages SET body=? WHERE id=?",
        params![format!("{answer}x"), terminal],
    )
    .unwrap();
    assert_eq!(
        read(&f.path, &terminal, &scope()).unwrap_err(),
        "message_not_available"
    );
    f.untouched(&terminal);
}

#[test]
fn empty_and_large_peer_sets_preserve_sender_isolation() {
    let f = Fixture::new();
    let id = f.request();
    let mut scope = vec![];
    assert!(check(&f.path, &scope).unwrap().is_none());
    assert_eq!(
        read(&f.path, &id, &scope).unwrap_err(),
        "message_not_available"
    );
    assert!(reply(&f.path, &id, "answer", || Ok(scope.clone())).is_err());
    scope = (0..33).map(|i| format!("peer-{i}")).collect();
    assert!(check(&f.path, &scope).unwrap().is_none());
    scope.push("alice".into());
    assert_eq!(read(&f.path, &id, &scope).unwrap()["id"], id);
    assert_eq!(check(&f.path, &scope).unwrap().unwrap()["id"], id);
    let first = reply(&f.path, &id, "answer", || Ok(scope.clone())).unwrap();
    scope.retain(|peer| peer != "alice");
    assert_eq!(
        reply(&f.path, &id, "answer", || Ok(scope.clone())).unwrap_err(),
        "message_not_available"
    );
    assert_eq!(first["duplicate"], false);
}
