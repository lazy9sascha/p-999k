use p_999k::{Envelope, Queue};
use rusqlite::Connection;
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, process::Command, time::Duration};
use tempfile::TempDir;

const BODY: &str = "Synthetic 'reply' $value\nline two 🕊\n";

struct Fixture {
    home: TempDir,
    queue: Queue,
    id: String,
}

impl Fixture {
    fn new() -> Self {
        let home = TempDir::new().unwrap();
        let db = home.path().join("999k-cloud-queue.sqlite3");
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let mut queue = Queue::open(&db).unwrap();
        fs::set_permissions(db, fs::Permissions::from_mode(0o600)).unwrap();
        let sent = queue
            .send(envelope("codex-cloud", "dot", "Synthetic question", None))
            .unwrap();
        let fake = home.path().join("orca");
        fs::write(
            &fake,
            r#"#!/bin/sh
set -eu
printf '%s\n' "$@" >> args
test "$#" = 6
test -n "$(find "$6" -type f -perm 0600 -print)"
cmp "$6" expected
cat "$6"
cat "$6" >&2
exit "${FAKE_EXIT:-0}"
"#,
        )
        .unwrap();
        fs::set_permissions(fake, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(home.path().join("expected"), BODY).unwrap();
        Self {
            home,
            queue,
            id: sent.message.id,
        }
    }

    fn command(&self, id: &str) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_999k"));
        cmd.current_dir(self.home.path()).args([
            "relay-wait",
            "--home",
            ".",
            "--original-id",
            id,
            "--orca-bin",
            "./orca",
        ]);
        cmd
    }

    fn answer(&mut self) -> String {
        let lease = self
            .queue
            .receive("dot", Duration::from_secs(30))
            .unwrap()
            .unwrap();
        self.queue
            .reply_and_ack(
                "dot",
                &self.id,
                &lease.receipt,
                envelope("dot", "codex-cloud", BODY, Some(self.id.clone())),
            )
            .unwrap()
            .id
    }

    /// Edit synthetic rows to break one part of an otherwise valid answer.
    fn corrupt(&self, sql: &str, id: &str) {
        let db = Connection::open(self.home.path().join("999k-cloud-queue.sqlite3")).unwrap();
        assert_eq!(db.execute(sql, [id]).unwrap(), 1, "{sql}");
    }

    /// Both the metadata-only path and the forwarding path must refuse.
    fn check_refused(&self, case: &str, code: &str) {
        for forward in [false, true] {
            let mut cmd = self.command(&self.id);
            if forward {
                cmd.args(["--orca-question-id", "question"]);
            }
            let out = cmd.output().unwrap();
            assert_eq!(out.status.code(), Some(1), "{case}");
            assert!(out.stdout.is_empty(), "{case}");
            assert_eq!(
                String::from_utf8(out.stderr).unwrap(),
                format!("{code}\n"),
                "{case}"
            );
        }
        assert!(!self.home.path().join("args").exists(), "{case}");
    }

    /// Both paths must stay pending, without an Orca reply.
    fn check_pending(&self, case: &str) {
        for forward in [false, true] {
            let mut cmd = self.command(&self.id);
            if forward {
                cmd.args(["--orca-question-id", "question"]);
            }
            let out = cmd.output().unwrap();
            assert_eq!(out.status.code(), Some(2), "{case}");
            assert!(out.stderr.is_empty(), "{case}");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
                json!({"state":"pending","original_id":self.id,"linked_reply_id":null,"orca_replied":false}),
                "{case}"
            );
        }
        assert!(!self.home.path().join("args").exists(), "{case}");
    }

    fn check_call(&self) {
        let args = fs::read_to_string(self.home.path().join("args")).unwrap();
        let args: Vec<_> = args.lines().collect();
        assert_eq!(args.len(), 6);
        assert_eq!(
            &args[..5],
            &["orchestration", "reply", "--id", "question", "--body-file"]
        );
        assert!(!std::path::Path::new(args[5]).exists());
    }
}

fn envelope(sender: &str, recipient: &str, body: &str, original: Option<String>) -> Envelope {
    Envelope {
        sender: sender.into(),
        recipient: recipient.into(),
        body: body.into(),
        correlation_id: original.clone(),
        in_reply_to: original,
        idempotency_key: None,
    }
}

#[test]
fn pending_skips_orca() {
    let f = Fixture::new();
    let out = f
        .command(&f.id)
        .args(["--orca-question-id", "question"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
        json!({"state":"pending","original_id":f.id,"linked_reply_id":null,"orca_replied":false})
    );
    assert!(out.stderr.is_empty());
    assert!(!f.home.path().join("args").exists());
}

#[test]
fn answered_forwards_exact_body_privately() {
    let mut f = Fixture::new();
    let reply = f.answer();
    for forward in [false, true] {
        let mut cmd = f.command(&f.id);
        if forward {
            cmd.args(["--orca-question-id", "question"]);
        }
        let out = cmd.output().unwrap();
        assert!(out.status.success());
        assert!(out.stderr.is_empty());
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
            json!({"state":"answered","original_id":f.id,"linked_reply_id":reply,"orca_replied":forward})
        );
    }
    f.check_call();
}

#[test]
fn failed_delivery_cleans_up() {
    let mut f = Fixture::new();
    f.answer();
    let out = f
        .command(&f.id)
        .args(["--orca-question-id", "question"])
        .env("FAKE_EXIT", "1")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(out.stderr, b"orca_reply_failed\n");
    f.check_call();
}

#[test]
fn missing_original_exits_one() {
    let f = Fixture::new();
    assert_eq!(
        f.command("missing")
            .args(["--orca-question-id", "question"])
            .output()
            .unwrap()
            .status
            .code(),
        Some(1)
    );
    assert!(!f.home.path().join("args").exists());
}

#[test]
fn poll_observes_a_later_reply() {
    use std::process::Stdio;
    let mut f = Fixture::new();
    let child = Command::new(env!("CARGO_BIN_EXE_999k"))
        .args([
            "relay-wait",
            "--original-id",
            &f.id,
            "--timeout-secs",
            "3",
            "--queue",
        ])
        .arg(f.home.path().join("999k-cloud-queue.sqlite3"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let reply = f.answer();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    assert!(out.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
        json!({"state":"answered","original_id":f.id,"linked_reply_id":reply,"orca_replied":false})
    );
}

#[test]
fn recovery_loop_relay_wait_refuses_an_invalid_linked_reply() {
    for (case, sql) in [
        (
            "binary body",
            "UPDATE messages SET body=x'00ff' WHERE id=?1",
        ),
        (
            "oversized body",
            "UPDATE messages SET body=printf('%.*c',16385,'a') WHERE id=?1",
        ),
    ] {
        let mut f = Fixture::new();
        let reply = f.answer();
        f.corrupt(sql, &reply);
        f.check_refused(case, "invalid_linked_reply");
    }
    for (case, sql) in [
        ("empty body", "UPDATE messages SET body='' WHERE id=?1"),
        ("only spaces", "UPDATE messages SET body='   ' WHERE id=?1"),
        ("wrong peer", "UPDATE messages SET sender='cue' WHERE id=?1"),
        (
            "wrong recipient",
            "UPDATE messages SET recipient='orca-relay' WHERE id=?1",
        ),
        (
            "wrong correlation",
            "UPDATE messages SET correlation_id='other' WHERE id=?1",
        ),
        (
            "missing correlation",
            "UPDATE messages SET correlation_id=NULL WHERE id=?1",
        ),
        (
            "other conversation",
            "UPDATE messages SET conversation_id='other' WHERE id=?1",
        ),
        (
            "rpc reply",
            "INSERT INTO rpc_requests(message_id) VALUES (?1)",
        ),
    ] {
        let mut f = Fixture::new();
        let reply = f.answer();
        f.corrupt(sql, &reply);
        f.check_pending(case);
    }
    for (case, sql) in [
        (
            "original not acknowledged",
            "UPDATE messages SET acknowledged_at_ms=NULL WHERE id=?1",
        ),
        (
            "original is a reply",
            "UPDATE messages SET in_reply_to='earlier' WHERE id=?1",
        ),
        (
            "rpc original",
            "INSERT INTO rpc_requests(message_id) VALUES (?1)",
        ),
    ] {
        let mut f = Fixture::new();
        f.answer();
        f.corrupt(sql, &f.id);
        f.check_pending(case);
    }
}

#[test]
fn recovery_loop_relay_wait_never_picks_among_several_linked_replies() {
    // A row from another sender is not a candidate and does not add to the count.
    let mut f = Fixture::new();
    let reply = f.answer();
    f.queue
        .send(envelope("cue", "codex-cloud", BODY, Some(f.id.clone())))
        .unwrap();
    let out = f
        .command(&f.id)
        .args(["--orca-question-id", "question"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert!(out.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
        json!({"state":"answered","original_id":f.id,"linked_reply_id":reply,"orca_replied":true})
    );
    f.check_call();

    // A valid atomic answer does not hide a second row from the original recipient.
    let mut f = Fixture::new();
    f.answer();
    f.queue
        .send(envelope("dot", "codex-cloud", BODY, Some(f.id.clone())))
        .unwrap();
    f.check_refused("two candidates", "ambiguous_linked_reply");
}

#[test]
fn accepts_an_atomic_answer_with_the_original_correlation() {
    let mut f = Fixture::new();
    let mut question = envelope("codex-cloud", "dot", "Synthetic question", None);
    question.correlation_id = Some("synthetic-thread".into());
    // Take the fixture's first request so the correlated one is next.
    f.answer();
    f.id = f.queue.send(question).unwrap().message.id;
    let lease = f
        .queue
        .receive("dot", Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let mut answer = envelope("dot", "codex-cloud", BODY, Some(f.id.clone()));
    answer.correlation_id = Some("synthetic-thread".into());
    let reply = f
        .queue
        .reply_and_ack("dot", &f.id, &lease.receipt, answer)
        .unwrap()
        .id;
    let out = f
        .command(&f.id)
        .args(["--orca-question-id", "question"])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert!(out.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
        json!({"state":"answered","original_id":f.id,"linked_reply_id":reply,"orca_replied":true})
    );
    f.check_call();
}

/// An answer that the mailbox no longer offers to `999k ask` is not relayed.
#[test]
fn an_answer_that_is_no_longer_open_stays_pending() {
    for (case, sql) in [
        (
            "confirmed answer",
            "UPDATE messages SET acknowledged_at_ms=1 WHERE id=?1",
        ),
        (
            "dead-lettered answer",
            "UPDATE messages SET dead_lettered_at_ms=1 WHERE id=?1",
        ),
        (
            "claimed answer",
            "UPDATE messages SET attempts=1 WHERE id=?1",
        ),
    ] {
        let mut f = Fixture::new();
        let reply = f.answer();
        f.corrupt(sql, &reply);
        f.check_pending(case);
    }
}

/// A targeted `p-999k_wait` refuses a damaged original, also before an answer exists.
#[test]
fn a_damaged_original_is_an_error() {
    for (case, sql) in [
        ("blank original", "UPDATE messages SET body=' ' WHERE id=?1"),
        (
            "oversized original",
            "UPDATE messages SET body=printf('%.*c',16385,'a') WHERE id=?1",
        ),
    ] {
        for answered in [true, false] {
            let mut f = Fixture::new();
            if answered {
                f.answer();
            }
            f.corrupt(sql, &f.id);
            f.check_refused(case, "storage_unavailable");
        }
    }
}
