use radio999k::{Envelope, Queue};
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
        let db = home.path().join("pigeonmq-cloud-queue.sqlite3");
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
        .arg(f.home.path().join("pigeonmq-cloud-queue.sqlite3"))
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
