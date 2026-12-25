//! The peer skills are instructions that agents copy. These tests keep them in agreement.
use std::{fs, os::unix::fs::PermissionsExt, path::Path, process::Command};

fn intake(peer: &str) -> String {
    let path = format!("skills/999k-{peer}/references/intake.md");
    fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(path)).unwrap()
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> &'a str {
    text.split_once(start).unwrap().1.split_once(end).unwrap().0
}

#[test]
fn every_peer_uses_the_same_drain_steps() {
    let steps = |peer| {
        let text = intake(peer);
        between(&text, "## Drain the inbox\n", "so update the hub.\n").to_owned()
    };
    for peer in ["grok", "dot", "codex"] {
        assert_eq!(steps(peer), steps("muse"), "{peer}");
    }
}

#[test]
fn the_muse_script_reports_work_only_for_an_open_message() {
    let text = intake("muse");
    let script = between(&text, "```sh\n", "```\n");
    let dir = tempfile::tempdir().unwrap();
    let curl = dir.path().join("curl");
    let reply = dir.path().join("reply");
    fs::write(
        &curl,
        format!(
            "#!/bin/sh\nfile='{}'\ncase \"$*\" in *'\"timeout_ms\":1000,\"in_reply_to\":\"q-2\"}}}}}}'*) file=\"$file-q-2\" ;; esac\ncat \"$file\" 2>/dev/null\n",
            reply.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&curl, fs::Permissions::from_mode(0o700)).unwrap();
    let run = || {
        Command::new("/bin/sh")
            .args(["-c", script])
            .env("PATH", format!("{}:/usr/bin:/bin", dir.path().display()))
            .env("HOME", dir.path())
            .env("P999K_TOKEN", "test-token")
            .env("P999K_URL", "http://127.0.0.1/muse/mcp")
            .output()
            .unwrap()
            .status
            .code()
    };
    assert_eq!(run(), Some(2), "no response");
    let tool = |value: &str, failed: bool| {
        serde_json::json!({"jsonrpc":"2.0","id":1,"result":{
            "content":[{"type":"text","text":value}],"isError":failed}})
        .to_string()
    };
    let quoted = r#"{"message":null,"state":"other","note":"{\"state\":\"message\"}"}"#;
    for (name, code, body) in [
        (
            "message",
            0,
            tool(r#"{"message":{"id":"a"},"state":"message"}"#, false),
        ),
        (
            "empty",
            1,
            tool(r#"{"message":null,"state":"timeout"}"#, false),
        ),
        (
            "tool error",
            2,
            tool(r#"{"error":"check_incomplete"}"#, true),
        ),
        ("quoted state", 2, tool(quoted, false)),
        ("HTML", 2, "<html>".to_owned()),
    ] {
        fs::write(&reply, body).unwrap();
        assert_eq!(run(), Some(code), "{name}");
    }
    // No request is open, but the second question in the list has an answer.
    let empty = tool(r#"{"message":null,"state":"timeout"}"#, false);
    fs::write(&reply, empty).unwrap();
    fs::create_dir(dir.path().join(".999k")).unwrap();
    fs::write(dir.path().join(".999k/questions"), "q-1\nq-2\n").unwrap();
    for (name, code, body) in [
        ("answer", 0, r#"{"message":{"id":"a"},"state":"message"}"#),
        ("no answer", 1, r#"{"message":null,"state":"timeout"}"#),
    ] {
        fs::write(dir.path().join("reply-q-2"), tool(body, false)).unwrap();
        assert_eq!(run(), Some(code), "{name}");
    }
}
