use serde_json::Value;
use std::{fs, process::Command};

fn demo(args: &[&str]) -> String {
    let root = tempfile::tempdir().unwrap();
    let tmp = root.path().join("temp");
    fs::create_dir(&tmp).unwrap();
    let home = root.path().join("unused-home");
    let out = Command::new(env!("CARGO_BIN_EXE_999k"))
        .arg("demo")
        .args(args)
        .env("TMPDIR", &tmp)
        .env("HOME", &home)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!home.exists());
    assert_eq!(fs::read_dir(tmp).unwrap().count(), 0);
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn human_demo() {
    let output = demo(&[]);
    for marker in [
        "Sent to demo-peer: ",
        "Linked reply: ",
        "Atomic ACK confirmed",
        "Restart verified",
        "999k init --orca",
        "999k quickstart",
    ] {
        assert!(output.contains(marker));
    }
}

#[test]
fn json_demo() {
    let report: Value = serde_json::from_str(&demo(&["--json"])).unwrap();
    for key in ["message_id", "reply_id"] {
        assert!(!report[key].as_str().unwrap().is_empty());
    }
    assert_ne!(report["message_id"], report["reply_id"]);
    assert_eq!(report["atomic_ack"], true);
    assert_eq!(report["restart_verified"], true);
    assert_eq!(report["next_step"], "docs/quickstart.md");
    assert!(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(report["next_step"].as_str().unwrap())
            .is_file()
    );
}
