use radio999k::{Envelope, Queue, private_file};
use serde_json::{Value, json};
use std::{
    net::TcpListener,
    os::unix::{fs::MetadataExt, net::UnixListener},
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const BIN: &str = env!("CARGO_BIN_EXE_999k");
const QUEUE: &str = "pigeonmq-cloud-queue.sqlite3";
const BODY: &str = "private-fixture-message";
const ORIGIN: &str = "https://registration.example.test";
const CODE: &str = "TESTCODE";
const PROOF: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn doctor(home: &Path, flags: &[&str]) -> (i32, Value) {
    let output = Command::new(BIN)
        .args(["doctor", "--home"])
        .arg(home)
        .args(flags)
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    for private in [
        BODY,
        ORIGIN,
        CODE,
        PROOF,
        "https://127.0.0.1",
        home.to_str().unwrap(),
    ] {
        assert!(!stdout.contains(private), "private data in stdout");
    }
    assert!(output.stderr.is_empty());
    (
        output.status.code().unwrap(),
        serde_json::from_str(&stdout).unwrap(),
    )
}

struct Runner(Child);
impl Drop for Runner {
    fn drop(&mut self) {
        // SAFETY: the child is owned and has not been reaped.
        unsafe {
            libc::kill(self.0.id() as i32, libc::SIGTERM);
        }
        let _ = self.0.wait();
    }
}

#[test]
fn missing_home_is_unhealthy_and_stays_missing() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("absent");
    let (code, state) = doctor(&home, &["--probe-public"]);
    assert_eq!(code, 1);
    assert_eq!(state["healthy"], false);
    assert_eq!(state["queue"]["state"], "unavailable");
    assert!(!home.exists());
}

#[test]
fn staged_managed_home_reports_an_inactive_hub_and_invalid_enrollment() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let managed = home.join(".pigeonmq-lifecycle");
    std::fs::create_dir(&managed).unwrap();
    std::fs::set_permissions(&managed, std::fs::Permissions::from_mode(0o700)).unwrap();
    let profiles = json!({"port":54843,"registration":home.join("registry"),"relay_command":null,"profiles":{}});
    private_file::replace_private(
        &managed.join("profiles.json"),
        profiles.to_string().as_bytes(),
    )
    .unwrap();
    let (code, status) = doctor(home, &[]);
    assert_eq!(code, 1);
    assert_eq!(status["hub"]["state"], "managed_hub_not_ready");
    assert_eq!(status["hosted_registration"]["state"], "not_configured");
    private_file::replace_private(&home.join("hosted-enrollment.json"), PROOF.as_bytes()).unwrap();
    let (code, status) = doctor(home, &[]);
    assert_eq!(code, 1);
    assert_eq!(status["hosted_registration"]["state"], "invalid");
}

#[test]
fn reports_local_runner_backlog_enrollment_and_socket_without_claiming_work() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("hub");
    assert!(
        Command::new(BIN)
            .args(["quickstart", "--home"])
            .arg(&home)
            .output()
            .unwrap()
            .status
            .success()
    );
    let home = home.canonicalize().unwrap();
    private_file::replace_private(
        &home.join("pigeonmq-cloud-registration.json"),
        br#"{"instinct":{"mailbox":"instinct","revoked":false},"sender":{"mailbox":"sender","revoked":false}}"#,
    ).unwrap();
    let db = home.join(QUEUE);
    Queue::open_existing(&db)
        .unwrap()
        .send(Envelope {
            sender: "sender".into(),
            recipient: "instinct".into(),
            body: BODY.into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap();
    let enrollment = json!({"origin":ORIGIN,"request_id":uuid::Uuid::new_v4().to_string(),"user_code":CODE,"proof":PROOF,"binding":null});
    private_file::replace_private(
        &home.join("hosted-enrollment.json"),
        enrollment.to_string().as_bytes(),
    )
    .unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let _runner = Runner(
        Command::new(BIN)
            .args(["run", "--home"])
            .env("RADIO999K_TUNNEL", "external")
            .env("RADIO999K_PUBLIC_URL", "https://127.0.0.1")
            .arg(&home)
            .args(["--port", &port.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        let (code, state) = doctor(&home, &[]);
        if code == 0 {
            break state;
        }
        assert!(
            Instant::now() < deadline,
            "fixture hub failed to start: {state}"
        );
        thread::sleep(Duration::from_millis(25));
    };
    assert_eq!(status["healthy"], true);
    assert_eq!(status["hub"]["state"], "ready");
    assert_eq!(status["socket"]["state"], "absent");
    assert_eq!(status["hosted_registration"]["state"], "started");
    assert_eq!(status["tunnel"]["reason"], "public_probe_not_requested");
    let (code, probed) = doctor(&home, &["--probe-public"]);
    assert_eq!(code, 1);
    assert_eq!(probed["tunnel"]["reason"], "public_address_unavailable");
    assert_eq!(status["queue"]["never_claimed_backlog"]["count"], 1);
    let socket = home.join("mcp.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let meta = socket.symlink_metadata().unwrap();
    let owner = json!({"device":meta.dev(),"inode":meta.ino(),"pid":std::process::id(),"routes":["/instinct/mcp"]});
    private_file::replace_private(&home.join("stdio-mcp.json"), owner.to_string().as_bytes())
        .unwrap();
    let (code, state) = doctor(&home, &[]);
    assert_eq!(code, 0);
    assert_eq!(state["socket"]["state"], "ready");
    drop(listener);
    let (code, state) = doctor(&home, &[]);
    assert_eq!(code, 1);
    assert_eq!(state["socket"]["state"], "unreachable");
    assert_eq!(Queue::inspect_never_claimed_backlog(&db).unwrap().count, 1);
}

#[test]
fn quickstart_runs_local_only_and_passes_doctor_without_manual_registration() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("fresh-quickstart");
    assert!(
        Command::new(BIN)
            .arg("quickstart")
            .arg("--home")
            .arg(&home)
            .output()
            .unwrap()
            .status
            .success()
    );
    let home = home.canonicalize().unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let _runner = Runner(
        Command::new(BIN)
            .args(["run", "--local-only", "--home"])
            .arg(&home)
            .args(["--port", &port.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        let (code, state) = doctor(&home, &[]);
        if code == 0 {
            break state;
        }
        assert!(
            Instant::now() < deadline,
            "quickstart hub failed to start: {state}"
        );
        thread::sleep(Duration::from_millis(25));
    };
    assert_eq!(status["healthy"], true);
    assert_eq!(status["hub"]["state"], "ready");
    assert_eq!(status["queue"]["state"], "readable");
}
