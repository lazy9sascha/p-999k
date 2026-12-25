use p_999k::{Envelope, Queue, private_file};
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
const QUEUE: &str = "999k-cloud-queue.sqlite3";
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
        "secret-token-xyz",
        "owner@example.invalid",
        "hooks.example.invalid",
        "private-auth-header",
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
    let managed = home.join(".999k-lifecycle");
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
fn email_wake_lists_only_active_peers_missing_a_recipient_or_relay() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let managed = home.join(".999k-lifecycle");
    std::fs::create_dir(&managed).unwrap();
    std::fs::set_permissions(&managed, std::fs::Permissions::from_mode(0o700)).unwrap();
    let profile =
        json!({"phase":"active","policy":home,"source":{"policy":home,"route":"/cue/mcp"}});
    let mut registry = json!({"port":54843,"registration":home,"relay_command":null,
        "profiles":{"cue":profile,"instinct":profile}});
    registry["profiles"]["cue"]["email_recipient"] = json!("owner@example.invalid");
    let check = |registry: &Value, expected: Value| {
        private_file::replace_private(
            &managed.join("profiles.json"),
            registry.to_string().as_bytes(),
        )
        .unwrap();
        assert_eq!(doctor(home, &[]).1["peers"]["email_wake"], expected);
    };
    check(
        &registry,
        json!({"state":"manual_only","unconfigured_peers":["cue","instinct"]}),
    );
    let relay_path = home.join("private-relay");
    registry["relay_command"] = json!(relay_path);
    check(
        &registry,
        json!({"state":"manual_only","unconfigured_peers":["cue","instinct"]}),
    );
    std::fs::write(&relay_path, b"#!/bin/sh\nexit 99\n").unwrap();
    std::fs::set_permissions(&relay_path, std::fs::Permissions::from_mode(0o700)).unwrap();
    check(
        &registry,
        json!({"state":"manual_only","unconfigured_peers":["instinct"]}),
    );
    registry["profiles"]["instinct"]["phase"] = json!("staged");
    check(
        &registry,
        json!({"state":"configured","unconfigured_peers":[]}),
    );
    registry["relay_command"] = Value::Null;
    registry["profiles"]["instinct"]["phase"] = json!("active");
    registry["profiles"]["instinct"]["email_recipient"] = json!("owner@example.invalid");
    let enrollment = json!({"origin":ORIGIN,"request_id":uuid::Uuid::new_v4().to_string(),"user_code":CODE,"proof":PROOF,"binding":{"installation_id":uuid::Uuid::new_v4().to_string(),"public_url":"https://example.test","expires_at":"2026-01-01T00:00:00Z"}});
    private_file::replace_private(
        &home.join("hosted-enrollment.json"),
        enrollment.to_string().as_bytes(),
    )
    .unwrap();
    let relay = json!({"cue":{"generation":"cue","after":0,"recipient":"owner@example.invalid"},"instinct":{"generation":"instinct","after":0,"recipient":"owner@example.invalid"}});
    private_file::replace_private(
        &managed.join("relay-profiles.json"),
        relay.to_string().as_bytes(),
    )
    .unwrap();
    // A bound custom registrar alone does not establish mail support.
    let manual = json!({"state":"manual_only","unconfigured_peers":["cue","instinct"]});
    check(&registry, manual.clone());
    let db = home.join(QUEUE);
    let _queue = Queue::open(&db).unwrap();
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
    for supported in [false, true] {
        let connection = json!({
            "origin": enrollment["binding"]["public_url"],
            "registration": enrollment["binding"]["installation_id"],
            "notify_supported": supported
        });
        private_file::replace_private(
            &home.join("hosted-connection.json"),
            connection.to_string().as_bytes(),
        )
        .unwrap();
        check(
            &registry,
            if supported {
                json!({"state":"configured","unconfigured_peers":[]})
            } else {
                manual.clone()
            },
        );
        let peers = &doctor(home, &[]).1["peers"]["by_peer"];
        for name in ["cue", "instinct"] {
            assert_eq!(
                peers[name]["state"],
                if supported { "ready" } else { "degraded" }
            );
            assert_eq!(peers[name]["detail"]["relay_configured"], supported);
        }
    }
    assert_eq!(
        doctor(home, &[]).1["peers"]["relay_profiles"],
        json!({"state":"configured","count":2})
    );
}

fn local_runner() -> (
    tempfile::TempDir,
    Runner,
    std::path::PathBuf,
    u16,
    Value,
    Value,
) {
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
        &home.join("999k-cloud-registration.json"),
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
            .env("P999K_TUNNEL", "external")
            .env("P999K_PUBLIC_URL", "https://127.0.0.1")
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
    (dir, _runner, home, port, enrollment, status)
}

#[test]
fn reports_local_runner_backlog_enrollment_and_socket_without_claiming_work() {
    let (_dir, _runner, home, _, _, status) = local_runner();
    let db = home.join(QUEUE);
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
fn recovery_loop_doctor_preserves_local_work_and_reports_hosted_failures() {
    let (_dir, _runner, home, port, enrollment, _) = local_runner();
    let db = home.join(QUEUE);
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let id = uuid::Uuid::new_v4().to_string();
    let mut staged = enrollment;
    staged["unix_nonce"] = json!(nonce);
    staged["unix_descriptor"] =
        json!({"kind":"unix_v2","nonce":nonce,"hub_port":port,"mcp_paths":[]});
    staged["binding"] =
        json!({"installation_id":id,"public_url":ORIGIN,"expires_at":"2099-01-01T00:00:00Z"});
    let token = home.join("hosted-connector.token");
    let connection = home.join("hosted-connection.json");
    for (paths, expected) in [
        (json!([]), "reserved"),
        (json!(["/cue/mcp"]), "custody_missing"),
        (json!([]), "reserved"),
    ] {
        staged["requested_routes"] = paths.clone();
        staged["unix_descriptor"]["mcp_paths"] = paths;
        private_file::replace_private(
            &home.join("hosted-enrollment.json"),
            staged.to_string().as_bytes(),
        )
        .unwrap();
        for (registration, credential, outcome) in [
            (id.as_str(), true, expected),
            (id.as_str(), false, "invalid"),
            ("different", true, "invalid"),
            (id.as_str(), true, expected),
        ] {
            private_file::replace_private(
                &connection,
                json!({"origin":ORIGIN,"registration":registration})
                    .to_string()
                    .as_bytes(),
            )
            .unwrap();
            if credential {
                private_file::replace_private(&token, b"secret-token-xyz").unwrap();
            } else {
                std::fs::remove_file(&token).unwrap();
            }
            let (code, state) = doctor(&home, &[]);
            assert_eq!(state["hub"]["state"], "ready");
            assert_eq!(state["tunnel"]["hosted_origin"]["state"], outcome);
            assert_eq!(code, i32::from(outcome != "reserved"));
            assert_eq!(state["healthy"], outcome == "reserved");
            for private in [&nonce, &id] {
                assert!(!state.to_string().contains(private));
            }
        }
    }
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
    assert_eq!(
        status["peers"]["email_wake"],
        json!({"state":"absent","unconfigured_peers":[]})
    );
    assert_eq!(status["peers"]["relay_profiles"], json!({"state":"absent"}));
    assert_eq!(status["peers"]["grok_wake"], json!({"state":"absent"}));
    assert_eq!(
        status["peers"]["mailboxes"],
        json!({"state":"configured","active_count":1})
    );
    assert_eq!(status["peers"]["by_peer"]["instinct"]["wake_mode"], "email");
    assert_eq!(status["peers"]["by_peer"]["instinct"]["state"], "degraded");
    assert_eq!(status["warnings"].as_array().unwrap().len(), 1);
    assert_eq!(status["warnings"][0]["peer"], "instinct");
}

#[test]
fn private_peer_files_report_only_configuration_state() {
    use std::os::unix::fs::DirBuilderExt;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let managed = home.join(".999k-lifecycle");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&managed)
        .unwrap();
    let db = home.join(QUEUE);
    Queue::open(&db).unwrap();
    std::fs::set_permissions(&db, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
    let registry = home.join("999k-cloud-registration.json");
    let profiles = managed.join("relay-profiles.json");
    let records = json!({
        "secret-token-xyz":{"mailbox":"secret-token-xyz","revoked":false},
        "old":{"mailbox":"old","revoked":true}
    });
    let relay = json!({"cue":{"generation":"cue","after":0,"recipient":"owner@example.invalid"}});
    private_file::replace_private(&registry, records.to_string().as_bytes()).unwrap();
    private_file::replace_private(&profiles, relay.to_string().as_bytes()).unwrap();
    private_file::replace_private(
        &home.join("grok-webhook-url"),
        b"https://hooks.example.invalid/secret",
    )
    .unwrap();
    private_file::replace_private(
        &home.join("grok-webhook-auth"),
        b"Bearer private-auth-header",
    )
    .unwrap();

    let (_, state) = doctor(&home, &[]);
    assert_eq!(
        state["peers"]["email_wake"],
        json!({"state":"absent","unconfigured_peers":[]})
    );
    assert_eq!(
        state["peers"]["relay_profiles"],
        json!({"state":"configured","count":1})
    );
    assert_eq!(
        state["peers"]["mailboxes"],
        json!({"state":"configured","active_count":1})
    );
    assert_eq!(
        state["peers"]["grok_wake"],
        json!({"state":"configured","source":"files"})
    );
    assert_eq!(state["peers"]["by_peer"]["cue"]["wake_mode"], "email");
    assert_eq!(state["peers"]["by_peer"]["cue"]["state"], "ready");
    assert!(state["peers"]["by_peer"].get("secret-token-xyz").is_none());
    assert_eq!(state["warnings"], json!([]));
    let corrupt = b"{secret-token-xyz";
    private_file::replace_private(&profiles, corrupt).unwrap();
    private_file::replace_private(&registry, corrupt).unwrap();
    std::fs::remove_file(home.join("grok-webhook-auth")).unwrap();
    let (_, state) = doctor(&home, &[]);
    for surface in ["relay_profiles", "mailboxes", "grok_wake"] {
        assert_eq!(state["peers"][surface]["state"], "invalid");
        assert!(
            state["peers"][surface]["hint"]
                .as_str()
                .is_some_and(|hint| !hint.is_empty())
        );
    }
    assert_eq!(std::fs::read(profiles).unwrap(), corrupt);
    assert_eq!(std::fs::read(registry).unwrap(), corrupt);
    assert!(!home.join("grok-webhook-auth").exists());
}

#[test]
fn doctor_reports_per_peer_liveness_and_sorted_warnings() {
    use std::os::unix::fs::DirBuilderExt;
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let managed = home.join(".999k-lifecycle");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&managed)
        .unwrap();

    // Register muse, grok-bot, cue, and instinct; add dot via orca-ingress.json.
    let records = json!({
        "muse":{"mailbox":"muse","revoked":false},
        "grok-bot":{"mailbox":"grok-bot","revoked":false},
        "cue":{"mailbox":"cue","revoked":false},
        "instinct":{"mailbox":"instinct","revoked":false}
    });
    private_file::replace_private(
        &home.join("999k-cloud-registration.json"),
        records.to_string().as_bytes(),
    )
    .unwrap();
    private_file::replace_private(
        &home.join("orca-ingress.json"),
        json!({"dot": "https://example.test/dot/mcp"})
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    private_file::replace_private(
        &home.join("grok-wake-status.json"),
        json!({"state":"auth_blocked","detail":{"status":401},"updated":1})
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    private_file::replace_private(
        &managed.join("relay-profiles.json"),
        json!({"cue":{"generation":"cue","after":0,"recipient":"owner@example.invalid"}})
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    let db = home.join(QUEUE);
    let _queue = Queue::open(&db).unwrap();
    std::fs::set_permissions(&db, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();

    let (_, state) = doctor(&home, &[]);
    let by_peer = &state["peers"]["by_peer"];
    assert_eq!(by_peer["cue"]["state"], "ready");
    assert_eq!(by_peer["dot"]["state"], "pending_setup");
    assert_eq!(by_peer["grok-bot"]["state"], "degraded");
    assert_eq!(by_peer["instinct"]["state"], "degraded");
    assert_eq!(by_peer["muse"]["state"], "ready");

    let warnings = state["warnings"].as_array().unwrap();
    let warning_peers: Vec<&str> = warnings
        .iter()
        .map(|w| w["peer"].as_str().unwrap())
        .collect();
    assert_eq!(warning_peers, vec!["dot", "grok-bot", "instinct"]);
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute_batch("CREATE TABLE dot_event_subscriptions(id TEXT, owner TEXT, url TEXT, active INTEGER, expires REAL);
        CREATE TABLE dot_event_outbox(subscription_id TEXT, message_id TEXT, state TEXT);
        CREATE TABLE dot_subscription_diagnostic(owner TEXT, reason TEXT, outcome TEXT, observed_at REAL);
        INSERT INTO dot_subscription_diagnostic VALUES ('generation/999k-cloud-dot','unsupported_subscription','rejected',1);").unwrap();
    // A rejection for another generation must not affect the current Dot mailbox.
    let (_, state) = doctor(&home, &[]);
    assert_eq!(state["peers"]["by_peer"]["dot"]["state"], "pending_setup");
    conn.execute(
        "INSERT INTO dot_subscription_diagnostic VALUES ('999k-cloud-dot','unsupported_subscription','rejected',2)",
        [],
    ).unwrap();
    let (_, state) = doctor(&home, &[]);
    assert_eq!(state["peers"]["by_peer"]["dot"]["state"], "degraded");
}

/// A mailbox that the hub serves needs its reply table, also with a policy file that has
/// a name of its own.
#[test]
fn storage_checks_warn_for_each_enabled_mailbox_without_its_reply_table() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let home = &dir.path().canonicalize().unwrap();
    let mode = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    let write = |name: &str, value: &Value| {
        private_file::replace_private(&home.join(name), value.to_string().as_bytes()).unwrap();
    };
    mode(home, 0o700);
    std::fs::create_dir(home.join(".999k-lifecycle")).unwrap();
    mode(&home.join(".999k-lifecycle"), 0o700);
    drop(Queue::open(home.join(QUEUE)).unwrap());
    mode(&home.join(QUEUE), 0o600);
    write(
        "999k-cloud-registration.json",
        &json!({"muse":{"mailbox":"muse","revoked":false}}),
    );
    write("custom-policy.json", &json!({}));
    let manifest = home.join("profiles.json");
    let flags = ["--profiles-file", manifest.to_str().unwrap()];
    let check = |flags: &[&str]| {
        let state = doctor(home, flags).1;
        let checks = state["peers"]["storage_checks"].clone();
        (checks, state["warnings"].as_array().unwrap().clone())
    };
    let failed = json!({"state":"failed","error":"mailbox_not_prepared"});

    let policy = home.join("custom-policy.json");
    write(
        "profiles.json",
        &json!({"profiles":[{"adapter":"muse","route":"/team-muse/mcp","policy":policy}]}),
    );
    let (checks, warnings) = check(&flags);
    assert_eq!(checks["by_mailbox"]["muse"], failed);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0]["peer"], "muse");

    // The conventional policy file stays, but this manifest does not mount the route.
    write("999k-cloud-muse-policy.json", &json!({}));
    write(
        "profiles.json",
        &json!({"profiles":[{"adapter":"cue","route":"/cue/mcp","policy":policy}]}),
    );
    let (checks, warnings) = check(&flags);
    assert_eq!(
        checks["by_mailbox"]["muse"],
        json!({"state":"not_prepared"})
    );
    assert!(warnings.is_empty(), "{warnings:?}");
    assert_eq!(check(&[]).0["by_mailbox"]["muse"], failed);

    write("profiles.json", &json!({"profiles":[]}));
    let (checks, warnings) = check(&flags);
    assert_eq!(checks, json!({"state":"unavailable"}));
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0]["state"], "degraded");

    // A managed home records the policy path of each active profile.
    std::fs::remove_file(home.join("999k-cloud-muse-policy.json")).unwrap();
    assert_eq!(
        check(&[]).0["by_mailbox"]["muse"],
        json!({"state":"not_prepared"})
    );
    write(
        ".999k-lifecycle/profiles.json",
        &json!({"port":54321,"registration":home.join("999k-cloud-registration.json"),
            "relay_command":null,"profiles":{"muse":{"phase":"active","policy":policy,
                "source":{"policy":policy,"route":"/muse/mcp"}}}}),
    );
    let (checks, warnings) = check(&[]);
    assert_eq!(checks["by_mailbox"]["muse"], failed);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
}

/// A manifest and a policy can name a registration of their own. Doctor uses that file,
/// also when the conventional file is absent or says something else.
#[test]
fn storage_checks_use_the_registration_that_each_route_uses() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let home = &dir.path().canonicalize().unwrap();
    std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let write = |name: &str, value: &Value| {
        let path = home.join(name);
        private_file::replace_private(&path, value.to_string().as_bytes()).unwrap();
        path
    };
    let db = home.join(QUEUE);
    Queue::open(&db)
        .unwrap()
        .send(Envelope {
            sender: "peer".into(),
            recipient: "cue".into(),
            body: BODY.into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap();
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute("UPDATE messages SET body=CAST(body AS BLOB)", [])
        .unwrap();
    let records = |revoked: bool| {
        json!({"cue":{"mailbox":"cue","revoked":false},"muse":{"mailbox":"muse","revoked":false},
            "peer":{"mailbox":"peer","revoked":revoked}})
    };
    let registry = write("custom-registry.json", &records(false));
    let muse = write("custom-muse.json", &json!({"registration":registry}));
    let cue = write("custom-cue.json", &json!({}));
    let manifest = write(
        "profiles.json",
        &json!({"registration":registry,"profiles":[
            {"adapter":"cue","route":"/cue/mcp","policy":cue},
            {"adapter":"muse","route":"/muse/mcp","policy":muse}]}),
    );
    let check = || {
        let state = doctor(home, &["--profiles-file", manifest.to_str().unwrap()]).1;
        let text = state.to_string();
        assert!(!text.contains("custom-"), "a private file name in stdout");
        let warned = |peer: &str| {
            let warnings = state["warnings"].as_array().unwrap();
            warnings
                .iter()
                .any(|w| w["peer"] == peer && w["state"] == "degraded")
        };
        assert!(warned("cue") && warned("muse"), "{text}");
        state["peers"]["storage_checks"].clone()
    };
    let expected = json!({"state":"checked","by_mailbox":{
        "cue":{"state":"complete","damaged":1},
        "muse":{"state":"failed","error":"mailbox_not_prepared"}}});
    assert_eq!(check(), expected);
    write("999k-cloud-registration.json", &records(true));
    assert_eq!(check(), expected);

    write("custom-registry.json", &json!([BODY]));
    let failed = json!({"state":"failed","error":"registration_unavailable"});
    assert_eq!(
        check(),
        json!({"state":"checked","by_mailbox":{"cue":failed,"muse":failed}})
    );
}
