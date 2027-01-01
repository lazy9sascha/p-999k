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

/// The hub counts the failed calls of each tool. Doctor reads the counts over the private
/// socket. They tell no message, ID or token, and no other listener serves them.
#[test]
fn doctor_warns_about_repeated_tool_failures_with_counts_only() {
    use sha2::{Digest, Sha256};
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpStream,
        os::unix::{fs::PermissionsExt, net::UnixStream},
    };
    const TOKEN: &str = "secret-token-xyz";
    let dir = tempfile::tempdir().unwrap();
    let home = &dir.path().canonicalize().unwrap();
    let mode = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    mode(home, 0o700);
    let write = |name: &str, value: Value| {
        private_file::replace_private(&home.join(name), value.to_string().as_bytes()).unwrap();
    };
    let digest: String = Sha256::digest(TOKEN)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    write(
        "999k-cloud-registration.json",
        json!({"cue":{"mailbox":"cue","revoked":false},"sender":{"mailbox":"sender","revoked":false}}),
    );
    write(
        "999k-cloud-cue-policy.json",
        json!({"principals":[{"id":"cue","token_sha256":digest,"operations":["read","wait"],
            "send_to":[],"mailboxes":["cue"],"revoked":false}]}),
    );
    write(
        "profiles.json",
        json!({"profiles":[{"adapter":"cue","route":"/cue/mcp","policy":"999k-cloud-cue-policy.json"}]}),
    );
    let db = home.join(QUEUE);
    let id = Queue::open(&db)
        .unwrap()
        .send(Envelope {
            sender: "sender".into(),
            recipient: "cue".into(),
            body: BODY.into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap()
        .message
        .id;
    mode(&db, 0o600);
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut hub = Command::new(BIN)
        .env_clear()
        .args(["serve-hub", "--queue"])
        .arg(&db)
        .args(["--port", &port.to_string(), "--seconds", "120"])
        .arg("--profiles-file")
        .arg(home.join("profiles.json"))
        .arg("--stdio-socket")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut ready = String::new();
    BufReader::new(hub.stdout.take().unwrap())
        .read_line(&mut ready)
        .unwrap();
    let _hub = Runner(hub);
    assert!(!ready.is_empty(), "the synthetic hub did not start");

    let request = |route: &str, host: &str, token: &str, body: &str| {
        format!(
            "POST {route} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    let tcp = |route: &str, token: &str, body: &str| {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let host = format!("127.0.0.1:{port}");
        stream
            .write_all(request(route, &host, token, body).as_bytes())
            .unwrap();
        let mut text = String::new();
        stream.read_to_string(&mut text).unwrap();
        text
    };
    let call = |token: &str, tool: &str, arguments: Value| {
        let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":tool,"arguments":arguments}});
        tcp("/cue/mcp", token, &body.to_string())
    };
    let failures = || {
        let state = doctor(home, &[]).1;
        let warned: Vec<_> = state["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|warning| warning["hint"].as_str().unwrap().contains("p-999k_read"))
            .cloned()
            .collect();
        assert!(!state.to_string().contains(&id), "a message ID in stdout");
        (state["hub"]["tool_failures"].clone(), warned)
    };
    let checked = |by_mailbox: Value| json!({"state":"checked","by_mailbox":by_mailbox});
    assert_eq!(failures(), (checked(json!({})), vec![]));

    // A caller without the credential must not change the counts.
    for _ in 0..3 {
        assert!(call("wrong", "p-999k_read", json!({"message_id":BODY})).contains(" 401 "));
    }
    let failed = json!({"message_id":BODY});
    for _ in 0..2 {
        assert!(call(TOKEN, "p-999k_read", failed.clone()).contains("message_not_available"));
    }
    call(TOKEN, "p-999k_read", json!({"message_id":1})); // A protocol error counts too.
    call(TOKEN, BODY, json!({})); // The name of an unknown tool is the text of the caller.
    call(TOKEN, "p-999k_wait", json!({"timeout_ms":0}));
    let (counts, warned) = failures();
    assert_eq!(
        counts,
        checked(json!({"cue":{
            "p-999k_read":{"failures":3,"consecutive":3},
            "unknown":{"failures":1,"consecutive":1}}}))
    );
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert_eq!(warned[0]["peer"], "cue");
    assert_eq!(warned[0]["state"], "attention");

    // A call that succeeds ends the warning. The count of the failures stays.
    assert!(call(TOKEN, "p-999k_read", json!({"message_id":id})).contains(BODY));
    let (counts, warned) = failures();
    assert_eq!(
        counts["by_mailbox"]["cue"]["p-999k_read"],
        json!({"failures":3,"consecutive":0})
    );
    assert!(warned.is_empty(), "{warned:?}");

    // Only the private socket serves the counts.
    const STATUS: &str = "/status/tool-failures";
    let refused = tcp(STATUS, TOKEN, "{}");
    assert!(refused.starts_with("HTTP/1.1 404 "), "{refused}");
    let mut socket = UnixStream::connect(home.join("mcp.sock")).unwrap();
    socket
        .write_all(request(STATUS, "127.0.0.1", "", "{}").as_bytes())
        .unwrap();
    let mut text = String::new();
    socket.read_to_string(&mut text).unwrap();
    assert!(text.starts_with("HTTP/1.1 200 "), "{text}");
    for private in [BODY, TOKEN, &id, home.to_str().unwrap()] {
        assert!(!text.contains(private), "{text}");
    }
}

/// Each reply path stores an answer and the ACK of its original in one transaction. An
/// answer without that ACK came from a different path. A plain wait skips that request.
#[test]
fn doctor_warns_about_an_answer_whose_original_has_no_ack() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let home = &dir.path().canonicalize().unwrap();
    std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let db = home.join(QUEUE);
    let mut queue = Queue::open(&db).unwrap();
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut send = |from: &str, to: &str, original: Option<&str>| {
        let envelope = Envelope {
            sender: from.into(),
            recipient: to.into(),
            body: BODY.into(),
            correlation_id: original.map(str::to_owned),
            in_reply_to: original.map(str::to_owned),
            idempotency_key: None,
        };
        queue.send(envelope).unwrap().message.id
    };
    let answered = send("private-sender", "private-helper", None);
    let open = send("private-sender", "private-helper", None);
    send("private-helper", "private-sender", Some(&answered));
    send("private-helper", "private-sender", Some(&open));
    // The sender of the original cannot answer it.
    send("private-sender", "private-helper", Some(&open));
    let acknowledge = |id: &str| {
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute("UPDATE messages SET acknowledged_at_ms=1 WHERE id=?", [id])
            .unwrap();
    };
    let check = || {
        let state = doctor(home, &[]).1;
        let text = state.to_string();
        for private in ["private-sender", "private-helper", &open, &answered] {
            assert!(!text.contains(private), "message data in stdout");
        }
        let warnings = state["warnings"].as_array().unwrap().clone();
        (state["peers"]["unacknowledged_links"].clone(), warnings)
    };
    acknowledge(&answered);
    let (links, warnings) = check();
    assert_eq!(links, json!({"state":"checked","count":1}));
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0]["peer"], "queue");
    assert_eq!(warnings[0]["state"], "attention");
    let hint = warnings[0]["hint"].as_str().unwrap();
    assert!(hint.contains("plain p-999k_wait skips"), "{hint}");
    assert!(hint.contains("reconciliation_required"), "{hint}");
    assert!(!hint.contains("still looks open"), "{hint}");
    acknowledge(&open);
    assert_eq!(check(), (json!({"state":"checked","count":0}), vec![]));
}

/// A policy that is not a JSON object names no registration. Doctor must not use the
/// conventional file in its place.
#[test]
fn storage_checks_refuse_a_policy_that_is_not_an_object() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let home = &dir.path().canonicalize().unwrap();
    std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let db = home.join(QUEUE);
    drop(Queue::open(&db).unwrap());
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
    let write = |name: &str, value: &Value| {
        private_file::replace_private(&home.join(name), value.to_string().as_bytes()).unwrap();
    };
    write(
        "999k-cloud-registration.json",
        &json!({"muse":{"mailbox":"muse","revoked":false}}),
    );
    for policy in [json!([]), json!("registration"), json!(1), Value::Null] {
        write("999k-cloud-muse-policy.json", &policy);
        let state = doctor(home, &[]).1;
        assert_eq!(
            state["peers"]["storage_checks"]["by_mailbox"]["muse"],
            json!({"state":"failed","error":"registration_unavailable"}),
            "{policy}"
        );
    }
}

/// A wait refuses an answer whose original has no ACK, so no client can confirm it as the
/// hint tells. It stays in the count of unacknowledged links.
#[test]
fn doctor_does_not_call_an_answer_unconfirmed_before_its_original_has_an_ack() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let home = &dir.path().canonicalize().unwrap();
    std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let registry = json!({"muse":{"mailbox":"muse","revoked":false},
        "peer":{"mailbox":"peer","revoked":false}});
    private_file::replace_private(
        &home.join("999k-cloud-registration.json"),
        registry.to_string().as_bytes(),
    )
    .unwrap();
    let db = home.join(QUEUE);
    let mut queue = Queue::open(&db).unwrap();
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
    p_999k::muse_mailbox::prepare(&db).unwrap();
    let mut send = |from: &str, to: &str, original: Option<&str>| {
        let envelope = Envelope {
            sender: from.into(),
            recipient: to.into(),
            body: BODY.into(),
            correlation_id: original.map(str::to_owned),
            in_reply_to: original.map(str::to_owned),
            idempotency_key: None,
        };
        queue.send(envelope).unwrap().message.id
    };
    let original = send("muse", "peer", None);
    send("peer", "muse", Some(&original));
    let db = rusqlite::Connection::open(&db).unwrap();
    // `p-999k_reply` stores an answer in the conversation of its question.
    db.execute(
        "UPDATE messages SET conversation_id=?1 WHERE in_reply_to=?1",
        [&original],
    )
    .unwrap();
    // Each answer is older than the limit of the warning.
    db.execute("UPDATE messages SET created_at_ms=1", [])
        .unwrap();
    let check = || {
        let state = doctor(home, &[]).1;
        let checks = state["peers"]["storage_checks"]["by_mailbox"]["muse"].clone();
        let links = state["peers"]["unacknowledged_links"]["count"].clone();
        let hinted = state["warnings"].as_array().unwrap().iter().any(|warning| {
            warning["hint"]
                .as_str()
                .unwrap()
                .contains("p-999k_confirm_terminal")
        });
        (checks, links, hinted)
    };
    let counted =
        |unconfirmed| json!({"state":"complete","damaged":0,"unconfirmed_answers":unconfirmed});
    assert_eq!(check(), (counted(0), json!(1), false));
    db.execute(
        "UPDATE messages SET acknowledged_at_ms=1 WHERE id=?",
        [&original],
    )
    .unwrap();
    assert_eq!(check(), (counted(1), json!(0), true));
    // `p-999k_confirm_terminal` refuses an answer of another conversation or correlation.
    for column in ["conversation_id", "correlation_id"] {
        let set = format!("UPDATE messages SET {column}=? WHERE in_reply_to IS NOT NULL");
        let answer = "SELECT id FROM messages WHERE in_reply_to IS NOT NULL";
        let id: String = db.query_row(answer, [], |row| row.get(0)).unwrap();
        db.execute(&set, ["other"]).unwrap();
        let refused = queue.confirm_terminal_checked("muse", &id, |_| Ok(()));
        assert!(refused.is_err(), "{column}");
        assert_eq!(check(), (counted(0), json!(0), false), "{column}");
        db.execute(&set, [&original]).unwrap();
        assert_eq!(check(), (counted(1), json!(0), true), "{column}");
    }
}

/// The Grok Bot route does not read its own mail, so no client can confirm such an answer.
#[test]
fn doctor_does_not_hint_at_an_answer_from_a_mailbox_to_itself() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let home = &dir.path().canonicalize().unwrap();
    std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let registry = json!({"grok-bot":{"mailbox":"grok-bot","revoked":false}});
    private_file::replace_private(
        &home.join("999k-cloud-registration.json"),
        registry.to_string().as_bytes(),
    )
    .unwrap();
    let db = home.join(QUEUE);
    let mut queue = Queue::open(&db).unwrap();
    std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
    p_999k::grok_mailbox::prepare(&db).unwrap();
    let mut send = |original: Option<&str>| {
        let envelope = Envelope {
            sender: "grok-bot".into(),
            recipient: "grok-bot".into(),
            body: BODY.into(),
            correlation_id: original.map(str::to_owned),
            in_reply_to: original.map(str::to_owned),
            idempotency_key: None,
        };
        queue.send(envelope).unwrap().message.id
    };
    let original = send(None);
    send(Some(&original));
    let db = rusqlite::Connection::open(&db).unwrap();
    db.execute("UPDATE messages SET created_at_ms=1", [])
        .unwrap();
    db.execute(
        "UPDATE messages SET acknowledged_at_ms=1 WHERE id=?",
        [&original],
    )
    .unwrap();
    db.execute(
        "UPDATE messages SET conversation_id=?1 WHERE in_reply_to=?1",
        [&original],
    )
    .unwrap();
    let state = doctor(home, &[]).1;
    assert_eq!(
        state["peers"]["storage_checks"]["by_mailbox"]["grok-bot"],
        json!({"state":"complete","damaged":0,"unconfirmed_answers":0})
    );
    let hinted = state["warnings"].as_array().unwrap().iter().any(|warning| {
        warning["hint"]
            .as_str()
            .unwrap()
            .contains("p-999k_confirm_terminal")
    });
    assert!(!hinted, "{}", state["warnings"]);
}
