use super::*;
use crate::cloud_transport;
use crate::mailbox_startup::REGISTRATION;
use std::os::unix::fs::PermissionsExt;
fn args(home: &Path) -> Args {
    Args {
        home: home.to_owned(),
        binary: home.join("p999k-cloud-fixture"),
        auth_policy: None,
        port: 54843,
        transport: Transport::Managed(Provider::named("tunnl").unwrap()),
        manifest: None,
        companions: None,
        delivery_enabled: Value::Null,
        health_public_paths: Value::Null,
        watchdog_interval: diagnostics::WATCH_INTERVAL,
        operator_health: false,
    }
}
fn fixture(script: &str) -> (tempfile::TempDir, Args) {
    let d = tempfile::tempdir().unwrap();
    fs::set_permissions(d.path(), fs::Permissions::from_mode(0o700)).unwrap();
    for name in [
        "p999k-cloud-fixture",
        "999k-cloud-muse-policy.json",
        "999k-cloud-queue.sqlite3",
        "999k-cloud-tunnel-ed25519",
        "999k-cloud-tunnel-known_hosts",
    ] {
        let p = d.path().join(name);
        fs::write(
            &p,
            match name {
                "p999k-cloud-fixture" => script,
                "999k-cloud-muse-policy.json" => r#"{"token_sha256":"fixture"}"#,
                _ => "fixture",
            },
        )
        .unwrap();
        fs::set_permissions(p, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let a = args(d.path());
    (d, a)
}
#[tokio::test]
async fn watchdog_restarts_a_hung_owned_child_once() {
    let (_directory, mut a) = fixture(
        "#!/bin/sh\nif [ \"$1\" != serve-hub ]; then exit 0; fi\nroot=${0%/*}\nprintf '%s\\n' \"$$\" >> \"$root/host-starts\"\nprintf '%s\\n' '{\"transport\":\"hub-local-http\",\"muse_enabled\":true,\"generic_enabled\":false,\"dot_enabled\":false,\"grok_enabled\":false,\"codex_enabled\":false,\"receiver_enabled\":false,\"instinct_enabled\":false,\"cue_enabled\":false,\"project_cli_enabled\":false,\"orca_relay_enabled\":false,\"codex_events_enabled\":false}'\nexec /bin/sleep 30\n",
    );
    a.transport = Transport::LocalOnly;
    a.watchdog_interval = Duration::from_millis(40);
    let port = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    a.port = port.local_addr().unwrap().port();
    drop(port);
    let starts = a.home.join("host-starts");
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(run_with(a, |_, _| panic!("local-only"), async {
        let _ = stopped.await;
    }));
    let count = || {
        fs::read_to_string(&starts)
            .unwrap_or_default()
            .lines()
            .count()
    };
    timeout(Duration::from_secs(4), async {
        while count() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert_eq!(count(), 2);
    stop.send(()).unwrap();
    assert_eq!(task.await.unwrap(), 0);
}

#[tokio::test]
async fn retired_senders_preflight_is_actionable_and_does_not_rewrite_policies() {
    for profile in [
        catalog::by_adapter(catalog::Adapter::Muse),
        catalog::by_adapter(catalog::Adapter::Grok),
    ] {
        let (_dir, a) = fixture("#!/bin/sh\nexit 99\n");
        let path = a.home.join(profile.policy_file);
        let policy = br#"{"token_sha256":"fixture","senders":null}"#;
        fs::write(&path, policy).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(preflight(&a).await, Err(crate::auth::RETIRED_SENDERS_CODE));
        assert_eq!(fs::read(&path).unwrap(), policy);
    }
}

fn codex_fixture() -> (tempfile::TempDir, Args) {
    let (dir, a) = fixture("#!/bin/sh\nexit 0\n");
    fs::remove_file(
        a.home
            .join(catalog::by_adapter(catalog::Adapter::Muse).policy_file),
    )
    .unwrap();
    fs::remove_file(a.home.join(QUEUE)).unwrap();
    p_999k::Queue::open(a.home.join(QUEUE)).unwrap();
    for (name, value) in [
        (
            catalog::codex_http().policy_file,
            json!({"principals":[{"id":"codex-cloud","token_sha256":"a".repeat(64),
            "operations":["read","wait","reply","send"],"mailboxes":["codex-cloud"],"send_to":[],"revoked":false}]}),
        ),
        (
            catalog::by_adapter(catalog::Adapter::Receiver).policy_file,
            json!({"principals":[{"id":"codex-local","token_sha256":"b".repeat(64),
            "operations":["receive","reply"],"mailboxes":["codex-local"],"send_to":[],"revoked":false}]}),
        ),
        (
            REGISTRATION,
            json!({"codex-cloud":{"mailbox":"codex-cloud","revoked":false},
            "codex-local":{"mailbox":"codex-local","revoked":false},"peer":{"mailbox":"peer","revoked":false}}),
        ),
    ] {
        let path = a.home.join(name);
        fs::write(&path, value.to_string()).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    fs::set_permissions(a.home.join(QUEUE), fs::Permissions::from_mode(0o600)).unwrap();
    (dir, a)
}
#[tokio::test]
async fn explicit_manifest_pins_boot_and_advertises_only_selected_routes() {
    let (_dir, mut a) = fixture("#!/bin/sh\nexit 0\n");
    let policy = a.home.join("renamed.json");
    fs::write(&policy, r#"{"token_sha256":"fixture"}"#).unwrap();
    fs::set_permissions(&policy, fs::Permissions::from_mode(0o600)).unwrap();
    let manifest = a.home.join("profiles.json");
    fs::write(
        &manifest,
        r#"{"profiles":[{"adapter":"muse","route":"/personal-muse/mcp","policy":"renamed.json"}]}"#,
    )
    .unwrap();
    fs::set_permissions(&manifest, fs::Permissions::from_mode(0o600)).unwrap();
    a.manifest = Some(Manifest::load(&manifest, &a.home).unwrap());
    assert_eq!(preflight(&a).await, Ok(()));
    let command = host_command(&a);
    let args: Vec<_> = command.as_std().get_args().collect();
    let fingerprint = a.manifest.as_ref().unwrap().fingerprint();
    assert!(
        args.windows(2)
            .any(|args| args[0] == "--profiles-file" && args[1] == manifest)
    );
    assert!(
        args.windows(2)
            .any(|args| args[0] == "--profiles-fingerprint" && args[1] == fingerprint)
    );
    assert!(!args.iter().any(|arg| *arg == "--muse-auth-policy"));
    let mut ready = json!({"transport":"hub-local-http","muse_enabled":true,"generic_enabled":false,
        "grok_enabled":false,"dot_enabled":false,"codex_enabled":false,"receiver_enabled":false,"instinct_enabled":false,"cue_enabled":false,"project_cli_enabled":false,"orca_relay_enabled":false,
        "codex_events_enabled":false,"profiles_fingerprint":fingerprint});
    assert_eq!(profile(&ready, &a), Ok(()));
    ready["profiles_fingerprint"] = json!("changed");
    assert_eq!(profile(&ready, &a), Err("unexpected_host_profile"));
    let mut endpoints = json!({});
    let paths = public_health_paths(&a, &ready);
    add_public_endpoints(&mut endpoints, &paths, "https://fixture.example");
    assert_eq!(
        endpoints["muse_endpoint"],
        "https://fixture.example/personal-muse/mcp"
    );
    assert!(endpoints["grok_endpoint"].is_null());
    assert_eq!(paths, json!({"muse":"/personal-muse/mcp"}));
    fs::remove_file(&policy).unwrap();
    assert!(
        preflight(&a).await.is_err(),
        "must not fall back to the conventional policy"
    );
}

#[tokio::test]
async fn normal_run_enables_codex_and_receiver_without_unrelated_profiles() {
    let (_dir, a) = codex_fixture();
    assert_eq!(preflight(&a).await, Ok(()));
    let command = host_command(&a);
    let args: Vec<_> = command
        .as_std()
        .get_args()
        .map(|value| value.to_owned())
        .collect();
    assert!(args.iter().any(|arg| arg == "--bundled-profiles"));
    let bindings = mailbox_startup::bindings(&a.home, None);
    assert_eq!(bindings.len(), 2);
    for binding in bindings {
        assert_eq!(binding.registration, Some(a.home.join(REGISTRATION)));
        assert_eq!(binding.policy, a.home.join(binding.descriptor.policy_file));
        assert_eq!(binding.route, binding.descriptor.route);
    }
    let ready = json!({"transport":"hub-local-http","muse_enabled":false,"generic_enabled":false,
        "grok_enabled":false,"dot_enabled":false,
        "codex_enabled":true,"receiver_enabled":true,"instinct_enabled":false,"cue_enabled":false,"project_cli_enabled":false,"orca_relay_enabled":false,"codex_events_enabled":false});
    assert_eq!(profile(&ready, &a), Ok(()));
    assert_eq!(
        public_health_paths(&a, &ready),
        json!({"codex-cloud":"/codex/mcp"})
    );
    for key in ["codex_enabled", "receiver_enabled", "codex_events_enabled"] {
        let mut wrong = ready.clone();
        wrong[key] = json!(!ready[key].as_bool().unwrap());
        assert!(profile(&wrong, &a).is_err());
    }
    fs::remove_file(a.home.join(catalog::codex_http().policy_file)).unwrap();
    assert_eq!(preflight(&a).await, Ok(()));
    fs::remove_file(a.home.join(REGISTRATION)).unwrap();
    assert_eq!(
        preflight(&a).await,
        Err("receiver_registration_unavailable")
    );
}
#[tokio::test]
async fn codex_preflight_requires_explicit_events_preparation() {
    let (_dir, a) = codex_fixture();
    let bindings = mailbox_startup::bindings(&a.home, a.manifest.as_ref());
    let codex = bindings
        .iter()
        .find(|binding| binding.descriptor == catalog::codex_http())
        .unwrap()
        .mailbox(&a.home.join(QUEUE))
        .unwrap();
    let mut policy: Value = serde_json::from_slice(&fs::read(&codex.policy).unwrap()).unwrap();
    policy["events"] = json!({"callback_hosts":["callback.example.com"],"resolver":a.binary});
    fs::write(&codex.policy, policy.to_string()).unwrap();
    assert_eq!(preflight(&a).await, Err("codex_events_storage_unprepared"));
    let conn = rusqlite::Connection::open(&codex.db).unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM sqlite_master WHERE name='dot_event_subscriptions'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    crate::codex_events::Runtime::new(&codex)
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap();
    assert_eq!(preflight(&a).await, Ok(()));
    assert_eq!(
        profile(
            &json!({"transport":"hub-local-http","muse_enabled":false,"generic_enabled":false,
        "grok_enabled":false,"dot_enabled":false,
        "codex_enabled":true,"receiver_enabled":true,"instinct_enabled":false,"cue_enabled":false,"project_cli_enabled":false,"orca_relay_enabled":false,"codex_events_enabled":true}),
            &a
        ),
        Ok(())
    );
}
#[tokio::test]
async fn configured_origin_keeps_the_same_profiles_and_never_starts_ssh() {
    let (_dir, mut a) = fixture(
        "#!/bin/sh\nif [ \"$1\" != serve-hub ]; then exit 0; fi\nprintf '%s\\n' '{\"transport\":\"hub-local-http\",\"muse_enabled\":true,\"generic_enabled\":false,\"dot_enabled\":false,\"grok_enabled\":false,\"codex_enabled\":false,\"receiver_enabled\":false,\"instinct_enabled\":false,\"cue_enabled\":false,\"project_cli_enabled\":false,\"orca_relay_enabled\":false,\"codex_events_enabled\":false}'\nexec /bin/sleep 30\n",
    );
    let default_command = host_command(&a);
    a.transport = Transport::External("https://p999k.example".into());
    assert!(
        host_command(&a)
            .as_std()
            .get_args()
            .eq(default_command.as_std().get_args())
    );
    for name in ["999k-cloud-tunnel-ed25519", "999k-cloud-tunnel-known_hosts"] {
        fs::remove_file(a.home.join(name)).unwrap();
    }
    let state_path = a.home.join("999k-cloud-state.json");
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(run_with(
        a,
        |_, _| panic!("configured transport must not start SSH"),
        async {
            let _ = stopped.await;
        },
    ));
    let state = timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(bytes) = fs::read(&state_path)
                && let Ok(state) = serde_json::from_slice::<Value>(&bytes)
                && state["state"] == "local_ready"
            {
                break state;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state["tunnel"], "externally_managed");
    assert_eq!(state["local_origin"], "http://127.0.0.1:54843");
    assert_eq!(state["public_origin"], "https://p999k.example");
    assert_eq!(state["public_origin_source"], "configured");
    assert_eq!(state["remote_verified"], false);
    assert_eq!(state["health_public_paths"], json!({"muse":"/muse/mcp"}));
    assert_eq!(state["muse_endpoint"], "https://p999k.example/muse/mcp");
    assert!(state["dot_endpoint"].is_null());
    assert!(state.get("receiver_endpoint").is_none());
    assert_eq!(cloud_transport::handoff_origin(&state), None);
    stop.send(()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let stopped: Value = serde_json::from_slice(&fs::read(state_path).unwrap()).unwrap();
    assert!(stopped["public_origin"].is_null());
}
#[tokio::test]
async fn local_only_recovers_a_failed_host_without_ssh_or_changed_ownership() {
    let (dir, mut a) = fixture(
        "#!/bin/sh\nif [ \"$1\" != serve-hub ]; then exit 0; fi\nroot=${0%/*}\nprintf '%s\\n' \"$$\" >> \"$root/host-starts\"\nprintf '%s\\n' '{\"transport\":\"hub-local-http\",\"muse_enabled\":true,\"generic_enabled\":false,\"dot_enabled\":false,\"grok_enabled\":false,\"codex_enabled\":false,\"receiver_enabled\":false,\"instinct_enabled\":false,\"cue_enabled\":false,\"project_cli_enabled\":false,\"orca_relay_enabled\":false,\"codex_events_enabled\":false}'\nif [ ! -e \"$root/first-exit\" ]; then : > \"$root/first-exit\"; exit 7; fi\nexec /bin/sleep 30\n",
    );
    a.transport = Transport::LocalOnly;
    for name in ["999k-cloud-tunnel-ed25519", "999k-cloud-tunnel-known_hosts"] {
        fs::remove_file(a.home.join(name)).unwrap();
    }
    let home = a.home.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(run_with(
        a,
        |_, _| panic!("local-only must never start SSH"),
        async {
            let _ = stopped.await;
        },
    ));
    let state = timeout(Duration::from_secs(5), async {
        loop {
            let state = fs::read(home.join("999k-cloud-state.json"))
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
            if fs::read_to_string(home.join("host-starts"))
                .is_ok_and(|text| text.lines().count() == 2)
                && state
                    .as_ref()
                    .is_some_and(|value| value["state"] == "local_ready")
            {
                break state.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state["tunnel"], "externally_managed");
    assert!(state["public_origin"].is_null());
    assert_eq!(state["local_origin"], "http://127.0.0.1:54843");
    assert!(runner_lock(&home).is_err());
    let pids: Vec<i32> = fs::read_to_string(home.join("host-starts"))
        .unwrap()
        .lines()
        .map(|line| line.parse().unwrap())
        .collect();
    assert_ne!(unsafe { libc::kill(pids[0], 0) }, 0);
    assert_eq!(unsafe { libc::kill(pids[1], 0) }, 0);
    stop.send(()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert_ne!(unsafe { libc::kill(pids[1], 0) }, 0);
    assert!(runner_lock(dir.path()).is_ok());
}
#[tokio::test]
async fn host_recovery_revalidates_current_registration() {
    for valid in [true, false] {
        let (dir, mut a) = codex_fixture();
        a.transport = Transport::LocalOnly;
        let registry = if valid {
            json!({"codex-cloud":{"mailbox":"codex-cloud","revoked":false},
                "codex-local":{"mailbox":"codex-local","revoked":false},
                "peer":{"mailbox":"peer","revoked":true}})
            .to_string()
        } else {
            "{".into()
        };
        let script = format!(
            "#!/bin/sh\nroot=${{0%/*}}\nprintf '%s\\n' \"$$\" >> \"$root/host-starts\"\nprintf '%s\\n' '{{\"transport\":\"hub-local-http\",\"muse_enabled\":false,\"generic_enabled\":false,\"grok_enabled\":false,\"dot_enabled\":false,\"codex_enabled\":true,\"receiver_enabled\":true,\"instinct_enabled\":false,\"cue_enabled\":false,\"project_cli_enabled\":false,\"orca_relay_enabled\":false,\"codex_events_enabled\":false}}'\nif [ ! -e \"$root/first-exit\" ]; then : > \"$root/first-exit\"; printf '%s' '{registry}' > \"$root/999k-cloud-registration.json\"; exit 7; fi\nexec /bin/sleep 30\n"
        );
        fs::write(&a.binary, script).unwrap();
        let home = a.home.clone();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(run_with(
            a,
            |_, _| panic!("local-only must not start SSH"),
            async {
                let _ = stopped.await;
            },
        ));
        if valid {
            timeout(Duration::from_secs(5), async {
                loop {
                    if fs::read_to_string(home.join("host-starts"))
                        .is_ok_and(|text| text.lines().count() == 2)
                        && fs::read(home.join("999k-cloud-state.json"))
                            .ok()
                            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                            .is_some_and(|value| value["state"] == "local_ready")
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            stop.send(()).unwrap();
            assert_eq!(
                timeout(Duration::from_secs(2), task)
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        } else {
            assert_eq!(
                timeout(Duration::from_secs(3), task)
                    .await
                    .unwrap()
                    .unwrap(),
                1
            );
            assert_eq!(
                fs::read_to_string(dir.path().join("host-starts"))
                    .unwrap()
                    .lines()
                    .count(),
                1
            );
            let state: Value =
                serde_json::from_slice(&fs::read(home.join("999k-cloud-state.json")).unwrap())
                    .unwrap();
            assert_eq!(
                state["reason"],
                "codex_policy_or_existing_queue_unavailable"
            );
        }
    }
}
#[tokio::test]
async fn host_recovery_rejects_a_replacement_queue() {
    let (dir, mut a) = fixture(
        "#!/bin/sh\nif [ \"$1\" != serve-hub ]; then exit 0; fi\nroot=${0%/*}\nprintf '%s\\n' started >> \"$root/host-starts\"\nprintf '%s\\n' '{\"transport\":\"hub-local-http\",\"muse_enabled\":true,\"generic_enabled\":false,\"dot_enabled\":false,\"grok_enabled\":false,\"codex_enabled\":false,\"receiver_enabled\":false,\"instinct_enabled\":false,\"cue_enabled\":false,\"project_cli_enabled\":false,\"orca_relay_enabled\":false,\"codex_events_enabled\":false}'\nprintf replacement > \"$root/replacement\"\n/bin/chmod 600 \"$root/replacement\"\n/bin/mv \"$root/replacement\" \"$root/999k-cloud-queue.sqlite3\"\nexit 7\n",
    );
    a.transport = Transport::LocalOnly;
    assert_eq!(
        timeout(
            Duration::from_secs(3),
            run_with(
                a,
                |_, _| panic!("local-only must not start SSH"),
                std::future::pending()
            )
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("host-starts"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    let state: Value =
        serde_json::from_slice(&fs::read(dir.path().join("999k-cloud-state.json")).unwrap())
            .unwrap();
    assert_eq!(state["reason"], "queue_identity_changed_restart_required");
}
#[tokio::test]
async fn requested_stop_wins_when_host_exits_during_tunnel_cleanup() {
    let (dir, a) = fixture(
        "#!/bin/sh\nif [ \"$1\" != serve-hub ]; then exit 0; fi\nroot=${0%/*}\nprintf '%s\\n' \"$$\" >> \"$root/host-starts\"\nprintf '%s\\n' '{\"transport\":\"hub-local-http\",\"muse_enabled\":true,\"generic_enabled\":false,\"dot_enabled\":false,\"grok_enabled\":false,\"codex_enabled\":false,\"receiver_enabled\":false,\"instinct_enabled\":false,\"cue_enabled\":false,\"project_cli_enabled\":false,\"orca_relay_enabled\":false,\"codex_events_enabled\":false}'\nexec /bin/sleep 30\n",
    );
    let home = a.home.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(run_with(
        a,
        |args, _| {
            let mut command = Command::new("/bin/sh");
            command.args([
                "-c",
                "trap 'kill -TERM \"$(cat \"$1/host-starts\")\"; /bin/sleep 0.1; : > \"$1/tunnel-stopped\"; exit 0' TERM\n: > \"$1/tunnel-ready\"\nwhile :; do /bin/sleep 0.02; done",
                "fixture-tunnel",
            ]);
            command.arg(&args.home);
            command
        },
        async {
            let _ = stopped.await;
        },
    ));
    timeout(Duration::from_secs(5), async {
        while !home.join("tunnel-ready").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stop.send(()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(home.join("tunnel-stopped").exists());
    assert_eq!(
        fs::read_to_string(home.join("host-starts"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    let state: Value =
        serde_json::from_slice(&fs::read(home.join("999k-cloud-state.json")).unwrap()).unwrap();
    assert_eq!(state["reason"], "stopped");
    assert!(runner_lock(dir.path()).is_ok());
}
#[test]
fn managed_tunnel_retry_delay_grows_and_caps_without_readiness() {
    let mut managed = ManagedTunnel::new();
    let now = Instant::now();
    for seconds in [1, 2, 4, 8, 16, 30, 30] {
        managed.clear_connection();
        // Liveness without a validated provider origin is not recovery.
        managed.observe_running(now + Duration::from_secs(60));
        assert_eq!(managed.next_retry_delay(), Duration::from_secs(seconds));
    }
}

#[test]
fn managed_tunnel_retry_delay_resets_only_after_stable_readiness() {
    let mut managed = ManagedTunnel::new();
    let now = Instant::now();
    let origin = "https://fixture.tunnl.gg";
    assert_eq!(managed.next_retry_delay(), Duration::from_secs(1));
    managed.ready(origin.into(), now);
    managed.observe_running(now + TUNNEL_STABLE_FOR - Duration::from_millis(1));
    assert_eq!(managed.next_retry_delay(), Duration::from_secs(2));

    managed.clear_connection();
    let next = now + TUNNEL_STABLE_FOR;
    managed.observe_running(next);
    assert_eq!(managed.next_retry_delay(), Duration::from_secs(4));
    managed.ready(origin.into(), next);
    managed.observe_running(next + TUNNEL_STABLE_FOR);
    assert_eq!(managed.next_retry_delay(), Duration::from_secs(1));
    assert_eq!(managed.next_retry_delay(), Duration::from_secs(2));
}

#[tokio::test]
async fn tunnel_failure_keeps_same_local_hub_until_normal_stop() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let (dir, mut a) = fixture(
        "#!/bin/sh\nif [ \"$1\" != serve-hub ]; then exit 0; fi\necho '{\"transport\":\"hub-local-http\",\"muse_enabled\":true,\"generic_enabled\":false,\"dot_enabled\":false,\"grok_enabled\":false,\"codex_enabled\":false,\"receiver_enabled\":false,\"instinct_enabled\":false,\"cue_enabled\":false,\"project_cli_enabled\":false,\"orca_relay_enabled\":false,\"codex_events_enabled\":false,\"local_mailbox_enabled\":false,\"local_mailbox_port\":null}'\nexec /bin/sleep 30\n",
    );
    a.watchdog_interval = Duration::from_secs(60);
    let home = a.home.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let count = attempts.clone();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(run_with(
        a,
        move |a, _| {
            if count.fetch_add(1, Ordering::SeqCst) == 0 {
                Command::new(a.home.join("missing-ssh-fixture"))
            } else {
                Command::new("/usr/bin/false")
            }
        },
        async {
            let _ = stopped.await;
        },
    ));
    let retry_state = async |attempt| {
        timeout(Duration::from_secs(5), async {
            loop {
                if attempts.load(Ordering::SeqCst) >= attempt
                    && let Ok(bytes) = fs::read(home.join(STATE_FILE))
                    && let Ok(value) = serde_json::from_slice::<Value>(&bytes)
                    && value["tunnel"] == "retrying"
                {
                    break value;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    };
    let first = retry_state(1).await;
    let state = retry_state(2).await;
    let pid = state["host_pid"].as_u64().unwrap() as i32;
    assert_eq!(state["local_hub"], "running");
    assert_eq!(state["host_pid"], first["host_pid"]);
    assert_eq!(state["reason"], "transient_tunnel_start");
    assert!(state["public_origin"].is_null());
    assert_eq!(unsafe { libc::kill(pid, 0) }, 0);
    stop.send(()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert_ne!(unsafe { libc::kill(pid, 0) }, 0);
    let state: Value =
        serde_json::from_slice(&fs::read(dir.path().join("999k-cloud-state.json")).unwrap())
            .unwrap();
    assert_eq!(state["local_hub"], "stopped");
    assert_eq!(state["tunnel"], "stopped");
}
#[tokio::test]
async fn tunnel_reconnect_replaces_origin_without_restarting_local_hub() {
    let (_dir, a) = fixture(
        r#"#!/bin/sh
if [ "$1" != serve-hub ]; then exit 0; fi
printf '%s\n' '{"transport":"hub-local-http","muse_enabled":true,"generic_enabled":false,"dot_enabled":false,"grok_enabled":false,"codex_enabled":false,"receiver_enabled":false,"instinct_enabled":false,"cue_enabled":false,"project_cli_enabled":false,"orca_relay_enabled":false,"codex_events_enabled":false}'
exec /bin/sleep 30
"#,
    );
    let home = a.home.clone();
    let muse_policy = home.join(catalog::http_by_id("muse").unwrap().policy_file);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let mut attempts = 0;
    let task = tokio::spawn(run_with(
        a,
        move |_, _| {
            attempts += 1;
            if attempts == 1 {
                // The live child already validated and loaded this profile.
                fs::remove_file(&muse_policy).unwrap();
            }
            let event = json!({"event":"tunnel","stable":true,
                "url":format!("https://fixture-{attempts}.tunnl.gg")});
            let mut command = Command::new("/bin/sh");
            command.args([
                "-c",
                "printf '%s\n' \"$1\"; exec /bin/sleep \"$2\"",
                "fixture-tunnel",
                &event.to_string(),
                if attempts == 1 { "0.5" } else { "30" },
            ]);
            command
        },
        async {
            let _ = stopped.await;
        },
    ));
    let mut observed = Vec::new();
    for attempt in 1..=2 {
        let origin = format!("https://fixture-{attempt}.tunnl.gg");
        let state = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(value) = fs::read(home.join(STATE_FILE))
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                    .filter(|value| {
                        value["state"] == "connected" && value["public_origin"] == origin
                    })
                {
                    break value;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(state["muse_endpoint"], format!("{origin}/muse/mcp"));
        assert_eq!(state["health_public_paths"], json!({"muse":"/muse/mcp"}));
        observed.push(state);
    }
    assert_eq!(observed[0]["host_pid"], observed[1]["host_pid"]);
    assert_ne!(observed[0]["tunnel_pid"], observed[1]["tunnel_pid"]);
    stop.send(()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap(),
        0
    );
}
#[tokio::test]
async fn host_diagnostics_stay_on_inherited_stderr_with_valid_startup_profile() {
    const CHILD: &str = "P999K_CLOUD_TEST_INHERITED_DIAGNOSTICS";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "cloud_service::tests::host_diagnostics_stay_on_inherited_stderr_with_valid_startup_profile",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(output.status.success());
        let records: Vec<Value> = std::str::from_utf8(&output.stderr)
            .unwrap()
            .lines()
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(
            records
                .iter()
                .any(|record| record["fields"]["event"] == "fixture_host_diagnostic")
        );
        assert!(
            records
                .iter()
                .any(|record| record["fields"]["stage"] == "host"
                    && record["fields"]["outcome"] == "ready")
        );
        assert!(
            records
                .iter()
                .any(|record| record["fields"]["stage"] == "run"
                    && record["fields"]["outcome"] == "stopped")
        );
        assert!(
            !String::from_utf8(output.stdout)
                .unwrap()
                .contains("fixture_host_diagnostic")
        );
        return;
    }
    p_999k::logging::init();
    let (_dir, args) = fixture(
        r#"#!/bin/sh
if [ "$1" != serve-hub ]; then exit 0; fi
printf '%s\n' '{"transport":"hub-local-http","muse_enabled":true,"generic_enabled":false,"dot_enabled":false,"grok_enabled":false,"codex_enabled":false,"receiver_enabled":false,"instinct_enabled":false,"cue_enabled":false,"project_cli_enabled":false,"orca_relay_enabled":false,"codex_events_enabled":false,"local_mailbox_enabled":false,"local_mailbox_port":null}'
printf '%s\n' '{"level":"INFO","fields":{"component":"fixture_host","event":"fixture_host_diagnostic"}}' >&2
exec /bin/sleep 30
"#,
    );
    let state_path = args.home.join("999k-cloud-state.json");
    let stop_after_ready = async move {
        timeout(Duration::from_secs(5), async {
            loop {
                if fs::read(&state_path)
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                    .is_some_and(|state| state["local_hub"] == "running")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    };
    assert_eq!(
        run_with(
            args,
            |_, _| Command::new("/usr/bin/false"),
            stop_after_ready
        )
        .await,
        0
    );
}
#[test]
fn explicit_profiles_and_commands_match() {
    let (_d, mut a) = fixture("fixture");
    for generic in [false, true] {
        a.auth_policy = generic.then(|| a.home.join("generic"));
        let command = host_command(&a);
        let args: Vec<_> = command.as_std().get_args().collect();
        assert_eq!(
            args.iter().filter(|arg| **arg == "--auth-policy").count(),
            usize::from(generic)
        );
        assert_eq!(
            args.iter()
                .filter(|arg| **arg == "--bundled-profiles")
                .count(),
            1
        );
        let good = json!({
            "transport":"hub-local-http","muse_enabled":true,"generic_enabled":generic,
            "dot_enabled":false,"grok_enabled":false,"codex_enabled":false,
            "receiver_enabled":false,"instinct_enabled":false,"cue_enabled":false,"project_cli_enabled":false,"orca_relay_enabled":false,"codex_events_enabled":false,
        });
        assert_eq!(profile(&good, &a), Ok(()));
        for key in [
            "transport",
            "muse_enabled",
            "generic_enabled",
            "dot_enabled",
            "grok_enabled",
            "codex_enabled",
            "receiver_enabled",
            "codex_events_enabled",
        ] {
            let mut bad = good.clone();
            bad.as_object_mut().unwrap().remove(key);
            assert_eq!(profile(&bad, &a), Err("unexpected_host_profile"), "{key}");
            bad[key] = json!("false");
            assert_eq!(profile(&bad, &a), Err("unexpected_host_profile"), "{key}");
        }
    }
}
#[test]
fn ssh_keeps_pinned_noninteractive_authentication() {
    let (_d, a) = fixture("fixture");
    let c = a
        .transport
        .managed_provider()
        .unwrap()
        .ssh_command(&a.home, a.port);
    assert_eq!(c.as_std().get_program(), "/usr/bin/ssh");
    let args: Vec<_> = c
        .as_std()
        .get_args()
        .map(|s| s.to_string_lossy().to_string())
        .collect();
    for s in [
        "StrictHostKeyChecking=yes",
        "IdentityAgent=none",
        "IdentitiesOnly=yes",
        "PasswordAuthentication=no",
        "BatchMode=yes",
        "ExitOnForwardFailure=yes",
        "stable@proxy.tunnl.gg",
        "output=json",
    ] {
        assert!(args.contains(&s.to_owned()), "{s}");
    }
}
#[test]
fn stable_origin_is_exact_and_not_arbitrary_url() {
    let provider = Provider::named("tunnl").unwrap();
    assert_eq!(
        provider
            .stable_origin(
                &json!({"event":"tunnel","stable":true,"url":"https://fixture.tunnl.gg/"})
            )
            .unwrap(),
        Some("https://fixture.tunnl.gg".into())
    );
    for u in [
        "http://fixture.tunnl.gg",
        "https://tunnl.gg",
        "https://tunnl.gg.evil.test",
        "https://user@fixture.tunnl.gg",
        "https://fixture.tunnl.gg/path",
        "https://fixture.tunnl.gg?secret=x",
        "https://fixture.tunnl.gg#x",
        "https://fixture.tunnl.gg:444",
    ] {
        assert!(
            provider
                .stable_origin(&json!({"event":"tunnel","stable":true,"url":u}))
                .is_err()
        );
    }
    assert!(
        provider
            .stable_origin(
                &json!({"event":"tunnel","stable":false,"url":"https://fixture.tunnl.gg"})
            )
            .is_err()
    );
    assert_eq!(
        provider
            .stable_origin(&json!({"event":"request","body":"private"}))
            .unwrap(),
        None
    );
}
#[tokio::test]
async fn private_input_failure_never_executes_checks() {
    let (d, a) = fixture("#!/bin/sh\necho called > \"$(dirname \"$0\")/called\"\n");
    let p = d
        .path()
        .join(catalog::by_adapter(catalog::Adapter::Muse).policy_file);
    fs::set_permissions(&p, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(preflight(&a).await, Err("unsafe_private_path"));
    assert!(!d.path().join("called").exists());
}
#[tokio::test]
async fn policy_check_failure_is_permanent_and_spawn_failure_transient() {
    let (_d, a) = fixture("#!/bin/sh\nexit 2\n");
    assert_eq!(
        preflight(&a).await,
        Err("policy_or_existing_queue_unavailable")
    );
    let (_d, a) = fixture("#!/bin/sh\nexit 0\n");
    fs::set_permissions(&a.binary, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(preflight(&a).await, Err("transient_preflight"));
}
#[tokio::test]
async fn child_failure_logs_only_status_and_io_categories() {
    const CHILD: &str = "P999K_TEST_CHILD_FAILURE_DIAGNOSTICS";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "cloud_service::tests::child_failure_logs_only_status_and_io_categories",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        for sentinel in [
            "MUSE_STDOUT_PRIVATE",
            "MUSE_STDERR_PRIVATE",
            "SSH_STDOUT_PRIVATE",
            "SSH_STDERR_PRIVATE",
        ] {
            assert!(!stderr.contains(sentinel) && !stdout.contains(sentinel));
        }
        let records: Vec<Value> = stderr
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].clone())
            .collect();
        assert!(
            records
                .iter()
                .any(|record| record["stage"] == "muse_preflight"
                    && record["outcome"] == "exited"
                    && record["exit_code"] == 42)
        );
        assert!(
            records
                .iter()
                .any(|record| record["stage"] == "muse_preflight"
                    && record["outcome"] == "io_failed"
                    && record["io_kind"] == "PermissionDenied"
                    && record["os_error"] == libc::EACCES)
        );
        assert!(records.iter().any(|record| record["stage"] == "tunnel_wait"
            && record["outcome"] == "exited"
            && record["signal"] == libc::SIGTERM));
        return;
    }

    p_999k::logging::init();
    let (_dir, a) = fixture(
        "#!/bin/sh\nprintf '%s\\n' MUSE_STDOUT_PRIVATE\nprintf '%s\\n' MUSE_STDERR_PRIVATE >&2\nexit 42\n",
    );
    assert_eq!(
        preflight(&a).await,
        Err("policy_or_existing_queue_unavailable")
    );
    fs::set_permissions(&a.binary, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(preflight(&a).await, Err("transient_preflight"));
    assert_eq!(
        supervised("printf '%s\\n' SSH_STDOUT_PRIVATE; printf '%s\\n' SSH_STDERR_PRIVATE >&2; kill -TERM \"$$\"").await,
        Err(("transient_tunnel_start", true))
    );
}
#[tokio::test]
async fn failed_preflight_clears_stale_connected_state_and_returns_failure() {
    let (dir, a) = fixture("#!/bin/sh\nexit 2\n");
    record(
        &a.home,
        json!({"state":"connected", "public_origin":"https://fixture.tunnl.gg"}),
    )
    .unwrap();
    assert_eq!(run(a).await, 1);
    let state: Value =
        serde_json::from_slice(&fs::read(dir.path().join("999k-cloud-state.json")).unwrap())
            .unwrap();
    assert_eq!(state["state"], "disconnected");
    assert_eq!(state["local_hub"], "stopped");
    assert_eq!(state["reason"], "policy_or_existing_queue_unavailable");
    assert!(state["public_origin"].is_null());
}
#[tokio::test]
async fn second_runner_cannot_replace_state_and_lock_releases_on_close() {
    let (dir, a) = fixture("#!/bin/sh\nexit 2\n");
    let lock = runner_lock(&a.home).unwrap();
    record(&a.home, json!({"state":"connected"})).unwrap();
    let state_path = dir.path().join("999k-cloud-state.json");
    let before = fs::read(&state_path).unwrap();
    assert_eq!(run(a).await, 1);
    assert_eq!(fs::read(state_path).unwrap(), before);
    drop(lock);
    assert!(runner_lock(dir.path()).is_ok());
}
#[test]
fn runner_and_state_reject_unsafe_home() {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(runner_lock(dir.path()).is_err());
    assert!(record(dir.path(), json!({"state":"connected"})).is_err());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}
#[tokio::test]
async fn bad_profile_stops_host_before_any_tunnel() {
    let (d, a) = fixture(
        "#!/bin/sh\ncase \"$1\" in muse-check) exit 0;; esac\nprintf '%s\n' '{}'\nexec /bin/sleep 5\n",
    );
    assert_eq!(run(a).await, 1);
    let value: Value =
        serde_json::from_slice(&fs::read(d.path().join("999k-cloud-state.json")).unwrap()).unwrap();
    assert_eq!(value["reason"], "unexpected_host_profile");
}
async fn supervised(script: &str) -> Result<String, (&'static str, bool)> {
    let (_d, a) = fixture("fixture");
    let mut host = Command::new("/bin/sleep")
        .arg("5")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut tunnel = Command::new("/bin/sh")
        .args(["-c", script])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
    let mut interrupt =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).unwrap();
    let result = timeout(
        Duration::from_secs(2),
        supervise(
            &a,
            a.transport.managed_provider().unwrap(),
            &mut host,
            &mut tunnel,
            &mut ManagedTunnel::new(),
            &mut term,
            &mut interrupt,
        ),
    )
    .await
    .unwrap();
    terminate(&mut tunnel).await;
    terminate(&mut host).await;
    result
}
#[tokio::test]
async fn auth_rejection_does_not_trigger_restart() {
    assert_eq!(
        supervised("echo 'Permission denied (publickey)' >&2; exit 1").await,
        Err(("ssh_auth_or_host_key_rejected", false))
    );
}
#[tokio::test]
async fn unexpected_output_is_bounded() {
    assert_eq!(
        supervised("/bin/dd if=/dev/zero bs=17000 count=1 2>/dev/null; exec /bin/sleep 5").await,
        Err(("unexpected_tunnel_output", false))
    );
}
#[test]
fn state_file_is_private_and_replaced() {
    let (d, a) = fixture("fixture");
    record(&a.home, json!({"state":"connected"})).unwrap();
    record(&a.home, json!({"state":"disconnected"})).unwrap();
    let p = d.path().join("999k-cloud-state.json");
    assert_eq!(
        fs::metadata(&p).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let v: Value = serde_json::from_slice(&fs::read(p).unwrap()).unwrap();
    assert_eq!(v["state"], "disconnected");
}
#[test]
fn disconnected_record_retains_origin_and_failure_is_not_success() {
    let (d, a) = fixture("fixture");
    assert_eq!(
        finish(
            &a,
            "transient_host_start",
            Some("https://fixture.tunnl.gg".into()),
            true
        ),
        1
    );
    let value: Value =
        serde_json::from_slice(&fs::read(d.path().join("999k-cloud-state.json")).unwrap()).unwrap();
    assert_eq!(value["public_origin"], "https://fixture.tunnl.gg");
    assert_eq!(value["reason"], "transient_host_start");
    assert!(value.get("health_public_paths").is_none());
    fs::remove_file(d.path().join("999k-cloud-state.json")).unwrap();
    fs::create_dir(d.path().join("999k-cloud-state.json")).unwrap();
    assert_eq!(finish(&a, "stopped", None, false), 0);
}
#[test]
fn host_io_failures_retry_but_invalid_data_does_not() {
    assert_eq!(
        host_read_error(std::io::ErrorKind::ConnectionReset.into()),
        "transient_host_start"
    );
    assert_eq!(
        host_read_error(std::io::ErrorKind::InvalidData.into()),
        "unexpected_host_profile"
    );
}
#[tokio::test]
async fn connected_fixture_records_only_origin_and_detects_host_exit() {
    let (d, mut a) = fixture("fixture");
    a.health_public_paths = json!({"muse":"/muse/mcp"});
    let mut host = Command::new("/bin/sleep")
        .arg("0.3")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut tunnel=Command::new("/bin/sh").args(["-c", "printf '%s\n' '{\"event\":\"tunnel\",\"stable\":true,\"url\":\"https://fixture.tunnl.gg\"}' '{\"event\":\"request\",\"body\":\"PRIVATE_FIXTURE\"}'; exec /bin/sleep 5"])
        .stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true).spawn().unwrap();
    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
    let mut interrupt =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).unwrap();
    let mut managed = ManagedTunnel::new();
    let result = timeout(
        Duration::from_secs(2),
        supervise(
            &a,
            a.transport.managed_provider().unwrap(),
            &mut host,
            &mut tunnel,
            &mut managed,
            &mut term,
            &mut interrupt,
        ),
    )
    .await
    .unwrap();
    terminate(&mut tunnel).await;
    terminate(&mut host).await;
    assert_eq!(result, Err(("transient_connected", true)));
    assert_eq!(
        managed.public_origin.as_deref(),
        Some("https://fixture.tunnl.gg")
    );
    let state = fs::read_to_string(d.path().join("999k-cloud-state.json")).unwrap();
    assert!(!state.contains("PRIVATE_FIXTURE"));
    let value: Value = serde_json::from_str(&state).unwrap();
    assert_eq!(value["state"], "connected");
    assert_eq!(value["tunnel_provider"], "tunnl");
    assert_eq!(
        cloud_transport::handoff_origin(&value),
        managed.public_origin
    );
    assert_eq!(value["muse_endpoint"], "https://fixture.tunnl.gg/muse/mcp");
}
#[tokio::test]
async fn recovery_loop_service_refuses_unsafe_tunnel_files_before_ssh() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    const INPUTS: [&str; 2] = ["999k-cloud-tunnel-ed25519", "999k-cloud-tunnel-known_hosts"];
    for legacy in [false, true] {
        for (index, input) in INPUTS.into_iter().enumerate() {
            let (_dir, a) = fixture(
                "#!/bin/sh\nif [ \"$1\" != serve-hub ]; then exit 0; fi\nprintf '%s\\n' '{\"transport\":\"hub-local-http\",\"muse_enabled\":true,\"generic_enabled\":false,\"dot_enabled\":false,\"grok_enabled\":false,\"codex_enabled\":false,\"receiver_enabled\":false,\"instinct_enabled\":false,\"cue_enabled\":false,\"project_cli_enabled\":false,\"orca_relay_enabled\":false,\"codex_events_enabled\":false}'\nexec /bin/sleep 30\n",
            );
            let home = a.home.clone();
            if legacy {
                for name in [
                    QUEUE,
                    catalog::by_adapter(catalog::Adapter::Muse).policy_file,
                    INPUTS[0],
                    INPUTS[1],
                ] {
                    let old = p_999k::old_names::old_name(name).unwrap();
                    fs::rename(home.join(name), home.join(old)).unwrap();
                }
            }
            let path = file(&home, input);
            assert_eq!(path.file_name().unwrap().to_str().unwrap() != input, legacy);
            let set_mode = |mode| {
                fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            };
            // One input is readable by others. The other one is missing.
            let aside = path.with_extension("partial");
            if index == 0 {
                set_mode(0o640);
            } else {
                fs::rename(&path, &aside).unwrap();
            }
            let spawned = home.join("tunnel-spawned");
            // Two refused runs, then one run with the repaired file.
            for repaired in [false, false, true] {
                if repaired {
                    if index == 0 {
                        set_mode(0o600);
                    } else {
                        fs::rename(&aside, &path).unwrap();
                    }
                }
                let calls = Arc::new(AtomicUsize::new(0));
                let count = calls.clone();
                let (stop, stopped) = tokio::sync::oneshot::channel();
                let task = tokio::spawn(run_with(
                    args(&home),
                    move |a, _| {
                        count.fetch_add(1, Ordering::SeqCst);
                        let mut command = Command::new("/bin/sh");
                        command.args([
                            "-c",
                            ": > \"$1/tunnel-spawned\"; printf '%s\\n' '{\"event\":\"tunnel\",\"stable\":true,\"url\":\"https://fixture.tunnl.gg\"}'; exec /bin/sleep 30",
                            "fixture-tunnel",
                        ]);
                        command.arg(&a.home);
                        command
                    },
                    async {
                        let _ = stopped.await;
                    },
                ));
                let wanted = if repaired { "connected" } else { "failed" };
                let state = timeout(Duration::from_secs(5), async {
                    loop {
                        if let Ok(bytes) = fs::read(file(&home, STATE_FILE))
                            && let Ok(value) = serde_json::from_slice::<Value>(&bytes)
                            && (value["tunnel"] == wanted
                                || (!repaired && calls.load(Ordering::SeqCst) > 0))
                        {
                            break value;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap();
                let pid = state["host_pid"].as_u64().unwrap() as i32;
                if !repaired {
                    // Outlast several supervisor ticks: no later attempt may follow.
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    assert_eq!(calls.load(Ordering::SeqCst), 0, "{input} {legacy}");
                    assert!(!spawned.exists());
                    assert_eq!(state["reason"], "unsafe_private_path");
                    assert!(state["tunnel_pid"].is_null());
                    assert!(state["public_origin"].is_null());
                } else {
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    assert!(spawned.exists());
                    assert_eq!(state["public_origin"], "https://fixture.tunnl.gg");
                }
                assert_eq!(state["local_hub"], "running");
                assert_eq!(unsafe { libc::kill(pid, 0) }, 0);
                stop.send(()).unwrap();
                assert_eq!(
                    timeout(Duration::from_secs(5), task)
                        .await
                        .unwrap()
                        .unwrap(),
                    0
                );
                assert_ne!(unsafe { libc::kill(pid, 0) }, 0);
                // The next run must not read this run's state.
                fs::remove_file(file(&home, STATE_FILE)).unwrap();
            }
        }
    }
}
