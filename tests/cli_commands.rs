use std::process::Command;

#[test]
fn disabled_message_commands_do_not_open_a_queue() {
    let dir = tempfile::tempdir().unwrap();
    let binary = env!("CARGO_BIN_EXE_999k");
    for name in ["send", "reply"] {
        let result = Command::new(binary)
            .current_dir(dir.path())
            .args([name, "--help"])
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(2));
        let error = String::from_utf8(result.stderr).unwrap();
        assert!(error.contains("unrecognized subcommand"), "{error}");
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn help_keeps_install_and_operations_commands() {
    let dir = tempfile::tempdir().unwrap();
    let binary = env!("CARGO_BIN_EXE_999k");
    let result = Command::new(binary)
        .current_dir(dir.path())
        .arg("--help")
        .output()
        .unwrap();
    assert!(result.status.success());
    let help = String::from_utf8(result.stdout).unwrap();
    assert!(
        !help
            .lines()
            .any(|line| matches!(line.split_whitespace().next(), Some("send" | "reply")))
    );
    for name in [
        "init",
        "discover",
        "setup-muse",
        "run",
        "serve-hub",
        "dot-tunnel-status",
    ] {
        assert!(
            help.lines()
                .any(|line| line.split_whitespace().next() == Some(name))
        );
        assert!(
            Command::new(binary)
                .current_dir(dir.path())
                .args([name, "--help"])
                .output()
                .unwrap()
                .status
                .success()
        );
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn run_loads_only_the_explicit_tunnel_env_file() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join(".env");
    fs::write(&path, "P999K_TUNNEL=bad\n").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let missing_home = dir.path().join("missing-home");
    let run = |args: &[&str], process_mode: &str| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_999k"));
        command.env_clear().env("P999K_TUNNEL", process_mode);
        if process_mode == "external" {
            command.env("P999K_PUBLIC_URL", "https://process.example");
        }
        let output = command
            .current_dir(dir.path())
            .args(["run", "--home"])
            .arg(&missing_home)
            .args(args)
            .output()
            .unwrap();
        let diagnostic = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
        assert_eq!(output.status.code(), Some(1), "{diagnostic}");
        diagnostic
    };
    let home_error = "cloud_runner_owned_or_home_unavailable";
    let unset = |extra: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_999k"))
            .env_clear()
            .env_remove("P999K_TUNNEL")
            .env_remove("P999K_PUBLIC_URL")
            .current_dir(dir.path())
            .args(["run", "--home"])
            .arg(&missing_home)
            .args(extra)
            .output()
            .unwrap();
        let text = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
        assert_eq!(output.status.code(), Some(1), "{text}");
        text
    };
    let default_text = unset(&[]);
    assert!(
        default_text.contains("tunnel_mode_required"),
        "{default_text}"
    );
    assert!(
        default_text.contains("P999K_TUNNEL=external"),
        "{default_text}"
    );
    assert!(!default_text.contains(home_error), "{default_text}");
    assert!(unset(&["--local-only"]).contains(home_error));
    assert!(run(&[], "tunnl").contains(home_error));
    assert!(run(&["--env-file", ".env"], "tunnl").contains("invalid_tunnel_mode"));
    fs::write(&path, "P999K_TUNNEL=external\n").unwrap();
    assert!(
        run(&["--env-file", ".env"], "external").contains("external_tunnel_requires_public_url")
    );

    fs::write(
        &path,
        "P999K_TUNNEL=external\nP999K_PUBLIC_URL=https://p999k.example\n",
    )
    .unwrap();
    assert!(run(&["--env-file", ".env"], "bad").contains(home_error));
    assert!(run(&["--env-file", "nonexistent", "--local-only"], "bad").contains(home_error));
    // A settings file from an older release keeps its variable names.
    for prefix in ["RADIO999K", "PIGEONMQ"] {
        fs::write(&path, format!("{prefix}_TUNNEL=external\n")).unwrap();
        assert!(
            run(&["--env-file", ".env"], "bad").contains("external_tunnel_requires_public_url")
        );
    }
    assert!(!missing_home.exists());
}

#[test]
fn queue_file_flag_is_reverse_scoped_to_codex_queue() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("fixture.sqlite3");
    drop(p_999k::Queue::open(&db).unwrap());
    let command = || {
        let mut c = Command::new(env!("CARGO_BIN_EXE_999k"));
        c.current_dir(dir.path());
        c
    };

    let claim = command()
        .args(["codex-queue", "--db"])
        .arg(&db)
        .args(["--id", "absent", "--sender", "fixture", "claim"])
        .output()
        .unwrap();
    assert!(
        claim.status.success(),
        "{}",
        String::from_utf8_lossy(&claim.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&claim.stdout).trim(), "null");

    for (action, args) in [
        ("init", &["--home", "unused"][..]),
        ("codex-queue", &["--help"][..]),
    ] {
        let rejected = command()
            .arg("--db")
            .arg(&db)
            .arg(action)
            .args(args)
            .output()
            .unwrap();
        assert_eq!(rejected.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&rejected.stderr).contains("unexpected argument '--db'"));
    }
    assert!(!dir.path().join("unused").exists());
}

#[test]
fn hidden_dot_setup_still_denies_without_writing_and_has_no_home_argument() {
    let dir = tempfile::tempdir().unwrap();
    let command = || {
        let mut c = Command::new(env!("CARGO_BIN_EXE_999k"));
        c.current_dir(dir.path()).arg("dot-tunnel-setup");
        c
    };
    let gate = command().output().unwrap();
    assert_eq!(gate.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&gate.stderr).contains("cannot verify Dot access"));
    let rejected = command().args(["--home", "unused"]).output().unwrap();
    assert_eq!(rejected.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("unexpected argument '--home'"));
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn built_in_init_uses_the_default_user_home_and_refuses_unsafe_homes() {
    use std::{
        fs::{self, DirBuilder},
        os::unix::fs::{DirBuilderExt, symlink},
    };
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().join(".999k");
    let directory = fixture.path();
    let init = |home: Option<&str>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_999k"));
        command
            .env_clear()
            .env("HOME", directory)
            .current_dir(directory)
            .args(["init", "cue"]);
        if let Some(home) = home {
            command.args(["--home", home]);
        }
        command.output().unwrap()
    };
    let missing = init(None);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("lifecycle home is missing"));
    assert!(!home.exists());

    DirBuilder::new().mode(0o700).create(&home).unwrap();
    let staged = init(None);
    assert!(staged.status.success(), "{:?}", staged.stderr);
    let staged: serde_json::Value = serde_json::from_slice(&staged.stdout).unwrap();
    assert_eq!(staged["state"], "staged");
    let token_file = std::path::Path::new(staged["token_file"].as_str().unwrap());
    assert!(token_file.starts_with(home.canonicalize().unwrap()));
    assert!(home.join("999k-cloud-queue.sqlite3").is_file());
    let before = fs::read(token_file).unwrap();
    let repeated = init(Some("./.999k/."));
    assert!(repeated.status.success(), "{:?}", repeated.stderr);
    let repeated: serde_json::Value = serde_json::from_slice(&repeated.stdout).unwrap();
    assert_eq!(repeated, staged);

    symlink(&home, directory.join("alias")).unwrap();
    DirBuilder::new()
        .mode(0o755)
        .create(directory.join("shared"))
        .unwrap();
    for spelling in ["alias", "alias/", "alias/.", "shared"] {
        assert!(!init(Some(spelling)).status.success(), "{spelling}");
    }
    assert_eq!(fs::read(token_file).unwrap(), before);
    assert!(!directory.join("Library").exists());
}

#[test]
fn managed_apply_refuses_the_disposable_binary_before_launchd() {
    let fixture = tempfile::tempdir().unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_999k"))
        .env_clear()
        .env("HOME", fixture.path())
        .current_dir(fixture.path())
        .args(["init", "cue", "--apply"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("durable installed executable"));
    assert_eq!(std::fs::read_dir(fixture.path()).unwrap().count(), 0);
}

#[test]
fn home_resolution_prefers_the_canonical_setting_and_preserves_legacy_homes() {
    let sandbox = tempfile::tempdir().unwrap();
    let parent = sandbox.path().canonicalize().unwrap();
    let user = parent.join("home");
    std::fs::create_dir(&user).unwrap();
    let workspace = parent.join("work");
    std::fs::create_dir_all(workspace.join(".local")).unwrap();
    let run = |settings: &[(&str, &std::path::Path)]| {
        let output = Command::new(env!("CARGO_BIN_EXE_999k"))
            .env_clear()
            .env("HOME", &user)
            .envs(settings.iter().copied())
            .current_dir(&workspace)
            .arg("init")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    let legacy = user.join(".pigeonmq");
    let fresh = user.join(".999k");
    let queue = "999k-cloud-queue.sqlite3";
    let old_env = parent.join("old-env");
    let new_env = parent.join("new-env");
    run(&[("PIGEONMQ_HOME", &old_env)]);
    assert!(old_env.join(queue).is_file());
    run(&[("RADIO999K_HOME", &new_env), ("PIGEONMQ_HOME", &old_env)]);
    assert!(new_env.join(queue).is_file());
    let current_env = parent.join("current-env");
    run(&[
        ("P999K_HOME", &current_env),
        ("RADIO999K_HOME", &new_env),
        ("PIGEONMQ_HOME", &old_env),
    ]);
    assert!(current_env.join(queue).is_file());
    run(&[("PIGEONMQ_HOME", &legacy)]);
    run(&[]);
    assert!(legacy.join(queue).is_file());
    assert!(!fresh.exists());
    std::fs::remove_dir_all(&legacy).unwrap();
    let local = workspace.join(".local");
    use std::io::Write as _;
    use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
    std::fs::remove_dir(&local).unwrap();
    let old_queue = "pigeonmq-cloud-queue.sqlite3";
    for (marker, queue) in [
        ("999k-cloud-registration.json", queue),
        (".999k-lifecycle", queue),
        ("999k-cloud-codex-header", queue),
        ("pigeonmq-cloud-registration.json", old_queue),
        (".pigeonmq-lifecycle", old_queue),
        ("pigeonmq-cloud-codex-header", old_queue),
    ] {
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&local)
            .unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(local.join(marker))
            .unwrap()
            .write_all(b"{}")
            .unwrap();
        run(&[]);
        assert!(local.join(queue).is_file());
        assert!(!fresh.exists());
        std::fs::remove_dir_all(&local).unwrap();
    }
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&local)
        .unwrap();
    run(&[]);
    assert!(fresh.join(queue).is_file());
    assert!(!local.join(queue).exists());
}

#[test]
fn pair_offer_prints_origin_and_code_in_piped_orca_session() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::{fs, os::unix::fs::PermissionsExt, process::Stdio};

    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let home = temp.path().join("hub");
    let binary = env!("CARGO_BIN_EXE_999k");
    assert!(
        Command::new(binary)
            .args(["quickstart", "--home"])
            .arg(&home)
            .output()
            .unwrap()
            .status
            .success()
    );
    let registry = home.join("999k-cloud-registration.json");
    let bearer = home.join("fixture.bearer");
    let policy = home.join("999k-cloud-muse-policy.json");
    let token = uuid::Uuid::new_v4().simple().to_string();
    let digest: String = Sha256::digest(&token)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    for (path, contents) in [
        (&registry, json!({"muse":{"mailbox":"muse","revoked":false}}).to_string()),
        (&policy, json!({"principal":"muse","mailbox":"muse","token_sha256":digest, "operations":["read","reply","wait","send"],"enabled":true,"expires_at_ms":i64::MAX,"registration":registry}).to_string()),
        (&home.join("profiles.json"), json!({"profiles":[{"adapter":"muse","route":"/muse/mcp","policy":policy}]}).to_string()),
        (&bearer, token),
    ] {
        fs::write(path, contents).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    assert!(
        Command::new(binary)
            .args(["muse-prepare", "--queue"])
            .arg(home.join("999k-cloud-queue.sqlite3"))
            .arg("--auth-policy")
            .arg(policy)
            .output()
            .unwrap()
            .status
            .success()
    );
    let port = std::net::TcpListener::bind(("127.0.0.1", 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
        .to_string();
    let mut hub = Command::new(binary)
        .args(["serve-hub", "--queue"])
        .arg(home.join("999k-cloud-queue.sqlite3"))
        .arg("--profiles-file")
        .arg(home.join("profiles.json"))
        .args(["--port", &port, "--seconds", "15", "--stdio-socket"])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    for _ in 0..200 {
        if home.join("stdio-mcp.json").exists() || hub.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    let output = Command::new(binary)
        .args([
            "pair",
            "offer",
            "muse",
            "--origin",
            "https://pairing-fixture.example.invalid",
            "--home",
        ])
        .arg(home)
        .arg("--bearer-file")
        .arg(bearer)
        .env("ORCA_AGENT_SESSION_ID", "fixture")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .output()
        .unwrap();
    let _ = hub.kill();
    hub.wait().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout
            .lines()
            .any(|line| line == "HTTPS hub origin: https://pairing-fixture.example.invalid")
    );
    let code = stdout
        .lines()
        .find_map(|line| line.strip_prefix("Pairing code: "))
        .unwrap();
    assert_eq!(URL_SAFE_NO_PAD.decode(code).unwrap().len(), 32);
}

#[cfg(target_os = "macos")]
#[test]
fn hosted_reservation_requires_cloudflared_before_enrollment() {
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().join("hub");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_999k"))
        .args(["init", "--reserve-address", "--home"])
        .arg(&home)
        .env("HOME", fixture.path())
        .env("PATH", fixture.path())
        .env(
            "RADIO999K_REGISTRATION_URL",
            "https://registration.example.invalid",
        )
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Install cloudflared first"));
    assert!(!home.join("hosted-enrollment.json").exists());
}

#[test]
fn orca_panel_commands_parse_with_cli() {
    let manifest_root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let setup_ts = std::fs::read_to_string(manifest_root.join("plugins/p-999k/setup.ts")).unwrap();
    assert!(setup_ts.contains("const hostedPeers = ['dot', ...pairingPeers]"));
    assert!(setup_ts.contains("action === 'status'"));
    assert!(setup_ts.contains("action === 'upgrade'"));

    let binary = env!("CARGO_BIN_EXE_999k");
    let check_help = |args: &[&str], flags: &[&str]| {
        let out = Command::new(binary).args(args).output().unwrap();
        assert!(out.status.success(), "{args:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        for flag in flags {
            assert!(stdout.contains(flag), "missing {flag} in {args:?}");
        }
    };
    check_help(
        &["init", "--help"],
        &[
            "--orca",
            "--orca-peer",
            "--orca-reserve-address",
            "--reserve-address",
        ],
    );
    check_help(&["pair", "offer", "--help"], &["<PEER>"]);
    check_help(&["doctor", "--help"], &["--probe-public"]);

    let fixture = tempfile::tempdir().unwrap();
    for args in [
        &["init", "--orca", "--home"][..],
        &["init", "--reserve-address", "--home"][..],
        &[
            "init",
            "--orca",
            "--orca-peer",
            "dot",
            "--orca-reserve-address",
            "--home",
        ][..],
        &[
            "init",
            "--orca",
            "--orca-peer",
            "cue",
            "--orca-reserve-address",
            "--home",
        ][..],
        &[
            "init",
            "--orca",
            "--orca-peer",
            "instinct",
            "--orca-reserve-address",
            "--home",
        ][..],
        &[
            "init",
            "--orca",
            "--orca-peer",
            "muse",
            "--orca-reserve-address",
            "--home",
        ][..],
        &[
            "init",
            "--orca",
            "--orca-peer",
            "grok-bot",
            "--orca-reserve-address",
            "--home",
        ][..],
        &["pair", "offer", "cue", "--home"][..],
        &["doctor", "--probe-public", "--home"][..],
    ] {
        let out = Command::new(binary)
            .args(args)
            .arg(fixture.path().join("hub"))
            .env("HOME", fixture.path())
            .env("PATH", fixture.path())
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        // Clap argument/parse errors exit 2; any panel-emitted command must parse cleanly (not exit 2).
        assert_ne!(
            out.status.code(),
            Some(2),
            "CLI rejected panel command shape {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[test]
fn a_fresh_home_holds_no_old_name() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("hub");
    for args in [&["quickstart"][..], &["init", "cue", "--operational"]] {
        let output = Command::new(env!("CARGO_BIN_EXE_999k"))
            .env_clear()
            .env("HOME", dir.path())
            .args(args)
            .arg("--home")
            .arg(&home)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let text = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
        assert!(!text.to_lowercase().contains("pigeon"), "{text}");
    }
    // A replaced mailbox writes a storage identity into the queue.
    let queue = home.join("999k-cloud-queue.sqlite3");
    p_999k::mailbox_generation::retire(&queue, "cue").unwrap();
    p_999k::mailbox_generation::reactivate(&queue, "cue").unwrap();
    let mut pending = vec![dir.path().to_path_buf()];
    let mut files = 0;
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let mut text = path.file_name().unwrap().to_str().unwrap().to_owned();
            if path.is_dir() {
                pending.push(path);
            } else {
                files += 1;
                text.push_str(&String::from_utf8_lossy(&std::fs::read(&path).unwrap()));
            }
            let text = text.to_lowercase();
            for old in ["pigeon", "radio999k", "pmq"] {
                assert!(!text.contains(old), "{old} in a fresh home");
            }
        }
    }
    assert!(files > 4);
}
