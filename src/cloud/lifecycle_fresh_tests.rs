use super::*;
use crate::lifecycle_service::HUB_LABEL;
use std::{cell::RefCell, collections::BTreeSet, os::unix::fs::PermissionsExt};

#[derive(Default)]
struct FakeLaunchctl {
    loaded: RefCell<BTreeSet<String>>,
    changes: RefCell<Vec<(String, bool)>>,
    fail_relay_bootout_once: std::cell::Cell<bool>,
}

impl LaunchControl for FakeLaunchctl {
    fn loaded(&self, label: &str, _expected_plist: &Path) -> io::Result<bool> {
        Ok(self.loaded.borrow().contains(label))
    }

    // The sender mailboxes answer on the private socket only, so a loopback
    // probe of either route would time out on a real hub.
    fn hub_ready(&self, _: &Path, _: u16, routes: &[String], _: bool) -> io::Result<Vec<String>> {
        if routes
            .iter()
            .any(|route| matches!(route.as_str(), "/project-cli/mcp" | "/orca-relay/mcp"))
        {
            return Err(error("loopback probe of a private sender route"));
        }
        Ok(Vec::new())
    }

    fn bootstrap(&self, path: &Path) -> io::Result<()> {
        let label = path.file_stem().unwrap().to_str().unwrap();
        assert!(path.is_file());
        assert!(self.loaded.borrow_mut().insert(label.into()));
        self.changes.borrow_mut().push((label.into(), true));
        Ok(())
    }

    fn bootout(&self, label: &str) -> io::Result<()> {
        if label == RELAY_LABEL && self.fail_relay_bootout_once.replace(false) {
            return Err(error("interrupted relay removal"));
        }
        assert!(self.loaded.borrow_mut().remove(label));
        self.changes.borrow_mut().push((label.into(), false));
        Ok(())
    }
}

fn relay_changes(launch: &FakeLaunchctl) -> Vec<bool> {
    launch
        .changes
        .borrow()
        .iter()
        .filter_map(|(label, start)| (label == RELAY_LABEL).then_some(*start))
        .collect()
}

fn fresh_options<'a>(
    email_recipient: Option<&'a str>,
    relay_command: Option<&'a Path>,
) -> Options<'a> {
    Options {
        profiles_file: None,
        manual_wake: false,
        email_recipient,
        relay_command,
        port: None,
        local_stdio: false,
        apply: false,
    }
}

fn staged_token(result: &Value) -> (PathBuf, String) {
    let path = PathBuf::from(result["token_file"].as_str().unwrap());
    let token = fs::read_to_string(&path).unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(token.len(), 64);
    assert!(!result.to_string().contains(&token));
    (path, token)
}

fn state(home: &Path) -> Registry {
    read_json(&home.join(DIRECTORY).join(STATE)).unwrap()
}

fn mailbox(home: &Path, name: &str) -> crate::codex_mcp::Profile {
    let registry = state(home);
    let profile = &registry.profiles[name];
    assert_eq!(profile.phase, Phase::Active);
    let binding = profile.binding(name, &registry.registration).unwrap();
    binding.mailbox(&home.join(QUEUE)).unwrap()
}

fn tool(
    profile: &crate::codex_mcp::Profile,
    token: &str,
    name: &str,
    arguments: Value,
) -> Result<Value, u16> {
    let request = json!({
        "jsonrpc":"2.0",
        "id":1,
        "method":"tools/call",
        "params":{"name":name,"arguments":arguments}
    });
    let response = profile
        .dispatch(
            &[format!("Bearer {token}").into_bytes()],
            &serde_json::to_vec(&request).unwrap(),
        )
        .map_err(|(status, _)| status)?
        .unwrap();
    if response["result"]["isError"] == true || response["error"].is_object() {
        return Err(200);
    }
    Ok(serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap())
}

#[test]
fn hosted_dot_writes_private_access_and_events_for_the_active_profile() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let home = root.join("home");
    let launch = FakeLaunchctl::default();
    let jobs = Jobs {
        service: &launch,
        directory: &root.join("LaunchAgents"),
        executable: &std::env::current_exe().unwrap(),
        installation: None,
    };
    orca_sender_file_with(&home, |home, name, options| {
        init_selected(home, name, options, Some(&jobs), false)
    })
    .unwrap();
    init_selected(&home, "dot", &orca_options(), Some(&jobs), true).unwrap();
    let resolver = root.join("999k-dot-resolve");
    fs::write(&resolver, b"#!/bin/sh\nexit 1\n").unwrap();
    fs::set_permissions(&resolver, fs::Permissions::from_mode(0o700)).unwrap();
    let oauth = crate::hosted_registration::HostedDotOauth {
        issuer: "https://fixture.cloudflareaccess.com".into(),
        audience: "a".repeat(64),
    };
    let origin = "https://hub.example.test";
    let access = home.join("cloudflare-access.json");
    let ingress = home.join("orca-ingress.json");
    let profile = active_dot_profile(&home).unwrap();
    assert_ne!(profile.policy.parent(), Some(home.as_path()));
    assert_eq!(
        hosted_dot_bearer_file(&home).unwrap(),
        profile.token_file.unwrap()
    );
    let error =
        configure_hosted_dot(&home, origin, &oauth, None, |_, _| unreachable!()).unwrap_err();
    assert!(error.contains("--orca-dot-email"));
    assert!(!access.exists() && !ingress.exists());

    let codex = json!({"audience":"b".repeat(64),"bearer_file":"codex-token"});
    let original = json!({"issuer":oauth.issuer,"email":"owner@example.test","codex":codex});
    write_json(&access, &original).unwrap();
    write_json(&ingress, &json!({"cue":"https://cue.example.test/cue/mcp"})).unwrap();
    let error = configure_hosted_dot(
        &home,
        origin,
        &oauth,
        Some("other@example.test"),
        |_, _| unreachable!(),
    )
    .unwrap_err();
    assert!(error.contains("conflicts"));
    assert_eq!(read_json::<Value>(&access).unwrap(), original);
    // Interrupt setup between publishing the endpoint and updating the hub.
    let interrupted =
        crate::orca_onboard::configure_hosted_dot(&home, origin, &oauth, None, || {
            Err(std::io::Error::other("interrupted"))
        });
    assert!(interrupted.is_err());
    assert_eq!(read_json::<Value>(&access).unwrap(), original);
    assert_eq!(
        read_json::<Value>(&ingress).unwrap()["dot"],
        format!("{origin}/dot/mcp")
    );
    assert!(!home.join(DIRECTORY).join(DOT_RELOAD_PENDING).exists());
    configure_hosted_dot(&home, origin, &oauth, None, |_, _| Some(resolver.clone())).unwrap();
    let value: Value = read_json(&access).unwrap();
    assert_eq!(value["codex"], codex);
    assert_eq!(value["email"], "owner@example.test");
    assert_eq!(
        value["dot"],
        json!({"audience":oauth.audience,"bearer_file":HOSTED_DOT_BEARER})
    );
    assert_eq!(
        access.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        read_json::<Value>(&ingress).unwrap(),
        json!({"cue":"https://cue.example.test/cue/mcp","dot":"https://hub.example.test/dot/mcp"})
    );
    let policy: Value = read_json(&profile.policy).unwrap();
    assert_eq!(
        policy["events"],
        json!({"callback_hosts":["connectors.api.openai.com"],"resolver":resolver})
    );
    assert!(
        p_999k::dot_profile::check_with_generation(
            &home.join(QUEUE),
            &profile.policy,
            false,
            profile.generation.as_deref(),
        )
        .unwrap()
        .is_some()
    );
    let pending = home.join(DIRECTORY).join(DOT_RELOAD_PENDING);
    fs::remove_file(&pending).unwrap();
    write_json(&ingress, &json!({"cue":"https://cue.example.test/cue/mcp"})).unwrap();
    configure_hosted_dot(&home, origin, &oauth, None, |_, _| unreachable!()).unwrap();
    assert!(!pending.exists());
    assert_eq!(
        read_json::<Value>(&ingress).unwrap()["dot"],
        format!("{origin}/dot/mcp")
    );
    assert_eq!(read_json::<Value>(&profile.policy).unwrap(), policy);
}

#[test]
fn fresh_install_keeps_one_relay_and_reinit_fences_old_mail_in_real_mcp_handlers() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let home = root.join("home");
    mkdir_private(&home).unwrap();
    let location = root.join("LaunchAgents");
    let executable = std::env::current_exe().unwrap().canonicalize().unwrap();
    let launch = FakeLaunchctl::default();
    let jobs = Jobs {
        service: &launch,
        directory: &location,
        executable: &executable,
        installation: None,
    };
    let command = root.join("relay-command");
    fs::write(&command, b"#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&command, fs::Permissions::from_mode(0o700)).unwrap();

    let queue = home.join(QUEUE);
    let hub_plist = location.join(format!("{HUB_LABEL}.plist"));
    let relay_plist = location.join(format!("{RELAY_LABEL}.plist"));
    let relay_config_path = home.join(DIRECTORY).join(RELAY_CONFIG);
    let cue_destination = "cue-fixture@example.invalid";
    let instinct_destination = "instinct-fixture@example.invalid";
    assert!(!queue.exists());

    let cue_options = fresh_options(Some(cue_destination), Some(&command));
    let cue = init_with(&home, "cue", &cue_options, None).unwrap();
    assert_eq!(cue["state"], "staged");
    let (cue_token_path, cue_token) = staged_token(&cue);
    assert_eq!(
        staged_token(&init_with(&home, "cue", &cue_options, None).unwrap()),
        (cue_token_path.clone(), cue_token.clone())
    );
    assert!(launch.changes.borrow().is_empty());
    assert!(!hub_plist.exists() && !relay_plist.exists() && !relay_config_path.exists());

    let mut cue_apply = cue_options;
    cue_apply.apply = true;
    assert_eq!(
        init_with(&home, "cue", &cue_apply, Some(&jobs)).unwrap()["state"],
        "active"
    );
    let saved_hub = fs::read(&hub_plist).unwrap();
    let saved_relay = fs::read(&relay_plist).unwrap();
    assert_eq!(relay_changes(&launch), vec![true]);
    let original_config: RelayConfig = read_json(&relay_config_path).unwrap();
    assert_eq!(original_config.len(), 1);
    assert_eq!(original_config["cue"].recipient, cue_destination);
    assert!(!String::from_utf8_lossy(&saved_relay).contains(cue_destination));
    assert_eq!(
        fs::metadata(&relay_config_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    let first_active = state(&home);
    let initial_registration = fs::read(&first_active.registration).unwrap();
    let initial_state = fs::read(home.join(DIRECTORY).join(STATE)).unwrap();
    let changes = launch.changes.borrow().len();
    assert_eq!(
        staged_token(&init_with(&home, "cue", &cue_apply, Some(&jobs)).unwrap()),
        (cue_token_path, cue_token.clone())
    );
    assert_eq!(launch.changes.borrow().len(), changes);
    assert_eq!(
        fs::read(&first_active.registration).unwrap(),
        initial_registration
    );
    assert_eq!(
        fs::read(home.join(DIRECTORY).join(STATE)).unwrap(),
        initial_state
    );
    assert!(
        init_with(
            &home,
            "cue",
            &fresh_options(Some("different@example.invalid"), None),
            None,
        )
        .is_err()
    );
    assert_eq!(fs::read(&relay_plist).unwrap(), saved_relay);

    let mut instinct_options = fresh_options(Some(instinct_destination), None);
    let instinct = init_with(&home, "instinct", &instinct_options, None).unwrap();
    assert_eq!(instinct["state"], "staged");
    assert_eq!(launch.changes.borrow().len(), changes);
    let (_, instinct_token) = staged_token(&instinct);
    instinct_options.apply = true;
    assert_eq!(
        init_with(&home, "instinct", &instinct_options, Some(&jobs)).unwrap()["state"],
        "active"
    );
    let both: RelayConfig = read_json(&relay_config_path).unwrap();
    assert_eq!(both["cue"], original_config["cue"]);
    assert_eq!(both["instinct"].recipient, instinct_destination);
    assert!(!String::from_utf8_lossy(&saved_relay).contains(instinct_destination));
    assert_eq!(fs::read(&relay_plist).unwrap(), saved_relay);
    assert_eq!(fs::read(&hub_plist).unwrap(), saved_hub);
    assert_eq!(relay_changes(&launch), vec![true]);

    let cue_profile = mailbox(&home, "cue");
    let instinct_profile = mailbox(&home, "instinct");
    let send = json!({
        "recipient":"cue",
        "body":"synthetic original",
        "idempotency_key":"same-key-across-generations"
    });
    let original = tool(
        &instinct_profile,
        &instinct_token,
        "p-999k_send",
        send.clone(),
    )
    .unwrap();
    let original_id = original["message"]["id"].as_str().unwrap();
    let observed = tool(
        &cue_profile,
        &cue_token,
        "p-999k_read",
        json!({"message_id":original_id}),
    )
    .unwrap();
    assert_eq!(observed["envelope"]["body"], "synthetic original");
    let answer = tool(
        &cue_profile,
        &cue_token,
        "p-999k_reply",
        json!({"message_id":original_id,"body":"synthetic terminal"}),
    )
    .unwrap();
    let answer_id = answer["reply_id"].as_str().unwrap();
    let terminal = tool(
        &instinct_profile,
        &instinct_token,
        "p-999k_read",
        json!({"message_id":answer_id}),
    )
    .unwrap();
    assert_eq!(terminal["envelope"]["body"], "synthetic terminal");
    assert_eq!(
        tool(
            &instinct_profile,
            &instinct_token,
            "p-999k_confirm_terminal",
            json!({"message_id":answer_id}),
        )
        .unwrap()["state"],
        "acknowledged"
    );

    assert_eq!(
        remove_with(&home, "cue", None).unwrap()["state"],
        "remove_pending"
    );
    assert_eq!(relay_changes(&launch), vec![true]);
    assert_eq!(
        remove_with(&home, "cue", Some(&jobs)).unwrap()["state"],
        "retired"
    );
    let one: RelayConfig = read_json(&relay_config_path).unwrap();
    assert_eq!(
        one.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["instinct"]
    );
    assert_eq!(one["instinct"], both["instinct"]);
    assert_eq!(fs::read(&relay_plist).unwrap(), saved_relay);
    assert_eq!(relay_changes(&launch), vec![true]);
    assert!(
        tool(
            &cue_profile,
            &cue_token,
            "p-999k_read",
            json!({"message_id":original_id}),
        )
        .is_err()
    );

    let replacement = init_with(&home, "cue", &fresh_options(None, None), None).unwrap();
    let (_, new_cue_token) = staged_token(&replacement);
    assert_ne!(cue_token, new_cue_token);
    let mut new_apply = fresh_options(None, None);
    new_apply.apply = true;
    assert_eq!(
        init_with(&home, "cue", &new_apply, Some(&jobs)).unwrap()["state"],
        "active"
    );
    let current_cue = mailbox(&home, "cue");
    assert_eq!(
        tool(
            &current_cue,
            &cue_token,
            "p-999k_read",
            json!({"message_id":original_id}),
        ),
        Err(401)
    );
    for name in ["p-999k_read", "p-999k_reply", "p-999k_confirm_terminal"] {
        let args = if name == "p-999k_reply" {
            json!({"message_id":original_id,"body":"must be rejected"})
        } else {
            json!({"message_id":original_id})
        };
        assert!(tool(&current_cue, &new_cue_token, name, args).is_err());
    }
    assert_eq!(
        tool(
            &current_cue,
            &new_cue_token,
            "p-999k_inbox",
            json!({"scope":"all","query":"synthetic"}),
        )
        .unwrap()["messages"],
        json!([])
    );
    assert_eq!(
        tool(
            &current_cue,
            &new_cue_token,
            "p-999k_read_thread",
            json!({"conversation_id":original_id}),
        )
        .unwrap()["messages"],
        json!([])
    );
    assert_eq!(
        tool(
            &current_cue,
            &new_cue_token,
            "p-999k_wait",
            json!({"timeout_ms":0})
        )
        .unwrap()["message"],
        Value::Null
    );
    let next = tool(&instinct_profile, &instinct_token, "p-999k_send", send).unwrap();
    let next_id = next["message"]["id"].as_str().unwrap();
    assert_ne!(next_id, original_id);
    assert_eq!(
        tool(
            &current_cue,
            &new_cue_token,
            "p-999k_read",
            json!({"message_id":next_id})
        )
        .unwrap()["id"],
        next_id
    );
    let retained: i64 = Connection::open(&queue)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM messages WHERE id IN (?1,?2) AND acknowledged_at_ms IS NOT NULL",
            [original_id, answer_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(retained, 2);

    assert_eq!(
        remove_with(&home, "instinct", Some(&jobs)).unwrap()["state"],
        "retired"
    );
    assert_eq!(relay_changes(&launch), vec![true, false]);
    assert_eq!(fs::read(&hub_plist).unwrap(), saved_hub);
    assert!(launch.loaded.borrow().contains(HUB_LABEL));
    assert!(!relay_plist.exists());
    assert!(
        read_json::<RelayConfig>(&relay_config_path)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn orca_fresh_home_resumes_after_partial_activation_with_sender_only() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    let launch = FakeLaunchctl::default();
    let directory = root.path().join("LaunchAgents");
    let binary = std::env::current_exe().unwrap();
    let jobs = Jobs {
        service: &launch,
        directory: &directory,
        executable: &binary,
        installation: None,
    };
    mkdir_private(&home).unwrap();
    write_json(&home.join(".orca-first-install-pending"), &1u8).unwrap();
    File::create(home.join(QUEUE)).unwrap();
    fs::set_permissions(home.join(QUEUE), fs::Permissions::from_mode(0o600)).unwrap();
    let result = orca_sender_file_with(&home, |home, name, options| {
        assert_eq!(name, "project-cli");
        init_with(home, name, options, Some(&jobs))?;
        Err(error("simulated interruption"))
    });
    assert_eq!(result.unwrap_err().to_string(), "simulated interruption");
    let interrupted = sender_token(&home, "project-cli");
    let file = orca_sender_file_with(&home, |home, name, options| {
        init_with(home, name, options, Some(&jobs))
    })
    .unwrap();
    assert_eq!(sender_token(&home, "project-cli"), interrupted);
    let relay = sender_token(&home, "orca-relay");
    assert_eq!(fs::read_to_string(&file).unwrap(), relay);
    let owner = mailbox(&home, "orca-relay");
    let catalog = tool(&owner, &relay, "p-999k_recipients", json!({})).unwrap();
    assert_eq!(catalog["recipients"], json!([]));
    let registry = state(&home);
    assert_eq!(registry.profiles.len(), 2);
    for name in SENDER_NAMES {
        assert_eq!(registry.profiles[name].phase, Phase::Active);
    }
    assert!(registry.local_stdio);
    assert_eq!(
        file,
        orca_sender_file_with(&home, |_, _, _| panic!("repeated activation")).unwrap()
    );
    let existing = root.path().join("existing");
    mkdir_private(&existing).unwrap();
    fs::write(existing.join("operator-file"), b"keep").unwrap();
    assert!(orca_sender_file_with(&existing, |_, _, _| panic!("adopted unknown home")).is_err());
    assert_eq!(fs::read_dir(existing).unwrap().count(), 1);
}

#[test]
fn orca_bootstraps_after_address_only_reservation() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    mkdir_private(&home).unwrap();
    let id = uuid::Uuid::new_v4();
    crate::hosted_enrollment::stage_unix_fixture(&home, id, 54843, &[]);
    let launch = FakeLaunchctl::default();
    let directory = root.path().join("LaunchAgents");
    let binary = std::env::current_exe().unwrap();
    let jobs = Jobs {
        service: &launch,
        directory: &directory,
        executable: &binary,
        installation: None,
    };
    setup_hosted_email(&home, id, &jobs);
    let path = home.join(DIRECTORY).join(RELAY_CONFIG);
    let original: RelayConfig = read_json(&path).unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let command = root.path().canonicalize().unwrap().join("private-relay");
    fs::write(&command, b"#!/bin/sh\nexit 99\n").unwrap();
    fs::set_permissions(&command, fs::Permissions::from_mode(0o700)).unwrap();
    let switch = Options {
        relay_command: Some(&command),
        email_recipient: Some("test@bot.cue.im"),
        ..orca_options()
    };
    let before = state(&home);
    assert!(init_selected(&home, "cue", &switch, Some(&jobs), true).is_err());
    assert!(state(&home) == before);
    let manual = Options {
        manual_wake: true,
        ..orca_options()
    };
    launch.changes.borrow_mut().clear();
    for peer in ["cue", "instinct"] {
        for _ in 0..2 {
            init_selected(&home, peer, &manual, Some(&jobs), true).unwrap();
            assert_eq!(
                managed_wake(&home, peer).unwrap(),
                Some(ManagedWake::Manual)
            );
            assert!(!has_email_recipient(&home, peer).unwrap());
            assert!(state(&home).profiles[peer].relay_after.is_none());
            let targets: RelayConfig = read_json(&path).unwrap();
            assert!(!targets.contains_key(peer));
            if peer == "cue" {
                assert_eq!(targets["instinct"], original["instinct"]);
                assert!(launch.changes.borrow().is_empty());
            } else {
                assert!(targets.is_empty());
                assert_eq!(*launch.changes.borrow(), [(RELAY_LABEL.into(), false)]);
            }
        }
    }
    init_selected(&home, "cue", &switch, Some(&jobs), true).unwrap();
    assert_eq!(state(&home).relay_command.as_ref(), Some(&command));
    let plist = fs::read_to_string(directory.join(format!("{RELAY_LABEL}.plist"))).unwrap();
    assert!(plist.contains("--command"));
}

#[test]
fn losing_hosted_mail_support_does_not_block_siblings_or_opt_out() {
    check_provider_loss(None);
}

#[test]
fn losing_local_mail_command_does_not_block_siblings_or_opt_out() {
    let install = tempfile::tempdir().unwrap();
    fs::set_permissions(install.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let command = install.path().canonicalize().unwrap().join("relay");
    fs::write(&command, b"#!/bin/sh\nexit 99\n").unwrap();
    fs::set_permissions(&command, fs::Permissions::from_mode(0o700)).unwrap();
    check_provider_loss(Some(&command));
}

fn check_provider_loss(command: Option<&Path>) {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    mkdir_private(&home).unwrap();
    let id = uuid::Uuid::new_v4();
    crate::hosted_enrollment::stage_unix_fixture(&home, id, DEFAULT_PORT, &[]);
    let launch = FakeLaunchctl::default();
    let jobs = Jobs {
        service: &launch,
        directory: &root.path().join("LaunchAgents"),
        executable: &std::env::current_exe().unwrap(),
        installation: Some(&InstallPaths {
            home: root.path().to_owned(),
            temporary: vec![],
        }),
    };
    let email = Options {
        email_recipient: Some("fixture@example.invalid"),
        relay_command: command,
        ..orca_options()
    };
    orca_sender_file_with(&home, |home, name, options| {
        init_with(home, name, options, Some(&jobs))
    })
    .unwrap();
    init_selected(&home, "cue", &email, Some(&jobs), true).unwrap();
    init_selected(&home, "instinct", &email, Some(&jobs), true).unwrap();
    assert_eq!(
        managed_wake(&home, "instinct").unwrap(),
        Some(ManagedWake::Email)
    );
    launch.bootout(RELAY_LABEL).unwrap();
    if let Some(path) = command {
        fs::remove_file(path).unwrap();
    } else {
        crate::hosted_connector::save_connection(
            &home,
            "https://u-fixture.example.test",
            &id.to_string(),
            Some(false),
        )
        .unwrap();
    }
    launch.changes.borrow_mut().clear();
    init_selected(&home, "muse", &orca_options(), Some(&jobs), true).unwrap();
    let manual = Options {
        manual_wake: true,
        ..orca_options()
    };
    init_selected(&home, "cue", &manual, Some(&jobs), true).unwrap();
    let targets: RelayConfig = read_json(&home.join(DIRECTORY).join(RELAY_CONFIG)).unwrap();
    assert_eq!(targets.keys().collect::<Vec<_>>(), ["instinct"]);
    assert_eq!(
        managed_wake(&home, "instinct").unwrap(),
        Some(ManagedWake::NoProvider)
    );
    let retry = Options {
        relay_command: None,
        ..email
    };
    assert!(init_selected(&home, "cue", &retry, Some(&jobs), true).is_err());
    assert!(relay_changes(&launch).is_empty());
}

#[test]
fn manual_wake_retry_removes_only_the_owned_hosted_relay() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    mkdir_private(&home).unwrap();
    let launch = FakeLaunchctl::default();
    let jobs = Jobs {
        service: &launch,
        directory: &root.path().join("LaunchAgents"),
        executable: &std::env::current_exe().unwrap(),
        installation: None,
    };
    init_with(&home, "cue", &orca_options(), Some(&jobs)).unwrap();
    crate::hosted_enrollment::stage_unix_fixture(&home, uuid::Uuid::new_v4(), DEFAULT_PORT, &[]);
    let email = Options {
        email_recipient: Some("cue@example.invalid"),
        ..orca_options()
    };
    init_selected(&home, "cue", &email, Some(&jobs), true).unwrap();
    let manual = Options {
        manual_wake: true,
        ..orca_options()
    };
    let retry = || init_selected(&home, "cue", &manual, Some(&jobs), true);
    launch.changes.borrow_mut().clear();
    launch.fail_relay_bootout_once.set(true);
    assert_eq!(
        retry().unwrap_err().to_string(),
        "interrupted relay removal"
    );
    assert_eq!(
        managed_wake(&home, "cue").unwrap(),
        Some(ManagedWake::Manual)
    );
    let targets: RelayConfig = read_json(&home.join(DIRECTORY).join(RELAY_CONFIG)).unwrap();
    assert!(targets.is_empty());

    let path = jobs.directory.join(format!("{RELAY_LABEL}.plist"));
    let owned = fs::read_to_string(&path).unwrap();
    let foreign = owned.replace("--hosted-enrollment", "--command");
    fs::write(&path, &foreign).unwrap();
    assert!(retry().is_err());
    assert_eq!(fs::read_to_string(&path).unwrap(), foreign);
    assert!(launch.changes.borrow().is_empty());

    fs::write(&path, owned).unwrap();
    retry().unwrap();
    retry().unwrap();
    assert_eq!(*launch.changes.borrow(), [(RELAY_LABEL.into(), false)]);
    assert!(!path.exists());
}

#[test]
fn orca_adds_only_selected_peers_and_reuses_credentials_on_retry() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    let launch = FakeLaunchctl::default();
    let directory = root.path().join("LaunchAgents");
    let binary = std::env::current_exe().unwrap();
    let jobs = Jobs {
        service: &launch,
        directory: &directory,
        executable: &binary,
        installation: None,
    };
    mkdir_private(&home).unwrap();
    let select = |name| init_selected(&home, name, &orca_options(), Some(&jobs), true);
    assert!(select("cue").is_err());
    assert_eq!(fs::read_dir(&home).unwrap().count(), 0);

    let sender_file = orca_sender_file_with(&home, |home, name, options| {
        init_with(home, name, options, Some(&jobs))
    })
    .unwrap();
    let sender = fs::read_to_string(&sender_file).unwrap();
    let mut peers = BTreeSet::new();
    assert!(select("codex-cloud").is_err());
    assert!(select("project-cli").is_err());
    for name in ["dot", "instinct", "cue", "muse", "grok-bot"] {
        let selected = select(name).unwrap();
        assert_eq!(selected["state"], "active");
        let (file, token) = staged_token(&selected);
        assert_ne!(token, sender);
        let added = state(&home);
        peers.insert(name);
        assert_eq!(added.profiles.len(), peers.len() + SENDER_NAMES.len());
        assert_eq!(added.profiles[name].phase, Phase::Active);
        assert_eq!(
            tool(
                &mailbox(&home, "orca-relay"),
                &sender,
                "p-999k_recipients",
                json!({}),
            )
            .unwrap()["recipients"],
            json!(peers)
        );

        let change_count = launch.changes.borrow().len();
        let repeated = select(name).unwrap();
        assert_eq!(staged_token(&repeated), (file, token));
        assert_eq!(launch.changes.borrow().len(), change_count);
    }
}

#[test]
fn orca_preserves_preexisting_and_revoked_peer_settings() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    let launch = FakeLaunchctl::default();
    let directory = root.path().join("LaunchAgents");
    let binary = std::env::current_exe().unwrap();
    let jobs = Jobs {
        service: &launch,
        directory: &directory,
        executable: &binary,
        installation: None,
    };
    orca_sender_file_with(&home, |home, name, options| {
        init_with(home, name, options, Some(&jobs))
    })
    .unwrap();
    let select = |name| init_selected(&home, name, &orca_options(), Some(&jobs), true);
    let muse_policy = home.join(catalog::http_by_id("muse").unwrap().policy_file);
    write_json(&muse_policy, &json!({"operator_owned":true})).unwrap();
    let previous_policy = fs::read(&muse_policy).unwrap();
    let active = state(&home);
    let mut registration = registration_data(&active.registration).unwrap();
    registration["dot"] = json!({"mailbox":"dot","revoked":true});
    registration["instinct"] = json!({"mailbox":"instinct","revoked":false});
    write_json(&active.registration, &registration).unwrap();
    let previous_registration = fs::read(&active.registration).unwrap();
    let change_count = launch.changes.borrow().len();

    for name in ["muse", "dot", "instinct"] {
        assert!(select(name).is_err());
        assert!(!state(&home).profiles.contains_key(name));
    }
    assert_eq!(fs::read(muse_policy).unwrap(), previous_policy);
    assert_eq!(
        fs::read(active.registration).unwrap(),
        previous_registration
    );
    assert_eq!(launch.changes.borrow().len(), change_count);
}

#[test]
fn orca_adds_email_to_an_active_peer_without_restarting_the_hub_or_backfilling() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    let launch = FakeLaunchctl::default();
    let directory = root.path().join("LaunchAgents");
    let binary = std::env::current_exe().unwrap();
    let jobs = Jobs {
        service: &launch,
        directory: &directory,
        executable: &binary,
        installation: None,
    };
    let sender_file = orca_sender_file_with(&home, |home, name, options| {
        init_with(home, name, options, Some(&jobs))
    })
    .unwrap();
    let sender = fs::read_to_string(sender_file).unwrap();
    let active = init_selected(&home, "cue", &orca_options(), Some(&jobs), true).unwrap();
    let original_credential = staged_token(&active);
    let prior = state(&home);
    let registry = fs::read(&prior.registration).unwrap();
    let policy = fs::read(&prior.profiles["cue"].policy).unwrap();
    tool(&mailbox(&home, "orca-relay"), &sender, "p-999k_send",
        json!({"recipient":"cue","body":"synthetic pre-opt-in message","idempotency_key":"before-relay"})).unwrap();
    let boundary = high_water(&home.join(QUEUE)).unwrap();

    let relay = home.join("fixture-relay");
    fs::write(&relay, b"#!/bin/sh\nexit 1\n").unwrap();
    fs::set_permissions(&relay, fs::Permissions::from_mode(0o700)).unwrap();
    let options = Options {
        email_recipient: Some("cue-fixture@example.test"),
        relay_command: Some(&relay),
        ..orca_options()
    };
    launch.changes.borrow_mut().clear();
    let applied = init_selected(&home, "cue", &options, Some(&jobs), true).unwrap();
    assert_eq!(
        state(&home).profiles["cue"].email_recipient.as_deref(),
        options.email_recipient
    );
    assert!(has_email_recipient(&home, "cue").unwrap());
    assert_eq!(staged_token(&applied), original_credential);
    assert_eq!(fs::read(&prior.registration).unwrap(), registry);
    assert_eq!(fs::read(&prior.profiles["cue"].policy).unwrap(), policy);
    let config_path = home.join(DIRECTORY).join(RELAY_CONFIG);
    let mut targets: RelayConfig = read_json(&config_path).unwrap();
    assert_eq!(targets.len(), 1);
    assert_eq!(targets["cue"].after, boundary);
    assert_eq!(*launch.changes.borrow(), [(RELAY_LABEL.into(), true)]);
    tool(&mailbox(&home, "orca-relay"), &sender, "p-999k_send",
        json!({"recipient":"cue","body":"synthetic post-opt-in message","idempotency_key":"after-relay"})).unwrap();
    init_selected(&home, "cue", &options, Some(&jobs), true).unwrap();
    targets = read_json(&config_path).unwrap();
    assert_eq!(targets["cue"].after, boundary);
    assert_eq!(*launch.changes.borrow(), [(RELAY_LABEL.into(), true)]);
    let conflicting = Options {
        email_recipient: Some("another-fixture@example.test"),
        ..options
    };
    assert!(init_selected(&home, "cue", &conflicting, Some(&jobs), true).is_err());
    assert_eq!(read_json::<RelayConfig>(&config_path).unwrap(), targets);
}

fn setup_hosted_email(home: &Path, id: uuid::Uuid, jobs: &Jobs<'_>) {
    orca_sender_file_with(home, |home, name, options| {
        init_with(home, name, options, Some(jobs))
    })
    .unwrap();
    assert_eq!(state(home).profiles.len(), SENDER_NAMES.len());
    let (id_after, scope, _) = crate::hosted_enrollment::staged_unix(home)
        .unwrap()
        .unwrap();
    assert_eq!(id_after, id);
    assert!(scope.mcp_paths.is_empty());
    for (peer, recipient) in [
        ("cue", "test@bot.cue.im"),
        ("instinct", "test@mail.instinct.com"),
    ] {
        let options = Options {
            email_recipient: Some(recipient),
            ..orca_options()
        };
        init_selected(home, peer, &options, Some(jobs), true).unwrap();
        assert!(state(home).relay_command.is_none());
        assert_eq!(email_wake(home).unwrap()["state"], "configured");
    }
    let plist = fs::read_to_string(jobs.directory.join(format!("{RELAY_LABEL}.plist"))).unwrap();
    assert!(plist.contains("--hosted-enrollment"));
    assert!(!plist.contains("--command"));
}

#[test]
fn recovery_loop_manual_wake_survives_interrupted_relay_writes() {
    for stale_registry in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("hub");
        mkdir_private(&home).unwrap();
        let id = uuid::Uuid::new_v4();
        crate::hosted_enrollment::stage_unix_fixture(&home, id, DEFAULT_PORT, &[]);
        let launch = FakeLaunchctl::default();
        let jobs = Jobs {
            service: &launch,
            directory: &root.path().join("LaunchAgents"),
            executable: &std::env::current_exe().unwrap(),
            installation: None,
        };
        setup_hosted_email(&home, id, &jobs);
        let before = state(&home);
        let dir = home.join(DIRECTORY);
        let path = dir.join(RELAY_CONFIG);
        let targets: RelayConfig = read_json(&path).unwrap();
        let manual = Options {
            manual_wake: true,
            ..orca_options()
        };
        let apply = |peer: &str, options: &Options<'_>| {
            init_selected(&home, peer, options, Some(&jobs), true).unwrap()
        };
        apply("cue", &manual);
        assert!(!read_json::<RelayConfig>(&path).unwrap().contains_key("cue"));
        if stale_registry {
            write_json(&dir.join(STATE), &before).unwrap();
        } else {
            write_json(&path, &targets).unwrap();
        }
        let check = || {
            let current: RelayConfig = read_json(&path).unwrap();
            assert!(!current.contains_key("cue"));
            assert_eq!(current["instinct"], targets["instinct"]);
            assert!(!has_email_recipient(&home, "cue").unwrap());
            assert!(state(&home).profiles["cue"].relay_after.is_none());
        };
        if !stale_registry {
            let busy = lock_state(&dir.join(RELAY_STATE)).unwrap();
            assert!(init_selected(&home, "muse", &orca_options(), Some(&jobs), true).is_err());
            assert!(!state(&home).profiles.contains_key("muse"));
            drop(busy);
        }
        apply("muse", &orca_options());
        check();
        remove_with(&home, "muse", Some(&jobs)).unwrap();
        check();
        for _ in 0..2 {
            apply("cue", &manual);
            check();
        }
        let opt_in = Options {
            email_recipient: Some("test@bot.cue.im"),
            ..orca_options()
        };
        apply("cue", &opt_in);
        assert!(read_json::<RelayConfig>(&path).unwrap().contains_key("cue"));
    }
}

const SENDER_NAMES: [&str; 2] = ["project-cli", "orca-relay"];

fn sender_token(home: &Path, name: &str) -> String {
    fs::read_to_string(state(home).profiles[name].token_file.as_ref().unwrap()).unwrap()
}

#[test]
fn orca_fresh_home_separates_project_cli_and_relay_principals() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    let launch = FakeLaunchctl::default();
    let jobs = Jobs {
        service: &launch,
        directory: &root.path().join("LaunchAgents"),
        executable: &std::env::current_exe().unwrap(),
        installation: None,
    };
    let file = orca_sender_file_with(&home, |home, name, options| {
        init_selected(home, name, options, Some(&jobs), false)
    })
    .unwrap();
    let registry = state(&home);
    assert_eq!(
        registry.profiles.keys().collect::<Vec<_>>(),
        ["orca-relay", "project-cli"]
    );
    assert!(registry.local_stdio);
    let [cli, relay] = SENDER_NAMES.map(|name| sender_token(&home, name));
    assert_ne!(cli, relay);
    assert_eq!(fs::read_to_string(&file).unwrap(), relay);

    let manual = Options {
        manual_wake: true,
        ..orca_options()
    };
    let added = init_selected(&home, "cue", &manual, Some(&jobs), true).unwrap();
    let (_, cue_token) = staged_token(&added);
    let cue = mailbox(&home, "cue");
    let [cli_box, relay_box] = SENDER_NAMES.map(|name| mailbox(&home, name));

    // Hosted ingress keeps app routes and drops both sender routes.
    let paths = ["/cue/mcp", "/project-cli/mcp", "/orca-relay/mcp"];
    crate::hosted_enrollment::stage_unix_fixture(&home, uuid::Uuid::new_v4(), DEFAULT_PORT, &paths);
    let (_, hosted, _) = crate::hosted_enrollment::staged_unix(&home)
        .unwrap()
        .unwrap();
    assert_eq!(
        scoped_for_test(&home, hosted).unwrap().mcp_paths,
        ["/cue/mcp"]
    );

    // A bearer opens its own mailbox and no other.
    for (owner, foreign) in [
        (&cli_box, [&relay, &cue_token]),
        (&relay_box, [&cli, &cue_token]),
        (&cue, [&cli, &relay]),
    ] {
        for token in foreign {
            assert_eq!(
                tool(owner, token, "p-999k_inbox", json!({})).unwrap_err(),
                401
            );
        }
        assert_eq!(
            tool(owner, &"0".repeat(64), "p-999k_inbox", json!({})).unwrap_err(),
            401
        );
    }

    // One peer and key under two principals stays two requests, and each
    // sender comes from the credential.
    let request =
        json!({"recipient":"cue","body":"synthetic question","idempotency_key":"same-key"});
    let sent = [(&cli_box, &cli), (&relay_box, &relay)].map(|(owner, token)| {
        let sent = tool(owner, token, "p-999k_send", request.clone()).unwrap();
        sent["message"]["id"].as_str().unwrap().to_owned()
    });
    assert_ne!(sent[0], sent[1]);
    for (id, sender) in sent.iter().zip(SENDER_NAMES) {
        let read = tool(&cue, &cue_token, "p-999k_read", json!({"message_id":id})).unwrap();
        assert_eq!(read["envelope"]["sender"], sender);
    }
    let mut forged = request.clone();
    forged["sender"] = json!("orca-relay");
    assert!(tool(&cli_box, &cli, "p-999k_send", forged).is_err());

    // Peers answer a sender mailbox but cannot open a new request to it.
    assert_eq!(
        tool(&cue, &cue_token, "p-999k_recipients", json!({})).unwrap()["recipients"],
        json!([])
    );
    for name in SENDER_NAMES {
        let unsolicited = json!({"recipient":name,"body":"unrelated","idempotency_key":"new"});
        assert!(tool(&cue, &cue_token, "p-999k_send", unsolicited).is_err());
    }
    let replies = sent.each_ref().map(|id| {
        let answer = json!({"message_id":id,"body":"synthetic answer"});
        tool(&cue, &cue_token, "p-999k_reply", answer).unwrap()["reply_id"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    let read = tool(
        &cli_box,
        &cli,
        "p-999k_read",
        json!({"message_id":replies[0]}),
    )
    .unwrap();
    assert_eq!(read["envelope"]["sender"], "cue");
    assert_eq!(read["envelope"]["in_reply_to"], sent[0].as_str());
    assert!(
        tool(
            &relay_box,
            &relay,
            "p-999k_read",
            json!({"message_id":replies[0]})
        )
        .is_err()
    );

    let unrelated: i64 = Connection::open(home.join(QUEUE))
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE body='unrelated'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(unrelated, 0);

    // Revoking one sender stops it and leaves the other in service.
    set_revoked(&registry.registration, "orca-relay", true, true).unwrap();
    let next = json!({"recipient":"cue","body":"after revoke","idempotency_key":"next"});
    assert!(tool(&relay_box, &relay, "p-999k_send", next.clone()).is_err());
    tool(&cli_box, &cli, "p-999k_send", next).unwrap();
}

#[test]
fn orca_existing_home_gets_senders_only_by_explicit_init() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    mkdir_private(&home).unwrap();
    let launch = FakeLaunchctl::default();
    let jobs = Jobs {
        service: &launch,
        directory: &root.path().join("LaunchAgents"),
        executable: &std::env::current_exe().unwrap(),
        installation: None,
    };
    let without_socket = Options {
        apply: true,
        ..fresh_options(None, None)
    };
    init_with(&home, "cue", &without_socket, Some(&jobs)).unwrap();
    let before = state(&home);
    let registration = fs::read(&before.registration).unwrap();

    let refused = orca_sender_file_with(&home, |_, _, _| panic!("provisioned on upgrade"))
        .unwrap_err()
        .to_string();
    for name in SENDER_NAMES {
        assert!(
            refused.contains(&format!("999k init {name} --home")),
            "{refused}"
        );
    }
    assert!(state(&home) == before);
    assert_eq!(fs::read(&before.registration).unwrap(), registration);

    let refused = init_with(&home, "project-cli", &without_socket, Some(&jobs)).unwrap_err();
    assert!(refused.to_string().contains("--stdio-socket"), "{refused}");
    for name in SENDER_NAMES {
        init_with(&home, name, &orca_options(), Some(&jobs)).unwrap();
    }
    let file = orca_sender_file_with(&home, |_, _, _| panic!("repeated activation")).unwrap();
    let old = fs::read_to_string(&file).unwrap();
    assert_eq!(old, sender_token(&home, "orca-relay"));

    // A retired sender is refused until an explicit init issues a new bearer.
    remove_with(&home, "orca-relay", Some(&jobs)).unwrap();
    assert!(orca_sender_file_with(&home, |_, _, _| panic!("restored a retired sender")).is_err());
    init_with(&home, "orca-relay", &orca_options(), Some(&jobs)).unwrap();
    let relay = mailbox(&home, "orca-relay");
    assert_eq!(
        tool(&relay, &old, "p-999k_inbox", json!({})).unwrap_err(),
        401
    );
    tool(
        &relay,
        &sender_token(&home, "orca-relay"),
        "p-999k_inbox",
        json!({}),
    )
    .unwrap();
}

#[test]
fn orca_resumes_an_unfinished_single_sender_first_install() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("hub");
    mkdir_private(&home).unwrap();
    write_json(&home.join(".orca-first-install-pending"), &1u8).unwrap();
    crate::cloud_setup::initialize_home(&home).unwrap();
    write_json(
        &home.join(REGISTRATION),
        &json!({"codex-cloud":{"mailbox":"codex-cloud","revoked":false}}),
    )
    .unwrap();
    let launch = FakeLaunchctl::default();
    let jobs = Jobs {
        service: &launch,
        directory: &root.path().join("LaunchAgents"),
        executable: &std::env::current_exe().unwrap(),
        installation: None,
    };
    let file = orca_sender_file_with(&home, |home, name, options| {
        init_with(home, name, options, Some(&jobs))
    })
    .unwrap();
    assert_eq!(
        fs::read_to_string(file).unwrap(),
        sender_token(&home, "orca-relay")
    );
    assert!(!home.join(".orca-first-install-pending").exists());
}
