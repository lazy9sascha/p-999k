//! A synthetic 0.3.18 home, a fake launchd, and fake Keychain item names.
use super::*;
use p_999k::{Envelope, Queue, mailbox_generation as generation};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    os::unix::fs::{PermissionsExt, symlink},
};

#[derive(Default)]
struct Fake {
    loaded: RefCell<BTreeSet<String>>,
    items: RefCell<BTreeSet<Item>>,
}

impl LaunchControl for Fake {
    fn loaded(&self, label: &str, _: &Path) -> io::Result<bool> {
        Ok(self.loaded.borrow().contains(label))
    }
    fn bootstrap(&self, _: &Path) -> io::Result<()> {
        panic!("the migration never starts a job")
    }
    fn bootout(&self, _: &str) -> io::Result<()> {
        panic!("the migration never stops a job")
    }
}

impl ItemNames for Fake {
    fn exists(&self, item: &Item) -> io::Result<bool> {
        Ok(self.items.borrow().contains(item))
    }
    fn change_service(&self, from: &Item, to: &Item) -> io::Result<()> {
        let mut items = self.items.borrow_mut();
        assert!(items.remove(from) && items.insert(to.clone()));
        Ok(())
    }
}

struct Fixture {
    root: tempfile::TempDir,
    home: PathBuf,
    agents: PathBuf,
    fake: Fake,
}

fn private(path: &Path, bytes: &[u8]) {
    replace_private(path, bytes).unwrap();
}

fn mkdir(path: &Path) {
    fs::DirBuilder::new().mode(0o700).create(path).unwrap();
}

fn request(key: &str) -> Envelope {
    Envelope {
        sender: "cue".into(),
        recipient: "instinct".into(),
        body: format!("synthetic {key}"),
        correlation_id: None,
        in_reply_to: None,
        idempotency_key: Some(key.into()),
    }
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().canonicalize().unwrap();
        let (home, agents) = (path.join("home"), path.join("agents"));
        mkdir(&home);
        mkdir(&agents);
        let life = home.join(".pigeonmq-lifecycle");
        mkdir(&life);
        mkdir(&life.join("initial-cue"));
        mkdir(&home.join("local-mailboxes"));

        let at = |name: &str| home.join(name);
        let cue = life.join("initial-cue");
        for (path, value) in [
            (
                at("pigeonmq-cloud-registration.json"),
                json!({"cue":{"mailbox":"cue","revoked":false},
                    "instinct":{"mailbox":"instinct","revoked":false}}),
            ),
            (
                at("pigeonmq-cloud-muse-policy.json"),
                json!({"mailbox":"muse","registration":at("pigeonmq-cloud-registration.json")}),
            ),
            (
                at("pigeonmq-cloud-muse-settings.json"),
                json!({"connector":{"auth":{"keychain_service":"PigeonMQ Cloud"}},
                    "server_policy":at("pigeonmq-cloud-muse-policy.json")}),
            ),
            (
                at("pigeonmq-cloud-dot-policy.json"),
                json!({"principal":"pigeonmq-cloud-dot","mailbox":"dot"}),
            ),
            (
                at("hosted-enrollment.json"),
                json!({"proof":"proof-fixture","note":at("pigeonmq-cloud-state.json")}),
            ),
            (
                at("cloudflare-access.json"),
                json!({"dot":{"bearer_file":"pigeonmq-cloud-dot-token","audience":"pigeonmq notes"}}),
            ),
            (
                life.join("profiles.json"),
                json!({"registration":at("pigeonmq-cloud-registration.json"),
                    "relay_command":"/usr/local/pigeonmq/relay",
                    "policy":cue.join("pigeonmq-cloud-cue-policy.json"),
                    "token_file":cue.join("pigeonmq-cloud-cue-token")}),
            ),
            (
                cue.join("pigeonmq-cloud-cue-policy.json"),
                json!({"principals":[]}),
            ),
        ] {
            private(&path, &serde_json::to_vec(&value).unwrap());
        }
        private(&cue.join("pigeonmq-cloud-cue-token"), b"cue-fixture");
        private(&at("pigeonmq-cloud-dot-token"), b"dot-fixture");
        private(&at("pigeonmq-cloud-notes.txt"), b"a person's own file");
        private(&life.join("lifecycle.lock"), b"");
        for queue in [
            at("pigeonmq-cloud-queue.sqlite3"),
            at("local-mailboxes/mailboxes.sqlite3"),
        ] {
            private(&queue, b"");
            let send = |key| Queue::open(&queue).unwrap().send(request(key)).unwrap();
            send("retired");
            generation::retire(&queue, "cue").unwrap();
            generation::reactivate(&queue, "cue").unwrap();
            send("before");
            assert_eq!(generation::inspect(&queue).unwrap(), 4);
        }

        let text = |path: PathBuf| path.to_str().unwrap().to_owned();
        for (label, args) in [
            (
                "pigeonmq.hub",
                vec![
                    "/opt/999k".into(),
                    "serve-managed".into(),
                    text(home.clone()),
                ],
            ),
            (
                "pigeonmq.email-relay",
                vec![
                    "/opt/999k".into(),
                    text(at("pigeonmq-cloud-queue.sqlite3")),
                    text(life.join("relay-state.json")),
                ],
            ),
        ] {
            ensure_plist(&agents, label, &args).unwrap();
        }
        let fixture = Self {
            root,
            home,
            agents,
            fake: Fake::default(),
        };
        for slug in ["muse", "grok-wake"] {
            fixture
                .fake
                .items
                .borrow_mut()
                .insert(fixture.item("PigeonMQ Cloud", slug));
        }
        fixture
    }

    fn item(&self, service: &'static str, slug: &str) -> Item {
        let account = cloud_credentials::account_for(&self.home, slug)
            .unwrap()
            .account;
        Item { service, account }
    }

    fn go_with(
        &self,
        reverse: bool,
        apply: bool,
        checkpoint: &dyn Fn() -> io::Result<()>,
    ) -> io::Result<Value> {
        migrate(
            &self.home,
            reverse,
            apply,
            &Outside {
                agents: Some(&self.agents),
                service: &self.fake,
                items: &self.fake,
                checkpoint,
            },
        )
    }

    fn go(&self, reverse: bool) -> io::Result<Value> {
        self.go_with(reverse, true, &|| Ok(()))
    }

    fn queue(&self) -> PathBuf {
        old_names::file(&self.home, QUEUE)
    }

    /// Every file outside the migration record. Queues are compared by their rows.
    fn tree(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut found = BTreeMap::new();
        let mut pending = vec![self.root.path().canonicalize().unwrap()];
        while let Some(directory) = pending.pop() {
            for entry in fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.ends_with(MIGRATION) || path.to_string_lossy().ends_with(".hub.lock") {
                    continue;
                }
                let bytes = if path.is_dir() {
                    pending.push(path.clone());
                    Vec::new()
                } else if path.extension().is_some_and(|kind| kind == "sqlite3")
                    && !old_names::is_guard(&path)
                {
                    rows(&path)
                } else {
                    let bytes = fs::read(&path).unwrap();
                    // Formatting is free to change. Values are not.
                    serde_json::from_slice::<Value>(&bytes)
                        .map_or(bytes, |value| value.to_string().into_bytes())
                };
                found.insert(path, bytes);
            }
        }
        found
    }

    /// No name that the migration owns is left, apart from the guard.
    fn assert_current(&self) {
        for (path, bytes) in self.tree() {
            let name = path.file_name().unwrap().to_str().unwrap();
            assert!(
                old_names::current_name(name).is_none() || old_names::is_guard(&path),
                "{path:?}"
            );
            if name.starts_with("hosted-") {
                continue;
            }
            let text = String::from_utf8_lossy(&bytes);
            assert!(!text.contains("/pigeonmq-cloud-"), "{path:?}: {text}");
            assert!(!text.contains(".pigeonmq-lifecycle"), "{path:?}: {text}");
        }
        assert_eq!(generation::inspect(&self.queue()).unwrap(), 5);
        assert!(
            self.fake
                .items
                .borrow()
                .iter()
                .all(|item| item.service == "999K Cloud")
        );
        old_names::check(&self.home).unwrap();
    }
}

fn rows(queue: &Path) -> Vec<u8> {
    let connection = Connection::open_with_flags(queue, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    let table = if version == 4 { "pigeonmq" } else { "p999k" };
    let mut text = format!("{version}\n");
    for query in [
        "SELECT id||sender||recipient||body||COALESCE(acknowledged_at_ms,'') FROM messages ORDER BY seq".to_owned(),
        format!("SELECT storage||mailbox||active FROM {table}_mailbox_generations ORDER BY storage"),
        "SELECT name||sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY name".to_owned(),
    ] {
        let mut statement = connection.prepare(&query).unwrap();
        for row in statement
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
        {
            // SQLite quotes a renamed table in its stored text.
            text.push_str(
                &row.unwrap()
                    .replace('"', "")
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" "),
            );
            text.push('\n');
        }
    }
    text.into_bytes()
}

#[test]
fn a_dry_run_lists_each_change_without_secrets_and_writes_nothing() {
    let fixture = Fixture::new();
    let before = fixture.tree();
    let plan = fixture.go_with(false, false, &|| Ok(())).unwrap();
    assert_eq!(fixture.tree(), before);
    assert!(!fixture.home.join(MIGRATION).exists());
    assert_eq!(plan["state"], "planned");
    let text = plan.to_string();
    for expected in [
        "convert_schema",
        "rename_keychain_service",
        "rewrite_paths",
        "replace_launch_agent",
        "pigeonmq-cloud-notes.txt",
        "launchctl bootstrap",
    ] {
        assert!(text.contains(expected), "{expected}: {text}");
    }
    assert!(!text.contains("fixture") && !text.contains("synthetic"));
}

#[test]
fn migrated_data_returns_with_what_happened_in_between() {
    let fixture = Fixture::new();
    let before = fixture.tree();
    let inode = fixture.queue().metadata().unwrap().ino();
    fixture.go(false).unwrap();
    fixture.assert_current();
    assert_eq!(fixture.queue().metadata().unwrap().ino(), inode);
    let profiles: Value = serde_json::from_slice(
        &fs::read(fixture.home.join(".999k-lifecycle/profiles.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        profiles["token_file"],
        json!(
            fixture
                .home
                .join(".999k-lifecycle/initial-cue/999k-cloud-cue-token")
        )
    );
    // A person's own path and text keep their spelling.
    assert_eq!(profiles["relay_command"], "/usr/local/pigeonmq/relay");
    let access: Value =
        serde_json::from_slice(&fs::read(fixture.home.join("cloudflare-access.json")).unwrap())
            .unwrap();
    assert_eq!(access["dot"]["bearer_file"], "999k-cloud-dot-token");
    assert_eq!(access["dot"]["audience"], "pigeonmq notes");
    let enrollment = fs::read_to_string(fixture.home.join("hosted-enrollment.json")).unwrap();
    assert!(enrollment.contains("pigeonmq-cloud-state.json"));
    // The backup and the journal hold no credential.
    let mut pending = vec![fixture.home.join(MIGRATION)];
    while let Some(path) = pending.pop() {
        if path.is_dir() {
            pending.extend(
                fs::read_dir(path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
        } else {
            let text = String::from_utf8_lossy(&fs::read(&path).unwrap()).into_owned();
            assert!(!text.contains("-fixture"), "{path:?}");
        }
    }
    // Dot subscription IDs depend on this owner, so it never changes.
    let dot = fs::read(fixture.home.join("999k-cloud-dot-policy.json")).unwrap();
    let dot: Value = serde_json::from_slice(&dot).unwrap();
    assert_eq!(dot["principal"], "pigeonmq-cloud-dot");
    assert_eq!(fixture.go(false).unwrap()["state"], "current");

    // Work, rotate a token, revoke a mailbox, and allocate a storage identity.
    let mut queue = Queue::open_existing(fixture.queue()).unwrap();
    let delivery = queue
        .receive("instinct", std::time::Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let id = delivery.message.id.clone();
    queue
        .reply_and_ack(
            "instinct",
            &id,
            &delivery.receipt,
            Envelope {
                sender: "instinct".into(),
                recipient: "cue".into(),
                body: "synthetic answer".into(),
                correlation_id: Some(id.clone()),
                in_reply_to: Some(id.clone()),
                idempotency_key: None,
            },
        )
        .unwrap();
    queue.send(request("after")).unwrap();
    drop(queue);
    generation::retire(&fixture.queue(), "cue").unwrap();
    generation::reactivate(&fixture.queue(), "cue").unwrap();
    private(
        &fixture.home.join("999k-cloud-dot-token"),
        b"rotated-fixture",
    );
    private(
        &fixture.home.join("999k-cloud-registration.json"),
        br#"{"cue":{"mailbox":"cue","revoked":true},"instinct":{"mailbox":"instinct","revoked":false}}"#,
    );
    let added = fixture.item("999K Cloud", "dot");
    fixture.fake.items.borrow_mut().insert(added);

    fixture.go(true).unwrap();
    let after = fixture.tree();
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>()
    );
    let changed: Vec<_> = after
        .iter()
        .filter(|(path, bytes)| before[*path] != **bytes)
        .map(|(path, _)| path.file_name().unwrap().to_str().unwrap())
        .collect();
    assert_eq!(
        changed,
        [
            "pigeonmq-cloud-dot-token",
            "pigeonmq-cloud-queue.sqlite3",
            "pigeonmq-cloud-registration.json"
        ]
    );
    let kept = String::from_utf8(after[&fixture.queue()].clone()).unwrap();
    assert!(kept.starts_with("4\n") && kept.contains("synthetic answer"));
    assert!(kept.contains("synthetic after"));
    // 0.3.18 rejects an identity with another prefix.
    assert!(kept.contains("pigeonmq-generation:") && !kept.contains("p-999k-generation:"));
    assert!(
        fixture
            .fake
            .items
            .borrow()
            .contains(&fixture.item("PigeonMQ Cloud", "dot"))
    );
    assert_eq!(fixture.go(true).unwrap()["state"], "old");
    // The journal of a reversed home does not block a second migration.
    fixture.go(false).unwrap();
    fixture.assert_current();
}

/// Run and stop at the given change. None means that the run had no such change.
fn crash_at(fixture: &Fixture, reverse: bool, stop: usize) -> Option<()> {
    let count = Cell::new(0);
    let result = fixture.go_with(reverse, true, &|| {
        count.set(count.get() + 1);
        if count.get() > stop {
            Err(fail("synthetic crash"))
        } else {
            Ok(())
        }
    });
    match result {
        Ok(_) => None,
        Err(error) => {
            assert_eq!(error.to_string(), "synthetic crash");
            Some(())
        }
    }
}

fn assert_closed(fixture: &Fixture) {
    // The backup is written before the journal. Until then the home is untouched.
    if fixture.home.join(MIGRATION).join("journal.json").exists()
        && old_names::journal(&fixture.home).unwrap().unwrap()["complete"] != true
    {
        assert!(cloud_setup::require_home(&fixture.home).is_err());
        for name in [QUEUE.to_owned(), old_names::old_queue()] {
            let path = fixture.home.join(name);
            if path.exists() {
                assert!(Queue::open(&path).is_err(), "{path:?}");
            }
        }
    }
    // The old queue name always exists, so 0.3.18 cannot create an empty queue.
    assert!(fixture.home.join(old_names::old_queue()).exists());
}

#[test]
fn every_interruption_resumes_or_reverses() {
    let expected = Fixture::new().tree().len();
    for resume in [true, false] {
        for stop in 0.. {
            let fixture = Fixture::new();
            let before = fixture.tree();
            if crash_at(&fixture, false, stop).is_none() {
                assert!(stop > 20, "{stop}");
                break;
            }
            assert_closed(&fixture);
            let recorded = fixture.home.join(MIGRATION).join("journal.json").exists();
            if resume || !recorded {
                fixture.go(false).unwrap();
                fixture.assert_current();
            }
            fixture.go(true).unwrap();
            assert_eq!(fixture.tree(), before, "after a stop at change {stop}");
            assert_eq!(before.len(), expected);
        }
    }
    // The same for a reversal: continue it, or return to the current names.
    for resume in [true, false] {
        for stop in 0.. {
            let fixture = Fixture::new();
            let before = fixture.tree();
            fixture.go(false).unwrap();
            let current = fixture.tree();
            if crash_at(&fixture, true, stop).is_none() {
                assert!(stop > 20, "{stop}");
                break;
            }
            assert_closed(&fixture);
            if resume {
                fixture.go(true).unwrap();
                assert_eq!(fixture.tree(), before, "after a stop at change {stop}");
            } else {
                fixture.go(false).unwrap();
                fixture.assert_current();
                assert_eq!(fixture.tree(), current, "after a stop at change {stop}");
            }
        }
    }
}

#[test]
fn unexpected_state_stops_without_a_change() {
    type Change = fn(&Fixture);
    let cases: [(&str, Change); 10] = [
        ("both", |f| {
            private(&f.home.join(QUEUE), b"");
        }),
        ("loaded", |f| {
            f.fake.loaded.borrow_mut().insert("pigeonmq.hub".into());
        }),
        ("mode", |f| {
            let path = f.home.join("pigeonmq-cloud-dot-token");
            fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
        }),
        ("home mode", |f| {
            fs::set_permissions(&f.home, fs::Permissions::from_mode(0o750)).unwrap();
        }),
        ("symlink", |f| {
            symlink("/nonexistent", f.home.join("pigeonmq-cloud-state.json")).unwrap();
        }),
        ("hard link", |f| {
            fs::hard_link(
                f.home.join("pigeonmq-cloud-dot-token"),
                f.home.join("second"),
            )
            .unwrap();
        }),
        ("schema", |f| {
            Connection::open(f.queue())
                .unwrap()
                .pragma_update(None, "user_version", 9)
                .unwrap();
        }),
        ("application", |f| {
            Connection::open(f.queue())
                .unwrap()
                .pragma_update(None, "application_id", 7)
                .unwrap();
        }),
        ("keychain", |f| {
            let item = f.item("999K Cloud", "muse");
            f.fake.items.borrow_mut().insert(item);
        }),
        ("plist", |f| {
            ensure_plist(&f.agents, HUB_LABEL, &["/opt/other".into()]).unwrap();
        }),
    ];
    for (name, change) in cases {
        let fixture = Fixture::new();
        change(&fixture);
        let before = fs::read_dir(&fixture.home).unwrap().count();
        let queue = fs::read(fixture.home.join(old_names::old_queue())).unwrap();
        assert!(fixture.go(false).is_err(), "{name}");
        assert_eq!(
            fs::read_dir(&fixture.home).unwrap().count(),
            before,
            "{name}"
        );
        assert_eq!(
            fs::read(fixture.home.join(old_names::old_queue())).unwrap(),
            queue,
            "{name}"
        );
    }
}

#[test]
fn a_running_hub_and_a_held_lock_block_both_directions() {
    let fixture = Fixture::new();
    for reverse in [false, true] {
        let held = crate::local_http::lock_hub_queue(&fixture.queue()).unwrap();
        assert!(fixture.go(reverse).is_err());
        drop(held);
        let life = old_names::file(&fixture.home, LIFECYCLE);
        let lock = try_lock(&life.join("lifecycle.lock")).unwrap().unwrap();
        assert!(fixture.go(reverse).is_err());
        let plan = fixture.go_with(reverse, false, &|| Ok(())).unwrap();
        assert_eq!(plan["state"], "blocked");
        drop(lock);
        fixture.go(reverse).unwrap();
    }
}

#[test]
fn only_a_migrated_home_can_return_and_only_without_unfinished_new_work() {
    let dir = tempfile::tempdir().unwrap();
    let (home, _) = cloud_setup::initialize_home(&dir.path().join("fresh")).unwrap();
    let fake = Fake::default();
    let outside = Outside {
        agents: None,
        service: &fake,
        items: &fake,
        checkpoint: &|| Ok(()),
    };
    assert!(migrate(&home, true, true, &outside).is_err());

    let fixture = Fixture::new();
    fixture.go(false).unwrap();
    let mut queue = Queue::open_existing(fixture.queue()).unwrap();
    let mut codex = request("codex");
    codex.recipient = old_names::CODEX_MAILBOX.into();
    let id = queue.send(codex).unwrap().message.id;
    assert!(fixture.go(true).unwrap_err().to_string().contains("Codex"));
    let delivery = queue
        .receive(old_names::CODEX_MAILBOX, std::time::Duration::from_secs(30))
        .unwrap()
        .unwrap();
    queue
        .ack(old_names::CODEX_MAILBOX, &id, &delivery.receipt)
        .unwrap();
    drop(queue);
    fixture.go(true).unwrap();
}

#[test]
fn another_home_keeps_its_launch_agents() {
    let fixture = Fixture::new();
    let other = [
        "/opt/999k".to_owned(),
        "serve-hosted-connector".into(),
        "/elsewhere/home".into(),
    ];
    ensure_plist(&fixture.agents, "pigeonmq.hosted-connector", &other).unwrap();
    fixture.go(false).unwrap();
    assert_eq!(
        installed_args(&fixture.agents, "pigeonmq.hosted-connector").unwrap(),
        Some(other.to_vec())
    );
    assert_eq!(installed_args(&fixture.agents, HOSTED_LABEL).unwrap(), None);
}

/// The released 0.3.18 program and this build, on one home. Set `P999K_TEST_OLD_BINARY` to a
/// 0.3.18 `999k` program and build this one first. Both run as hub and as client.
mod with_0_3_18 {
    use super::*;
    use std::{
        io::{BufRead, BufReader, Write},
        net::{TcpListener, TcpStream},
        process::{Child, Command, Stdio},
        time::Duration,
    };

    struct Hub {
        child: Child,
        port: u16,
    }

    impl Drop for Hub {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    struct Pair {
        root: tempfile::TempDir,
        home: PathBuf,
        old: PathBuf,
        new: PathBuf,
        fake: Fake,
    }

    impl Pair {
        fn new() -> Self {
            let old = PathBuf::from(std::env::var_os("P999K_TEST_OLD_BINARY").expect("0.3.18"));
            let test = std::env::current_exe().unwrap();
            let new = test.ancestors().nth(2).unwrap().join("999k");
            // A short path keeps the private socket within its length limit.
            let root = tempfile::tempdir_in("/tmp").unwrap();
            let home = root.path().canonicalize().unwrap().join("h");
            let pair = Self {
                root,
                home,
                old,
                new,
                fake: Fake::default(),
            };
            let version = pair.command(&pair.old).arg("--version").output().unwrap();
            assert_eq!(String::from_utf8_lossy(&version.stdout), "999k 0.3.18\n");
            for args in [&["quickstart"][..], &["init", "cue", "--operational"]] {
                let output = pair
                    .command(&pair.old)
                    .args(args)
                    .arg("--home")
                    .arg(&pair.home)
                    .output()
                    .unwrap();
                assert!(output.status.success(), "{output:?}");
            }
            private(
                &pair.home.join("pigeonmq-cloud-registration.json"),
                br#"{"cue":{"mailbox":"cue","revoked":false},"instinct":{"mailbox":"instinct","revoked":false}}"#,
            );
            // The hub reads the policy names from here, so the migration must rewrite them.
            private(
                &pair.home.join("profiles.json"),
                br#"{"profiles":[{"adapter":"cue","route":"/cue/mcp","policy":"pigeonmq-cloud-cue-policy.json"},{"adapter":"instinct","route":"/instinct/mcp","policy":"pigeonmq-cloud-instinct-policy.json"}]}"#,
            );
            pair
        }

        fn command(&self, binary: &Path) -> Command {
            let mut command = Command::new(binary);
            command
                .env_clear()
                .env("HOME", self.root.path())
                .env("PATH", "/usr/bin:/bin")
                .current_dir(self.root.path());
            command
        }

        fn serve(&self, binary: &Path, queue: &Path) -> (Command, u16) {
            let port = TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            let mut command = self.command(binary);
            command
                .args(["serve-hub", "--stdio-socket", "--profiles-file"])
                .arg(self.home.join("profiles.json"))
                .args(["--seconds", "60", "--port", &port.to_string(), "--queue"])
                .arg(queue);
            (command, port)
        }

        fn hub(&self, binary: &Path) -> Hub {
            let (mut command, port) = self.serve(binary, &old_names::file(&self.home, QUEUE));
            let mut child = command
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap();
            let mut line = String::new();
            BufReader::new(child.stdout.take().unwrap())
                .read_line(&mut line)
                .unwrap();
            let ready: Value = serde_json::from_str(&line).expect("the hub is ready");
            assert_eq!(ready["local_stdio_socket"], true);
            Hub { child, port }
        }

        fn token(&self, mailbox: &str) -> PathBuf {
            old_names::file(&self.home, &format!("999k-cloud-{mailbox}-token"))
        }

        /// One authenticated MCP request over loopback HTTP.
        fn http(&self, hub: &Hub, mailbox: &str, method: &str, params: Value) -> (u16, Value) {
            let token = fs::read_to_string(self.token(mailbox)).unwrap();
            let body = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string();
            let mut stream = TcpStream::connect(("127.0.0.1", hub.port)).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            write!(
                stream,
                "POST /{mailbox}/mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nAuthorization: Bearer {}\r\n\
                 Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n\
                 Content-Length: {}\r\n\r\n{body}",
                hub.port,
                token.trim(),
                body.len()
            )
            .unwrap();
            let mut text = String::new();
            stream.read_to_string(&mut text).unwrap();
            let (head, body) = text.split_once("\r\n\r\n").unwrap();
            let status = head.split(' ').nth(1).unwrap().parse().unwrap();
            (status, serde_json::from_str(body).unwrap_or(Value::Null))
        }

        /// One MCP request through the private socket, with either program as the client.
        fn stdio(&self, client: &Path, bearer: &Path, mailbox: &str, request: Value) -> Value {
            let mut child = self
                .command(client)
                .args(["stdio-mcp", "--mailbox", mailbox, "--home"])
                .arg(&self.home)
                .arg("--bearer-file")
                .arg(bearer)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap();
            let mut input = child.stdin.take().unwrap();
            let start = json!({"jsonrpc":"2.0","id":0,"method":"initialize","params":{
                "protocolVersion":"2025-03-26","capabilities":{},
                "clientInfo":{"name":"fixture","version":"1"}}});
            let ready = json!({"jsonrpc":"2.0","method":"notifications/initialized"});
            for frame in [start, ready, request] {
                writeln!(input, "{frame}").unwrap();
            }
            drop(input);
            let output = child.wait_with_output().unwrap();
            let text = String::from_utf8(output.stdout).unwrap();
            let reply: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
            assert_eq!(reply["id"], 7, "{text}");
            assert!(reply["result"].is_object(), "{client:?}: {text}");
            reply
        }

        fn migrate(&self, reverse: bool) -> io::Result<Value> {
            migrate(
                &self.home,
                reverse,
                true,
                &Outside {
                    agents: None,
                    service: &self.fake,
                    items: &self.fake,
                    checkpoint: &|| Ok(()),
                },
            )
        }

        fn messages(&self) -> i64 {
            Connection::open_with_flags(
                old_names::file(&self.home, QUEUE),
                OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap()
            .query_row("SELECT count(*) FROM messages", [], |row| row.get(0))
            .unwrap()
        }

        /// Send, answer, and read the linked answer. Every spelling of a tool that the client
        /// can send is used. Repeating the request and the answer adds no message.
        fn exchange(&self, hub: &Hub, client: &Path, prefix: &str, key: &str) {
            let call = |name: &str, arguments: Value| json!({"name":format!("{prefix}{name}"),"arguments":arguments});
            let before = self.messages();
            let send = call(
                "send",
                json!({"recipient":"instinct","body":format!("question {key}"),"idempotency_key":key}),
            );
            let request = json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":send});
            let first = result(&self.stdio(client, &self.token("cue"), "cue", request));
            let id = first["message"]["id"]
                .as_str()
                .unwrap_or_else(|| panic!("{key}: {first}"))
                .to_owned();
            let (status, again) = self.http(hub, "cue", "tools/call", send);
            assert_eq!(
                (status, &result(&again)["message"]["id"]),
                (200, &json!(id))
            );
            assert_eq!(self.messages(), before + 1);
            let reply = self.answer(hub, prefix, &id);
            let read = call("read", json!({"message_id":reply}));
            let (_, read) = self.http(hub, "cue", "tools/call", read);
            assert!(read.to_string().contains(&format!("answer {id}")), "{read}");
            assert_eq!(self.messages(), before + 2);
        }

        fn answer(&self, hub: &Hub, prefix: &str, id: &str) -> String {
            let reply = json!({"name":format!("{prefix}reply"),
                "arguments":{"message_id":id,"body":format!("answer {id}")}});
            let (_, first) = self.http(hub, "instinct", "tools/call", reply.clone());
            let (_, second) = self.http(hub, "instinct", "tools/call", reply);
            let (first, second) = (result(&first), result(&second));
            assert_eq!(first["reply_id"], second["reply_id"], "{first} {second}");
            first["reply_id"].as_str().expect("a reply").to_owned()
        }
    }

    fn result(reply: &Value) -> Value {
        let result = &reply["result"];
        assert!(result.is_object() && result["isError"] != true, "{reply}");
        result.get("structuredContent").cloned().unwrap_or_else(|| {
            serde_json::from_str(result["content"][0]["text"].as_str().expect("content")).unwrap()
        })
    }

    const PREFIXES: [&str; 3] = ["p-999k_", "radio999k_", "pigeonmq_"];

    #[test]
    #[ignore = "needs P999K_TEST_OLD_BINARY"]
    fn one_home_serves_both_releases_before_and_after_a_migration() {
        let pair = Pair::new();
        let names = |home: &Path| -> BTreeSet<String> {
            fs::read_dir(home)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect()
        };
        let untouched = names(&pair.home);

        // An upgrade alone, a downgrade, and each client with each hub.
        for (index, hub_binary) in [&pair.new, &pair.old, &pair.new].into_iter().enumerate() {
            let hub = pair.hub(hub_binary);
            for client in [&pair.old, &pair.new] {
                for prefix in PREFIXES {
                    let key = format!("{index}-{}-{prefix}", client == &pair.new);
                    pair.exchange(&hub, client, prefix, &key);
                }
            }
            drop(hub);
            assert_eq!(
                generation::inspect(&pair.home.join(old_names::old_queue())).unwrap(),
                4
            );
            for name in names(&pair.home).difference(&untouched) {
                assert!(old_names::old_name(name).is_none(), "{name}");
            }
        }
        // A request that waits across the migration.
        let hub = pair.hub(&pair.old);
        let send = json!({"name":"pigeonmq_send","arguments":
            {"recipient":"instinct","body":"waits","idempotency_key":"waits"}});
        let waiting =
            result(&pair.http(&hub, "cue", "tools/call", send.clone()).1)["message"]["id"]
                .as_str()
                .unwrap()
                .to_owned();
        drop(hub);
        let old_bearer = pair.token("cue");
        let count = pair.messages();

        pair.migrate(false).unwrap();
        assert_eq!(pair.messages(), count);
        // 0.3.18 stops at the migrated queue under either name, and creates nothing.
        let before = names(&pair.home);
        for name in [old_names::old_queue(), QUEUE.to_owned()] {
            let output = pair
                .command(&pair.old)
                .args([
                    "serve-hub",
                    "--port",
                    "54799",
                    "--seconds",
                    "1",
                    "--auth-policy",
                ])
                .arg(pair.home.join("999k-cloud-cue-policy.json"))
                .arg("--queue")
                .arg(pair.home.join(name))
                .output()
                .unwrap();
            assert!(!output.status.success());
            let text = String::from_utf8_lossy(&output.stderr).into_owned();
            assert!(text.contains("existing queue unavailable"), "{text}");
        }
        let old = |args: &[&str]| {
            pair.command(&pair.old)
                .args(args)
                .arg("--home")
                .arg(&pair.home)
                .output()
                .unwrap()
        };
        let held = names(&pair.home);
        let refused = old(&["init"]);
        assert!(
            String::from_utf8_lossy(&refused.stderr)
                .contains("unsupported database schema version: 5"),
            "{refused:?}"
        );
        assert_eq!(names(&pair.home), held);
        // These commands do not open the queue before they write. Their files are not used.
        assert!(!old(&["run", "--local-only"]).status.success());
        old(&["init", "cue", "--operational"]);
        assert_eq!(pair.messages(), count);
        let strays: Vec<_> = names(&pair.home).difference(&before).cloned().collect();
        assert_eq!(strays, old_names::strays(&pair.home));
        assert!(pair.migrate(true).is_err());

        let hub = pair.hub(&pair.new);
        let again = result(&pair.http(&hub, "cue", "tools/call", send).1);
        assert_eq!(again["message"]["id"], json!(waiting));
        assert_eq!(pair.messages(), count);
        let answer = pair.answer(&hub, "p-999k_", &waiting);
        for client in [&pair.old, &pair.new] {
            for prefix in PREFIXES {
                pair.exchange(
                    &hub,
                    client,
                    prefix,
                    &format!("5-{}-{prefix}", client == &pair.new),
                );
            }
        }
        // A client that this build registered before the migration still finds its Bearer.
        // The stray file that 0.3.18 wrote at that path does not mislead it.
        assert!(old_bearer.exists());
        let list = json!({"jsonrpc":"2.0","id":7,"method":"tools/list","params":{}});
        let tools = pair.stdio(&pair.new, &old_bearer, "cue", list);
        assert!(
            tools["result"]["tools"][0]["name"]
                .as_str()
                .unwrap()
                .starts_with("p-999k_")
        );
        drop(hub);
        for name in strays {
            fs::remove_file(pair.home.join(name)).unwrap();
        }

        // Rotate one token and revoke one mailbox, then return.
        let rotated = "a".repeat(64);
        let policy = old_names::file(&pair.home, "999k-cloud-cue-policy.json");
        let mut value: Value = serde_json::from_slice(&fs::read(&policy).unwrap()).unwrap();
        value["principals"][0]["token_sha256"] =
            json!(cloud_credentials::sha256(rotated.as_bytes()));
        private(&policy, &serde_json::to_vec(&value).unwrap());
        let retired = fs::read(pair.token("cue")).unwrap();
        private(&pair.token("cue"), rotated.as_bytes());
        private(
            &old_names::file(&pair.home, "999k-cloud-registration.json"),
            br#"{"cue":{"mailbox":"cue","revoked":false},"instinct":{"mailbox":"instinct","revoked":true}}"#,
        );
        let count = pair.messages();
        pair.migrate(true).unwrap();
        assert_eq!(pair.messages(), count);
        // 0.3.18 does not mount a revoked mailbox.
        let revoked = pair
            .serve(&pair.old, &pair.home.join(old_names::old_queue()))
            .0
            .output()
            .unwrap();
        assert!(!revoked.status.success());
        assert!(
            String::from_utf8_lossy(&revoked.stderr).contains("revoked"),
            "{revoked:?}"
        );
        private(
            &pair.home.join("profiles.json"),
            br#"{"profiles":[{"adapter":"cue","route":"/cue/mcp","policy":"pigeonmq-cloud-cue-policy.json"}]}"#,
        );
        let hub = pair.hub(&pair.old);
        assert_eq!(pair.http(&hub, "cue", "tools/list", json!({})).0, 200);
        // The revoked sender stays blocked, and its one linked reply and ACK are still stored.
        let read = json!({"name":"pigeonmq_read","arguments":{"message_id":answer}});
        let (_, read) = pair.http(&hub, "cue", "tools/call", read);
        assert_eq!(read["result"]["isError"], true, "{read}");
        let linked: i64 = Connection::open(pair.home.join(old_names::old_queue()))
            .unwrap()
            .query_row(
                "SELECT count(*) FROM messages o JOIN messages r ON r.in_reply_to=o.id
                 WHERE o.id=?1 AND r.id=?2 AND o.acknowledged_at_ms IS NOT NULL",
                [&waiting, &answer],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(linked, 1);
        private(&pair.token("cue"), &retired);
        assert_eq!(pair.http(&hub, "cue", "tools/list", json!({})).0, 401);
    }
}
