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
    locked: Cell<bool>,
    free: Cell<Option<u64>>,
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
    fn readable(&self, _: &Item) -> io::Result<bool> {
        Ok(!self.locked.get())
    }
    fn change_service(&self, from: &Item, to: &Item) -> io::Result<()> {
        assert!(!self.locked.get());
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

/// A child process copies every descriptor, and keeps a `flock` until its `exec`. A lock that
/// another thread has just closed is then still held for a moment. The tests start many
/// children, so a test that uses a fixture runs in a process of its own. Start the test with
/// `if !alone() { return; }`. This runs the test there and reports its result here.
fn alone() -> bool {
    const ALONE: &str = "P999K_TEST_ALONE";
    if std::env::var_os(ALONE).is_some() {
        return true;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", std::thread::current().name().unwrap()])
        .args(["--nocapture", "--test-threads=1"])
        .env(ALONE, "1")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    print!("{text}");
    eprint!("{}", String::from_utf8_lossy(&output.stderr));
    // A name that matches no test also exits with success.
    assert!(output.status.success() && text.contains("1 passed"));
    false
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
                free: &|_| Ok(self.fake.free.get().unwrap_or(u64::MAX)),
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
                // The migration makes a missing hub or runner lock and leaves it, empty.
                let name = path.to_string_lossy();
                let made = name.ends_with(".hub.lock")
                    || name.ends_with("-cloud-run.lock") && path.metadata().unwrap().len() == 0;
                if path.ends_with(MIGRATION) || made {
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
        self.home_is_current();
        assert!(
            self.fake
                .items
                .borrow()
                .iter()
                .all(|item| item.service == "999K Cloud")
        );
    }

    fn home_is_current(&self) {
        assert_eq!(generation::inspect(&self.queue()).unwrap(), 5);
        assert!(!old_names::is_old(&self.home));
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
    if !alone() {
        return;
    }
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
    if !alone() {
        return;
    }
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
        for name in [
            QUEUE.to_owned(),
            old_names::old_queue(),
            LOCAL_QUEUE.to_owned(),
        ] {
            let path = fixture.home.join(name);
            if path.exists() {
                assert!(Queue::open(&path).is_err(), "{path:?}");
            }
        }
    }
    // The old queue name always exists, so 0.3.18 cannot create an empty queue.
    assert!(fixture.home.join(old_names::old_queue()).exists());
}

/// An added mailbox of a home, with one request that waits in its queue.
fn add_mailbox(home: &Path) -> PathBuf {
    crate::runtime_profiles::init(home, ADDED, true).unwrap();
    let queue = home.join(LOCAL_QUEUE);
    let mut envelope = request("added");
    envelope.recipient = ADDED.into();
    Queue::open_existing(&queue)
        .unwrap()
        .send(envelope)
        .unwrap();
    queue
}

const ADDED: &str = "synthetic-added";

fn assert_usable(home: &Path) {
    let queue = home.join(LOCAL_QUEUE);
    assert_eq!(
        crate::runtime_profiles::load(home).unwrap().profiles.len(),
        1
    );
    let repeated = crate::runtime_profiles::init(home, ADDED, true).unwrap();
    assert_eq!(repeated["created"], false);
    let mut envelope = request("added");
    envelope.recipient = ADDED.into();
    let replay = Queue::open(&queue).unwrap().send(envelope).unwrap();
    assert!(replay.duplicate, "the waiting request was lost");
}

fn assert_added_closed(home: &Path) {
    let queue = home.join(LOCAL_QUEUE);
    let written = Queue::open(&queue).and_then(|mut queue| queue.send(request("stopped")));
    assert!(written.is_err(), "a write reached the added mailbox queue");
    assert!(Queue::open(&queue).is_err());
    assert!(Queue::open_existing(&queue).is_err());
    assert!(generation::active_storage(&queue, ADDED).is_err());
    assert!(generation::retire(&queue, ADDED).is_err());
    for refused in [
        crate::runtime_profiles::load(home).map(drop),
        crate::runtime_profiles::init(home, ADDED, true).map(drop),
        crate::runtime_profiles::init(home, "synthetic-new", true).map(drop),
        crate::runtime_profiles::remove(home, ADDED).map(drop),
        crate::runtime_profiles::remove(home, "synthetic-absent").map(drop),
    ] {
        let error = refused.unwrap_err().to_string();
        assert!(error.contains("is not finished"), "{error}");
    }
}

const PROBE: &str = "P999K_TEST_PROBE";

/// The child of `open_from`: try one path from the directory that the process started in.
fn answered_probe() -> bool {
    let Some(path) = std::env::var_os(PROBE) else {
        return false;
    };
    let existing = Queue::open_existing(&path).is_ok();
    println!("probe {existing} {}", Queue::open(&path).is_ok());
    true
}

/// Whether `open_existing`, then `open`, accept a path from this working directory. A child
/// process has its own working directory, so other tests keep theirs.
fn open_from(directory: &Path, path: &str) -> [bool; 2] {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", std::thread::current().name().unwrap()])
        .args(["--nocapture", "--test-threads=1"])
        .env(PROBE, path)
        .current_dir(directory)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    let (_, answer) = text.split_once("probe ").expect("the child answered");
    let mut words = answer.split_whitespace().map(|word| word == "true");
    [words.next().unwrap(), words.next().unwrap()]
}

fn version_of(queue: &Path) -> i64 {
    rusqlite::Connection::open(queue)
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap()
}

/// The volume of this home reads two spellings of a name as one file.
fn folds_case(home: &Path) -> bool {
    home.join(".999K-MIGRATION").exists()
}

#[test]
fn recovery_loop_unfinished_migration_closes_the_added_mailbox_queue() {
    if answered_probe() || !alone() {
        return;
    }
    for (reverse, resume) in [(false, true), (false, false), (true, true), (true, false)] {
        let fixture = Fixture::new();
        let neighbor = fixture.root.path().canonicalize().unwrap().join("neighbor");
        add_mailbox(&fixture.home);
        add_mailbox(&neighbor);
        if reverse {
            fixture.go(false).unwrap();
        }
        crash_at(&fixture, reverse, 1).unwrap();

        let stopped = fixture.tree();
        for _ in 0..2 {
            assert_added_closed(&fixture.home);
            assert_eq!(fixture.tree(), stopped);
        }
        assert_usable(&neighbor);
        let local = fixture.home.join(LOCAL_MAILBOXES);
        assert_eq!(open_from(&local, "mailboxes.sqlite3"), [false; 2]);
        assert_eq!(
            open_from(&neighbor.join(LOCAL_MAILBOXES), "mailboxes.sqlite3"),
            [true; 2]
        );
        if folds_case(&fixture.home) {
            for alias in [
                "LOCAL-MAILBOXES/MAILBOXES.sqlite3",
                "Local-Mailboxes/mailboxes.sqlite3",
                "local-mailboxes/Mailboxes.SQLite3",
            ] {
                let path = fixture.home.join(alias);
                assert!(Queue::open_existing(&path).is_err(), "{alias}");
                assert!(Queue::open(&path).is_err(), "{alias}");
                assert!(generation::active_storage(&path, ADDED).is_err(), "{alias}");
                assert!(generation::retire(&path, ADDED).is_err(), "{alias}");
            }
        }
        assert_eq!(fixture.tree(), stopped);

        // A journal that cannot be read keeps the queue closed.
        let journal = old_names::journal_path(&fixture.home);
        let saved = fs::read(&journal).unwrap();
        private(&journal, b"{ not json");
        assert!(Queue::open(fixture.home.join(LOCAL_QUEUE)).is_err());
        assert!(crate::runtime_profiles::load(&fixture.home).is_err());
        assert!(crate::runtime_profiles::init(&fixture.home, ADDED, true).is_err());
        assert_eq!(fixture.tree(), stopped);
        private(&journal, &saved);

        fixture.go(reverse == resume).unwrap();
        assert_usable(&fixture.home);
    }

    // Nothing is created for a queue that did not exist when the migration stopped.
    let fixture = Fixture::new();
    let queue = fixture.home.join(LOCAL_QUEUE);
    fs::remove_file(&queue).unwrap();
    let local = fixture.home.join(LOCAL_MAILBOXES);
    // The snapshot reads every file below the fixture root, so dangling links live elsewhere.
    let links = tempfile::tempdir().unwrap();
    let outside = links.path().canonicalize().unwrap();
    // A bare name gets the schema of the directory that it lands in, as an absolute path does.
    for (directory, name, version) in [
        (
            &fixture.home,
            "synthetic-bare.sqlite3",
            old_names::OLD_SCHEMA_VERSION,
        ),
        (&local, "mailboxes.sqlite3", old_names::OLD_SCHEMA_VERSION),
        (&outside, "synthetic-bare.sqlite3", p_999k::SCHEMA_VERSION),
    ] {
        assert_eq!(open_from(directory, name), [false, true]);
        assert_eq!(version_of(&directory.join(name)), version, "{directory:?}");
        fs::remove_file(directory.join(name)).unwrap();
    }
    // SQLite would read a `file:` URI as another name, so no queue is opened from one.
    assert_eq!(
        open_from(&outside, "file:synthetic-uri.sqlite3"),
        [false; 2]
    );
    assert!(!outside.join("synthetic-uri.sqlite3").exists());
    assert_eq!(open_from(&outside, "./file:literal.sqlite3"), [false, true]);
    assert!(outside.join("file:literal.sqlite3").is_file());
    crash_at(&fixture, false, 1).unwrap();
    let stopped = fixture.tree();
    let uri = format!("file:{}/synthetic-uri.sqlite3", fixture.home.display());
    let writable = format!("{uri}?mode=rwc");
    assert!(matches!(
        Queue::open(&uri),
        Err(p_999k::Error::Invalid("unsupported_queue_uri"))
    ));
    // Other names for the home queue, the added queue, and the directory of the added queue.
    std::os::unix::fs::symlink(fixture.home.join(QUEUE), outside.join("home-queue")).unwrap();
    std::os::unix::fs::symlink(&queue, outside.join("added-queue")).unwrap();
    std::os::unix::fs::symlink(&local, outside.join("added")).unwrap();
    assert!(!fixture.home.join(QUEUE).exists());
    let mut absent = vec![
        (&fixture.home, QUEUE),
        (&fixture.home, "mailboxes.sqlite3"),
        (&fixture.home, "local-mailboxes/mailboxes.sqlite3"),
        (&local, "mailboxes.sqlite3"),
        (&local, "./mailboxes.sqlite3"),
        (&local, "../999k-cloud-queue.sqlite3"),
        (&outside, "home-queue"),
        (&outside, "added-queue"),
        (&outside, "added/mailboxes.sqlite3"),
        (&outside, uri.as_str()),
        (&outside, writable.as_str()),
        (&local, "file:mailboxes.sqlite3"),
    ];
    if folds_case(&fixture.home) {
        absent.extend([
            (&fixture.home, "999K-CLOUD-QUEUE.sqlite3"),
            (&fixture.home, "LOCAL-MAILBOXES/MAILBOXES.sqlite3"),
            (&local, "MAILBOXES.sqlite3"),
        ]);
    }
    for _ in 0..2 {
        assert!(Queue::open(&queue).is_err());
        assert!(crate::runtime_profiles::init(&fixture.home, ADDED, true).is_err());
        for (directory, path) in &absent {
            assert_eq!(open_from(directory, path), [false; 2], "{path}");
            assert_eq!(fixture.tree(), stopped, "{path}");
        }
    }
    // Queues in memory are no files of the home.
    assert_eq!(open_from(&fixture.home, ":memory:"), [false, true]);
    // Another queue beside the added one stays open, and so does a distinct layout where the
    // volume keeps two spellings apart.
    assert_eq!(open_from(&local, "synthetic-other.sqlite3"), [false, true]);
    fs::remove_file(local.join("synthetic-other.sqlite3")).unwrap();
    if !folds_case(&fixture.home) {
        let distinct = fixture.home.join("LOCAL-MAILBOXES");
        mkdir(&distinct);
        for (directory, path) in [
            (&distinct, "mailboxes.sqlite3"),
            (&distinct, "MAILBOXES.sqlite3"),
            (&local, "MAILBOXES.sqlite3"),
        ] {
            assert_eq!(open_from(directory, path), [false, true], "{path}");
            fs::remove_file(directory.join(path)).unwrap();
        }
        fs::remove_dir(&distinct).unwrap();
    }
    fs::remove_dir_all(fixture.home.join(LOCAL_MAILBOXES)).unwrap();
    assert!(crate::runtime_profiles::init(&fixture.home, ADDED, true).is_err());
    assert!(!fixture.home.join(LOCAL_MAILBOXES).exists());
    // A home with hub files accepts a mailbox only in a directory that it already has.
    fixture.go(false).unwrap();
    mkdir(&fixture.home.join(LOCAL_MAILBOXES));
    add_mailbox(&fixture.home);
    assert_usable(&fixture.home);
}

#[test]
fn every_interruption_resumes_or_reverses() {
    if !alone() {
        return;
    }
    std::thread::scope(|scope| {
        for (reverse, resume) in [(false, true), (false, false), (true, true), (true, false)] {
            scope.spawn(move || interrupt(reverse, resume));
        }
    });
}

/// Stop after each recorded change, then continue or go back. This runs on every platform.
/// The tests in `killed` stop at every system call.
fn interrupt(reverse: bool, resume: bool) {
    for stop in 0.. {
        let fixture = Fixture::new();
        let old = fixture.tree();
        let mut current = None;
        if reverse {
            fixture.go(false).unwrap();
            current = Some(fixture.tree());
        }
        if crash_at(&fixture, reverse, stop).is_none() {
            assert!(stop > 20, "{stop}");
            break;
        }
        assert_closed(&fixture);
        let note = format!("after a stop at change {stop}");
        if reverse != resume {
            // Continue a migration, or return a partly reversed home to the current names.
            fixture.go(false).unwrap();
            fixture.assert_current();
            if let Some(current) = current {
                assert_eq!(fixture.tree(), current, "{note}");
            }
        }
        if !reverse || resume {
            fixture.go(true).unwrap();
            assert_eq!(fixture.tree(), old, "{note}");
        }
    }
}

#[test]
fn unexpected_state_stops_without_a_change() {
    if !alone() {
        return;
    }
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
    if !alone() {
        return;
    }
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
    if !alone() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let (home, _) = cloud_setup::initialize_home(&dir.path().join("fresh")).unwrap();
    let fake = Fake::default();
    let outside = Outside {
        agents: None,
        service: &fake,
        items: &fake,
        free: &free_bytes,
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

/// The first reason of a refusal. The home keeps its files, its queue, and its items.
fn refusal(fixture: &Fixture, reverse: bool) -> String {
    let before = fixture.tree();
    let items = fixture.fake.items.borrow().clone();
    let plan = fixture.go_with(reverse, false, &|| Ok(())).unwrap();
    assert_eq!(plan["state"], "blocked");
    let error = fixture.go(reverse).unwrap_err().to_string();
    assert_eq!(fixture.tree(), before);
    assert_eq!(*fixture.fake.items.borrow(), items);
    error
}

#[test]
fn a_locked_keychain_and_a_full_volume_stop_before_the_first_write() {
    if !alone() {
        return;
    }
    let fixture = Fixture::new();
    for reverse in [false, true] {
        fixture.fake.locked.set(true);
        assert!(refusal(&fixture, reverse).contains("Keychain is locked"));
        fixture.fake.locked.set(false);
        fixture.fake.free.set(Some(SPARE_BYTES));
        assert!(refusal(&fixture, reverse).contains("bytes free"));
        fixture.fake.free.set(None);
        assert_eq!(fixture.home.join(MIGRATION).exists(), reverse);
        fixture.go(reverse).unwrap();
    }
    // A reversal that has no item to rename does not need the Keychain.
    crash_at(&fixture, false, 3).unwrap();
    fixture.fake.locked.set(true);
    fixture.go(true).unwrap();
    assert!(free_bytes(&fixture.home).unwrap() > 0);
}

#[test]
fn an_unreadable_json_file_of_999k_stops_and_another_file_is_listed() {
    if !alone() {
        return;
    }
    for name in [
        "pigeonmq-cloud-muse-settings.json",
        "orca-ask-journal.json",
        "local-mailboxes/synthetic-policy.json",
        ".pigeonmq-lifecycle/relay-state.json",
    ] {
        let fixture = Fixture::new();
        private(&fixture.home.join(name), b"{ not json");
        assert!(refusal(&fixture, false).contains(name), "{name}");
        private(&fixture.home.join(name), b"{}");
        fixture.go(false).unwrap();
    }
    let fixture = Fixture::new();
    private(&fixture.home.join("my-notes.json"), b"{ not json");
    let kept = fixture.go(false).unwrap()["not_changed"].to_string();
    assert!(kept.contains("my-notes.json (could not"), "{kept}");
    assert_eq!(
        fs::read(fixture.home.join("my-notes.json")).unwrap(),
        b"{ not json"
    );
}

#[test]
fn recovery_loop_a_migration_reads_the_whole_relay_journal() {
    if !alone() {
        return;
    }
    let fixture = Fixture::new();
    let at = |name: &str| fixture.home.join(name);
    let padded = |bytes: &[u8], length: u64| {
        let mut bytes = bytes.to_vec();
        bytes.resize(length as usize, b' ');
        bytes
    };
    let cut = |bytes: &[u8], limit: u64| {
        let mut bytes = padded(bytes, limit);
        bytes.push(b'x');
        bytes
    };
    let journal = crate::async_relay::JOURNAL;
    let relay_limit = crate::async_relay::JOURNAL_LIMIT;
    let loads = || {
        let state = crate::async_relay::diagnostics(&fixture.home);
        assert_eq!(state["unconfirmed"], 0, "{state}");
    };

    // Answered rows in the compact form of the relay, beyond the ordinary limit.
    let requests: BTreeMap<_, _> = (0..42_000)
        .map(|row| {
            let entry = json!({"peer":"grok-bot","handle":"term_fixture","phase":"answered",
                "original_id":format!("msg_o{row:011}"),"updated_at":0});
            (format!("msg_{row:012}"), entry)
        })
        .collect();
    let relay = serde_json::to_vec(&json!({"requests":requests})).unwrap();
    assert!((JSON_LIMIT..relay_limit).contains(&(relay.len() as u64)));
    private(&at(journal), &relay);
    loads();
    let old = fixture.tree();

    // Interrupt, damage a journal, retry twice, repair it, and continue.
    crash_at(&fixture, false, 7).unwrap();
    let record = old_names::journal_path(&fixture.home);
    for (path, limit, reason) in [
        (at(journal), relay_limit, journal),
        (record, 1 << 20, "migration journal"),
    ] {
        let saved = fs::read(&path).unwrap();
        private(&path, &cut(&saved, limit));
        for _ in 0..2 {
            let error = fixture.go(false).unwrap_err().to_string();
            assert!(error.contains(reason), "{error}");
        }
        private(&path, &saved);
    }
    fixture.go(false).unwrap();
    fixture.assert_current();
    assert_eq!(fs::read(at(journal)).unwrap(), relay);
    loads();
    fixture.go(true).unwrap();
    assert_eq!(fs::read(at(journal)).unwrap(), relay);
    assert_eq!(fixture.tree(), old);

    // Only the journal of the relay, at the top of the home, has the larger limit.
    let managed = [
        (journal, relay_limit),
        ("orca-ingress.json", JSON_LIMIT),
        ("local-mailboxes/orca-ask-journal.json", JSON_LIMIT),
    ];
    for (name, limit) in managed {
        for bytes in [cut(b"{}", limit), padded(b"{}", limit + 1)] {
            private(&at(name), &bytes);
            assert!(refusal(&fixture, false).contains(name), "{name}");
            assert_eq!(fs::read(at(name)).unwrap(), bytes, "{name}");
        }
        private(&at(name), b"{}");
    }

    // At the exact limit a file is read. A person's file beyond it stays as it is.
    let policy = serde_json::to_vec(&json!({"principal":"muse","mailbox":"muse",
        "token_sha256":"keychain","operations":["read"],"enabled":false,"expires_at_ms":1,
        "registration":at("pigeonmq-cloud-registration.json")}))
    .unwrap();
    let mine = [
        ("cut-policy.json", cut(&policy, JSON_LIMIT)),
        ("long-policy.json", padded(&policy, JSON_LIMIT + 1)),
    ];
    let mut kept = mine.to_vec();
    kept.extend(managed.map(|(name, limit)| {
        let start: &[u8] = if name == journal { &relay } else { b"{}" };
        (name, padded(start, limit))
    }));
    for (name, bytes) in &kept {
        private(&at(name), bytes);
    }
    loads();
    let unchanged = || {
        for (name, bytes) in &kept {
            assert!(&fs::read(at(name)).unwrap() == bytes, "{name}");
        }
    };
    let listed = fixture.go(false).unwrap()["not_changed"].to_string();
    for (name, _) in &mine {
        assert!(listed.contains(&format!("{name} (could not")), "{listed}");
    }
    unchanged();
    fixture.go(true).unwrap();
    unchanged();
}

#[test]
fn recovery_loop_a_migration_rewrites_only_the_json_files_of_999k() {
    if !alone() {
        return;
    }
    let fixture = Fixture::new();
    let at = |name: &str| fixture.home.join(name);
    for directory in ["archive", "codex-state"] {
        mkdir(&at(directory));
    }
    // A person's documents. All but the first two are close to an input of 999K, and are not one.
    let documents = |registration: &str, policy: &str| {
        let (registration, policy) = (at(registration), at(policy));
        let identity = json!({"device":1,"inode":1});
        let relay = json!({"registration":registration,"state":policy,"command":"/usr/bin/true",
            "mailboxes":["muse"],"interval_secs":1});
        let grant = json!({"principal":"muse","mailbox":"muse","token_sha256":"keychain",
            "operations":["read"],"enabled":true,"expires_at_ms":1,"registration":registration});
        let with = |key: &str, value: Value| {
            let mut changed = grant.clone();
            changed[key] = value;
            changed
        };
        [
            (
                "my-notes.json",
                json!({"copied_from":registration,"file":policy,"keychain_service":"PigeonMQ Cloud"}),
            ),
            (
                "archive/pigeonmq-cloud-registration.json",
                json!([registration, policy]),
            ),
            (
                "profile-notes.json",
                json!({"profiles":[{"adapter":"cue","route":"/cue/mcp","policy":policy}],"note":"mine"}),
            ),
            (
                "routes.json",
                json!({"profiles":[{"name":"work","policy":policy}]}),
            ),
            (
                "team.json",
                json!({"principal":"me","mailbox":"desk","registration":registration}),
            ),
            (
                "typed-manifest.json",
                json!({"profiles":[{"adapter":1,"route":"/muse/mcp","policy":policy}]}),
            ),
            (
                "rows.json",
                json!({"profiles":[["muse","/muse/mcp",policy]]}),
            ),
            (
                "access-list.json",
                json!({"principals":[{"id":"me","token_sha256":"0","operations":policy}]}),
            ),
            (
                "hooks.json",
                json!({"principals":[],
                    "events":{"callback_hosts":[],"resolver":registration,"note":policy}}),
            ),
            ("switches.json", with("enabled", json!("yes"))),
            ("verbs.json", with("operations", json!(["deploy"]))),
            ("mail-list.json", with("senders", json!({"note":policy}))),
            (
                "editor.json",
                json!({"thread_id":7,"endpoint":policy,"cwd":"/tmp","registration":registration}),
            ),
            (
                "ports.json",
                json!({"hub_port":"8080","hub_token_file":policy}),
            ),
            (
                "releases.json",
                json!({"version":1,"queue_identity":policy}),
            ),
            (
                "inventory.json",
                json!({"version":1,"queue_identity":{"device":1,"inode":2,"note":policy}}),
            ),
            (
                "pairs.json",
                json!({"version":1,"queue_identity":[1,2],"email_relay":relay}),
            ),
            (
                "mail-setup.json",
                json!({"version":1,"queue_identity":identity,
                    "email_relay":{"registration":registration,"command":"/usr/bin/true"}}),
            ),
            (
                "tunnels.json",
                json!({"version":1,"queue_identity":identity,"dot_tunnel":{"home":policy}}),
            ),
        ]
    };
    let write = |registration: &str, policy: &str| {
        let mut written: Vec<_> = documents(registration, policy)
            .map(|(name, value)| (name, serde_json::to_vec_pretty(&value).unwrap()))
            .into();
        // A repeated key stops every reader of 999K. Only text can hold one.
        let registration = json!(at(registration));
        written.push((
            "twice.json",
            format!(
                r#"{{"thread_id":"t","thread_id":"t","endpoint":"/e","cwd":"/c","registration":{registration}}}"#
            )
            .into_bytes(),
        ));
        for (name, bytes) in &written {
            private(&at(name), bytes);
        }
        written
    };
    // Inputs of 999K under names that a person chose. Each holds paths that must follow the home.
    // A disabled or expired policy, and a token that is not created yet, still move.
    let inputs = |registration: &str, policy: &str, token: &str| {
        let (grok, home) = (policy.replace("-muse-", "-grok-bot-"), fixture.home.clone());
        let (registration, policy, token) = (at(registration), at(policy), at(token));
        [
            (
                "profiles.json",
                json!({"registration":registration,"profiles":[
                    {"adapter":"muse","route":"/muse/mcp","policy":policy},
                    {"adapter":"grok-bot","route":"/grok/mcp","policy":grok,"wake_files_dir":home}]}),
            ),
            (
                "approved-policy.json",
                json!({"principal":"muse","mailbox":"muse","token_sha256":"keychain","enabled":false,
                    "operations":["read","send"],"expires_at_ms":1,"registration":registration}),
            ),
            (
                "older-policy.json",
                json!({"principal":"grok-bot","mailbox":"grok-bot","token_sha256":"0".repeat(64),
                    "enabled":true,"operations":["wait","reply"],"expires_at_ms":u64::MAX,
                    "senders":["muse"],"registration":registration}),
            ),
            (
                "dot.json",
                json!({"principal":"p","mailbox":"dot","token_sha256":"0".repeat(64),"enabled":true,
                    "registration":registration,
                    "events":{"callback_hosts":["a.example"],"resolver":token}}),
            ),
            (
                "bearers.json",
                json!({"principals":[{"id":"codex-cloud","token_sha256":"keychain",
                        "operations":["request","inspect_dlq"],"send_to":[],"mailboxes":[],
                        "revoked":true}],
                    "events":{"callback_hosts":[],"resolver":token,"allow_nonexpiring":false}}),
            ),
            (
                "codex-binding.json",
                json!({"thread_id":"t","endpoint":"/tmp/app.sock","cwd":home,
                    "approved_inputs":["old"],"registration":registration}),
            ),
            (
                "a2a.json",
                json!({"hub_port":1,"hub_token_file":token,"agent_token_file":null,
                    "endpoint":"https://agent.example.com"}),
            ),
            (
                "a2a-card.json",
                json!({"mailbox":"helper","stream":true,"hub_port":1,"hub_token_file":token,
                    "agent_card_url":"https://agent.example.com/card","agent_token_file":token}),
            ),
            (
                "companions.json",
                json!({"version":1,"queue_identity":{"device":1,"inode":1},"codex_tunnel":null,
                    "dot_tunnel":{"executable":"/usr/bin/true","args":[token],
                        "working_directory":home,"home":home,"path":[home]},
                    "email_relay":{"registration":registration,"state":policy,
                        "command":"/usr/bin/true","mailboxes":["muse"],"interval_secs":1}}),
            ),
            (
                "codex-state/codex-local-receiver.json",
                json!({"binding":{"registration":registration},"completed":false}),
            ),
        ]
    };
    let read =
        |name: &str| -> Value { serde_json::from_slice(&fs::read(at(name)).unwrap()).unwrap() };
    let old = [
        "pigeonmq-cloud-registration.json",
        "pigeonmq-cloud-muse-policy.json",
        "pigeonmq-cloud-dot-token",
    ];
    let new = [
        "999k-cloud-registration.json",
        "999k-cloud-muse-policy.json",
        "999k-cloud-dot-token",
    ];
    for (name, value) in inputs(old[0], old[1], old[2]) {
        private(&at(name), &serde_json::to_vec(&value).unwrap());
    }
    let mine = write(old[0], old[1]);
    let changed = |mine: &[(&'static str, Vec<u8>)]| -> BTreeSet<&'static str> {
        mine.iter()
            .filter(|(name, bytes)| &fs::read(at(name)).unwrap() != bytes)
            .map(|(name, _)| *name)
            .collect()
    };
    let untouched = |mine: &[(&'static str, Vec<u8>)], note: &str| {
        assert_eq!(changed(mine), BTreeSet::new(), "{note}");
    };
    let listed = |plan: &Value, mine: &[(&'static str, Vec<u8>)]| {
        let kept = plan["not_changed"].to_string();
        for (name, _) in mine {
            assert!(kept.contains(&format!("{name} (")), "{name}: {kept}");
        }
    };

    // Stop inside the JSON step, right after an input under a chosen name is rewritten.
    let stop_in_json = |reverse: bool| {
        let before = fs::read(at("a2a.json")).unwrap();
        let result = fixture.go_with(reverse, true, &|| {
            if fs::read(at("a2a.json")).unwrap() == before {
                Ok(())
            } else {
                Err(fail("synthetic crash"))
            }
        });
        assert_eq!(result.unwrap_err().to_string(), "synthetic crash");
    };

    // Stop the migration there, then continue.
    stop_in_json(false);
    let mut rewritten = changed(&mine);
    let plan = fixture.go(false).unwrap();
    rewritten.extend(changed(&mine));
    assert_eq!(rewritten, BTreeSet::new(), "stopped and resumed migration");
    for (name, value) in inputs(new[0], new[1], new[2]) {
        assert_eq!(read(name), value, "{name}");
    }
    listed(&plan, &mine);
    // The documents change to current paths. A reversal keeps them too, when stopped and twice.
    let mine = write(new[0], new[1]);
    assert_eq!(fixture.go(false).unwrap()["state"], "current");
    for stop in [3, 9] {
        crash_at(&fixture, true, stop).unwrap();
        untouched(&mine, "stopped reversal");
        fixture.go(false).unwrap();
        untouched(&mine, "resumed migration");
    }
    stop_in_json(true);
    untouched(&mine, "reversal stopped in the JSON step");
    listed(&fixture.go(true).unwrap(), &mine);
    assert_eq!(fixture.go(true).unwrap()["state"], "old");
    untouched(&mine, "reversal");
    for (name, value) in inputs(old[0], old[1], old[2]) {
        assert_eq!(read(name), value, "{name}");
    }
}

#[test]
fn recovery_loop_a_migration_holds_every_lock_or_stops() {
    if !alone() {
        return;
    }
    let fixture = Fixture::new();
    let outside = Outside {
        agents: None,
        service: &fixture.fake,
        items: &fixture.fake,
        free: &free_bytes,
        checkpoint: &|| Ok(()),
    };
    let run = Move {
        home: fixture.home.clone(),
        reverse: false,
        outside: &outside,
    };
    let old_queue = fixture.home.join(old_names::old_queue());
    let hub = crate::local_http::hub_queue_lock_path(&old_queue);
    let renamed = crate::local_http::hub_queue_lock_path(&fixture.home.join(QUEUE));
    let life = fixture.home.join(".pigeonmq-lifecycle/lifecycle.lock");
    let runner = fixture.home.join("pigeonmq-cloud-run.lock");
    let bridge = fixture
        .home
        .join("pigeonmq-cloud-queue.sqlite3.pigeonmq-cloud-codex.lock");
    let take = |path: &Path| {
        if !path.exists() {
            private(path, b"");
        }
        try_lock(path).unwrap().unwrap()
    };
    let reset = || {
        for path in [&hub, &renamed, &runner, &bridge] {
            let _ = fs::remove_file(path);
        }
    };
    let mut admitted = Vec::new();

    // A process that started after the plan and before the locks.
    let other = take(&life);
    for _ in 0..2 {
        assert!(run.hold_locks().unwrap_err().to_string().contains("in use"));
    }
    drop(other);

    // Another process acts after the look for lock files. Each case is tried twice.
    type Act<'a> = &'a dyn Fn() -> Option<File>;
    let cases: [(&str, Act<'_>); 5] = [
        ("a hub took the missing hub lock", &|| Some(take(&hub))),
        ("a runner lock appeared", &|| Some(take(&runner))),
        ("a held lock file was replaced", &|| {
            fs::remove_file(&life).unwrap();
            Some(take(&life))
        }),
        ("the hub lock has the other spelling", &|| {
            Some(take(&renamed))
        }),
        ("an app bridge started", &|| {
            private(&bridge, b"");
            None
        }),
    ];
    for (name, act) in cases {
        for _ in 0..2 {
            reset();
            let other = RefCell::new(None);
            if run
                .hold_locks_around(|| *other.borrow_mut() = act())
                .is_ok()
            {
                admitted.push(name);
            }
        }
    }
    assert!(admitted.is_empty(), "{admitted:?}");

    // A lock file that nothing holds is not held by the migration until it locks it.
    reset();
    let held = run.hold_locks_around(|| private(&hub, b"")).unwrap();
    assert!(try_lock(&hub).unwrap().is_none());
    drop(held);
    // An interrupted run renamed the lock and not the queue. Hold it, and make no second one.
    reset();
    private(&renamed, b"");
    let held = run.hold_locks().unwrap();
    assert!(try_lock(&renamed).unwrap().is_none());
    assert!(!hub.exists());
    drop(held);
    // With no lock file, the hub lock is made and held.
    reset();
    let held = run.hold_locks().unwrap();
    assert!(try_lock(&hub).unwrap().is_none());
    drop(held);
    reset();
    fixture.go(false).unwrap();
    fixture.assert_current();

    // The backup comes before the journal that refuses other commands. A runner and a
    // lifecycle command must find their locks held, also where no file or directory existed.
    let names = [
        "pigeonmq-cloud-run.lock",
        ".pigeonmq-lifecycle/lifecycle.lock",
    ];
    // As those commands do: make what is missing, then try the lock without waiting.
    let taken = |home: &Path| {
        names.map(|name| {
            let path = home.join(name);
            if !path.parent().unwrap().exists() {
                mkdir(path.parent().unwrap());
            }
            if !path.exists() {
                private(&path, b"");
            }
            try_lock(&path).unwrap().is_some()
        })
    };
    for keep_directory in [true, false] {
        let fixture = Fixture::new();
        let directory = fixture.home.join(".pigeonmq-lifecycle");
        if keep_directory {
            fs::remove_file(directory.join("lifecycle.lock")).unwrap();
        } else {
            fs::remove_dir_all(&directory).unwrap();
        }
        let sibling = tempfile::tempdir().unwrap();
        fs::set_permissions(sibling.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let seen = RefCell::new(Vec::new());
        let during_backup = |stop: bool| {
            fixture.go_with(false, true, &|| {
                if fixture.home.join(MIGRATION).join("journal.json").exists() {
                    return Ok(());
                }
                seen.borrow_mut()
                    .push((taken(&fixture.home), taken(sibling.path())));
                if stop {
                    Err(fail("synthetic crash"))
                } else {
                    Ok(())
                }
            })
        };
        for _ in 0..2 {
            let error = during_backup(true).unwrap_err();
            assert_eq!(error.to_string(), "synthetic crash");
            assert!(old_names::journal(&fixture.home).unwrap().is_none());
        }
        during_backup(false).unwrap();
        assert_eq!(
            *seen.borrow(),
            [([false; 2], [true; 2]); 3],
            "directory kept: {keep_directory}"
        );
        fixture.assert_current();
        for name in names {
            assert!(!fixture.home.join(name).exists(), "{name}");
        }
        fixture.go(true).unwrap();
        for name in names {
            assert!(fixture.home.join(name).exists(), "{name}");
        }
        assert!(!fixture.home.join("999k-cloud-run.lock").exists());
        assert!(!fixture.home.join(".999k-lifecycle").exists());
    }
}

#[test]
fn a_repeated_run_removes_only_its_own_staged_files() {
    if !alone() {
        return;
    }
    let staged = |stem: &str| format!("{stem}{}.tmp", uuid::Uuid::new_v4());
    for reverse in [false, true] {
        let fixture = Fixture::new();
        crash_at(&fixture, false, 6).unwrap();
        let at = |name: String| fixture.home.join(name);
        let guard = at(staged("999k-cloud-queue."));
        old_names::write_guard(&guard).unwrap();
        let [empty, json] = ["999k-cloud-queue.", ".p999k-"].map(|stem| at(staged(stem)));
        private(&empty, b"");
        private(&json, b"{}");
        // A wrong name, header, mode, or link count belongs to somebody else.
        let named = at("999k-cloud-queue.mine.tmp".into());
        old_names::write_guard(&named).unwrap();
        let [header, mode, linked] = [(); 3].map(|()| at(staged("999k-cloud-queue.")));
        private(&header, b"a person's own file");
        old_names::write_guard(&mode).unwrap();
        fs::set_permissions(&mode, fs::Permissions::from_mode(0o400)).unwrap();
        old_names::write_guard(&linked).unwrap();
        fs::hard_link(&linked, at("second link".into())).unwrap();
        fixture.go(reverse).unwrap();
        for path in [guard, empty, json] {
            assert!(!path.exists(), "{path:?}");
        }
        for path in [named, header, mode, linked] {
            assert!(path.exists(), "{path:?}");
        }
    }
}

#[test]
fn a_repeated_run_still_lists_every_job_to_start() {
    if !alone() {
        return;
    }
    let fixture = Fixture::new();
    let starts = |plan: &Value| {
        let mut list: Vec<_> = plan["start_after"].as_array().unwrap().clone();
        list.sort_by_key(Value::to_string);
        list
    };
    let expected = starts(&fixture.go_with(false, false, &|| Ok(())).unwrap());
    assert_eq!(expected.len(), 2);
    for stop in 0.. {
        let fixture = Fixture::new();
        if crash_at(&fixture, false, stop).is_none() {
            break;
        }
        if old_names::is_old(&fixture.home) || old_names::stopped(&fixture.home).unwrap().is_some()
        {
            assert_eq!(starts(&fixture.go(false).unwrap()).len(), 2, "{stop}");
        }
    }
}

#[test]
fn a_home_that_can_return_allocates_only_old_identities() {
    if !alone() {
        return;
    }
    let fixture = Fixture::new();
    let check = |old: bool| {
        let life = old_names::file(&fixture.home, LIFECYCLE);
        for home in [
            fixture.home.clone(),
            fixture.home.join(LOCAL_MAILBOXES),
            life.join("initial-cue"),
        ] {
            let storage = generation::new_storage(&home);
            assert_eq!(storage.starts_with("pigeonmq-generation:"), old, "{home:?}");
            let policy = cloud_setup::dot_policy(&home, Path::new("/synthetic"));
            let expected = if old {
                "pigeonmq-cloud-dot"
            } else {
                "999k-cloud-dot"
            };
            assert_eq!(policy["principal"], expected, "{home:?}");
        }
    };
    check(true);
    fixture.go(false).unwrap();
    check(true);
    // Without the migration record and the guard, this home cannot return.
    fs::remove_dir_all(fixture.home.join(MIGRATION)).unwrap();
    fs::remove_file(fixture.home.join(old_names::old_queue())).unwrap();
    check(false);
}

#[test]
fn another_home_keeps_its_launch_agents() {
    if !alone() {
        return;
    }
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

/// The Keychain calls of this program on a Keychain file of their own. macOS reads the default
/// Keychain and the search list from HOME, so a child with a temporary HOME cannot see or
/// change the ones of the person who runs the test. No call here may show a question.
#[cfg(target_os = "macos")]
mod real_keychain {
    use super::*;
    use std::process::Command;

    fn security(home: &Path, args: &[&str]) -> String {
        let output = Command::new("/usr/bin/security")
            .env("HOME", home)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap()
    }

    #[test]
    #[ignore = "makes a temporary Keychain file"]
    fn a_rename_needs_an_unlocked_keychain_and_never_asks() {
        // This test runs again with a temporary HOME and a Keychain file of its own.
        if let Some(file) = std::env::var_os("P999K_TEST_KEYCHAIN") {
            return rename_in(file.to_str().unwrap());
        }
        let person = PathBuf::from(std::env::var_os("HOME").unwrap());
        let list = || security(&person, &["list-keychains"]);
        let before = list();
        let user = tempfile::tempdir().unwrap();
        for name in ["Library", "Library/Preferences", "Library/Keychains"] {
            mkdir(&user.path().join(name));
        }
        assert!(!security(user.path(), &["list-keychains"]).contains("login"));
        let file = user.path().canonicalize().unwrap().join("test.keychain-db");
        let file = file.to_str().unwrap();
        security(user.path(), &["create-keychain", "-p", "test", file]);
        security(user.path(), &["set-keychain-settings", file]);
        security(user.path(), &["list-keychains", "-s", file]);
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", std::thread::current().name().unwrap()])
            .args(["--ignored", "--nocapture", "--test-threads=1"])
            .env("HOME", user.path())
            .env("P999K_TEST_KEYCHAIN", file)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        print!("{text}");
        eprint!("{}", String::from_utf8_lossy(&output.stderr));
        // A name that matches no test also exits with success.
        assert!(output.status.success() && text.contains("test result: ok. 1 passed;"));
        assert_eq!(list(), before);
        assert!(!before.contains(file));
    }

    fn rename_in(file: &str) {
        let _no_prompts = cloud_credentials::without_prompts().unwrap();
        let user = PathBuf::from(std::env::var_os("HOME").unwrap());
        let list = security(&user, &["list-keychains"]);
        assert!(list.contains(file) && !list.contains("login"), "{list}");

        let fixture = Fixture::new();
        let program = std::env::current_exe().unwrap();
        let add = |slug: &str, trusted: &str| {
            let account = fixture.item("PigeonMQ Cloud", slug).account;
            let item = ["-s", "PigeonMQ Cloud", "-a", &account, "-w", "test-value"];
            let end = ["-T", trusted, file];
            security(
                &user,
                &[&["add-generic-password"], &item[..], &end].concat(),
            );
        };
        let go = |reverse| {
            migrate(
                &fixture.home,
                reverse,
                true,
                &Outside {
                    agents: None,
                    service: &fixture.fake,
                    items: &SystemItems,
                    free: &free_bytes,
                    checkpoint: &|| Ok(()),
                },
            )
        };
        let before = fixture.tree();
        let refused = || {
            let error = go(false).unwrap_err().to_string();
            assert!(error.contains("Keychain is locked"), "{error}");
            assert_eq!(fixture.tree(), before);
            assert!(!fixture.home.join(MIGRATION).exists());
        };
        add("muse", program.to_str().unwrap());
        security(&user, &["lock-keychain", file]);
        refused();
        security(&user, &["unlock-keychain", "-p", "test", file]);
        // An item that trusts only another program.
        add("dot", "/usr/bin/true");
        refused();
        let other = fixture.item("PigeonMQ Cloud", "dot").account;
        security(
            &user,
            &[
                "delete-generic-password",
                "-s",
                "PigeonMQ Cloud",
                "-a",
                &other,
                file,
            ],
        );

        let [old, new] =
            ["PigeonMQ Cloud", "999K Cloud"].map(|service| fixture.item(service, "muse"));
        for reverse in [false, true] {
            go(reverse).unwrap();
            let (present, absent) = if reverse { (&old, &new) } else { (&new, &old) };
            assert!(SystemItems.exists(present).unwrap() && SystemItems.readable(present).unwrap());
            assert!(!SystemItems.exists(absent).unwrap());
            assert!(security(&user, &["dump-keychain", file]).contains(present.service));
        }
        assert_eq!(fixture.tree(), before);
    }
}

#[cfg(target_os = "macos")]
#[path = "migrate_names_kill_tests.rs"]
mod killed;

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
                    free: &free_bytes,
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

        /// A Dot subscription with the owner that this build gives a new Dot policy.
        fn subscribe_dot(&self) {
            use p_999k::events::{
                callback_transport::CallbackResponse, subscriptions::SubscriptionStore,
            };
            let registration = old_names::file(&self.home, "999k-cloud-registration.json");
            private(
                &registration,
                br#"{"cue":{"mailbox":"cue","revoked":false},"dot":{"mailbox":"dot","revoked":false},"instinct":{"mailbox":"instinct","revoked":false}}"#,
            );
            let token = "synthetic-dot-token";
            let owner = &cloud_setup::dot_policy(&self.home, &registration)["principal"];
            let policy = json!({"principal": owner, "mailbox": "dot", "enabled": true,
                "token_sha256": cloud_credentials::sha256(token.as_bytes()),
                "senders": ["cue"], "callback_hosts": ["callback.example.com"]});
            let path = self.root.path().join("dot-events.json");
            private(&path, &serde_json::to_vec(&policy).unwrap());
            let store = SubscriptionStore::new(old_names::file(&self.home, QUEUE), &path, true);
            store.prepare_local().unwrap();
            let request = json!({"name":"p-999k.message.created","arguments":{"recipient":"dot"},
                "delivery":{"mode":"webhook","url":"https://callback.example.com/events",
                    "secret":format!("whsec_{}", "A".repeat(43) + "=")}});
            let now = || {
                let now = std::time::SystemTime::now();
                now.duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs_f64()
            };
            store
                .subscribe(
                    policy["principal"].as_str().unwrap(),
                    token,
                    &request,
                    now,
                    |_, call| {
                        let body: Value = serde_json::from_slice(call.body).unwrap();
                        let body = json!({"challenge": body["challenge"]})
                            .to_string()
                            .into_bytes();
                        Ok(CallbackResponse { status: 200, body })
                    },
                )
                .unwrap();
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

        // Dot subscribes while the home has its current names.
        pair.subscribe_dot();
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
            br#"{"cue":{"mailbox":"cue","revoked":false},"dot":{"mailbox":"dot","revoked":false},"instinct":{"mailbox":"instinct","revoked":true}}"#,
        );
        let count = pair.messages();
        pair.migrate(true).unwrap();
        assert_eq!(pair.messages(), count);
        // 0.3.18 finds the subscription under the owner that it knows.
        let doctor = old(&["doctor"]);
        let doctor: Value = serde_json::from_slice(&doctor.stdout).unwrap();
        let events = &doctor["peers"]["by_peer"]["dot"]["detail"];
        assert_eq!(events["active_subscriptions"], 1, "{doctor}");
        assert_eq!(events["mismatched_active_subscriptions"], 0, "{doctor}");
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
