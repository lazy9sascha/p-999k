//! A real SIGKILL before every state-changing system call of a migration and of a reversal.
//!
//! `migrate_names_kill.c` counts the calls below the fixture directory: file creation, write,
//! truncation, rename, link, mode change, and removal, from this program and from SQLite. A stop
//! before call N+1 is also a stop after call N. Each Keychain item is a file here, so its
//! rename is one of the calls.
use super::*;
use std::{
    os::unix::process::ExitStatusExt,
    process::{Command, ExitStatus},
    sync::atomic::{AtomicUsize, Ordering},
};

struct ItemFiles(PathBuf);

impl ItemFiles {
    fn path(&self, item: &Item) -> PathBuf {
        self.0.join(format!("{} {}", item.service, item.account))
    }
}

impl ItemNames for ItemFiles {
    fn exists(&self, item: &Item) -> io::Result<bool> {
        Ok(self.path(item).exists())
    }
    fn readable(&self, _: &Item) -> io::Result<bool> {
        Ok(true)
    }
    fn change_service(&self, from: &Item, to: &Item) -> io::Result<()> {
        fs::rename(self.path(from), self.path(to))
    }
}

/// The program that is stopped. It is a second process of a kill case, with `KILL_ROOT` set.
fn stopped_program(root: &Path) {
    let result = migrate(
        &root.join("home"),
        std::env::var_os("KILL_REVERSE").is_some(),
        true,
        &Outside {
            agents: Some(&root.join("agents")),
            service: &Fake::default(),
            items: &ItemFiles(root.join("items")),
            free: &free_bytes,
            checkpoint: &|| Ok(()),
        },
    );
    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(3);
    }
}

#[derive(Clone, Copy)]
enum Stop {
    Never,
    Kill(usize),
    /// The call reports a full volume.
    Full(usize),
}

/// One fixture path. Names in a home depend on its path, so a copy must return to it.
struct Place<'a> {
    fixture: Fixture,
    library: &'a Path,
    /// The kill case. It runs again as the program that is stopped.
    test: String,
}

impl Place<'_> {
    fn new(library: &Path) -> Place<'_> {
        let fixture = Fixture::new();
        let test = std::thread::current().name().unwrap().to_owned();
        let place = Place {
            fixture,
            library,
            test,
        };
        mkdir(&place.root().join("items"));
        let items = ItemFiles(place.root().join("items"));
        for item in place.fixture.fake.items.borrow().iter() {
            private(&items.path(item), b"");
        }
        place
    }

    fn root(&self) -> &Path {
        self.fixture.home.parent().unwrap()
    }

    fn save(&self) -> tempfile::TempDir {
        let saved = tempfile::tempdir().unwrap();
        copy(self.root(), saved.path());
        saved
    }

    fn restore(&self, saved: &tempfile::TempDir) {
        for entry in fs::read_dir(self.root()).unwrap() {
            fs::remove_dir_all(entry.unwrap().path()).unwrap();
        }
        copy(saved.path(), self.root());
    }

    fn run(&self, reverse: bool, stop: Stop, log: Option<&Path>) -> (ExitStatus, String) {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", &self.test])
            .args(["--nocapture", "--test-threads=1"])
            .env("DYLD_INSERT_LIBRARIES", self.library)
            .env("KILL_ROOT", self.root());
        if reverse {
            command.env("KILL_REVERSE", "1");
        }
        match stop {
            Stop::Never => {}
            Stop::Kill(call) => {
                command.env("KILL_AT", call.to_string());
            }
            Stop::Full(call) => {
                command
                    .env("KILL_AT", call.to_string())
                    .env("KILL_ERRNO", libc::ENOSPC.to_string());
            }
        }
        if let Some(log) = log {
            command.env("KILL_LOG", log);
        }
        let output = command.output().unwrap();
        let text = String::from_utf8_lossy(&output.stderr).into_owned();
        // A name that matches no test also exits with success.
        let ran = String::from_utf8_lossy(&output.stdout).contains("test result: ok. 1 passed;");
        assert!(ran || !output.status.success(), "{}: {text}", self.test);
        (output.status, text)
    }

    fn finish(&self, reverse: bool, note: &str) {
        let (status, text) = self.run(reverse, Stop::Never, None);
        assert!(status.success(), "{note}: {text}");
    }

    /// The state that a person sees, without a plist that was staged and not published. Its
    /// folder belongs to launchd, so the migration leaves that file.
    fn state(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut tree = self.fixture.tree();
        tree.retain(|path, _| {
            path.parent() != Some(&self.fixture.agents)
                || path.extension().is_some_and(|kind| kind == "plist")
        });
        tree
    }

    fn assert_state(&self, expected: &BTreeMap<PathBuf, Vec<u8>>, note: &str) {
        let found = self.state();
        let differ: BTreeSet<_> = found
            .iter()
            .filter(|(path, bytes)| expected.get(*path) != Some(bytes))
            .chain(
                expected
                    .iter()
                    .filter(|(path, _)| !found.contains_key(*path)),
            )
            .map(|(path, _)| path.strip_prefix(self.root()).unwrap())
            .collect();
        assert!(differ.is_empty(), "{note}: {differ:?}");
        let journal = old_names::journal(&self.fixture.home).unwrap();
        assert!(
            journal.is_none_or(|journal| journal["complete"] == true),
            "{note}"
        );
    }

    fn assert_nothing_staged(&self, note: &str) {
        let records = entries(&self.fixture.home.join(MIGRATION));
        let staged = records.iter().find(|name| name.ends_with(".tmp"));
        assert_eq!(staged, None, "{note}");
    }
}

fn entries(directory: &Path) -> Vec<String> {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

fn copy(from: &Path, to: &Path) {
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            mkdir(&target);
            copy(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).unwrap();
        }
    }
}

fn library(directory: &Path) -> PathBuf {
    let library = directory.join("kill.dylib");
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/cloud/migrate_names_kill.c");
    let status = Command::new("cc")
        .args(["-Wall", "-Werror", "-dynamiclib", "-o"])
        .args([&library, &source])
        .status()
        .unwrap();
    assert!(status.success());
    library
}

/// Stop one direction at each call. `again` starts from a home that has an earlier backup.
fn stop_at_each_call(reverse: bool, again: bool) {
    if let Some(root) = std::env::var_os("KILL_ROOT") {
        return stopped_program(Path::new(&root));
    }
    if !alone() {
        return;
    }
    let tools = tempfile::tempdir().unwrap();
    let library = library(tools.path());
    let log = tools.path().join("calls");
    let next = AtomicUsize::new(1);
    let total = {
        let place = Place::new(&library);
        prepare(&place, reverse, again);
        let (status, text) = place.run(reverse, Stop::Never, Some(&log));
        assert!(status.success(), "{text}");
        let calls = fs::read_to_string(&log).unwrap();
        report(&calls);
        calls.lines().count()
    };
    assert!(total > 80, "{total}");
    let workers = std::thread::available_parallelism().map_or(2, |count| (count.get() / 2).max(2));
    // A child that starts while a fixture is written can inherit its lock for a moment.
    let places: Vec<_> = (0..workers).map(|_| Place::new(&library)).collect();
    let (next, places) = (&next, places.into_iter());
    std::thread::scope(|scope| {
        for place in places {
            scope.spawn(move || {
                let (start, goal) = prepare(&place, reverse, again);
                let saved = place.save();
                loop {
                    let call = next.fetch_add(1, Ordering::Relaxed);
                    if call > total {
                        break;
                    }
                    // Another call for the second stop, spread over the whole run.
                    let second = 1 + call * 7919 % total;
                    check(&place, &saved, reverse, (call, second), (&start, &goal));
                }
            });
        }
    });
}

type State = BTreeMap<PathBuf, Vec<u8>>;

/// Reach the start of the run. Return the states before and after a run that does not stop.
fn prepare(place: &Place<'_>, reverse: bool, again: bool) -> (State, State) {
    if again {
        place.finish(false, "prepare");
        place.finish(true, "prepare");
    }
    let old = place.state();
    place.finish(false, "prepare");
    let current = place.state();
    place.fixture.home_is_current();
    if reverse {
        return (current, old);
    }
    place.finish(true, "prepare");
    if !again {
        fs::remove_dir_all(place.fixture.home.join(MIGRATION)).unwrap();
    }
    assert!(place.state() == old);
    (old, current)
}

fn check(
    place: &Place<'_>,
    saved: &tempfile::TempDir,
    reverse: bool,
    (call, second): (usize, usize),
    (start, goal): (&State, &State),
) {
    let kill = |reverse, call| {
        let (status, text) = place.run(reverse, Stop::Kill(call), None);
        assert_eq!(status.signal(), Some(libc::SIGKILL), "call {call}: {text}");
    };
    // Resume.
    place.restore(saved);
    kill(reverse, call);
    assert_closed(&place.fixture);
    place.finish(reverse, &format!("resume after call {call}"));
    place.assert_state(goal, &format!("resume after call {call}"));
    place.assert_nothing_staged(&format!("resume after call {call}"));
    // Go back.
    place.restore(saved);
    kill(reverse, call);
    // Before the journal is written the home is unchanged, and going back does nothing.
    let started = old_names::stopped(&place.fixture.home).unwrap().is_some();
    place.finish(!reverse, &format!("go back after call {call}"));
    place.assert_state(start, &format!("go back after call {call}"));
    if started {
        place.assert_nothing_staged(&format!("go back after call {call}"));
    }
    // Change the direction, stop again, and then continue in each direction.
    for direction in [reverse, !reverse] {
        let note = format!("stop at {call}, turn, stop at {second}, then {direction}");
        place.restore(saved);
        kill(reverse, call);
        // This run can end before the second stop.
        place.run(!reverse, Stop::Kill(second), None);
        assert_closed(&place.fixture);
        place.finish(direction, &note);
        place.assert_state(if direction == reverse { goal } else { start }, &note);
    }
    // The same call fails instead, as on a full volume.
    place.restore(saved);
    let (status, text) = place.run(reverse, Stop::Full(call), None);
    assert!(status.success() || status.code() == Some(3), "{text}");
    place.finish(reverse, &format!("repeat after an error at call {call}"));
    place.assert_state(goal, &format!("repeat after an error at call {call}"));
}

/// Print each kind of call once, in order. Use `--nocapture` to read it.
fn report(calls: &str) {
    let mut lines: Vec<(String, usize)> = Vec::new();
    for line in calls.lines() {
        let line = line
            .split_inclusive(['.', '-', ' ', '/'])
            .map(|part| {
                let word = part.trim_end_matches(['.', '-', ' ', '/']);
                let hex = word.len() >= 4 && word.bytes().all(|b| b.is_ascii_hexdigit());
                if hex { "*".into() } else { part.to_owned() }
            })
            .collect::<String>()
            .replace("*****", "<uuid>.");
        match lines.last_mut() {
            Some((last, count)) if *last == line => *count += 1,
            _ => lines.push((line, 1)),
        }
    }
    println!("{} calls", calls.lines().count());
    for (line, count) in lines {
        println!("{count:4} {line}");
    }
}

#[test]
fn a_first_migration_survives_a_kill_at_every_call() {
    stop_at_each_call(false, false);
}

#[test]
fn a_second_migration_survives_a_kill_at_every_call() {
    stop_at_each_call(false, true);
}

#[test]
fn a_reversal_survives_a_kill_at_every_call() {
    stop_at_each_call(true, false);
}
