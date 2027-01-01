//! One open-mail condition for `wait`, `read` and `inbox`.
//! A file under `src/` that is not in the list, or a different count, fails this test.
//! Use `src/open_mail.rs`, or add an exception with a reason.
//! Code in a `#[cfg(test)]` module, and a file with `tests` in its name, does not count.
//! This test reads source text, so a condition with a different spelling needs a reviewer.

use std::fs;
use std::path::{Path, PathBuf};

const CONDITION: &str = "acknowledged_at_ms IS NULL";
const USE_SHARED: &str = "Use src/open_mail.rs, or add an exception with a reason.";
type Exception = (&'static str, usize, &'static str);

/// Each reason comes from the code at that file. These are not a second rule for
/// `wait`, `read` or `inbox`.
#[rustfmt::skip]
const EXCEPTIONS: &[Exception] = &[
    ("src/adapters/grok_bot/grok_wake.rs", 1, "The GrokBot wake scans never-claimed rows."),
    ("src/arrival_notify.rs", 1, "The arrival notice takes the next unclaimed row."),
    ("src/deferred_terminal.rs", 1, "A completion writes an ACK only on an open answer."),
    ("src/events/delivery.rs", 3, "Dot Events selects, reserves and confirms callback rows."),
    ("src/lib.rs", 3, "A claim and a lease renewal use an open row."),
    ("src/mailbox/engine.rs", 1, "Doctor counts answers whose original has no ACK."),
    ("src/old_names.rs", 2, "A reversal counts unfinished rows that 0.3.18 still owns."),
    ("src/open_mail.rs", 2, "Wait uses the shared check. Doctor scans rows that check cannot compare."),
    ("src/queue_read.rs", 4, "Dead letters, the send limit and two inspections count open rows."),
    ("src/receiver/receiver_api.rs", 1, "The receiver claims the next open row of an active sender."),
    ("src/runtime_admission.rs", 1, "An admission starts only while the claimed row is open."),
];

#[test]
fn a_second_open_mail_condition_fails() {
    assert!(EXCEPTIONS.iter().all(|p| !p.2.is_empty()));
    let mut listed = EXCEPTIONS.iter().map(|p| p.0).collect::<Vec<_>>();
    let count = listed.len();
    listed.sort_unstable();
    listed.dedup();
    assert_eq!(listed.len(), count, "the exception list names a file twice");
    let found = open_mail_files();
    let mut problems = Vec::new();
    for (file, count) in &found {
        match EXCEPTIONS.iter().find(|p| p.0 == file) {
            None => problems.push(format!(
                "{file}: {count} of `{CONDITION}`, and no list entry."
            )),
            Some(p) if p.1 != *count => problems.push(format!(
                "{file}: {count} of `{CONDITION}`, and the list has {} ({}).",
                p.1, p.2
            )),
            Some(_) => {}
        }
    }
    for p in EXCEPTIONS {
        if !found.iter().any(|(file, _)| file == p.0) {
            problems.push(format!(
                "{}: 0 of `{CONDITION}`, and the list has {} ({}).",
                p.0, p.1, p.2
            ));
        }
    }
    assert!(problems.is_empty(), "{}\n{USE_SHARED}", problems.join("\n"));
}

fn open_mail_files() -> Vec<(String, usize)> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();
    walk(&root, &mut found);
    found.sort();
    found
}

fn walk(dir: &Path, found: &mut Vec<(String, usize)>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            walk(&path, found);
        } else if path.extension() == Some(std::ffi::OsStr::new("rs")) && !test_file(&path) {
            let count = count_condition(&fs::read_to_string(&path).unwrap());
            if count > 0 {
                found.push((relative(&path), count));
            }
        }
    }
}

fn test_file(path: &Path) -> bool {
    path.file_name()
        .is_some_and(|name| name.to_string_lossy().contains("tests"))
}

fn relative(path: &Path) -> String {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let relative = path.strip_prefix(root).unwrap_or(path);
    relative.to_string_lossy().into_owned()
}

fn count_condition(source: &str) -> usize {
    let lines = source.lines().collect::<Vec<_>>();
    let (mut kept, mut index) = (String::new(), 0);
    while index < lines.len() {
        let line = lines[index];
        index += 1;
        if line.trim_start().starts_with("//") {
            continue;
        }
        if line.trim() == "#[cfg(test)]" {
            let mut next = index;
            while next < lines.len() && lines[next].trim_start().starts_with("#[") {
                next += 1;
            }
            if next < lines.len() && mod_with_body(lines[next]) {
                while next < lines.len() && lines[next] != "}" {
                    next += 1;
                }
                index = next + 1;
                continue;
            }
        }
        kept.push_str(line);
        kept.push('\n');
    }
    kept.matches(CONDITION).count()
}

fn mod_with_body(line: &str) -> bool {
    let line = line.trim();
    ["mod ", "pub mod ", "pub(crate) mod ", "pub(super) mod "]
        .iter()
        .any(|p| line.strip_prefix(p).is_some_and(|r| r.ends_with('{')))
}
