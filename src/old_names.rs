//! The names that 999K used up to 0.3.18, and the map from each current name to its old one.
//!
//! Current code uses the current names only. It asks this module which spelling a given home
//! uses. A later release can delete this module, the migration, and the calls into it.
//!
//! Some old spellings are stored identities and never change: the storage prefix and the Dot
//! principal below. A Dot subscription ID is a hash that includes them.
use crate::{
    mailbox_catalog as catalog,
    private_file::{open_private_file, open_sqlite_header, publish_new, staged_name},
};
use std::{
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub const QUEUE: &str = "999k-cloud-queue.sqlite3";
pub const LIFECYCLE: &str = ".999k-lifecycle";
pub const KEYCHAIN_SERVICE: &str = "999K Cloud";
pub const HUB_LABEL: &str = "p-999k.hub";
pub const RELAY_LABEL: &str = "p-999k.email-relay";
pub const HOSTED_LABEL: &str = "p-999k.hosted-connector";
pub const STORAGE_PREFIX: &str = "p-999k-generation:";
/// Prefix of the generation catalog table and its indexes.
pub(crate) const CATALOG: &str = "p999k";
pub const DOT_PRINCIPAL: &str = "999k-cloud-dot";
pub const CODEX_MAILBOX: &str = "999k-cloud-codex";
/// The journal and backup of a home that was moved to the current names.
pub const MIGRATION: &str = ".999k-migration";

pub const OLD_LIFECYCLE: &str = ".pigeonmq-lifecycle";
pub const OLD_KEYCHAIN_SERVICE: &str = "PigeonMQ Cloud";
pub(crate) const OLD_CATALOG: &str = "pigeonmq";
pub const OLD_STORAGE_PREFIX: &str = "pigeonmq-generation:";
pub const OLD_DOT_PRINCIPAL: &str = "pigeonmq-cloud-dot";
pub const OLD_CODEX_MAILBOX: &str = "pigeonmq-cloud-codex";
/// User directories that can hold a home, and the commands that older installs put on PATH.
pub const OLD_USER_HOME: &str = ".pigeonmq";
pub const OLD_COMMAND: &str = "pigeonmq";
pub const PREVIOUS_COMMAND: &str = "radio999k";
pub const OLD_PREVIEW_DIRECTORY: &str = ".pmq-codex-preview";
pub const OLD_PREVIEW_MARKER: &[u8] = b"pigeonmq-codex-local-preview-v1\n";

const FILE: &str = "999k-cloud-";
const OLD_FILE: &str = "pigeonmq-cloud-";

/// Schema version of a queue that still has the old catalog names.
pub const OLD_SCHEMA_VERSION: i64 = 4;
/// Marks the file that keeps 0.3.18 from creating a second queue in a migrated home.
const GUARD_APPLICATION: u32 = 0x3939_394b;
const MIGRATION_JOURNAL: &str = "journal.json";

/// Return the old spelling of a current name in a home, including derived lock files.
pub fn old_name(current: &str) -> Option<String> {
    if current == LIFECYCLE {
        return Some(OLD_LIFECYCLE.into());
    }
    renamed(current, FILE, OLD_FILE)
}

/// Return the current spelling of an old name in a home.
pub fn current_name(old: &str) -> Option<String> {
    if old == OLD_LIFECYCLE {
        return Some(LIFECYCLE.into());
    }
    renamed(old, OLD_FILE, FILE)
}

fn renamed(name: &str, from: &str, to: &str) -> Option<String> {
    let rest = name.strip_prefix(from)?;
    // The Codex app bridge repeats the prefix in the files that it keeps beside the queue.
    if let Some(bridge) = rest
        .strip_prefix("queue.sqlite3.")
        .and_then(|name| name.strip_prefix(from))
    {
        return bridge_file(bridge).then(|| format!("{to}queue.sqlite3.{to}{bridge}"));
    }
    known(rest).then(|| format!("{to}{rest}"))
}

fn bridge_file(name: &str) -> bool {
    name == "codex.lock"
        || name
            .strip_prefix("codex-")
            .and_then(|name| name.strip_suffix(".json"))
            .is_some_and(|digest| {
                !digest.is_empty() && digest.bytes().all(|b| b.is_ascii_hexdigit())
            })
}

/// Only names that 999K itself writes. A person's own file with a similar name is not ours.
fn known(rest: &str) -> bool {
    matches!(
        rest,
        "registration.json"
            | "state.json"
            | "run.lock"
            | "health.sock"
            | "tunnel-ed25519"
            | "tunnel-ed25519.pub"
            | "tunnel-known_hosts"
            | "dot-secure-tunnel"
            | "codex-cloud-token"
    ) || rest.strip_prefix("queue.").is_some_and(|suffix| {
        matches!(
            suffix,
            "sqlite3"
                | "sqlite3-journal"
                | "sqlite3.hub.lock"
                | "sqlite3.dot-bridge.lock"
                | "sqlite3.codex-cloud-events.lock"
                | "sqlite3.codex-receiver.lock"
                | "sqlite3.codex-receiver.json"
                | "generation.lock"
                | "grok-wake.lock"
        )
    }) || std::iter::once("codex")
        .chain(catalog::http_profiles().iter().map(|profile| profile.id))
        .any(|id| {
            rest.strip_prefix(id)
                .and_then(|rest| rest.strip_prefix('-'))
                .is_some_and(|kind| {
                    matches!(kind, "policy.json" | "token" | "header" | "settings.json")
                })
        })
}

fn entries(home: &Path) -> Vec<String> {
    fs::read_dir(home)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| entry.file_name().into_string().ok())
        .collect()
}

/// A new SQLite file holds its version and application ID at fixed header offsets.
fn header(path: &Path) -> Option<(u32, u32)> {
    // The file can be the live queue of a home that is not migrated. Do not open a descriptor.
    let (_, bytes) = open_sqlite_header::<72>(path).ok()?;
    let word = |at: usize| u32::from_be_bytes(bytes[at..at + 4].try_into().expect("four bytes"));
    bytes
        .starts_with(b"SQLite format 3\0")
        .then(|| (word(60), word(68)))
}

pub fn is_guard(path: &Path) -> bool {
    header(path) == Some((crate::SCHEMA_VERSION as u32, GUARD_APPLICATION))
}

/// Write the guard at a free path. 0.3.18 opens its queue name, reads the version of this
/// file, and stops before it creates anything.
pub fn write_guard(target: &Path) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let staged = target.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&staged)?;
    let written = (|| {
        // One transaction without a journal file. The first write holds the whole header, so a
        // crash leaves an empty file or one that `is_staged_guard` recognizes.
        rusqlite::Connection::open(&staged)
            .and_then(|connection| {
                connection.execute_batch(&format!(
                    "PRAGMA journal_mode=OFF; BEGIN;
                     PRAGMA application_id={GUARD_APPLICATION}; PRAGMA user_version={};
                     CREATE TABLE moved(to_name TEXT NOT NULL); INSERT INTO moved VALUES('{QUEUE}');
                     COMMIT;",
                    crate::SCHEMA_VERSION
                ))
            })
            .map_err(io::Error::other)?;
        fs::File::open(&staged)?.sync_all()?;
        publish_new(&staged, target)
    })();
    if written.is_err() {
        let _ = fs::remove_file(&staged);
    }
    written
}

/// A guard that a crash left under its staged name. The name, owner, mode, and link count must
/// match, and the file must be a guard or still empty.
pub fn is_staged_guard(path: &Path) -> bool {
    let stem = QUEUE.trim_end_matches("sqlite3");
    let named = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(stem))
        .is_some_and(staged_name);
    named
        && open_private_file(path)
            .ok()
            .and_then(|file| file.metadata().ok())
            .is_some_and(|metadata| metadata.mode() & 0o7777 == 0o600)
        && (is_guard(path) || fs::metadata(path).is_ok_and(|metadata| metadata.len() == 0))
}

pub fn old_queue() -> String {
    old_name(QUEUE).expect("the queue has an old name")
}

/// A home uses the old names when it holds a file that only 0.3.18 and earlier write.
/// Directories inside a home follow that home.
pub fn is_old(home: &Path) -> bool {
    let parent = home.parent();
    if let Some(parent) = parent {
        match parent.file_name().and_then(|name| name.to_str()) {
            Some(OLD_LIFECYCLE) => return true,
            Some(LIFECYCLE) => return false,
            _ => {}
        }
        if home
            .file_name()
            .is_some_and(|name| name == "local-mailboxes")
            && is_old(parent)
        {
            return true;
        }
    }
    // A queue settles the question. 0.3.18 can leave other files in a migrated home.
    let queue = home.join(old_queue());
    if queue.symlink_metadata().is_ok() {
        return !is_guard(&queue);
    }
    home.join(QUEUE).symlink_metadata().is_err()
        && entries(home)
            .iter()
            .any(|name| current_name(name).is_some())
}

/// Files under old names in a home that uses the current ones. Nothing reads them.
pub fn strays(home: &Path) -> Vec<String> {
    let guard = is_guard(&home.join(old_queue()));
    let mut found: Vec<_> = entries(home)
        .into_iter()
        .filter(|name| current_name(name).is_some() && !(guard && *name == old_queue()))
        .collect();
    found.sort();
    found
}

/// The file that SQLite makes for this queue path, resolved from the working directory. None
/// means that SQLite keeps the queue in memory or in a temporary file.
fn on_disk(queue: &Path) -> Option<PathBuf> {
    if queue.as_os_str().is_empty() || queue == Path::new(":memory:") {
        return None;
    }
    Some(std::path::absolute(queue).unwrap_or_else(|_| queue.into()))
}

/// A queue that is created under an old name, or in a home that still has old names.
pub(crate) fn uses_old_queue(path: &Path) -> bool {
    let named_old = path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| current_name(name).is_some());
    named_old || on_disk(path).is_some_and(|queue| queue.parent().is_some_and(is_old))
}

/// Resolve a current file name to the spelling that this home uses.
pub fn file(home: impl AsRef<Path>, current: &str) -> PathBuf {
    let home = home.as_ref();
    let (first, rest) = current.split_once('/').unwrap_or((current, ""));
    let name = match old_name(first) {
        Some(old) if is_old(home) => home.join(old),
        _ => home.join(first),
    };
    if rest.is_empty() {
        name
    } else {
        name.join(rest)
    }
}

fn swap(path: &Path, rename: fn(&str) -> Option<String>) -> PathBuf {
    path.components()
        .map(|part| {
            let name = part.as_os_str();
            match name.to_str().and_then(rename) {
                Some(name) => name.into(),
                None => name.to_owned(),
            }
        })
        .collect()
}

/// A saved client command can hold a path from before a migration or a reversal. Return the
/// path that exists now. The caller still applies its ownership and mode checks.
pub fn moved(path: &Path) -> PathBuf {
    let current = swap(path, current_name);
    // In a migrated home, a file under the old name is a stray from 0.3.18.
    if current.symlink_metadata().is_ok()
        && path
            .ancestors()
            .skip(1)
            .any(|home| is_guard(&home.join(old_queue())))
    {
        return current;
    }
    if path.symlink_metadata().is_err() {
        for rename in [current_name, old_name] {
            let other = swap(path, rename);
            if other.symlink_metadata().is_ok() {
                return other;
            }
        }
    }
    path.into()
}

/// Compare saved commands without regard to which names their paths use.
pub fn same_command(left: &str, right: &str) -> bool {
    let current = |text: &str| -> Vec<PathBuf> {
        text.split(' ')
            .map(|word| swap(Path::new(word), current_name))
            .collect()
    };
    left == right || current(left) == current(right)
}

/// Stop before a home with two sets of names, or with an unfinished migration, is used.
pub fn check(home: &Path) -> io::Result<()> {
    unfinished(home)?;
    // The guard proves that the migration finished, so a later stray file changes nothing.
    if is_guard(&home.join(old_queue())) {
        return Ok(());
    }
    one_set(home)
}

/// Stop when a migration of this home did not finish.
pub fn unfinished(home: &Path) -> io::Result<()> {
    if let Some(stopped) = stopped(home)? {
        return Err(io::Error::other(format!(
            "The name migration of this home is not finished. Resume it with `{}`, or go back with `{}`",
            stopped.resume, stopped.go_back
        )));
    }
    Ok(())
}

/// A migration stopped, or its record cannot be read, in the home of this queue. The queue of
/// added mailboxes, `local-mailboxes/mailboxes.sqlite3`, belongs to the home one level up.
pub(crate) fn closes(queue: &Path) -> bool {
    on_disk(queue).is_some_and(|queue| closed_at(&linked(queue.clone())) || closed_at(&queue))
}

/// SQLite follows a link at the queue name, also to a file that it then creates.
fn linked(mut path: PathBuf) -> PathBuf {
    for _ in 0..32 {
        let Ok(target) = fs::read_link(&path) else {
            break;
        };
        path = path
            .parent()
            .map_or(target.clone(), |from| from.join(&target));
    }
    path
}

fn closed_at(queue: &Path) -> bool {
    let (Some(directory), Some(name)) = (queue.parent(), queue.file_name()) else {
        return false;
    };
    let unfinished = |home: &Path| !matches!(stopped(home), Ok(None));
    // The directory as written, and the one that it leads to.
    std::iter::once(directory.into())
        .chain(fs::canonicalize(directory))
        .any(|directory: PathBuf| {
            unfinished(&directory)
                || directory
                    .parent()
                    .is_some_and(|home| is_added(home, &directory, name) && unfinished(home))
        })
}

/// This is the queue of added mailboxes of `home`, under any spelling that the volume reads as
/// that file. Where the volume keeps two spellings apart, they are two files.
fn is_added(home: &Path, directory: &Path, name: &std::ffi::OsStr) -> bool {
    const DIRECTORY: &str = "local-mailboxes";
    const FILE: &str = "mailboxes.sqlite3";
    if directory.file_name() == Some(DIRECTORY.as_ref()) && name == FILE {
        return true;
    }
    let expected = home.join(DIRECTORY);
    same_file(directory, &expected)
        && (same_file(&directory.join(name), &expected.join(FILE))
            // A queue that does not exist yet has no identity. Ask how the volume reads case.
            || name.eq_ignore_ascii_case(FILE)
                && same_file(&home.join(DIRECTORY.to_ascii_uppercase()), &expected))
}

fn same_file(left: &Path, right: &Path) -> bool {
    let identity = |path| fs::metadata(path).map(|file| (file.dev(), file.ino())).ok();
    identity(left).is_some_and(|left| identity(right) == Some(left))
}

/// Stop when a home holds names of both sets.
pub fn one_set(home: &Path) -> io::Result<()> {
    if entries(home).iter().any(|name| old_name(name).is_some()) && !strays(home).is_empty() {
        return Err(io::Error::other(
            "This home holds both old and current 999K names. Nothing was changed. Keep one set before you continue",
        ));
    }
    Ok(())
}

/// The recorded migration state. None means that this home was never migrated.
pub fn journal(home: &Path) -> io::Result<Option<serde_json::Value>> {
    use std::io::Read;
    let directory = home.join(MIGRATION);
    let path = directory.join(MIGRATION_JOURNAL);
    match path.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
        Ok(_) => {}
    }
    let unreadable = || io::Error::other("the migration journal of this home is not valid");
    let mut bytes = Vec::new();
    open_private_file(&path)
        .map_err(|_| unreadable())?
        .take((1 << 20) + 1)
        .read_to_end(&mut bytes)?;
    // The start of a longer file can be valid JSON on its own.
    if bytes.len() > 1 << 20 {
        return Err(unreadable());
    }
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| unreadable())
}

pub fn journal_path(home: &Path) -> PathBuf {
    home.join(MIGRATION).join(MIGRATION_JOURNAL)
}

/// A migration that stopped before its end, and the two commands that leave this state.
pub struct Stopped {
    pub reverse: bool,
    /// How many forward steps apply to the home.
    pub done: u64,
    pub resume: String,
    pub go_back: String,
}

pub fn stopped(home: &Path) -> io::Result<Option<Stopped>> {
    Ok(journal(home)?
        .filter(|journal| journal["complete"] != true)
        .map(|journal| {
            let reverse = journal["reverse"] == true;
            let [resume, go_back] = [reverse, !reverse].map(|reverse| {
                let flag = if reverse { " --reverse" } else { "" };
                format!("{}{flag} --apply", migrate_command(home))
            });
            Stopped {
                reverse,
                done: journal["done"].as_u64().unwrap_or_default(),
                resume,
                go_back,
            }
        }))
}

/// The command that lists the changes for this home, quoted for a shell.
pub fn migrate_command(home: &Path) -> String {
    let home = home.display().to_string().replace('\'', "'\\''");
    format!("999k migrate-names --home '{home}'")
}

/// A home that 0.3.18 wrote, or that can still return to it. The queues of added mailboxes and
/// the lifecycle records are in directories below the hub home.
fn keeps_old_identities(home: &Path) -> bool {
    is_old(home)
        || home
            .ancestors()
            .take(3)
            .any(|home| home.join(MIGRATION).symlink_metadata().is_ok())
}

/// New storage identities in a home that can still return to 0.3.18 keep the old prefix.
pub fn storage_prefix(home: &Path) -> &'static str {
    if keeps_old_identities(home) {
        OLD_STORAGE_PREFIX
    } else {
        STORAGE_PREFIX
    }
}

/// The owner of new Dot subscriptions. 0.3.18 looks only for the old one.
pub fn dot_principal(home: &Path) -> &'static str {
    if keeps_old_identities(home) {
        OLD_DOT_PRINCIPAL
    } else {
        DOT_PRINCIPAL
    }
}

pub fn keychain_service(home: &Path) -> &'static str {
    if is_old(home) {
        OLD_KEYCHAIN_SERVICE
    } else {
        KEYCHAIN_SERVICE
    }
}

const LABELS: [(&str, &str); 3] = [
    (HUB_LABEL, "pigeonmq.hub"),
    (RELAY_LABEL, "pigeonmq.email-relay"),
    (HOSTED_LABEL, "pigeonmq.hosted-connector"),
];

pub fn old_label(current: &str) -> Option<&'static str> {
    LABELS
        .iter()
        .find_map(|(new, old)| (*new == current).then_some(*old))
}

/// The label that this home's LaunchAgent uses.
pub fn label(home: &Path, current: &'static str) -> &'static str {
    old_label(current)
        .filter(|_| is_old(home))
        .unwrap_or(current)
}

const INPUT: &str = "p999k-";
const OLD_INPUT: &str = "pigeon-";

/// The client ID that a native runtime shows for a message. The queue version decides it,
/// so 0.3.18 can reconcile every message that a queue of its own version admitted.
pub(crate) fn input_id(schema_version: i64, message: &str) -> String {
    let prefix = if schema_version == OLD_SCHEMA_VERSION {
        OLD_INPUT
    } else {
        INPUT
    };
    format!("{prefix}{message}")
}

/// Journals from before the admission record supplied the client ID use the old prefix.
pub(crate) fn old_input_id(message: &str) -> String {
    format!("{OLD_INPUT}{message}")
}

/// Work that 0.3.18 cannot finish, by name. Reversal waits for it.
pub const UNFINISHED_IN_OLD: [(&str, &str); 2] = [
    (
        "runtime_admissions",
        "SELECT count(*) FROM runtime_admissions a JOIN messages m ON m.id=a.message_id
         WHERE a.input_id LIKE 'p999k-%' AND m.acknowledged_at_ms IS NULL",
    ),
    (
        "messages",
        "SELECT count(*) FROM messages WHERE recipient='999k-cloud-codex'
         AND acknowledged_at_ms IS NULL AND dead_lettered_at_ms IS NULL",
    ),
];

/// The other spelling of a label. Only one of the two may exist in a login.
pub fn twin_label(label: &str) -> Option<&'static str> {
    LABELS.iter().find_map(|(new, old)| {
        (*new == label)
            .then_some(*old)
            .or_else(|| (*old == label).then_some(*new))
    })
}

pub fn valid_label(label: &str) -> bool {
    twin_label(label).is_some()
}

/// `P999K_X` first, then the two older prefixes.
pub fn variables(suffix: &str) -> [String; 3] {
    ["P999K", "RADIO999K", "PIGEONMQ"].map(|prefix| format!("{prefix}_{suffix}"))
}

/// Strip any accepted prefix from a variable name.
pub fn variable_suffix(name: &str) -> Option<&str> {
    ["P999K_", "RADIO999K_", "PIGEONMQ_"]
        .iter()
        .find_map(|prefix| name.strip_prefix(prefix))
}

/// The wire spelling of a tool for a client or hub from before the capability header.
pub const OLD_TOOL: &str = "pigeonmq_";
pub const PREVIOUS_TOOL: &str = "radio999k_";

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn home() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        dir
    }

    #[test]
    fn every_mapped_name_returns_to_itself_and_other_names_are_left_alone() {
        for name in [
            QUEUE,
            LIFECYCLE,
            "999k-cloud-registration.json",
            "999k-cloud-queue.generation.lock",
            "999k-cloud-muse-policy.json",
            "999k-cloud-codex-header",
            "999k-cloud-codex-cloud-token",
            "999k-cloud-dot-settings.json",
            "999k-cloud-queue.sqlite3.999k-cloud-codex.lock",
            "999k-cloud-queue.sqlite3.999k-cloud-codex-0a1b.json",
        ] {
            let old = old_name(name).expect(name);
            assert!(old.contains("pigeonmq"), "{old}");
            assert_eq!(current_name(&old).as_deref(), Some(name));
        }
        for name in [
            "999k-cloud-notes.txt",
            "999k-cloud-queue.sqlite3.999k-cloud-notes.json",
            "mcp.sock",
            ".env",
            "grok-wake-state.json",
        ] {
            assert_eq!(old_name(name), None);
        }
        assert_eq!(current_name("pigeonmq-cloud-notes.txt"), None);
    }

    #[test]
    fn a_home_follows_its_own_files_and_two_sets_stop() {
        let dir = home();
        assert_eq!(file(dir.path(), QUEUE), dir.path().join(QUEUE));
        assert_eq!(storage_prefix(dir.path()), STORAGE_PREFIX);
        fs::write(dir.path().join("pigeonmq-cloud-notes.txt"), "").unwrap();
        assert!(!is_old(dir.path()));
        fs::write(dir.path().join("pigeonmq-cloud-state.json"), "{}").unwrap();
        assert_eq!(file(dir.path(), QUEUE), dir.path().join(old_queue()));
        assert_eq!(keychain_service(dir.path()), OLD_KEYCHAIN_SERVICE);
        assert_eq!(label(dir.path(), HUB_LABEL), "pigeonmq.hub");
        check(dir.path()).unwrap();
        fs::write(dir.path().join(QUEUE), "").unwrap();
        assert!(check(dir.path()).is_err());
    }

    #[test]
    fn the_guard_is_not_a_second_queue() {
        let dir = home();
        fs::write(dir.path().join(QUEUE), "").unwrap();
        write_guard(&dir.path().join(old_queue())).unwrap();
        assert!(write_guard(&dir.path().join(old_queue())).is_err());
        assert!(!is_old(dir.path()));
        check(dir.path()).unwrap();
        one_set(dir.path()).unwrap();
        // A command of 0.3.18 can leave a file here. The home stays on its current names.
        fs::write(dir.path().join("pigeonmq-cloud-state.json"), "{}").unwrap();
        assert!(!is_old(dir.path()));
        assert_eq!(strays(dir.path()), ["pigeonmq-cloud-state.json"]);
        check(dir.path()).unwrap();
        assert!(one_set(dir.path()).is_err());
        assert!(matches!(
            crate::Queue::open(dir.path().join(old_queue())),
            Err(crate::Error::Invalid(_))
        ));
    }
}
