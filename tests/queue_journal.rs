use p_999k::{Error, Queue, events::runtime::InstanceLock, old_names, private_file};
use rusqlite::{Connection, ErrorCode};
use std::{
    fs::Permissions,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
};

#[test]
fn wal_is_rejected_by_both_open_paths_without_conversion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.db");
    drop(Queue::open(&path).unwrap());
    let db = Connection::open(&path).unwrap();
    db.pragma_update(None, "journal_mode", "WAL").unwrap();
    for existing in [false, true] {
        let result = if existing {
            Queue::open_existing(&path)
        } else {
            Queue::open(&path)
        };
        assert!(matches!(
            result,
            Err(Error::Invalid("unsupported_queue_journal_mode"))
        ));
        let mode: String = db
            .pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        let version: i64 = db
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(version, p_999k::SCHEMA_VERSION);
    }
}

#[test]
fn rollback_queue_reopens_and_ephemeral_memory_remains_available() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.db");
    drop(Queue::open(&path).unwrap());
    drop(Queue::open_existing(&path).unwrap());
    drop(Queue::open(&path).unwrap());
    drop(Queue::open(":memory:").unwrap());
}

#[test]
fn old_schema_is_rejected_without_changing_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE messages(id TEXT PRIMARY KEY, body TEXT); INSERT INTO messages VALUES ('old', 'keep'); PRAGMA application_id=1346851153;").unwrap();
    for version in [2, 3] {
        db.pragma_update(None, "user_version", version).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(matches!(Queue::open(&path), Err(Error::Schema(v)) if v == version));
        assert!(matches!(Queue::open_existing(&path), Err(Error::Schema(v)) if v == version));
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}

const SECOND_WRITER: &str = "P999K_TEST_SECOND_WRITER";

/// The second process of the test below. It does nothing in a normal run.
#[test]
fn second_writer_process() {
    let Some(path) = std::env::var_os(SECOND_WRITER) else {
        return;
    };
    let db = Connection::open(path).unwrap();
    db.busy_timeout(std::time::Duration::ZERO).unwrap();
    let result = match db.execute_batch("BEGIN IMMEDIATE") {
        Ok(()) => "got_the_write_lock",
        Err(error) if error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => "busy",
        Err(_) => "failed",
    };
    println!("second_writer={result}");
}

fn second_writer(path: &Path) -> String {
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "second_writer_process", "--nocapture"])
        .env(SECOND_WRITER, path)
        .output()
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    let (_, result) = text.split_once("second_writer=").unwrap();
    result.lines().next().unwrap().to_owned()
}

/// An owner-private queue in an owner-private directory.
fn private_queue() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("queue.db");
    drop(Queue::open(&path).unwrap());
    std::fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    (dir, path)
}

/// A private queue with a connection of this process that holds the write lock.
fn queue_with_a_writer() -> (tempfile::TempDir, PathBuf, Connection) {
    let (dir, path) = private_queue();
    let writer = Connection::open(&path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(second_writer(&path), "busy");
    (dir, path, writer)
}

// SQLite uses POSIX locks. A process loses all of them on a file when it closes any descriptor of
// that file. Only a second process can see the loss: SQLite tracks its own connections itself.
#[test]
fn a_check_of_the_queue_file_keeps_the_write_lock_of_this_process() {
    let (_dir, path, _writer) = queue_with_a_writer();
    private_file::check_private_file_without_open(&path).unwrap();
    assert_eq!(second_writer(&path), "busy");
    // The Events bridge of the hub checks the queue before it takes its own lock.
    let _bridge = InstanceLock::acquire(&path).unwrap();
    assert_eq!(second_writer(&path), "busy");
}

#[test]
fn an_inspection_of_the_queue_keeps_the_write_lock_of_this_process() {
    let (_dir, path, _writer) = queue_with_a_writer();
    Queue::check_readable(&path).unwrap();
    assert_eq!(second_writer(&path), "busy");
}

#[test]
fn a_guard_check_of_the_queue_keeps_the_write_lock_of_this_process() {
    let (_dir, path, _writer) = queue_with_a_writer();
    assert!(!old_names::is_guard(&path));
    assert_eq!(second_writer(&path), "busy");
}

#[test]
fn a_guard_is_only_a_private_sqlite_file_with_the_guard_header() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), Permissions::from_mode(0o700)).unwrap();
    let guard = dir.path().join("guard");
    old_names::write_guard(&guard).unwrap();
    assert!(old_names::is_guard(&guard));
    for (name, bytes) in [("empty", &b""[..]), ("text", &[b'x'; 128][..])] {
        let path = dir.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        std::fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
        assert!(!old_names::is_guard(&path), "{name}");
    }
    std::fs::set_permissions(&guard, Permissions::from_mode(0o644)).unwrap();
    assert!(!old_names::is_guard(&guard));
}

/// A test VFS. It passes each call to the default VFS. A thread can arm one rename, which then
/// occurs when SQLite next opens a database on that thread: after the caller checked the file.
mod replace_at_open {
    use rusqlite::ffi;
    use std::{
        cell::RefCell,
        ffi::{c_char, c_int},
        path::PathBuf,
        sync::{Once, OnceLock},
    };

    thread_local! {
        static ARMED: RefCell<Option<(PathBuf, PathBuf)>> = const { RefCell::new(None) };
    }
    static BASE: OnceLock<usize> = OnceLock::new();

    unsafe extern "C" fn open(
        _: *mut ffi::sqlite3_vfs,
        name: *const c_char,
        file: *mut ffi::sqlite3_file,
        flags: c_int,
        out_flags: *mut c_int,
    ) -> c_int {
        if flags & ffi::SQLITE_OPEN_MAIN_DB != 0
            && let Some((from, to)) = ARMED.take()
        {
            std::fs::rename(from, to).unwrap();
        }
        let base = *BASE.get().unwrap() as *mut ffi::sqlite3_vfs;
        // SAFETY: base is the registered default VFS, and it gets the arguments of SQLite.
        unsafe { (*base).xOpen.unwrap()(base, name, file, flags, out_flags) }
    }

    pub fn arm(from: PathBuf, to: PathBuf) {
        static REGISTER: Once = Once::new();
        REGISTER.call_once(|| {
            // SAFETY: a null name asks for the default VFS, which lives as long as the process.
            let base = unsafe { ffi::sqlite3_vfs_find(std::ptr::null()) };
            BASE.set(base as usize).unwrap();
            // SAFETY: base is valid. The copy is leaked, so it also lives as long as the process.
            let vfs = Box::leak(Box::new(unsafe { *base }));
            vfs.zName = c"replace_at_open".as_ptr();
            vfs.pNext = std::ptr::null_mut();
            vfs.xOpen = Some(open);
            // SAFETY: each field of the VFS is valid for the life of the process.
            assert_eq!(unsafe { ffi::sqlite3_vfs_register(vfs, 1) }, ffi::SQLITE_OK);
        });
        ARMED.set(Some((from, to)));
    }
}

// A replacement that others can read fails the second check of the file itself. A private one
// passes that check, so only the comparison of the two files refuses it.
const REPLACEMENT_MODES: [u32; 2] = [0o644, 0o600];

#[test]
fn a_header_of_a_file_that_replaced_the_checked_one_is_refused() {
    for mode in REPLACEMENT_MODES {
        let (_dir, path) = private_queue();
        let (_other, replacement) = private_queue();
        std::fs::set_permissions(&replacement, Permissions::from_mode(mode)).unwrap();
        replace_at_open::arm(replacement, path.clone());
        let checked = Queue::check_readable(&path);
        assert!(
            matches!(checked, Err(Error::Invalid("owner_private_queue_required"))),
            "{mode:o}: {checked:?}"
        );
    }
}

#[test]
fn a_guard_that_replaced_the_checked_file_is_not_a_guard() {
    for mode in REPLACEMENT_MODES {
        let (dir, _) = private_queue();
        let (plain, guard) = (dir.path().join("plain"), dir.path().join("guard"));
        std::fs::write(&plain, b"").unwrap();
        std::fs::set_permissions(&plain, Permissions::from_mode(0o600)).unwrap();
        old_names::write_guard(&guard).unwrap();
        std::fs::set_permissions(&guard, Permissions::from_mode(mode)).unwrap();
        replace_at_open::arm(guard, plain.clone());
        assert!(!old_names::is_guard(&plain), "{mode:o}");
    }
}

// The mode bits show read access, and an ACL still refuses it.
#[cfg(target_os = "macos")]
#[test]
fn a_queue_that_an_acl_closes_to_reads_is_not_private() {
    let (_dir, path) = private_queue();
    let acl = |change| {
        let status = Command::new("/bin/chmod")
            .args([change, "everyone deny read"])
            .arg(&path)
            .status()
            .unwrap();
        assert!(status.success());
    };
    acl("+a");
    let checked = private_file::check_private_file_without_open(&path);
    let bridge = InstanceLock::acquire(&path);
    let inspected = Queue::check_readable(&path);
    acl("-a");
    assert_eq!(checked.err(), Some((503, "auth_unavailable")));
    assert!(bridge.is_err());
    assert!(matches!(
        inspected,
        Err(Error::Invalid("owner_private_queue_required"))
    ));
}
