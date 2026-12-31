use p_999k::{Error, Queue, events::runtime::InstanceLock, private_file};
use rusqlite::{Connection, ErrorCode};
use std::{fs::Permissions, os::unix::fs::PermissionsExt, path::Path, process::Command};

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

// SQLite uses POSIX locks. A process loses all of them on a file when it closes any descriptor of
// that file. Only a second process can see the loss: SQLite tracks its own connections itself.
#[test]
fn a_check_of_the_queue_file_keeps_the_write_lock_of_this_process() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("queue.db");
    drop(Queue::open(&path).unwrap());
    std::fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    let writer = Connection::open(&path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(second_writer(&path), "busy");
    private_file::check_private_file_without_open(&path).unwrap();
    assert_eq!(second_writer(&path), "busy");
    // The Events bridge of the hub checks the queue before it takes its own lock.
    let _bridge = InstanceLock::acquire(&path).unwrap();
    assert_eq!(second_writer(&path), "busy");
}
