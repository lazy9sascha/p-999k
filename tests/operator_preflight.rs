use p_999k::private_file::replace_private;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{fs, net::TcpListener, os::unix::fs::PermissionsExt, path::Path, process::Command};
use tempfile::{TempDir, tempdir};
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_999k-registration");
const EMAIL: &str = "synthetic-private@example.test";
const HOST: &str = "private-host.example.test";
const TOKEN: &str = "synthetic-private-token";
const ACCOUNT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn check(home: &Path, expected: i32) -> Value {
    let output = Command::new(BIN)
        .arg("preflight")
        .arg("--home")
        .arg(home)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(expected));
    for stream in [&output.stdout, &output.stderr] {
        for secret in [EMAIL, HOST, TOKEN, ACCOUNT] {
            assert!(!String::from_utf8_lossy(stream).contains(secret));
        }
    }
    assert!(output.stderr.is_empty());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["healthy"], expected == 0);
    report
}

fn fixture() -> TempDir {
    let home = tempdir().unwrap();
    fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let settings = json!({
        "registration_origin": format!("https://{HOST}"),
        "email_smtp":{"host":HOST,"port":587,"username":EMAIL,"from":EMAIL},
        "cloudflare_account_id":ACCOUNT,"cloudflare_zone_id":"b".repeat(32),
        "cloudflare_zone_name":"example.test","hub_port":54321
    });
    for (name, data) in [
        ("settings.json", settings.to_string().into_bytes()),
        ("cloudflare.key", TOKEN.as_bytes().to_vec()),
        ("smtp.key", TOKEN.as_bytes().to_vec()),
        ("email-otp.key", vec![42; 32]),
    ] {
        replace_private(&home.path().join(name), &data).unwrap();
    }
    // Initialize via the real registrar. A reserved port stops it after the
    // schema is committed, before its listener or cleanup loop starts.
    let reserved = TcpListener::bind("127.0.0.1:0").unwrap();
    let result = Command::new(BIN)
        .arg("--home")
        .arg(home.path())
        .arg("--port")
        .arg(reserved.local_addr().unwrap().port().to_string())
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(home.path().join("enrollments.sqlite3").is_file());
    home
}

#[test]
fn missing_home_is_preserved() {
    let temp = tempdir().unwrap();
    let home = temp.path().join("missing");
    let report = check(&home, 1);
    for key in ["home_state", "settings_state", "database_state"] {
        assert_eq!(report[key], "missing");
    }
    assert!(!home.exists());
}

#[test]
fn initialized_home_reports_only_counts_without_writes() {
    let home = fixture();
    let path = home.path().join("enrollments.sqlite3");
    let db = Connection::open(&path).unwrap();
    for state in ["ready", "pending", "approved", "revoked"] {
        db.execute(
            "INSERT INTO enrollments(id,request_id,proof_digest,state,expires_at,resources)
            VALUES(?1,?2,?3,?4,100,?5)",
            params![
                Uuid::new_v4().to_string(),
                Uuid::new_v4().to_string(),
                TOKEN.as_bytes(),
                state,
                format!("{EMAIL} {HOST}").as_bytes()
            ],
        )
        .unwrap();
    }
    drop(db);
    let snapshot = || {
        fs::read_dir(home.path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (
                    entry.file_name(),
                    (
                        fs::read(entry.path()).unwrap(),
                        entry.metadata().unwrap().modified().unwrap(),
                    ),
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let before = snapshot();
    assert_eq!(
        check(home.path(), 0),
        json!({"healthy":true,"home_state":"ready","settings_state":"ready",
        "database_state":"ready","installations":{"total":4,"active":1,"pending":2,"revoked":1}})
    );
    assert_eq!(before, snapshot());
}

#[test]
fn rejects_broken_missing_and_exposed_settings() {
    let home = fixture();
    let path = home.path().join("settings.json");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(check(home.path(), 1)["settings_state"], "invalid");
    replace_private(&path, TOKEN.as_bytes()).unwrap();
    assert_eq!(check(home.path(), 1)["settings_state"], "invalid");
    fs::remove_file(&path).unwrap();
    assert_eq!(check(home.path(), 1)["settings_state"], "missing");
}

#[test]
fn rejects_unsafe_home_and_incomplete_schema() {
    let home = fixture();
    fs::set_permissions(home.path(), fs::Permissions::from_mode(0o750)).unwrap();
    assert_eq!(check(home.path(), 1)["home_state"], "unsafe_permissions");
    fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let db = Connection::open(home.path().join("enrollments.sqlite3")).unwrap();
    db.execute_batch("DROP TABLE browser_attempts").unwrap();
    assert_eq!(check(home.path(), 1)["database_state"], "invalid");
}

#[test]
fn read_only_checks_never_create_a_database_or_wal_sidecars() {
    let home = fixture();
    let path = home.path().join("enrollments.sqlite3");
    let db = Connection::open(&path).unwrap();
    db.pragma_update(None, "journal_mode", "WAL").unwrap();
    drop(db);
    assert_eq!(check(home.path(), 1)["database_state"], "invalid");
    for name in ["enrollments.sqlite3-wal", "enrollments.sqlite3-shm"] {
        assert!(!home.path().join(name).exists());
    }
    fs::remove_file(&path).unwrap();
    assert_eq!(check(home.path(), 1)["database_state"], "missing");
    assert!(!path.exists());
}

fn application_id(home: &Path) -> i64 {
    Connection::open(home.join("enrollments.sqlite3"))
        .unwrap()
        .pragma_query_value(None, "application_id", |row| row.get(0))
        .unwrap()
}

fn start_registrar_until_the_port_is_taken(home: &Path) {
    let reserved = TcpListener::bind("127.0.0.1:0").unwrap();
    let result = Command::new(BIN)
        .arg("--home")
        .arg(home)
        .arg("--port")
        .arg(reserved.local_addr().unwrap().port().to_string())
        .output()
        .unwrap();
    assert!(!result.status.success());
}

#[test]
fn a_new_database_has_the_new_magic_and_an_older_one_is_read_and_never_converted() {
    const NEW: i64 = 0x5039_3945; // P99E
    const OLD: i64 = 0x504D_5145; // PMQE
    let home = fixture();
    let path = home.path().join("enrollments.sqlite3");
    assert_eq!(application_id(home.path()), NEW);
    assert_eq!(&fs::read(&path).unwrap()[68..72], b"P99E");
    assert_eq!(check(home.path(), 0)["database_state"], "ready");

    // A database created before the rename has the old magic. Both inspection and the
    // registrar accept it, and starting the registrar leaves the value as it was.
    Connection::open(&path)
        .unwrap()
        .pragma_update(None, "application_id", OLD)
        .unwrap();
    assert_eq!(&fs::read(&path).unwrap()[68..72], b"PMQE");
    assert_eq!(check(home.path(), 0)["database_state"], "ready");
    start_registrar_until_the_port_is_taken(home.path());
    assert_eq!(application_id(home.path()), OLD);
    assert_eq!(check(home.path(), 0)["database_state"], "ready");

    // Any other value is a foreign database and is refused without a change.
    for foreign in [0, OLD + 1, NEW - 1, 0x7050_3939] {
        Connection::open(&path)
            .unwrap()
            .pragma_update(None, "application_id", foreign)
            .unwrap();
        assert_eq!(check(home.path(), 1)["database_state"], "invalid");
        start_registrar_until_the_port_is_taken(home.path());
        assert_eq!(application_id(home.path()), foreign);
    }
}
