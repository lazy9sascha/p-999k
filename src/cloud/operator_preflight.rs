use super::{Config, enrollment_store, private_file};
use rusqlite::{Connection, OpenFlags};
use serde::Serialize;
use serde_json::json;
use std::{
    fs,
    io::{ErrorKind, Read},
    os::unix::fs::MetadataExt,
    path::Path,
};

#[derive(Default, Serialize)]
struct Counts {
    total: i64,
    active: i64,
    pending: i64,
    revoked: i64,
}

fn counts(path: &Path) -> Option<Counts> {
    // The registrar uses rollback journaling. Opening a WAL database even
    // read-only can create shared-memory files, so reject it before SQLite opens it.
    let mut header = [0; 20];
    private_file::open_private_file(path)
        .ok()?
        .read_exact(&mut header)
        .ok()?;
    if &header[..16] != b"SQLite format 3\0" || header[18..20] != [1, 1] {
        return None;
    }
    let path = path.parent()?.canonicalize().ok()?.join(path.file_name()?);
    let mut db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .ok()?;
    let tx = db.transaction().ok()?;
    let app: i64 = tx
        .pragma_query_value(None, "application_id", |row| row.get(0))
        .ok()?;
    let version: i64 = tx
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .ok()?;
    if !enrollment_store::known_application_id(app) || version != 6 {
        return None;
    }
    // Resolve the registrar's columns without fetching any private values.
    tx.prepare(
        "SELECT e.id, e.request_id, e.proof_digest, e.code_digest, e.failed_guesses,
        e.state, e.expires_at, e.issued_at, e.resources, e.removal, e.ever_connected,
        e.email_verified, e.first_issue_seen, e.issuance_notice_at, e.active_email_digest,
        b.id, b.installation_id, b.email_digest, b.code_digest, b.sent, b.expires_at, b.blocked,
        o.installation_id, o.origin FROM enrollments e, browser_attempts b, enrollment_origins o LIMIT 0",
    ).ok()?;
    let indexes: i64 = tx.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='index' AND
            ((tbl_name='enrollments' AND name IN ('enrollment_pending_expiry','enrollment_active_email'))
              OR (tbl_name='enrollment_origins' AND name='enrollment_unix_origin'))",
        [], |row| row.get(0)
    ).ok()?;
    if indexes != 3 {
        return None;
    }
    let counts = tx.query_row(
        "SELECT count(*), count(*) FILTER (WHERE state='ready'),
        count(*) FILTER (WHERE state IN ('pending','approved')), count(*) FILTER (WHERE state='revoked')
        FROM enrollments",
        [],
        |row| {
            Ok(Counts {
                total: row.get(0)?,
                active: row.get(1)?,
                pending: row.get(2)?,
                revoked: row.get(3)?,
            })
        },
    ).ok()?;
    (counts.total == counts.active + counts.pending + counts.revoked).then_some(counts)
}

fn file_state<T>(
    path: &Path,
    home: &str,
    inspect: impl FnOnce() -> Option<T>,
) -> (&'static str, Option<T>) {
    if home == "missing" {
        return ("missing", None);
    }
    if home != "ready" {
        return ("invalid", None);
    }
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => ("missing", None),
        Ok(meta) if meta.is_file() => match inspect() {
            Some(value) => ("ready", Some(value)),
            None => ("invalid", None),
        },
        _ => ("invalid", None),
    }
}

pub(super) fn run(home: &Path) -> bool {
    let home_state = match fs::symlink_metadata(home) {
        // SAFETY: geteuid takes no arguments and has no preconditions.
        Ok(m)
            if m.is_dir()
                && m.uid() == unsafe { libc::geteuid() }
                && m.mode() & 0o7777 == 0o700 =>
        {
            "ready"
        }
        Err(e) if e.kind() == ErrorKind::NotFound => "missing",
        _ => "unsafe_permissions",
    };
    let (settings_state, _) = file_state(&home.join("settings.json"), home_state, || {
        Config::read(home).ok()
    });
    let db = home.join("enrollments.sqlite3");
    let (database_state, installations) = file_state(&db, home_state, || counts(&db));
    let healthy = home_state == "ready" && settings_state == "ready" && database_state == "ready";
    println!(
        "{}",
        json!({ "healthy": healthy, "home_state":home_state, "settings_state":settings_state,
        "database_state":database_state, "installations":installations.unwrap_or_default() })
    );
    healthy
}
