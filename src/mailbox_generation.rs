//! A mailbox's public name remains stable across replacement of its storage identity.
//! The owner-controlled lifecycle owns credentials and must retire the former binding.
use crate::{Error, Result, old_names, validate_queue_journal, validate_schema};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use std::{
    fs::{File, OpenOptions},
    io,
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// The catalog table and its two indexes in a queue of this schema version.
fn catalog(version: i64) -> &'static str {
    if version == old_names::OLD_SCHEMA_VERSION {
        old_names::OLD_CATALOG
    } else {
        old_names::CATALOG
    }
}

fn indexes(prefix: &str) -> String {
    let table = format!("{prefix}_mailbox_generations");
    format!(
        "CREATE UNIQUE INDEX {prefix}_one_active_generation
            ON {table}(mailbox) WHERE active = 1;
         CREATE INDEX {prefix}_past_generations ON {table}(mailbox);"
    )
}

pub(crate) fn schema(version: i64) -> String {
    let prefix = catalog(version);
    format!(
        "CREATE TABLE {prefix}_mailbox_generations (
            storage TEXT PRIMARY KEY,
            mailbox TEXT NOT NULL,
            active INTEGER NOT NULL CHECK(active IN (0, 1))
        ) STRICT;
        {}",
        indexes(prefix)
    )
}

/// Rename the catalog in the live file, in one transaction. Rows and the file identity stay.
/// Repeating a finished conversion changes no row and no name.
pub fn convert(path: &Path, target: i64) -> Result<()> {
    let mut connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(Duration::from_secs(5))?;
    crate::validate_version(&connection)?;
    validate_queue_journal(&connection)?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    let tx = connection.transaction_with_behavior(TransactionBehavior::Exclusive)?;
    let version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version != target {
        let (from, to) = (catalog(version), catalog(target));
        // A queue from before the catalog has nothing to rename.
        if prepared(&tx)?.is_some() {
            tx.execute_batch(&format!(
                "DROP INDEX {from}_one_active_generation;
                 DROP INDEX {from}_past_generations;
                 ALTER TABLE {from}_mailbox_generations RENAME TO {to}_mailbox_generations;
                 {}",
                indexes(to)
            ))?;
        }
    }
    // Write even without a change. SQLite then removes a journal that a crash left here.
    tx.pragma_update(None, "user_version", target)?;
    tx.commit()?;
    Ok(())
}

/// Check a closed queue without a change and return its schema version.
pub fn inspect(path: &Path) -> Result<i64> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(Duration::from_secs(2))?;
    crate::validate_version(&connection)?;
    validate_queue_journal(&connection)?;
    let state: String = connection.pragma_query_value(None, "quick_check", |row| row.get(0))?;
    if state != "ok" {
        return Err(Error::Invalid("queue_integrity_check_failed"));
    }
    Ok(connection.pragma_query_value(None, "user_version", |row| row.get(0))?)
}

/// Return the catalog table. None means that the queue predates it.
fn prepared(connection: &Connection) -> rusqlite::Result<Option<String>> {
    let version = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let table = format!("{}_mailbox_generations", catalog(version));
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name=?1)",
        [&table],
        |row| row.get(0),
    )?;
    Ok(exists.then_some(table))
}

fn reserved(name: &str) -> Option<&str> {
    [old_names::STORAGE_PREFIX, old_names::OLD_STORAGE_PREFIX]
        .iter()
        .find_map(|prefix| name.strip_prefix(prefix))
}

/// Install the same logical projection on every application message connection.
/// A database created before the generation catalog uses its original table.
pub fn scope_connection(connection: &Connection) -> rusqlite::Result<()> {
    if let Some(table) = prepared(connection)? {
        connection.execute_batch(&format!(
            "CREATE TEMP VIEW IF NOT EXISTS messages AS
             SELECT m.seq, m.id, m.conversation_id,
                    COALESCE(s.mailbox, m.sender) AS sender,
                    COALESCE(r.mailbox, m.recipient) AS recipient,
                    m.body, m.correlation_id, m.in_reply_to, m.idempotency_key,
                    m.created_at_ms, m.receipt, m.lease_until_ms, m.attempts,
                    m.acknowledged_at_ms, m.dead_lettered_at_ms
             FROM main.messages m
             LEFT JOIN main.{table} s ON s.storage = m.sender
             LEFT JOIN main.{table} r ON r.storage = m.recipient
             WHERE COALESCE(s.active, 1) = 1 AND COALESCE(r.active, 1) = 1;"
        ))?;
    }
    Ok(())
}

/// Check for a possible replay across all generations, including retired ones.
/// Each mailbox originally stored messages under its public name. Only return
/// whether the request exists, without exposing retired messages to callers.
pub fn historical_send_exists(
    connection: &Connection,
    sender: &str,
    recipient: &str,
    key: &str,
    body: &str,
) -> rusqlite::Result<bool> {
    let pair = match prepared(connection)? {
        Some(table) => format!(
            "sender IN (SELECT ?1 UNION ALL SELECT storage FROM main.{table} WHERE mailbox=?1)
             AND recipient IN (SELECT ?2 UNION ALL SELECT storage FROM main.{table} WHERE mailbox=?2)"
        ),
        None => "sender=?1 AND recipient=?2".into(),
    };
    connection.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM main.messages
             WHERE {pair} AND idempotency_key=?3 AND body=?4)"
        ),
        [sender, recipient, key, body],
        |row| row.get(0),
    )
}

/// Return None for a deliberately retired name or a raw storage identity.
pub fn current_storage(connection: &Connection, name: &str) -> rusqlite::Result<Option<String>> {
    let Some(table) = prepared(connection)? else {
        return Ok(Some(name.into()));
    };
    if reserved(name).is_some() {
        return Ok(None);
    }
    let state: Option<(String, bool)> = connection
        .query_row(
            &format!(
                "SELECT storage,active FROM main.{table}
                 WHERE mailbox = ?1 ORDER BY active DESC LIMIT 1"
            ),
            [name],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    Ok(match state {
        Some((storage, true)) => Some(storage),
        Some((_, false)) => None,
        None => Some(name.into()),
    })
}

/// Report whether the existing queue can safely participate in generation changes.
pub fn supports(path: &Path) -> Result<bool> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(Duration::from_secs(2))?;
    validate_schema(&connection)?;
    Ok(prepared(&connection)?.is_some())
}

/// Inspect the active storage identity using an existing queue only.
pub fn active_storage(path: &Path, mailbox: &str) -> Result<Option<String>> {
    active_storage_until(path, mailbox, Instant::now() + Duration::from_secs(2))
}

/// [`active_storage`] whose lock waits end at `deadline`, and after 2 seconds at most.
pub fn active_storage_until(
    path: &Path,
    mailbox: &str,
    deadline: Instant,
) -> Result<Option<String>> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let limit = Duration::from_secs(2);
    connection.busy_timeout(crate::open_mail::lock_budget(deadline, limit))?;
    validate_schema(&connection)?;
    Ok(current_storage(&connection, mailbox)?)
}

/// Allocate an opaque identity for a staged replacement. This does not activate it.
pub fn new_storage(home: &Path) -> String {
    let prefix = old_names::storage_prefix(home);
    format!("{prefix}{}", uuid::Uuid::new_v4().simple())
}

pub fn valid_storage(storage: &str) -> bool {
    reserved(storage).is_some_and(|suffix| {
        uuid::Uuid::parse_str(suffix).is_ok_and(|uuid| uuid.simple().to_string() == suffix)
    })
}

pub(crate) fn check_link(connection: &Connection, parent: &str) -> rusqlite::Result<()> {
    let retired: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM main.messages WHERE id=?1)
          AND NOT EXISTS(SELECT 1 FROM messages WHERE id=?1)",
        [parent],
        |row| row.get(0),
    )?;
    if retired {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}

/// The file is a cooperative fence for callback and relay dispatch. It contains no data.
pub fn lock_path(path: &Path) -> PathBuf {
    path.with_extension("generation.lock")
}

fn guard(path: &Path, mode: libc::c_int) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(lock_path(path))?;
    let metadata = file.metadata()?;
    // SAFETY: geteuid has no preconditions.
    if !metadata.is_file()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.nlink() != 1
        || metadata.mode() & 0o777 != 0o600
    {
        return Err(io::Error::other("mailbox generation lock is not private"));
    }
    // SAFETY: the guard owns a live descriptor and returns it to hold the lock.
    if unsafe { libc::flock(file.as_raw_fd(), mode | libc::LOCK_NB) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(file)
}

/// Hold this guard through the eligibility check and the external dispatch.
pub fn lock_dispatch(path: &Path) -> io::Result<Option<File>> {
    lock_dispatch_waiting(path, Duration::from_secs(5))
}

/// [`lock_dispatch`] whose lock waits end at `deadline`, and after 2 seconds at most.
pub fn lock_dispatch_until(path: &Path, deadline: Instant) -> io::Result<Option<File>> {
    let limit = Duration::from_secs(2);
    lock_dispatch_waiting(path, crate::open_mail::lock_budget(deadline, limit))
}

fn lock_dispatch_waiting(path: &Path, lock_wait: Duration) -> io::Result<Option<File>> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(io::Error::other)?;
    connection
        .busy_timeout(lock_wait)
        .map_err(io::Error::other)?;
    if prepared(&connection).map_err(io::Error::other)?.is_some() {
        guard(path, libc::LOCK_SH).map(Some)
    } else {
        Ok(None)
    }
}

fn owner_transaction(
    path: &Path,
    mailbox: &str,
    action: impl FnOnce(&Transaction<'_>, &str) -> Result<()>,
) -> Result<()> {
    crate::deferred_mailbox::identifier(mailbox).map_err(|_| Error::Invalid("invalid_mailbox"))?;
    if reserved(mailbox).is_some() {
        return Err(Error::Invalid("invalid_mailbox"));
    }
    let mut connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(Duration::from_secs(5))?;
    validate_schema(&connection)?;
    validate_queue_journal(&connection)?;
    let Some(table) = prepared(&connection)? else {
        // A legacy process may have opened the original table directly.
        return Err(Error::Invalid("mailbox_generation_catalog_missing"));
    };
    let _guard = guard(path, libc::LOCK_EX)
        .map_err(|_| Error::Invalid("mailbox_generation_dispatch_in_progress"))?;
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    action(&tx, &table)?;
    tx.commit()?;
    Ok(())
}

/// Retire the current storage identity. Repeating this operation is a no-op.
/// This is a storage operation. The caller must separately revoke the old credential.
pub fn retire(path: &Path, mailbox: &str) -> Result<()> {
    owner_transaction(path, mailbox, |tx, table| {
        tx.execute(
            &format!(
                "INSERT INTO main.{table}(storage,mailbox,active)
                 SELECT ?1,?1,0
                 WHERE NOT EXISTS(SELECT 1 FROM main.{table} WHERE mailbox=?1)"
            ),
            [mailbox],
        )?;
        tx.execute(
            &format!("UPDATE main.{table} SET active=0 WHERE mailbox=?1 AND active=1"),
            [mailbox],
        )?;
        Ok(())
    })
}

/// Activate a new storage identity for a retired public name. Only a lifecycle
/// that creates a distinct authenticated binding may expose this generation.
pub fn reactivate(path: &Path, mailbox: &str) -> Result<()> {
    activate(path, mailbox, None)
}

/// Commit the exact generation recorded alongside a newly staged credential.
pub fn activate_staged(path: &Path, mailbox: &str, storage: &str) -> Result<()> {
    if !valid_storage(storage) {
        return Err(Error::Invalid("invalid_mailbox_generation"));
    }
    activate(path, mailbox, Some(storage))
}

fn activate(path: &Path, mailbox: &str, staged: Option<&str>) -> Result<()> {
    owner_transaction(path, mailbox, |tx, table| {
        match current_storage(tx, mailbox)? {
            Some(storage) if storage == mailbox => {
                return Err(Error::Invalid("mailbox_not_retired"));
            }
            Some(storage) if staged.is_none_or(|staged| staged == storage) => return Ok(()),
            Some(_) => return Err(Error::Invalid("mailbox_generation_conflict")),
            None => {}
        }
        let home = path.parent().unwrap_or(Path::new("."));
        let storage = staged.map_or_else(|| new_storage(home), str::to_owned);
        tx.execute(
            &format!("INSERT INTO main.{table}(storage,mailbox,active) VALUES(?1,?2,1)"),
            params![storage, mailbox],
        )?;
        Ok(())
    })
}
