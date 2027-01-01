//! The storage check of `999k doctor`, on the queue alone.
use p_999k::{Queue, grok_mailbox, muse_mailbox, open_mail};
use rusqlite::{Connection, params};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    time::{Duration, Instant},
};

fn queue() -> (tempfile::TempDir, std::path::PathBuf, Connection) {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("queue.sqlite3");
    drop(Queue::open(&path).unwrap());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    muse_mailbox::prepare(&path).unwrap();
    grok_mailbox::prepare(&path).unwrap();
    let db = Connection::open(&path).unwrap();
    (dir, path, db)
}

fn senders() -> Vec<String> {
    vec!["peer".to_owned()]
}

fn damaged(path: &std::path::Path, mailbox: &str) -> usize {
    open_mail::inspect(
        path,
        mailbox,
        &senders(),
        Duration::from_secs(300),
        Instant::now() + Duration::from_secs(5),
    )
    .unwrap()
    .damaged
}

/// One request, then the SQL changes of one row.
fn damaged_after(mailbox: &str, changes: &str) -> usize {
    let (_dir, path, db) = queue();
    db.execute(
        "INSERT INTO messages(id,conversation_id,sender,recipient,body,created_at_ms)
         VALUES('one','one','peer',?1,'synthetic',1)",
        [mailbox],
    )
    .unwrap();
    db.execute(&format!("UPDATE messages SET {changes}"), [])
        .unwrap();
    damaged(&path, mailbox)
}

#[test]
fn only_open_rows_count() {
    // Each row has one wrong value and is claimed, handled, dead or from an unknown sender.
    let claimed = "attempts=1,receipt='held',lease_until_ms=9000000000000";
    for changes in [
        format!("sender=X'ff00',{claimed}"),
        format!("id=X'ff00',{claimed}"),
        "sender=X'ff00',attempts=1".into(),
        "sender=X'ff00',receipt='held'".into(),
        "sender=X'ff00',lease_until_ms=9000000000000".into(),
        "correlation_id=X'ff00',acknowledged_at_ms=1".into(),
        "correlation_id=X'ff00',dead_lettered_at_ms=1".into(),
        "correlation_id=X'ff00',sender='stranger'".into(),
    ] {
        assert_eq!(damaged_after("instinct", &changes), 0, "{changes}");
    }
}

/// Each open row with a wrong type counts once, also when the wait query cannot reach it.
#[test]
fn every_wrong_type_counts_once() {
    for mailbox in ["muse", "grok-bot", "cue"] {
        for column in [
            "id",
            "sender",
            "body",
            "correlation_id",
            "in_reply_to",
            "conversation_id",
            "receipt",
            "lease_until_ms",
            "attempts",
        ] {
            let changes = format!("{column}=X'ff00'");
            assert_eq!(damaged_after(mailbox, &changes), 1, "{mailbox} {changes}");
        }
        // A lease with a fraction compares as a time, and no reader decodes it.
        assert_eq!(damaged_after(mailbox, "lease_until_ms=0.5"), 1, "{mailbox}");
    }
}

#[test]
fn a_missing_or_incomplete_reply_table_is_not_a_complete_check() {
    for (mailbox, table) in [
        ("muse", "muse_mailbox_replies"),
        ("grok-bot", "grok_mailbox_replies"),
        ("dot", "dot_event_replies"),
    ] {
        let (_dir, path, db) = queue();
        let check = || {
            open_mail::inspect(
                &path,
                mailbox,
                &senders(),
                Duration::ZERO,
                Instant::now() + Duration::from_secs(5),
            )
        };
        db.execute_batch(&format!("DROP TABLE IF EXISTS {table}"))
            .unwrap();
        assert!(check().is_err(), "{table} is absent");
        for column in ["message_id", "reply_id", "other"] {
            db.execute_batch(&format!(
                "DROP TABLE IF EXISTS {table}; CREATE TABLE {table}({column} TEXT)"
            ))
            .unwrap();
            assert!(check().is_err(), "{table} has only {column}");
        }
        db.execute_batch(&format!(
            "DROP TABLE {table}; CREATE TABLE {table}(message_id TEXT PRIMARY KEY,reply_id TEXT)"
        ))
        .unwrap();
        assert!(check().is_ok(), "{table}");
    }
}

/// The private sender accounts take the first linked answer. The check must not search the
/// queue again for each answer.
#[test]
fn a_large_private_history_is_checked_in_time() {
    let (_dir, path, mut db) = queue();
    let tx = db.transaction().unwrap();
    {
        let mut done = tx
            .prepare(
                "INSERT INTO messages(id,conversation_id,sender,recipient,body,created_at_ms,
                     receipt,attempts,acknowledged_at_ms)
                 VALUES(?1,?1,?2,?3,'synthetic',1,'done',1,1)",
            )
            .unwrap();
        let mut answer = tx
            .prepare(
                "INSERT INTO messages(id,conversation_id,sender,recipient,body,correlation_id,
                     in_reply_to,created_at_ms)
                 VALUES(?1,?2,'peer','project-cli','synthetic',?2,?2,1)",
            )
            .unwrap();
        for index in 0..198_000 {
            done.execute(params![format!("handled-{index}"), "peer", "other"])
                .unwrap();
        }
        for index in 0..1000 {
            let question = format!("question-{index}");
            done.execute(params![question, "project-cli", "peer"])
                .unwrap();
            answer
                .execute(params![format!("answer-{index}"), question])
                .unwrap();
        }
    }
    tx.commit().unwrap();
    let started = Instant::now();
    let found = open_mail::inspect(
        &path,
        "project-cli",
        &senders(),
        Duration::from_secs(300),
        Instant::now() + Duration::from_secs(5),
    );
    let took = started.elapsed();
    assert_eq!(found.unwrap().damaged, 0, "{took:?}");
    let limit = if cfg!(debug_assertions) { 4 } else { 1 };
    assert!(took < Duration::from_secs(limit), "{took:?}");
    println!("checked 1000 answers behind 198000 rows in {took:?}");
}

/// Every open request needs a look for a linked message. The check must not search the queue
/// again for each request.
#[test]
fn many_open_requests_behind_a_large_history_are_checked_in_time() {
    let (_dir, path, mut db) = queue();
    let tx = db.transaction().unwrap();
    {
        let mut row = tx
            .prepare(
                "INSERT INTO messages(id,conversation_id,sender,recipient,body,in_reply_to,
                     receipt,attempts,acknowledged_at_ms,created_at_ms)
                 VALUES(?1,?1,?2,?3,'synthetic',?4,?5,?6,?6,1)",
            )
            .unwrap();
        let mut done = |id: String, link: Option<String>| {
            row.execute(params![id, "other", "elsewhere", link, "done", 1])
                .unwrap();
        };
        // One half of the history is replies, so the list of links is long too.
        for index in 0..99_000 {
            done(format!("handled-{index}"), None);
            done(format!("linked-{index}"), Some(format!("handled-{index}")));
        }
        for mailbox in ["cue", "muse", "dot"] {
            for index in 0..1000 {
                let id = format!("{mailbox}-{index}");
                row.execute(params![
                    id,
                    "peer",
                    mailbox,
                    None::<String>,
                    None::<String>,
                    0
                ])
                .unwrap();
                // The oldest half cannot have a reply, so the wait has to pass it.
                if index < 500 {
                    let link = format!("link-{id}");
                    row.execute(params![link, mailbox, "peer", id, None::<String>, 0])
                        .unwrap();
                }
            }
        }
    }
    tx.commit().unwrap();
    // A row without an ACK has no time for it.
    db.execute(
        "UPDATE messages SET acknowledged_at_ms=NULL WHERE acknowledged_at_ms=0",
        [],
    )
    .unwrap();
    // `p-999k_reply` of Dot reads its table, which this home does not prepare.
    let mut queue = Queue::open_existing(&path).unwrap();
    let limit = if cfg!(debug_assertions) { 4 } else { 1 };
    for mailbox in ["cue", "muse", "dot"] {
        let started = Instant::now();
        let found = queue.open_mail(
            mailbox,
            &senders(),
            open_mail::Select::Requests,
            Instant::now() + Duration::from_secs(5),
        );
        let took = started.elapsed();
        assert_eq!(found.unwrap().unwrap().id, format!("{mailbox}-500"));
        assert!(took < Duration::from_secs(limit), "{mailbox} {took:?}");
        println!("{mailbox}: waited past 500 linked requests behind 198000 rows in {took:?}");
    }
    for mailbox in ["cue", "muse"] {
        let started = Instant::now();
        assert_eq!(damaged(&path, mailbox), 0);
        let took = started.elapsed();
        assert!(took < Duration::from_secs(limit), "{mailbox} {took:?}");
        println!("{mailbox}: inspected 1000 open requests behind 198000 rows in {took:?}");
    }
}
