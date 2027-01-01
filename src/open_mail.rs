//! The one open-mail check. Every `p-999k_wait` path and `999k doctor` use it.
//!
//! The SQL holds each delivery condition and the permitted senders. It has no row limit,
//! so an empty result always means that the check read the full queue. The caller holds
//! the credential checks; this module changes no delivery state.
use crate::{
    COLUMNS, Envelope, Error, MAX_BODY_READ_BYTES, Message, Queue, conversation,
    deferred_mailbox::{self, Mailbox},
    deferred_terminal,
    mailbox_catalog::{self, Adapter},
    mailbox_engine::{PLAIN_MESSAGE, ReplyTable},
    now_ms, py_strip_empty, queue_read, read_message, registration,
};
use rusqlite::{Connection, ErrorCode, OptionalExtension, Row, named_params};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::BTreeSet,
    path::Path,
    time::{Duration, Instant},
};

const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Which open mail a caller wants.
#[derive(Clone, Copy)]
pub enum Select<'a> {
    /// The oldest request. An answer is never here, because its reader cannot reply to it.
    Requests,
    /// Only an answer to this original, which this mailbox sent.
    AnswerTo { original: &'a str, after: i64 },
}

impl Select<'_> {
    /// Without the answers up to the queue position `after`.
    pub(crate) fn after(mut self, position: i64) -> Self {
        if let Self::AnswerTo { after, .. } = &mut self {
            *after = position;
        }
        self
    }
}

#[derive(Debug)]
pub enum Fault {
    /// The request deadline stopped the check. This is never an empty result.
    Incomplete,
    /// This mailbox did not send the original, or it went to a peer without access.
    NotAvailable,
    /// The original or the answer that the caller named has a damaged stored value.
    Damaged,
    /// The original has more than one answer. The check does not select one of them.
    TwoAnswers,
    /// The reply table of this mailbox is absent.
    NotPrepared,
    Storage(rusqlite::Error),
}
impl Fault {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Incomplete => "check_incomplete",
            Self::NotAvailable => "message_not_available",
            Self::Damaged | Self::Storage(_) => "storage_unavailable",
            Self::TwoAnswers => "reconciliation_required",
            Self::NotPrepared => "mailbox_not_prepared",
        }
    }
}
impl From<rusqlite::Error> for Fault {
    fn from(error: rusqlite::Error) -> Self {
        if error.sqlite_error_code() == Some(ErrorCode::OperationInterrupted) {
            Self::Incomplete
        } else {
            Self::Storage(error)
        }
    }
}
impl From<Error> for Fault {
    fn from(error: Error) -> Self {
        match error {
            Error::Database(error) => error.into(),
            _ => Self::Storage(rusqlite::Error::InvalidQuery),
        }
    }
}

/// Only a wrong stored value is a fault of one row. A schema, disk or permission fault is
/// an error of the whole check.
pub(crate) fn is_row_fault(error: &rusqlite::Error) -> bool {
    use rusqlite::Error::{
        FromSqlConversionFailure, IntegralValueOutOfRange, InvalidColumnType, Utf8Error,
    };
    matches!(
        error,
        FromSqlConversionFailure(..)
            | IntegralValueOutOfRange(..)
            | InvalidColumnType(..)
            | Utf8Error(..)
    )
}

/// Counts only. It never holds an ID, a sender or a body.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Inspection {
    /// Open rows that no wait can return.
    pub damaged: usize,
    /// Absent for the shared routes. Their clients read an answer by its original and do
    /// not confirm it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unconfirmed_answers: Option<usize>,
}

/// Check now, then again until `until`. A found message wins over the end of the wait, but
/// not over `authorize`, which runs before and after each check. When its result changed
/// during a check, the check starts again. No sleep passes the end of the wait.
///
/// `deadline` is the limit of the whole request and `live` fails when the caller cancelled.
/// Both are checked again immediately before a result. A request that ends first gets
/// `incomplete`, never an empty result.
pub fn poll<S: PartialEq, T, E>(
    until: Instant,
    deadline: Instant,
    incomplete: impl Fn() -> E,
    mut live: impl FnMut() -> Result<(), E>,
    mut authorize: impl FnMut() -> Result<S, E>,
    mut check: impl FnMut(&S) -> Result<Option<T>, E>,
) -> Result<Option<T>, E> {
    // A step that fails after the deadline ran out of time.
    let late = |error| {
        if Instant::now() >= deadline {
            incomplete()
        } else {
            error
        }
    };
    loop {
        let mut scope = authorize().map_err(late)?;
        let found = loop {
            let found = check(&scope).map_err(late)?;
            let current = authorize().map_err(late)?;
            if current == scope {
                break found;
            }
            scope = current;
        };
        let remaining = until.saturating_duration_since(Instant::now());
        if found.is_some() || remaining.is_zero() {
            if Instant::now() >= deadline {
                return Err(incomplete());
            }
            live()?;
            // That look can take time too.
            if Instant::now() >= deadline {
                return Err(incomplete());
            }
            return Ok(found);
        }
        let left = deadline.saturating_duration_since(Instant::now());
        std::thread::sleep(remaining.min(left).min(POLL_INTERVAL));
        if Instant::now() >= deadline {
            return Err(incomplete());
        }
    }
}

/// The lock wait that still fits in the request, at most `limit`. It is rounded up to the
/// whole milliseconds of SQLite, so that a lock that ran out of time ends after `deadline`.
/// A request that already ended waits for no lock.
pub(crate) fn lock_budget(deadline: Instant, limit: Duration) -> Duration {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Duration::ZERO;
    }
    Duration::from_millis(remaining.as_millis() as u64 + 1).min(limit)
}

/// The oldest open message that `mailbox` can read, from one snapshot.
pub(crate) fn first(
    connection: &mut Connection,
    mailbox: &str,
    senders: &[String],
    select: Select<'_>,
    deadline: Instant,
) -> Result<Option<Message>, Fault> {
    let oldest = |c: &Connection, kind| {
        let (mut found, mut damaged) = (None, false);
        visit(c, mailbox, senders, kind, |_, row| {
            match row {
                Stored::Readable(message) => found = Some(message),
                Stored::Damaged => damaged = true,
                Stored::Unreadable => {}
            }
            found.is_none()
        })?;
        Ok::<_, Fault>((found, damaged))
    };
    within(connection, deadline, |c| match select {
        Select::Requests => Ok(oldest(c, Kind::Request)?.0),
        Select::AnswerTo { original, after } => {
            if !queue_read::sent_request_available(c, original, mailbox, senders)? {
                return Err(Fault::NotAvailable);
            }
            check_original(c, mailbox, original)?;
            if two_answers(c, mailbox, original)? {
                return Err(Fault::TwoAnswers);
            }
            let to = Some(original);
            match oldest(c, Kind::Answer { to, after })? {
                (None, true) => Err(Fault::Damaged),
                (found, _) => Ok(found),
            }
        }
    })
}

/// Refuse a damaged original, so that a caller does not report "no answer yet" or an answer
/// when a damaged value hides the result. The caller holds the snapshot.
pub fn check_original(c: &Connection, mailbox: &str, original: &str) -> Result<(), Fault> {
    let adapter = adapter_of(mailbox);
    // Its body obeys one rule on each route.
    let readable = c
        .query_row(
            &format!("SELECT {COLUMNS} FROM messages WHERE id=?1 AND sender=?2"),
            [original, mailbox],
            |row| match stored_message(row, adapter) {
                Ok((message, _)) => Ok(has_readable_body(&message)),
                Err(error) if is_row_fault(&error) => Ok(false),
                Err(error) => Err(error),
            },
        )
        .optional()?;
    if readable == Some(false) {
        return Err(Fault::Damaged);
    }
    Ok(())
}

/// Whether a wait of `mailbox` for `original` can return its answer now. The caller holds the
/// snapshot, and it refuses two answers first.
pub fn has_open_answer(
    c: &Connection,
    mailbox: &str,
    senders: &[String],
    original: &str,
) -> Result<bool, Fault> {
    let to = Some(original);
    let mut open = false;
    visit(
        c,
        mailbox,
        senders,
        Kind::Answer { to, after: 0 },
        |_, row| {
            open = matches!(row, Stored::Readable(_));
            !open
        },
    )?;
    Ok(open)
}

/// Whether the recipient of a completed request linked more than one message to it. A message
/// that is confirmed, dead or damaged counts too, because it can still be the correct one.
fn two_answers(c: &Connection, mailbox: &str, original: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT count(*)>1 FROM (SELECT 1 FROM messages p JOIN messages r ON r.in_reply_to=p.id
             AND r.sender=p.recipient AND r.recipient=p.sender
         WHERE p.id=?1 AND p.sender=?2 AND p.in_reply_to IS NULL
         AND p.acknowledged_at_ms IS NOT NULL
         AND NOT EXISTS(SELECT 1 FROM rpc_requests q WHERE q.message_id IN (r.id,p.id))
         LIMIT 2)",
        [original, mailbox],
        |row| row.get(0),
    )
}

/// Run `read` in one snapshot and stop its SQL at `deadline`. The snapshot is the fixed
/// upper sequence of the check. Mail that arrives later belongs to the next check.
///
/// A lock wait or a short statement can pass the deadline without a stop. The clock then
/// makes each result and each error `Incomplete`.
fn within<T>(
    connection: &mut Connection,
    deadline: Instant,
    read: impl FnOnce(&Connection) -> Result<T, Fault>,
) -> Result<T, Fault> {
    if Instant::now() >= deadline {
        return Err(Fault::Incomplete);
    }
    connection.progress_handler(1000, Some(move || Instant::now() >= deadline))?;
    let result = connection
        .transaction()
        .map_err(Fault::from)
        .and_then(|snapshot| read(&snapshot));
    connection.progress_handler(0, None::<fn() -> bool>)?;
    if Instant::now() >= deadline {
        return Err(Fault::Incomplete);
    }
    result
}

#[derive(Clone, Copy)]
enum Kind<'a> {
    Request,
    /// Each open message that is linked to a request of this mailbox. With `to`, only the
    /// answer to that request.
    Answer {
        to: Option<&'a str>,
        after: i64,
    },
}

enum Stored {
    Readable(Message),
    /// The row breaks a limit of the reader, for example the size of a body.
    Unreadable,
    /// A stored value has a wrong type or is not UTF-8.
    Damaged,
}

fn reply_table(adapter: Adapter) -> Option<ReplyTable> {
    match adapter {
        Adapter::Muse => Some(ReplyTable::Muse),
        Adapter::Grok => Some(ReplyTable::Grok),
        Adapter::Dot => Some(ReplyTable::Dot),
        Adapter::SharedMailbox | Adapter::Receiver => None,
    }
}

pub(crate) fn reply_table_of(mailbox: &str) -> Option<ReplyTable> {
    reply_table(adapter_of(mailbox))
}

fn adapter_of(mailbox: &str) -> Adapter {
    mailbox_catalog::http_by_id(mailbox).map_or(Adapter::SharedMailbox, |profile| profile.adapter)
}

fn table_exists(c: &Connection, table: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [table],
        |row| row.get(0),
    )
}

/// Give each open row and its queue position to `keep_going`, oldest first, until it returns
/// false.
fn visit(
    c: &Connection,
    mailbox: &str,
    senders: &[String],
    kind: Kind<'_>,
    mut keep_going: impl FnMut(i64, Stored) -> bool,
) -> Result<(), Fault> {
    let adapter = adapter_of(mailbox);
    let mut unanswered = "";
    let stored_reply;
    if let Some(table) = reply_table(adapter).map(ReplyTable::name)
        && table_exists(c, table)?
    {
        stored_reply = format!("AND NOT EXISTS(SELECT 1 FROM {table} b WHERE b.message_id=m.id)");
        unanswered = &stored_reply;
    }
    // `p-999k_reply` stores the answer with the ACK of the original and in its conversation. A
    // linked row without them came from a different path and does not complete the request. A
    // conversation of a wrong type is damage, which the caller reports.
    let completed = "(:original IS NULL OR (m.in_reply_to=:original AND EXISTS(
             SELECT 1 FROM messages p WHERE p.id=m.in_reply_to
             AND p.acknowledged_at_ms IS NOT NULL
             AND (p.conversation_id=m.conversation_id OR typeof(m.conversation_id)<>'text'))))";
    let replyable = match kind {
        Kind::Request => without_link(adapter),
        Kind::Answer { .. } => String::new(),
    };
    // An empty body stands for one over the limit, so that no read loads it.
    let mut statement = c.prepare(&format!(
        "SELECT m.id,m.sender,m.recipient,
             CASE WHEN length(CAST(m.body AS BLOB))<={MAX_BODY_READ_BYTES}
                 THEN m.body ELSE '' END,
             m.correlation_id,m.in_reply_to,m.idempotency_key,m.created_at_ms,m.conversation_id,
             m.seq
         FROM messages m
         WHERE m.recipient=:mailbox AND m.acknowledged_at_ms IS NULL
         AND m.dead_lettered_at_ms IS NULL AND m.attempts=0 AND m.receipt IS NULL
         AND typeof(m.lease_until_ms) IN ('integer','null')
         AND (m.lease_until_ms IS NULL OR m.lease_until_ms<=:now)
         AND m.sender IN (SELECT value FROM json_each(:senders))
         AND CASE WHEN :answers THEN m.in_reply_to IS NOT NULL AND m.seq>:after
             AND {completed} ELSE m.in_reply_to IS NULL END
         AND {PLAIN_MESSAGE} {unanswered} {replyable}
         ORDER BY m.seq"
    ))?;
    let (answers, original, after) = match kind {
        Kind::Request => (false, None, 0),
        Kind::Answer { to, after } => (true, to, after),
    };
    let mut rows = statement.query(named_params! {
        ":mailbox": mailbox, ":now": now_ms()?, ":after": after, ":original": original,
        ":answers": answers, ":senders": json!(senders).to_string(),
    })?;
    while let Some(row) = rows.next()? {
        if !keep_going(row.get(9)?, classify(c, adapter, row)?) {
            break;
        }
    }
    Ok(())
}

/// Without the requests that `reply` refuses with `reconciliation_required`, because a message
/// that did not come from `reply` is linked to them. It is the rule of
/// `Queue::has_linked_message` on the shared routes, and of `Mailbox::has_other_answer` for a
/// mailbox with a reply table.
///
/// The queue has no index for a link, so the links are read once for each check. The key of an
/// answer has the unique index. That index holds the stored names, which only `main.messages` has.
fn without_link(adapter: Adapter) -> String {
    let link = match adapter {
        Adapter::Muse | Adapter::Grok => {
            "(m.id,m.sender) NOT IN (SELECT l.in_reply_to,l.recipient FROM messages l
                 WHERE l.sender=:mailbox AND l.in_reply_to IS NOT NULL)"
        }
        Adapter::Dot => {
            "m.id NOT IN (SELECT l.in_reply_to FROM messages l
                 WHERE l.sender=:mailbox AND l.in_reply_to IS NOT NULL)"
        }
        Adapter::SharedMailbox | Adapter::Receiver => {
            "m.id NOT IN (SELECT l.in_reply_to FROM messages l WHERE l.in_reply_to IS NOT NULL)"
        }
    };
    format!(
        "AND NOT EXISTS(SELECT 1 FROM main.messages o JOIN main.messages k
             ON k.sender=o.recipient AND k.recipient=o.sender
             AND k.idempotency_key='gw-reply-'||o.id WHERE o.seq=m.seq)
         AND {link}"
    )
}

/// A value that the route does not use. A wrong stored type gives none.
pub(crate) fn unused<T>(value: rusqlite::Result<T>) -> rusqlite::Result<Option<T>> {
    match value {
        Ok(value) => Ok(Some(value)),
        Err(error) if is_row_fault(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Decode the columns that `read` uses on this route. On Muse, GrokBot and Dot it does not
/// use the creation time or the key, so a wrong value there does not hide the row. The
/// flag tells that the key is wrong.
fn stored_message(row: &Row<'_>, adapter: Adapter) -> rusqlite::Result<(Message, bool)> {
    if matches!(adapter, Adapter::SharedMailbox | Adapter::Receiver) {
        return Ok((read_message(row)?, false));
    }
    let key = unused(row.get::<_, Option<String>>(6))?;
    let wrong_key = key.is_none();
    let message = Message {
        id: row.get(0)?,
        envelope: Envelope {
            sender: row.get(1)?,
            recipient: row.get(2)?,
            body: row.get(3)?,
            correlation_id: row.get(4)?,
            in_reply_to: row.get(5)?,
            idempotency_key: key.flatten(),
        },
        created_at_ms: unused(row.get(7))?.unwrap_or_default(),
        conversation_id: row.get(8)?,
    };
    Ok((message, wrong_key))
}

fn classify(c: &Connection, adapter: Adapter, row: &Row<'_>) -> Result<Stored, Fault> {
    let (message, wrong_key) = match stored_message(row, adapter) {
        Ok(stored) => stored,
        Err(error) if is_row_fault(&error) => return Ok(Stored::Damaged),
        Err(error) => return Err(error.into()),
    };
    let own_rules =
        || reply_table(adapter).is_some_and(|table| Mailbox::new(table).readable(&message));
    let readable = match adapter {
        Adapter::Muse | Adapter::Grok => own_rules(),
        Adapter::Dot => {
            own_rules()
                && match conversation::load(c, &message.id) {
                    Ok(None) => true,
                    // `read` checks a conversation copy against its key.
                    Ok(Some(_)) if wrong_key => return Ok(Stored::Damaged),
                    Ok(Some(context)) => context.validate(&message.envelope).is_ok(),
                    Err(Error::Database(error)) if !is_row_fault(&error) => {
                        return Err(error.into());
                    }
                    Err(_) => false,
                }
        }
        Adapter::SharedMailbox | Adapter::Receiver => {
            shared_readable(&message)
                && match &message.envelope.in_reply_to {
                    // `read` accepts an answer only with a readable original.
                    Some(original) => {
                        match queue_read::ordinary(c, original, &message.envelope.sender) {
                            Ok(original) => original.is_some(),
                            Err(error) if is_row_fault(&error) => return Ok(Stored::Damaged),
                            Err(error) => return Err(error.into()),
                        }
                    }
                    None => true,
                }
        }
    };
    Ok(if readable {
        Stored::Readable(message)
    } else {
        Stored::Unreadable
    })
}

/// Not blank, and not over the largest body.
fn has_readable_body(message: &Message) -> bool {
    deferred_mailbox::body(&message.envelope.body, MAX_BODY_READ_BYTES).is_ok()
}

/// The bounds of [`Queue::observe_ordinary`], which serves `read` on the shared routes.
fn shared_readable(message: &Message) -> bool {
    let e = &message.envelope;
    !py_strip_empty(&message.id)
        && has_readable_body(message)
        && [Some(&message.id), Some(&e.sender), Some(&e.recipient)]
            .into_iter()
            .chain([&e.correlation_id, &e.in_reply_to, &e.idempotency_key].map(Option::as_ref))
            .flatten()
            .all(|value| value.len() <= 128)
}

impl Queue {
    pub fn open_mail(
        &mut self,
        mailbox: &str,
        senders: &[String],
        select: Select<'_>,
        deadline: Instant,
    ) -> Result<Option<Message>, Fault> {
        first(&mut self.connection, mailbox, senders, select, deadline)
    }
}

/// Run the same check on a read-only connection, over all open mail, for `999k doctor`.
/// An answer counts as unconfirmed when a confirmation accepts it and it is older than
/// `answer_age`.
pub fn inspect(
    path: &Path,
    mailbox: &str,
    senders: &[String],
    answer_age: Duration,
    deadline: Instant,
) -> Result<Inspection, Fault> {
    let oldest_new = now_ms()?.saturating_sub(answer_age.as_millis() as i64);
    let replies = reply_table(adapter_of(mailbox)).map(ReplyTable::name);
    within(&mut Queue::open_inspection_queue(path)?, deadline, |c| {
        // A wait of this mailbox needs both columns of its reply table.
        if let Some(table) = replies {
            if !table_exists(c, table)? {
                return Err(Fault::NotPrepared);
            }
            c.prepare(&format!("SELECT message_id,reply_id FROM {table} LIMIT 0"))?;
        }
        let (mut damaged, mut old_answers) = (BTreeSet::new(), Vec::new());
        for kind in [Kind::Request, Kind::Answer { to: None, after: 0 }] {
            visit(c, mailbox, senders, kind, |seq, row| {
                match row {
                    Stored::Readable(message) => {
                        // The route of this mailbox cannot read mail from each active one.
                        if message.envelope.in_reply_to.is_some()
                            && registration::is_peer(mailbox, &message.envelope.sender)
                            && message.created_at_ms <= oldest_new
                        {
                            old_answers.push(message.id);
                        }
                    }
                    Stored::Unreadable | Stored::Damaged => {
                        damaged.insert(seq);
                    }
                }
                true
            })?;
        }
        damaged.extend(hidden(c, mailbox, senders, replies)?);
        let mut unconfirmed = 0;
        for id in old_answers {
            unconfirmed += usize::from(deferred_terminal::links_confirmable(c, &id, mailbox)?);
        }
        Ok(Inspection {
            damaged: damaged.len(),
            unconfirmed_answers: replies.map(|_| unconfirmed),
        })
    })
}

/// The open rows with a wrong type in a value that the check compares. The check cannot
/// always see them. A value that says that the row is claimed still counts as a claim.
fn hidden(
    c: &Connection,
    mailbox: &str,
    senders: &[String],
    replies: Option<&str>,
) -> rusqlite::Result<Vec<i64>> {
    let unanswered = replies.map_or_else(String::new, |table| {
        format!("AND NOT EXISTS(SELECT 1 FROM {table} b WHERE b.message_id=m.id)")
    });
    let mut statement = c.prepare(&format!(
        "SELECT m.seq FROM messages m WHERE m.recipient=:mailbox
         AND m.acknowledged_at_ms IS NULL AND m.dead_lettered_at_ms IS NULL
         AND (typeof(m.attempts)<>'integer' OR m.attempts=0)
         AND (typeof(m.receipt) NOT IN ('text','null') OR m.receipt IS NULL)
         AND (typeof(m.lease_until_ms) NOT IN ('integer','null') OR m.lease_until_ms IS NULL
             OR m.lease_until_ms<=:now)
         AND (typeof(m.sender)<>'text' OR m.sender IN (SELECT value FROM json_each(:senders)))
         AND (typeof(m.id)<>'text' OR typeof(m.sender)<>'text'
             OR typeof(m.conversation_id)<>'text' OR typeof(m.attempts)<>'integer'
             OR typeof(m.in_reply_to) NOT IN ('text','null')
             OR typeof(m.correlation_id) NOT IN ('text','null')
             OR typeof(m.receipt) NOT IN ('text','null')
             OR typeof(m.lease_until_ms) NOT IN ('integer','null'))
         AND NOT EXISTS(SELECT 1 FROM rpc_requests r WHERE r.message_id=m.id) {unanswered}"
    ))?;
    let parameters = named_params! {
        ":mailbox": mailbox, ":now": now_ms().map_err(|_| rusqlite::Error::InvalidQuery)?,
        ":senders": json!(senders).to_string(),
    };
    statement.query_map(parameters, |row| row.get(0))?.collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn soon(ms: u64) -> Instant {
        Instant::now() + Duration::from_millis(ms)
    }

    /// A poll of a request that nobody cancels.
    fn poll_open<S: PartialEq, T>(
        until: Instant,
        deadline: Instant,
        authorize: impl FnMut() -> Result<S, &'static str>,
        check: impl FnMut(&S) -> Result<Option<T>, &'static str>,
    ) -> Result<Option<T>, &'static str> {
        poll(
            until,
            deadline,
            || "incomplete",
            || Ok(()),
            authorize,
            check,
        )
    }

    #[test]
    fn a_found_message_wins_over_the_clock_but_not_over_the_authority() {
        let late = |_: &()| {
            std::thread::sleep(Duration::from_millis(5));
            Ok::<_, &str>(Some("mail"))
        };
        assert_eq!(
            poll_open(soon(1), soon(1000), || Ok(()), late),
            Ok(Some("mail"))
        );
        let calls = Cell::new(0);
        let closed = || {
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                Ok(())
            } else {
                Err("closed")
            }
        };
        assert_eq!(
            poll_open(soon(1000), soon(1000), closed, late),
            Err("closed")
        );
    }

    #[test]
    fn changed_senders_start_the_check_again() {
        let calls = Cell::new(0);
        // The first check runs for a sender that is revoked before it ends.
        let senders = || {
            calls.set(calls.get() + 1);
            Ok::<_, &str>(vec![if calls.get() == 1 { "revoked" } else { "peer" }])
        };
        let found = poll_open(soon(0), soon(1000), senders, |senders| Ok(Some(senders[0])));
        assert_eq!(found, Ok(Some("peer")));
        assert_eq!(calls.get(), 3);
    }

    #[test]
    fn an_empty_wait_ends_on_time() {
        let started = Instant::now();
        let none = |_: &()| Ok::<Option<()>, &str>(None);
        assert_eq!(poll_open(soon(130), soon(5000), || Ok(()), none), Ok(None));
        assert!((130..230).contains(&started.elapsed().as_millis()));
    }

    #[test]
    fn a_request_that_ends_before_the_wait_is_an_error() {
        let none = |_: &()| Ok::<Option<()>, &str>(None);
        assert!(poll_open(soon(1000), soon(30), || Ok(()), none).is_err());
    }

    #[test]
    fn a_late_last_authorization_gives_no_mail() {
        let calls = Cell::new(0);
        let slow_second = || {
            calls.set(calls.get() + 1);
            if calls.get() == 2 {
                std::thread::sleep(Duration::from_millis(40));
            }
            Ok::<_, &str>(())
        };
        let found = |_: &()| Ok(Some("mail"));
        assert!(poll_open(soon(0), soon(20), slow_second, found).is_err());
    }

    #[test]
    fn a_cancel_after_the_last_authorization_gives_no_mail() {
        let (calls, cancelled) = (Cell::new(0), Cell::new(false));
        // The cancel arrives after the last authorization looked for it.
        let authorize = || {
            calls.set(calls.get() + 1);
            cancelled.set(calls.get() == 2);
            Ok(())
        };
        let live = || match cancelled.get() {
            true => Err("cancelled"),
            false => Ok(()),
        };
        let found = |_: &()| Ok(Some("mail"));
        let until = soon(0);
        let result = poll(until, soon(1000), || "incomplete", live, authorize, found);
        assert_eq!(result, Err("cancelled"));
    }

    /// The last look at the caller takes longer than the request.
    #[test]
    fn a_late_last_cancellation_check_gives_no_result() {
        for found in [Some("mail"), None] {
            let live = || {
                std::thread::sleep(Duration::from_millis(60));
                Ok(())
            };
            let check = |_: &()| Ok::<_, &str>(found);
            let result = poll(soon(0), soon(40), || "incomplete", live, || Ok(()), check);
            assert_eq!(result, Err("incomplete"), "{found:?}");
            // A cancellation that this look finds stays the reason.
            let cancelled = || {
                std::thread::sleep(Duration::from_millis(60));
                Err("cancelled")
            };
            let result = poll(
                soon(0),
                soon(40),
                || "incomplete",
                cancelled,
                || Ok(()),
                check,
            );
            assert_eq!(result, Err("cancelled"), "{found:?}");
        }
    }

    /// The SQL handler does not stop a short statement, so the clock decides.
    #[test]
    fn a_snapshot_that_ends_after_the_deadline_is_incomplete() {
        let mut connection = Connection::open_in_memory().unwrap();
        let mut run = |deadline, ms, result: Result<(), Fault>| {
            within(&mut connection, deadline, |_| {
                std::thread::sleep(Duration::from_millis(ms));
                result
            })
        };
        assert!(matches!(run(soon(1000), 0, Ok(())), Ok(())));
        assert!(matches!(run(soon(20), 40, Ok(())), Err(Fault::Incomplete)));
        let busy = || Err(Fault::Storage(rusqlite::Error::InvalidQuery));
        assert!(matches!(run(soon(1000), 0, busy()), Err(Fault::Storage(_))));
        assert!(matches!(run(soon(20), 40, busy()), Err(Fault::Incomplete)));
        let started = Cell::new(false);
        let expired = within(&mut connection, Instant::now(), |_| {
            started.set(true);
            Ok(())
        });
        assert!(matches!(expired, Err(Fault::Incomplete)) && !started.get());
    }

    #[test]
    fn an_expired_request_has_no_lock_budget() {
        let limit = Duration::from_secs(2);
        assert_eq!(lock_budget(Instant::now(), limit), Duration::ZERO);
        assert!(lock_budget(soon(50), limit) > Duration::from_millis(40));
        assert_eq!(lock_budget(soon(5000), limit), limit);
    }

    #[test]
    fn a_schema_fault_is_an_error_and_not_an_empty_mailbox() {
        let dir = tempfile::tempdir().unwrap();
        let mut queue = Queue::open(dir.path().join("queue.sqlite3")).unwrap();
        let senders = ["peer".to_owned()];
        let check =
            |queue: &mut Queue| queue.open_mail("muse", &senders, Select::Requests, soon(1000));
        assert!(matches!(check(&mut queue), Ok(None)));
        queue
            .connection
            .execute_batch("CREATE TABLE muse_mailbox_replies(wrong TEXT)")
            .unwrap();
        assert!(matches!(check(&mut queue), Err(Fault::Storage(_))));
    }
}
