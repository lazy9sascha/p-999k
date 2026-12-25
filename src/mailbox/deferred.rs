//! The replies of the mailboxes with their own reply table: the table, the reply transaction
//! and the readers that show its state. `mailbox_engine` runs the tools on it.
use crate::conversation::{self, Context};
use crate::mailbox_engine::{Ack, ReplyCommit, ReplyTable, commit_reply, insert_message};
use crate::open_mail::{self, Select, is_busy, is_row_fault, unused};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;
use std::{
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
// The largest new request to Muse or GrokBot, and the largest reply that they can store.
// Internal UTF-8 body defaults, not vendor acceptance limits.
pub const MAX_REQUEST_BYTES: usize = 16384;
const PLAIN: &str = "NOT EXISTS(SELECT 1 FROM rpc_requests r WHERE r.message_id=m.id)
AND (m.in_reply_to IS NULL OR EXISTS(SELECT 1 FROM messages p WHERE p.id=m.in_reply_to
AND p.sender='{mailbox}' AND p.recipient=m.sender AND p.in_reply_to IS NULL
AND m.correlation_id=COALESCE(p.correlation_id,p.id)
AND NOT EXISTS(SELECT 1 FROM rpc_requests r WHERE r.message_id=p.id)))";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, thiserror::Error)]
#[error("{reason}")]
pub struct MailboxError {
    pub reason: &'static str,
}
impl MailboxError {
    pub fn new(reason: &'static str) -> Self {
        Self { reason }
    }
}
impl MailboxError {
    /// The one name for each storage fault, for a client that does not know `storage_busy`.
    pub(crate) fn without_busy(self) -> Self {
        match self.reason {
            "storage_busy" => Self::new("storage_unavailable"),
            _ => self,
        }
    }
}
impl From<rusqlite::Error> for MailboxError {
    fn from(error: rusqlite::Error) -> Self {
        // Only Dot shows this name. See `without_busy`.
        Self::new(if is_busy(&error) {
            "storage_busy"
        } else {
            "storage_unavailable"
        })
    }
}
pub type Result<T> = std::result::Result<T, MailboxError>;
#[derive(Debug, Serialize)]
pub struct ObservedMessage {
    pub id: String,
    pub message_id: String,
    pub conversation_id: String,
    pub sender: String,
    pub recipient: &'static str,
    pub body: String,
    pub correlation_id: String,
    pub in_reply_to: Option<String>,
    pub state: &'static str,
    pub reply_id: Option<String>,
    /// None for a damaged value. These mailboxes do not use it.
    pub created_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conversation: Option<Context>,
}
#[derive(Debug, Serialize)]
pub struct Completion {
    pub state: &'static str,
    pub reply_id: String,
    pub duplicate: bool,
}
pub(crate) fn identifier(s: &str) -> Result<()> {
    if s.is_empty()
        || s.len() > 128
        || !s
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.:-".contains(&c))
    {
        return Err(MailboxError::new("invalid_identifier"));
    }
    Ok(())
}
fn blank(s: &str) -> bool {
    s.chars()
        .all(|c| c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c))
}
/// The names that Dot accepts. The other mailboxes use [`identifier`].
fn text_name(s: &str, limit: usize) -> Result<()> {
    if blank(s) || s.len() > limit || s.chars().any(|c| c < ' ') {
        return Err(MailboxError::new("invalid_string"));
    }
    Ok(())
}
pub(crate) fn body(s: &str, limit: usize) -> Result<()> {
    if s.len() > limit || blank(s) {
        return Err(MailboxError::new("invalid_body"));
    }
    Ok(())
}

fn now_ms() -> Result<i64> {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| MailboxError::new("storage_unavailable"))?
        .as_millis();
    i64::try_from(t).map_err(|_| MailboxError::new("storage_unavailable"))
}
fn schema(c: &Connection) -> Result<()> {
    crate::validate_schema(c).map_err(|err| match err {
        crate::Error::Database(error) => error.into(),
        _ => MailboxError::new("requires_current_schema_queue"),
    })
}

/// The longest lock wait of one operation that is not an inbox page or a wait.
pub(crate) const LOCK_LIMIT: Duration = Duration::from_secs(2);

fn connect(p: impl AsRef<Path>, ro: bool) -> Result<Connection> {
    connect_waiting(p, ro, LOCK_LIMIT)
}

fn connect_waiting(p: impl AsRef<Path>, ro: bool, lock_wait: Duration) -> Result<Connection> {
    let flags = if ro {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    } else {
        OpenFlags::SQLITE_OPEN_READ_WRITE
    };
    let c = Connection::open_with_flags(p, flags | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    // Host checks cancellation between pages and before commit.
    // This timeout limits lock waits only; SQL execution is not interrupted.
    c.busy_timeout(lock_wait)?;
    schema(&c)?;
    crate::mailbox_generation::scope_connection(&c)?;
    if ro {
        c.pragma_update(None, "query_only", true)?;
    } else {
        c.pragma_update(None, "synchronous", "FULL")?;
    }
    Ok(c)
}

struct Original {
    id: String,
    sender: String,
    body: String,
    correlation: Option<String>,
    parent: Option<String>,
    acknowledged: Option<i64>,
    attempts: i64,
    receipt: Option<String>,
    lease: Option<i64>,
    conversation_id: String,
    /// None for a damaged key. Only the context of a conversation copy needs it.
    key: Option<Option<String>>,
}
/// Open mail has no ACK, claim or lease.
impl From<crate::Message> for Original {
    fn from(message: crate::Message) -> Self {
        let e = message.envelope;
        Self {
            id: message.id,
            sender: e.sender,
            body: e.body,
            correlation: e.correlation_id,
            parent: e.in_reply_to,
            acknowledged: None,
            attempts: 0,
            receipt: None,
            lease: None,
            conversation_id: message.conversation_id,
            key: Some(e.idempotency_key),
        }
    }
}
impl Original {
    fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: r.get(0)?,
            sender: r.get(1)?,
            body: r.get(2)?,
            correlation: r.get(3)?,
            parent: r.get(4)?,
            acknowledged: r.get(5)?,
            attempts: r.get(6)?,
            receipt: r.get(7)?,
            lease: r.get(8)?,
            conversation_id: r.get(9)?,
            key: unused(r.get(10))?,
        })
    }
    fn claimed(&self, now: i64) -> bool {
        self.acknowledged.is_some()
            || self.attempts != 0
            || self.receipt.is_some()
            || self.lease.unwrap_or(0) > now
    }
    fn correlation(&self) -> &str {
        self.correlation.as_deref().unwrap_or(&self.id)
    }
}

/// The mailbox that owns a reply table. The table also selects the rules for a stored row: Dot
/// has rows from a time when its names had fewer limits, and names a claimed or acknowledged request.
#[derive(Clone, Copy)]
pub(crate) struct Mailbox {
    pub table: ReplyTable,
    /// Show the context of a conversation copy, and refuse a copy with a wrong one.
    pub conversation: bool,
}
impl Mailbox {
    pub const fn new(table: ReplyTable) -> Self {
        Self {
            table,
            conversation: false,
        }
    }
    fn is_dot(&self) -> bool {
        matches!(self.table, ReplyTable::Dot)
    }
    fn name(&self) -> &'static str {
        match self.table {
            ReplyTable::Muse => "muse",
            ReplyTable::Grok => "grok-bot",
            ReplyTable::Dot => "dot",
        }
    }
    fn table(&self) -> &'static str {
        self.table.name()
    }
    fn message_id(&self, value: &str) -> Result<()> {
        if self.is_dot() {
            text_name(value, 128)
        } else {
            identifier(value)
        }
    }
    fn identifier(&self, value: &str) -> Result<()> {
        if self.is_dot() {
            text_name(value, 1024)
        } else {
            identifier(value)
        }
    }
    fn validate(
        &self,
        id: &str,
        sender: &str,
        links: [&Option<String>; 2],
        text: &str,
    ) -> Result<()> {
        body(text, crate::MAX_BODY_READ_BYTES)?;
        self.message_id(id)?;
        self.identifier(sender)?;
        links
            .into_iter()
            .flatten()
            .try_for_each(|link| self.identifier(link))
    }
    /// The rule that `read` applies to a stored message.
    pub fn readable(&self, message: &crate::Message) -> bool {
        let e = &message.envelope;
        let links = [&e.correlation_id, &e.in_reply_to];
        self.validate(&message.id, &e.sender, links, &e.body)
            .is_ok()
    }
    /// The columns of [`Original::row`]. A body over the limit is empty, so that no read loads
    /// it. Dot tells such a body from a damaged one, and does not decode a receipt.
    fn columns(&self) -> String {
        let (body, receipt) = if self.is_dot() {
            ("body", "iif(receipt IS NULL,NULL,'held')")
        } else {
            (
                "CASE WHEN length(CAST(body AS BLOB))<=16384 THEN body ELSE '' END",
                "receipt",
            )
        };
        format!(
            "id,sender,{body},correlation_id,in_reply_to,acknowledged_at_ms,attempts,{receipt},
             lease_until_ms,conversation_id,idempotency_key"
        )
    }
    fn plain(&self) -> String {
        let mut plain = PLAIN.replace("{mailbox}", self.name());
        if self.is_dot() {
            // A receipt of a different type makes the row unavailable, not damaged.
            plain.push_str(" AND typeof(m.receipt) IN ('text','null')");
        }
        plain
    }
    fn scope_valid(&self, s: &[String]) -> Result<()> {
        if s.iter().any(|value| {
            identifier(value).is_err()
                || matches!(self.table, ReplyTable::Muse) && value == self.name()
        }) {
            return Err(MailboxError::new("forbidden"));
        }
        Ok(())
    }
    fn prepared(&self, c: &Connection) -> Result<bool> {
        let exists: bool = c.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='{table}')",
                table = self.table()
            ),
            [],
            |r| r.get(0),
        )?;
        if exists {
            c.prepare(&format!(
                "SELECT message_id,reply_id FROM {table} LIMIT 0",
                table = self.table()
            ))?;
        }
        Ok(exists)
    }
    fn require_prepared(&self, c: &Connection) -> Result<()> {
        if !self.prepared(c)? {
            return Err(MailboxError::new("mailbox_not_prepared"));
        }
        Ok(())
    }
    /// Explicit table-only installation. Never creates a queue or migrates its schema.
    pub fn prepare(&self, p: impl AsRef<Path>) -> Result<()> {
        self.create_table(p).map_err(MailboxError::without_busy)
    }
    fn create_table(&self, p: impl AsRef<Path>) -> Result<()> {
        let mut c = connect(p, false)?;
        let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        schema(&tx)?;
        tx.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {table}(message_id TEXT PRIMARY KEY,reply_id TEXT NOT NULL UNIQUE)" , table = self.table()))?;
        self.require_prepared(&tx)?;
        tx.commit()?;
        Ok(())
    }
    pub fn is_prepared(&self, p: impl AsRef<Path>) -> Result<bool> {
        self.prepared(&connect(p, true)?)
    }
    /// The stored message, or none when one of its values is damaged. The caller holds a
    /// snapshot. The sender comes first, so that the damage of a row from a sender without
    /// access does not show.
    fn stored(&self, c: &Connection, id: &str, s: &[String]) -> Result<Option<Original>> {
        let source = format!(
            "FROM messages m WHERE m.id=? AND m.recipient='{mailbox}' AND m.dead_lettered_at_ms IS NULL AND {plain}",
            mailbox = self.name(),
            plain = self.plain()
        );
        let sender = c
            .query_row(&format!("SELECT m.sender {source}"), [id], |r| {
                r.get::<_, String>(0)
            })
            .optional();
        let sender = match sender {
            Err(error) if is_row_fault(&error) => None,
            sender => sender?,
        };
        if !sender.is_some_and(|sender| s.contains(&sender)) {
            return Err(MailboxError::new("message_not_available"));
        }
        let columns = self.columns();
        match c.query_row(&format!("SELECT {columns} {source}"), [id], Original::row) {
            Err(error) if is_row_fault(&error) => Ok(None),
            row => {
                let row = row?;
                let links = [&row.correlation, &row.parent];
                self.validate(&row.id, &row.sender, links, &row.body)?;
                Ok(Some(row))
            }
        }
    }
    fn original(&self, c: &Connection, id: &str, s: &[String]) -> Result<Original> {
        self.stored(c, id, s)?
            .ok_or_else(|| MailboxError::new("storage_unavailable"))
    }
    fn binding(&self, c: &Connection, id: &str) -> rusqlite::Result<Option<String>> {
        c.query_row(
            &format!(
                "SELECT reply_id FROM {table} WHERE message_id=?",
                table = self.table()
            ),
            [id],
            |r| r.get(0),
        )
        .optional()
    }
    /// Whether this mailbox has an answer to the request `id` that `reply` did not store. Then
    /// `reply` refuses a new one.
    fn has_other_answer(&self, c: &Connection, id: &str, sender: &str) -> rusqlite::Result<bool> {
        // For Dot, a stored answer to a different peer also stops a second one.
        let to_sender = if self.is_dot() {
            ""
        } else {
            "AND recipient=?2"
        };
        c.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE sender='{mailbox}'
                 AND (in_reply_to=?1 {to_sender}
                     OR recipient=?2 AND idempotency_key='gw-reply-'||?1))",
                mailbox = self.name()
            ),
            [id, sender],
            |r| r.get(0),
        )
    }
    /// What a client sees, or none when a value that it needs is damaged.
    fn observed(
        &self,
        c: &Connection,
        r: Original,
        reply_id: Option<String>,
    ) -> Result<Option<ObservedMessage>> {
        let mut conversation = None;
        if self.conversation {
            let invalid = || MailboxError::new("invalid_conversation_context");
            conversation = conversation::load(c, &r.id).map_err(|error| match error {
                crate::Error::Database(error) => error.into(),
                _ => invalid(),
            })?;
            if let Some(context) = &conversation {
                let Some(idempotency_key) = r.key.clone() else {
                    return Ok(None);
                };
                let copy = crate::Envelope {
                    sender: r.sender.clone(),
                    recipient: self.name().into(),
                    body: String::new(),
                    correlation_id: r.correlation.clone(),
                    in_reply_to: r.parent.clone(),
                    idempotency_key,
                };
                context.validate(&copy).map_err(|_| invalid())?;
            }
        }
        if let Some(id) = &reply_id
            && !self.is_dot()
        {
            identifier(id)?;
        }
        let state = if r.parent.is_some() {
            "reply_received"
        } else if reply_id.is_some() {
            "replied"
        } else if self.is_dot() && r.acknowledged.is_some() {
            "acknowledged"
        } else if r.claimed(now_ms()?) {
            if self.is_dot() {
                "claimed"
            } else {
                "reconciliation_required"
            }
        } else if self.has_other_answer(c, &r.id, &r.sender)? {
            "reconciliation_required"
        } else {
            "pending"
        };
        let correlation_id = r.correlation().to_owned();
        let created_at_ms = unused(c.query_row(
            "SELECT created_at_ms FROM messages WHERE id=?1",
            [&r.id],
            |row| row.get(0),
        ))?;
        Ok(Some(ObservedMessage {
            message_id: r.id.clone(),
            id: r.id,
            conversation_id: r.conversation_id,
            sender: r.sender,
            recipient: self.name(),
            body: r.body,
            correlation_id,
            in_reply_to: r.parent,
            state,
            reply_id,
            created_at_ms,
            conversation,
        }))
    }
    /// Snapshot observation only; does not claim or ACK, even for terminal answers.
    pub fn read(
        &self,
        p: impl AsRef<Path>,
        id: &str,
        s: &[String],
        lock_wait: Duration,
    ) -> Result<ObservedMessage> {
        self.exact(p, id, s, lock_wait, |c, row| {
            let reply_id = self.binding(c, &row.id)?;
            self.observed(c, row, reply_id)?
                .ok_or_else(|| MailboxError::new("storage_unavailable"))
        })
    }
    /// The sender of a message that `read` finds, and whether it is an answer. It does not look
    /// at the reply table or at a conversation context.
    pub fn kind(
        &self,
        p: impl AsRef<Path>,
        id: &str,
        s: &[String],
        lock_wait: Duration,
    ) -> Result<(String, bool)> {
        self.exact(p, id, s, lock_wait, |_, row| {
            Ok((row.sender, row.parent.is_some()))
        })
    }
    fn exact<T>(
        &self,
        p: impl AsRef<Path>,
        id: &str,
        s: &[String],
        lock_wait: Duration,
        see: impl FnOnce(&Connection, Original) -> Result<T>,
    ) -> Result<T> {
        self.message_id(id)?;
        self.scope_valid(s)?;
        let mut c = connect_waiting(p, true, lock_wait)?;
        let tx = c.transaction()?;
        self.require_prepared(&tx)?;
        see(&tx, self.original(&tx, id, s)?)
    }
    /// The reader of one inbox page or of one check. Its lock waits end with the request.
    pub fn open_until(&self, p: impl AsRef<Path>, deadline: Instant) -> Result<Connection> {
        let c = connect_waiting(p, true, open_mail::lock_budget(deadline, crate::LOCK_LIMIT))?;
        self.require_prepared(&c)?;
        Ok(c)
    }
    /// What [`Self::read`] gives for one row of a page, or none for a row that it refuses. A
    /// damaged row must not hide the others. A damaged reply table is a fault of the page.
    pub fn listed(
        &self,
        c: &Connection,
        id: &str,
        s: &[String],
        deadline: Instant,
    ) -> Result<Option<ObservedMessage>> {
        c.busy_timeout(open_mail::lock_budget(deadline, crate::LOCK_LIMIT))?;
        self.scope_valid(s)?;
        let read = || {
            self.message_id(id)?;
            let tx = c.unchecked_transaction()?;
            self.require_prepared(&tx)?;
            let Some(row) = self.stored(&tx, id, s)? else {
                return Ok(None);
            };
            let reply_id = match self.binding(&tx, id) {
                // The page skips this one message. A fault of the table stops the page.
                Err(error) if open_mail::is_row_fault(&error) => return Ok(None),
                reply_id => reply_id?,
            };
            self.observed(&tx, row, reply_id)
        };
        match read() {
            Err(MailboxError {
                reason:
                    "message_not_available"
                    | "invalid_body"
                    | "invalid_identifier"
                    | "invalid_string"
                    | "invalid_conversation_context",
            }) => Ok(None),
            row => row,
        }
    }
    /// Recheck eligibility immediately before delivering a wake. Return only its metadata.
    pub(crate) fn wake_candidate(
        &self,
        path: &Path,
        id: &str,
        senders: &[String],
    ) -> Result<Option<(String, String)>> {
        identifier(id)?;
        self.scope_valid(senders)?;
        let mut conn = connect(path, true)?;
        let tx = conn.transaction()?;
        self.require_prepared(&tx)?;
        let message = self.original(&tx, id, senders)?;
        if message.claimed(now_ms()?) || self.binding(&tx, id)?.is_some() {
            return Ok(None);
        }
        identifier(&message.conversation_id)?;
        Ok(Some((message.sender, message.conversation_id)))
    }

    /// The oldest open message of `select`, without the answers up to `cursor`. Does not claim
    /// or ACK.
    pub fn check(
        &self,
        p: impl AsRef<Path>,
        s: &[String],
        select: Select<'_>,
        cursor: Option<&str>,
        deadline: Instant,
    ) -> Result<Option<ObservedMessage>> {
        self.scope_valid(s)?;
        let mut c = self.open_until(p, deadline)?;
        let select = match cursor {
            Some(id) => select.after(self.position(&c, id, s)?),
            None => select,
        };
        let found = open_mail::first(&mut c, self.name(), s, select, deadline)
            .map_err(|fault| MailboxError::new(fault.reason()))?;
        let Some(message) = found else {
            return Ok(None);
        };
        self.observed(&c, message.into(), None)?
            .map(Some)
            .ok_or_else(|| MailboxError::new("storage_unavailable"))
    }
    /// The queue position of an answer that the client has seen.
    fn position(&self, c: &Connection, id: &str, s: &[String]) -> Result<i64> {
        self.message_id(id)?;
        if self.original(c, id, s)?.parent.is_none() {
            return Err(MailboxError::new("cursor_requires_terminal_answer"));
        }
        Ok(c.query_row("SELECT seq FROM messages WHERE id=?", [id], |r| r.get(0))?)
    }
    /// Revalidates trusted authorization after acquiring the write lock, even on retry.
    pub fn reply(
        &self,
        p: impl AsRef<Path>,
        id: &str,
        (text, limit): (&str, usize),
        lock_wait: Duration,
        mut authorize: impl FnMut() -> Result<Vec<String>>,
    ) -> Result<Completion> {
        self.message_id(id)?;
        body(text, limit)?;
        self.scope_valid(&authorize()?)?;
        let mut c = connect_waiting(p, false, lock_wait)?;
        let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        schema(&tx)?;
        self.require_prepared(&tx)?;
        let s = authorize()?;
        self.scope_valid(&s)?;
        let r = self.original(&tx, id, &s)?;
        if r.parent.is_some() {
            return Err(MailboxError::new("reply_is_terminal"));
        }
        let key = format!("gw-reply-{id}");
        let bound = self.binding(&tx, id)?;
        type Stored = (String, String, Option<String>, Option<String>);
        let old: Option<Stored> = tx.query_row(&format!("SELECT id,CASE WHEN length(CAST(body AS BLOB))<=16384 THEN body ELSE '' END,in_reply_to,correlation_id FROM messages WHERE sender='{mailbox}' AND recipient=? AND idempotency_key=?" , mailbox = self.name()),
        params![r.sender,key],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        // For Dot, a stored answer to a different peer also stops a second one.
        let to_sender = if self.is_dot() {
            ""
        } else {
            "AND recipient=?1"
        };
        let unmatched: bool = tx.query_row(&format!("SELECT EXISTS(SELECT 1 FROM messages WHERE sender='{mailbox}' AND in_reply_to=?2 {to_sender} AND NOT(recipient=?1 AND idempotency_key IS ?3))" , mailbox = self.name()),
        params![r.sender,id,key],|r| r.get(0))?;
        if unmatched {
            return Err(MailboxError::new("reconciliation_required"));
        }
        if let Some((reply_id, old_body, parent, correlation)) = old {
            self.identifier(&reply_id)?;
            if bound.as_deref() != Some(reply_id.as_str()) || r.acknowledged.is_none() {
                return Err(MailboxError::new("reconciliation_required"));
            }
            if old_body != text
                || parent.as_deref() != Some(id)
                || correlation.as_deref() != Some(r.correlation())
            {
                return Err(MailboxError::new("reply_conflict"));
            }
            commit_reply(
                tx,
                ReplyCommit {
                    original_id: id,
                    reply_id: &reply_id,
                    reply_new: false,
                    ack: Ack::Unchanged,
                    binding: None,
                },
                || {
                    let latest = authorize()?;
                    self.scope_valid(&latest)?;
                    if !latest.contains(&r.sender) {
                        return Err(MailboxError::new("message_not_available"));
                    }
                    Ok(())
                },
                MailboxError::from,
            )?;
            return Ok(Completion {
                state: "replied",
                reply_id,
                duplicate: true,
            });
        }
        let now = now_ms()?;
        if bound.is_some() || r.claimed(now) {
            return Err(MailboxError::new("existing_claim_requires_reconciliation"));
        }
        let until = now
            .checked_add(1000)
            .ok_or_else(|| MailboxError::new("storage_unavailable"))?;
        let thread = crate::conversation::parent_thread(&tx, id)?;
        let reply_id = insert_message(
            &tx,
            crate::Envelope {
                sender: self.name().into(),
                recipient: r.sender.clone(),
                body: text.into(),
                correlation_id: Some(r.correlation().into()),
                in_reply_to: Some(id.into()),
                idempotency_key: Some(key),
            },
            now,
            Some(&thread),
        )?
        .id;
        commit_reply(
            tx,
            ReplyCommit {
                original_id: id,
                reply_id: &reply_id,
                reply_new: true,
                ack: Ack::DeferredClaim { now, until },
                binding: Some(self.table),
            },
            || {
                let latest = authorize()?;
                self.scope_valid(&latest)?;
                if !latest.contains(&r.sender) {
                    return Err(MailboxError::new("message_not_available"));
                }
                Ok(())
            },
            MailboxError::from,
        )?;
        Ok(Completion {
            state: "replied",
            reply_id,
            duplicate: false,
        })
    }
}
