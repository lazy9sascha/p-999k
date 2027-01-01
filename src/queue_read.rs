//! Read-only queue observations and owner-private inspection.
use crate::conversation::{
    ThreadMessage, ThreadPage, ThreadRead, ThreadScope, VISIBLE, identifier,
};
use crate::{
    COLUMNS, DeadLetterEntry, DeadLetterInspection, DeadLetterPage, Envelope, Error,
    LinkedReplyTrace, MAX_BODY_READ_BYTES, Message, MessageTrace, NeverClaimedBacklog, Queue,
    Result,
    deferred_mailbox::blank,
    nonempty, now_ms,
    open_mail::{is_row_fault, lock_budget},
    private_file::{self, HeaderFault},
    py_strip_empty, read_message, runtime_admission, validate_queue_journal, validate_schema,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    path::Path,
    time::{Duration, Instant},
};

/// A link alone does not complete a request. Check both rows in one snapshot.
pub(crate) fn has_completed_original(c: &Connection, id: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM messages a JOIN messages q ON q.id=a.in_reply_to
         WHERE a.id=?1 AND q.acknowledged_at_ms IS NOT NULL
         AND q.conversation_id=a.conversation_id)",
        [id],
        |row| row.get(0),
    )
}

/// Per-recipient backlog and recent acknowledgement summary without reading message bodies.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PeerQueueSnapshot {
    /// All ordinary requests with no claim, ACK or dead letter.
    pub unclaimed_count: i64,
    /// Subset created after this recipient's most recent ACK, or all if none.
    pub unclaimed_since_last_ack: i64,
    pub oldest_unclaimed_age_ms: Option<i64>,
    pub oldest_unclaimed_seq: Option<i64>,
    pub last_ack_age_ms: Option<i64>,
}

/// Summary of Dot Events subscriptions and outbox delivery state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct DotEventsSnapshot {
    pub active_subscriptions: i64,
    pub inactive_subscriptions: i64,
    pub mismatched_active_subscriptions: i64,
    pub invalid_active_cutoffs: i64,
    pub last_subscribe_rejected_reason: Option<String>,
    pub outbox_stopped: i64,
    pub outbox_pending: i64,
}

/// Read-only per-peer queue and Dot Events inspection report.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PeerActivityReport {
    pub by_recipient: BTreeMap<String, PeerQueueSnapshot>,
    pub dot_events: Option<DotEventsSnapshot>,
}

const DEAD_LETTER_PAGE_SIZE: usize = 50;
const DEAD_LETTER_REQUEST: &str = "dead_lettered_at_ms IS NOT NULL
    AND in_reply_to IS NULL AND acknowledged_at_ms IS NULL
    AND NOT EXISTS(SELECT 1 FROM rpc_requests WHERE message_id=messages.id)";
const DEAD_LETTER_MAILBOXES: &str = "recipient IN (SELECT value FROM json_each(?2))";

fn read_dead_letter(row: &rusqlite::Row<'_>) -> rusqlite::Result<DeadLetterEntry> {
    Ok(DeadLetterEntry {
        id: row.get(0)?,
        inspection: DeadLetterInspection::DeadLettered {
            attempts: row.get(1)?,
            dead_lettered_at_ms: row.get(2)?,
        },
    })
}

const PAGE_SIZE: usize = 20;

/// [`Queue::ordinary_sender`] on any connection, also inside a transaction.
pub(crate) fn sender_of(connection: &Connection, id: &str, recipient: &str) -> Result<String> {
    connection
        .query_row(
            "SELECT sender FROM messages WHERE id=?1 AND recipient=?2
             AND NOT EXISTS(SELECT 1 FROM rpc_requests WHERE message_id=messages.id)",
            params![id, recipient],
            |row| row.get(0),
        )
        .map_err(|error| match error {
            rusqlite::Error::QueryReturnedNoRows => Error::NotFound,
            error if is_row_fault(&error) => Error::NotFound,
            error => error.into(),
        })
}

/// Whether the queue has a message with the sender, the recipient and the key of this one.
pub(crate) fn has_key(connection: &Connection, envelope: &Envelope) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM messages
         WHERE sender=?1 AND recipient=?2 AND idempotency_key=?3)",
        params![
            envelope.sender,
            envelope.recipient,
            envelope.idempotency_key
        ],
        |row| row.get(0),
    )
}

/// The message that an exact read of `recipient` accepts. A row with a damaged delivery state is not available, because no wait
/// returns it. No read accepts a blank name, so a message with one is not available.
pub(crate) fn ordinary(
    connection: &Connection,
    id: &str,
    recipient: &str,
) -> rusqlite::Result<Option<Message>> {
    if py_strip_empty(id) || py_strip_empty(recipient) {
        return Ok(None);
    }
    connection.query_row(
        &format!("SELECT {COLUMNS} FROM messages WHERE id=?1 AND recipient=?2 AND NOT EXISTS(SELECT 1 FROM rpc_requests WHERE message_id=messages.id)
         AND length(CAST(body AS BLOB)) BETWEEN 1 AND {MAX_BODY_READ_BYTES}
         AND length(CAST(id AS BLOB))<=128 AND length(CAST(sender AS BLOB))<=128 AND length(CAST(recipient AS BLOB))<=128
         AND (correlation_id IS NULL OR length(CAST(correlation_id AS BLOB))<=128)
         AND (in_reply_to IS NULL OR length(CAST(in_reply_to AS BLOB))<=128)
         AND (idempotency_key IS NULL OR length(CAST(idempotency_key AS BLOB))<=128)
         AND typeof(attempts)='integer' AND typeof(receipt) IN ('text','null')
         AND typeof(lease_until_ms) IN ('integer','null')"),
        params![id, recipient], read_message,
    ).optional()
}

/// Whether `mailbox` sent this request to one of `recipients`. It gives one result for an
/// unknown ID, the request of another mailbox and a request to a revoked peer, so that a
/// caller cannot learn which one exists. A request with a damaged recipient or link still
/// counts, because the wait reports that damage.
pub(crate) fn sent_request_available(
    connection: &Connection,
    id: &str,
    mailbox: &str,
    recipients: &[String],
) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM messages m WHERE m.id=?1 AND m.sender=?2
         AND typeof(m.in_reply_to)<>'text'
         AND (typeof(m.recipient)<>'text'
             OR m.recipient IN (SELECT value FROM json_each(?3)))
         AND NOT EXISTS(SELECT 1 FROM rpc_requests r WHERE r.message_id=m.id))",
        params![id, mailbox, serde_json::json!(recipients).to_string()],
        |row| row.get(0),
    )
}

impl Queue {
    /// Whether the queue has a message with the sender, the recipient and the key of this one.
    pub fn has_key_of(&self, envelope: &Envelope) -> Result<bool> {
        Ok(has_key(&self.connection, envelope)?)
    }
    pub fn check_pending_limit(
        &self,
        sender: &str,
        mailbox: &str,
        key: Option<&str>,
        limit: u32,
    ) -> Result<()> {
        let allowed: bool = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE sender=?1 AND recipient=?2 AND idempotency_key=?3)
             OR (SELECT count(*) FROM (SELECT 1 FROM messages WHERE recipient=?2
                 AND acknowledged_at_ms IS NULL AND dead_lettered_at_ms IS NULL LIMIT ?4)) < ?4",
            params![sender, mailbox, key, limit], |row| row.get(0))?;
        if allowed {
            Ok(())
        } else {
            Err(Error::Invalid("backlog_full"))
        }
    }

    /// Trusted-host observation only: no claim, receipt, ACK, or RPC visibility.
    // OBS-01, OBS-02: observation without claim or ACK.
    pub fn observe_ordinary(&self, id: &str, recipient: &str) -> Result<Message> {
        nonempty(id)?;
        nonempty(recipient)?;
        ordinary(&self.connection, id, recipient)?.ok_or(Error::NotFound)
    }
    /// The sender of an ordinary message, and no other column. A caller checks this sender
    /// before it reads the row, so that a sender without access does not show what the row
    /// holds. A sender that is not text is no sender, so the message is not available.
    pub(crate) fn ordinary_sender(&self, id: &str, recipient: &str) -> Result<String> {
        nonempty(id)?;
        nonempty(recipient)?;
        sender_of(&self.connection, id, recipient)
    }
    pub fn acknowledged_reply_id(&self, id: &str, recipient: &str) -> Result<Option<String>> {
        Ok(self
            .connection
            .query_row(
                "SELECT r.id FROM messages r JOIN messages m ON m.id=r.in_reply_to
         WHERE m.id=?1 AND m.recipient=?2
         AND m.acknowledged_at_ms IS NOT NULL
         AND r.sender=m.recipient AND r.recipient=m.sender
         AND r.correlation_id=COALESCE(m.correlation_id,m.id)
         AND NOT EXISTS(SELECT 1 FROM rpc_requests WHERE message_id=r.id) LIMIT 1",
                params![id, recipient],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn is_dead_lettered(&self, id: &str, recipient: &str) -> Result<bool> {
        Ok(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE id=?1 AND recipient=?2 AND dead_lettered_at_ms IS NOT NULL)",
            params![id, recipient], |row| row.get(0),
        )?)
    }

    /// Ordinary inbox metadata. Exact envelope bounds and terminal relationships still apply.
    pub fn ordinary_metadata(&self, id: &str, recipient: &str) -> Result<serde_json::Value> {
        nonempty(id)?;
        nonempty(recipient)?;
        let message = ordinary(&self.connection, id, recipient)?.ok_or(Error::NotFound)?;
        runtime_admission::validate_terminal(&self.connection, id, recipient)?;
        let (acked, claimed, lease_until, reply_id, dead_lettered): (bool, bool, Option<i64>, Option<String>, Option<i64>) = self.connection.query_row(
            "SELECT m.acknowledged_at_ms IS NOT NULL,m.attempts<>0 OR m.receipt IS NOT NULL,m.lease_until_ms,CASE WHEN m.acknowledged_at_ms IS NOT NULL THEN
             (SELECT r.id FROM messages r WHERE r.sender=m.recipient AND r.recipient=m.sender AND r.in_reply_to=m.id
              AND r.correlation_id=COALESCE(m.correlation_id,m.id) AND r.idempotency_key='gw-reply-'||m.id
              AND length(CAST(r.id AS BLOB))<=128 AND NOT EXISTS(SELECT 1 FROM rpc_requests p WHERE p.message_id=r.id) LIMIT 1) END,
             m.dead_lettered_at_ms
             FROM messages m WHERE m.id=?1 AND m.recipient=?2", params![id,recipient],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)),
        )?;
        let observed_at = now_ms()?;
        let leased = lease_until.is_some_and(|until| until > observed_at);
        let e = message.envelope;
        let state = if dead_lettered.is_some() {
            "dead_lettered"
        } else if e.in_reply_to.is_some() {
            if acked || has_completed_original(&self.connection, id)? {
                "reply_received"
            } else {
                "reconciliation_required"
            }
        } else if reply_id.is_some() {
            "replied"
        } else if acked {
            "acknowledged"
        } else if leased {
            "claimed"
        } else if claimed || self.has_linked_message(id, &e.sender, recipient)? {
            "reconciliation_required"
        } else {
            "pending"
        };
        Ok(
            serde_json::json!({"id":message.id,"sender":e.sender,"recipient":e.recipient,
            "message_id":message.id,"conversation_id":message.conversation_id,"correlation_id":e.correlation_id,"in_reply_to":e.in_reply_to,"state":state,"reply_id":reply_id}),
        )
    }
    /// Whether the request `id` has one stored answer, and no other linked message.
    pub(crate) fn has_one_answer(&self, id: &str, recipient: &str) -> Result<bool> {
        let replied = self.ordinary_metadata(id, recipient)?["state"] == "replied";
        Ok(replied
            && self.connection.query_row(
                "SELECT count(*)=1 FROM messages WHERE in_reply_to=?1",
                [id],
                |row| row.get(0),
            )?)
    }
    /// Whether a message already answers the open request `id`, or has the key of its answer. A
    /// reply stores the answer with the ACK, so this one came from a different path. Then
    /// `p-999k_reply` refuses a new answer.
    fn has_linked_message(&self, id: &str, sender: &str, recipient: &str) -> Result<bool> {
        Ok(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE in_reply_to=?1)
             OR EXISTS(SELECT 1 FROM messages WHERE sender=?3 AND recipient=?2
                 AND idempotency_key='gw-reply-'||?1)",
            params![id, sender, recipient],
            |row| row.get(0),
        )?)
    }
    /// Newest page first; each returned page is in queue order.
    /// Zero visible rows are indistinguishable from an unknown conversation.
    /// SQL and its lock wait stop at `deadline`. A late result is an interrupt, not a page.
    pub fn read_thread(
        db: &std::path::Path,
        scope: ThreadScope<'_>,
        read: &ThreadRead,
        deadline: Instant,
    ) -> Result<ThreadPage> {
        fn ended() -> Error {
            Error::Database(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_INTERRUPT),
                None,
            ))
        }
        if Instant::now() >= deadline {
            return Err(ended());
        }
        identifier(&read.conversation_id)?;
        let peers = serde_json::to_string(scope.peers)?;
        // Same open as `open_inspection_queue`, with this request's lock wait in place of the
        // fixed five seconds. The first statement must already use that wait.
        let (mut c, header) =
            private_file::open_sqlite_header::<20>(db).map_err(|fault| match fault {
                HeaderFault::NotPrivate => Error::Invalid("owner_private_queue_required"),
                HeaderFault::Open(error) => Error::Database(error),
                HeaderFault::Read => Error::Invalid("queue_header_unavailable"),
            })?;
        if !header.starts_with(b"SQLite format 3\0") {
            return Err(Error::Invalid("not a SQLite database"));
        }
        if header[18..] != [1, 1] {
            return Err(Error::Invalid("unsupported_queue_journal_mode"));
        }
        c.busy_timeout(lock_budget(deadline, crate::LOCK_LIMIT))?;
        c.progress_handler(1000, Some(move || Instant::now() >= deadline))?;
        validate_schema(&c)?;
        validate_queue_journal(&c)?;
        crate::mailbox_generation::scope_connection(&c)?;
        if Instant::now() >= deadline {
            return Err(ended());
        }
        c.busy_timeout(lock_budget(deadline, crate::LOCK_LIMIT))?;
        let tx = c.transaction()?;
        let before: Option<i64> = match &read.cursor {
            Some(cursor) => {
                identifier(cursor)?;
                Some(tx.query_row(
                    &format!("SELECT m.seq FROM messages m WHERE m.conversation_id=?1 AND {VISIBLE} AND m.id=?5"),
                    params![read.conversation_id, scope.mailbox, peers, MAX_BODY_READ_BYTES as i64, cursor],
                    |r| r.get(0),
                ).optional()?.ok_or(Error::Invalid("invalid_thread_cursor"))?)
            }
            None => None,
        };
        if Instant::now() >= deadline {
            return Err(ended());
        }
        tx.busy_timeout(lock_budget(deadline, crate::LOCK_LIMIT))?;
        let mut stmt = tx.prepare(&format!(
            "SELECT m.id,m.conversation_id,m.sender,m.recipient,m.body,m.in_reply_to
             FROM messages m WHERE m.conversation_id=?1 AND {VISIBLE}
             AND (?5 IS NULL OR m.seq<?5) ORDER BY m.seq DESC"
        ))?;
        let rows = stmt.query_map(
            params![
                read.conversation_id,
                scope.mailbox,
                peers,
                MAX_BODY_READ_BYTES as i64,
                before
            ],
            |r| {
                Ok(ThreadMessage {
                    message_id: r.get(0)?,
                    conversation_id: r.get(1)?,
                    sender: r.get(2)?,
                    recipient: r.get(3)?,
                    body: r.get(4)?,
                    in_reply_to: r.get(5)?,
                })
            },
        )?;
        // A row takes no place on the page if it is damaged, if its body is blank or if the
        // cursor check refuses its ID. So the page is full, and its cursor names a message that
        // the client has and that the next call accepts. The read stops after one row more than
        // a page.
        let mut messages = Vec::new();
        for row in rows {
            match row {
                Ok(message) if blank(&message.body) || identifier(&message.message_id).is_err() => {
                }
                Ok(message) => messages.push(message),
                Err(error) if is_row_fault(&error) => {}
                Err(error) => return Err(error.into()),
            }
            if messages.len() > PAGE_SIZE {
                break;
            }
        }
        let next_cursor = if messages.len() > PAGE_SIZE {
            messages.pop();
            messages.last().map(|m| m.message_id.clone())
        } else {
            None
        };
        messages.reverse();
        if Instant::now() >= deadline {
            return Err(ended());
        }
        Ok(ThreadPage {
            messages,
            next_cursor,
        })
    }

    /// Inspect one quarantined ordinary request in an owner-private current queue.
    /// No writes, claims, repair, migration, or file creation.
    pub fn inspect_dead_letter(path: &Path, id: &str) -> Result<DeadLetterInspection> {
        Ok(Self::dead_letter_entry(path, id, None)?
            .map_or(DeadLetterInspection::NotDeadLetteredOrMissing, |entry| {
                entry.inspection
            }))
    }
    /// Inspect one quarantined ordinary request in the caller's authorized mailboxes.
    pub fn inspect_mailbox_dead_letter(
        path: &Path,
        mailboxes: &[String],
        id: &str,
    ) -> Result<Option<DeadLetterEntry>> {
        Self::dead_letter_entry(path, id, Some(mailboxes))
    }
    fn dead_letter_entry(
        path: &Path,
        id: &str,
        mailboxes: Option<&[String]>,
    ) -> Result<Option<DeadLetterEntry>> {
        nonempty(id)?;
        if id.len() > 128 {
            return Err(Error::Invalid("message ID too long"));
        }
        let connection = Self::open_inspection_queue(path)?;
        let scope = mailboxes.map(serde_json::to_string).transpose()?;
        let scoped = if scope.is_some() {
            format!("AND {DEAD_LETTER_MAILBOXES}")
        } else {
            String::new()
        };
        let args = rusqlite::params_from_iter(std::iter::once(id).chain(scope.as_deref()));
        Ok(connection
            .query_row(
                &format!(
                    "SELECT id,attempts,dead_lettered_at_ms FROM messages
                WHERE id=?1 AND {DEAD_LETTER_REQUEST} {scoped}"
                ),
                args,
                read_dead_letter,
            )
            .optional()?)
    }
    /// List one bounded page in queue order. The continuation identifies the last visible entry.
    pub fn list_mailbox_dead_letters(
        path: &Path,
        mailboxes: &[String],
        continuation: Option<&str>,
    ) -> Result<DeadLetterPage> {
        if continuation.is_some_and(|id| id.is_empty() || id.len() > 128) {
            return Err(Error::Invalid("invalid_continuation"));
        }
        let connection = Self::open_inspection_queue(path)?;
        let scope = serde_json::to_string(mailboxes)?;
        // Recheck scope for the cursor itself. Never reveal an internal sequence number.
        let after = match continuation {
            Some(id) => connection
                .query_row(
                    &format!(
                        "SELECT seq FROM messages WHERE id=?1
                    AND {DEAD_LETTER_REQUEST} AND {DEAD_LETTER_MAILBOXES}"
                    ),
                    params![id, scope],
                    |row| row.get::<_, i64>(0),
                )
                .optional()?
                .ok_or(Error::Invalid("invalid_continuation"))?,
            None => 0,
        };
        let mut stmt = connection.prepare(&format!(
            "SELECT id,attempts,dead_lettered_at_ms FROM messages WHERE seq>?1
             AND {DEAD_LETTER_REQUEST} AND {DEAD_LETTER_MAILBOXES} ORDER BY seq LIMIT ?3"
        ))?;
        let mut entries = stmt
            .query_map(
                params![after, scope, DEAD_LETTER_PAGE_SIZE as i64 + 1],
                read_dead_letter,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next_continuation = if entries.len() > DEAD_LETTER_PAGE_SIZE {
            entries.pop();
            entries.last().map(|entry| entry.id.clone())
        } else {
            None
        };
        Ok(DeadLetterPage {
            entries,
            next_continuation,
        })
    }
    /// Check that the owner-private queue and its core tables can be read without writes.
    pub fn check_readable(path: &Path) -> Result<()> {
        let connection = Self::open_inspection_queue(path)?;
        connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages), EXISTS(SELECT 1 FROM rpc_requests)",
            [],
            |_| Ok(()),
        )?;
        Ok(())
    }

    /// Inspect pending ordinary requests without claiming or changing them.
    pub fn inspect_never_claimed_backlog(path: &Path) -> Result<NeverClaimedBacklog> {
        let connection = Self::open_inspection_queue(path)?;
        let (count, oldest): (i64, Option<i64>) = connection.query_row(
            "SELECT count(*), min(created_at_ms) FROM messages
             WHERE attempts=0 AND receipt IS NULL AND lease_until_ms IS NULL
             AND acknowledged_at_ms IS NULL AND dead_lettered_at_ms IS NULL
             AND in_reply_to IS NULL
             AND NOT EXISTS(SELECT 1 FROM rpc_requests WHERE message_id=messages.id)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let now = now_ms()?;
        Ok(NeverClaimedBacklog {
            count,
            oldest_age_ms: oldest.map(|created| now.saturating_sub(created).max(0)),
        })
    }

    /// Inspect per-recipient backlog, recent ACKs, and Dot Events tables without writes or reading bodies.
    pub fn inspect_peer_activity(path: &Path) -> Result<PeerActivityReport> {
        let connection = Self::open_inspection_queue(path)?;
        let now = now_ms()?;
        let mut stmt = connection.prepare(
            "WITH acks AS (
                 SELECT recipient, MAX(acknowledged_at_ms) AS last_ack_ms
                 FROM messages
                 GROUP BY recipient
             )
             SELECT a.recipient, COUNT(m.seq), MIN(m.created_at_ms), MIN(m.seq), a.last_ack_ms,
                    COUNT(m.seq) FILTER (WHERE a.last_ack_ms IS NULL OR m.created_at_ms > a.last_ack_ms)
             FROM acks a
             LEFT JOIN messages m ON m.recipient=a.recipient
                 AND m.attempts=0 AND m.receipt IS NULL AND m.lease_until_ms IS NULL
                 AND m.acknowledged_at_ms IS NULL AND m.dead_lettered_at_ms IS NULL
                 AND m.in_reply_to IS NULL
                 AND NOT EXISTS(SELECT 1 FROM rpc_requests WHERE message_id=m.id)
             GROUP BY a.recipient",
        )?;
        let mut by_recipient = BTreeMap::new();
        let rows = stmt.query_map([], |row| {
            let recipient: String = row.get(0)?;
            let unclaimed_count: i64 = row.get(1)?;
            let oldest_created_ms: Option<i64> = row.get(2)?;
            let oldest_unclaimed_seq: Option<i64> = row.get(3)?;
            let last_ack_ms: Option<i64> = row.get(4)?;
            Ok((
                recipient,
                PeerQueueSnapshot {
                    unclaimed_count,
                    unclaimed_since_last_ack: row.get(5)?,
                    oldest_unclaimed_age_ms: oldest_created_ms
                        .map(|created| now.saturating_sub(created).max(0)),
                    oldest_unclaimed_seq,
                    last_ack_age_ms: last_ack_ms.map(|ack| now.saturating_sub(ack).max(0)),
                },
            ))
        })?;
        for row in rows {
            let (recipient, snapshot) = row?;
            by_recipient.insert(recipient, snapshot);
        }

        let dot_tables: i64 = connection.query_row(
            "SELECT count(*) FROM sqlite_master
             WHERE type='table' AND name IN ('dot_event_subscriptions', 'dot_event_outbox')",
            [],
            |row| row.get(0),
        )?;
        let dot_events = if dot_tables == 2 {
            let now_s = (now as f64) / 1000.0;
            // A replacement Dot mailbox must not inherit the retired Watch's health.
            let storage = crate::mailbox_generation::current_storage(&connection, "dot")?;
            let owner = |principal: &str| {
                storage.as_ref().map(|storage| {
                    crate::events::subscriptions::owner_for_storage(storage, "dot", principal)
                })
            };
            let dot = owner("dot");
            let cloud = owner(crate::old_names::DOT_PRINCIPAL);
            let old = owner(crate::old_names::OLD_DOT_PRINCIPAL);
            const OWNER: &str = "owner IN (?1,?2,?3)";
            const ACTIVE: &str = "active = 1 AND (expires = 0 OR expires > ?4)";
            let mut subs = connection.prepare(&format!(
                "SELECT id, owner, url, ({ACTIVE}) FROM dot_event_subscriptions WHERE {OWNER}"
            ))?;
            let mut rows = subs.query(params![dot, cloud, old, now_s])?;
            let mut active_subscriptions = 0;
            let mut inactive_subscriptions = 0;
            let mut mismatched_active_subscriptions = 0;
            let mut invalid_active_cutoffs = 0;
            let mut outbox_stopped = 0;
            let mut outbox_pending = 0;
            // A reconnect can reuse the subscription ID. Count only the current grant.
            let mut outbox = connection.prepare(
                "SELECT count(*) FILTER (WHERE o.state='stopped'), count(*) FILTER (WHERE o.state='pending')
                 FROM dot_event_outbox o JOIN messages m ON m.id=o.message_id
                 WHERE o.subscription_id=?1 AND m.seq>?2",
            )?;
            while let Some(row) = rows.next()? {
                if row.get::<_, bool>(3)? {
                    active_subscriptions += 1;
                    let id = row.get::<_, String>(0)?;
                    let expected = crate::events::subscriptions::expected_subscription_id(
                        &row.get::<_, String>(1)?,
                        &row.get::<_, String>(2)?,
                        "dot",
                    );
                    mismatched_active_subscriptions += i64::from(id != expected);
                    let Ok(cutoff) = crate::events::subscriptions::dot_start_seq(&connection, &id)
                    else {
                        invalid_active_cutoffs += 1;
                        continue;
                    };
                    let (stopped, pending): (i64, i64) =
                        outbox.query_row(params![id, cutoff], |r| Ok((r.get(0)?, r.get(1)?)))?;
                    outbox_stopped += stopped;
                    outbox_pending += pending;
                } else {
                    inactive_subscriptions += 1;
                }
            }
            let has_diagnostics: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='dot_subscription_diagnostic')", [], |row| row.get(0))?;
            let last_subscribe_rejected_reason = if has_diagnostics {
                connection.query_row(&format!("SELECT reason FROM dot_subscription_diagnostic WHERE {OWNER} AND outcome='rejected' ORDER BY observed_at DESC LIMIT 1"), params![dot, cloud, old], |row| row.get(0)).optional()?.flatten()
            } else {
                None
            };
            Some(DotEventsSnapshot {
                active_subscriptions,
                inactive_subscriptions,
                mismatched_active_subscriptions,
                invalid_active_cutoffs,
                last_subscribe_rejected_reason,
                outbox_stopped,
                outbox_pending,
            })
        } else {
            None
        };

        Ok(PeerActivityReport {
            by_recipient,
            dot_events,
        })
    }

    /// Trace one message ID and its linked replies without reading message bodies or writing.
    pub fn trace_message(path: &Path, id: &str) -> Result<Option<MessageTrace>> {
        nonempty(id)?;
        if id.len() > 128 {
            return Err(Error::Invalid("message ID too long"));
        }
        let connection = Self::open_inspection_queue(path)?;
        type RowTuple = (
            String,
            String,
            String,
            Option<String>,
            i64,
            i64,
            Option<i64>,
            Option<i64>,
            Option<i64>,
        );
        let row: Option<RowTuple> = connection
            .query_row(
                "SELECT id,sender,recipient,in_reply_to,attempts,created_at_ms,\
                 lease_until_ms,acknowledged_at_ms,dead_lettered_at_ms \
                 FROM messages WHERE id=?1",
                [id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                    ))
                },
            )
            .optional()?;
        let Some((
            id,
            sender,
            recipient,
            in_reply_to,
            attempts,
            created_at_ms,
            lease_until_ms,
            acknowledged_at_ms,
            dead_lettered_at_ms,
        )) = row
        else {
            return Ok(None);
        };

        let mut stmt = connection.prepare(
            "SELECT id,sender,recipient,created_at_ms,acknowledged_at_ms \
             FROM messages WHERE in_reply_to=?1 ORDER BY seq ASC LIMIT 50",
        )?;
        let linked_replies = stmt
            .query_map([id.as_str()], |r| {
                let ack: Option<i64> = r.get(4)?;
                Ok(LinkedReplyTrace {
                    id: r.get(0)?,
                    sender: r.get(1)?,
                    recipient: r.get(2)?,
                    created_at_ms: r.get(3)?,
                    acknowledged: ack.is_some(),
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        let now = now_ms()?;
        let state = if dead_lettered_at_ms.is_some() {
            "dead_lettered"
        } else if acknowledged_at_ms.is_some() && !linked_replies.is_empty() {
            "answered_and_acked"
        } else if acknowledged_at_ms.is_some() {
            "acknowledged_without_reply"
        } else if !linked_replies.is_empty() {
            "replied_without_ack"
        } else if lease_until_ms.is_some_and(|until| until > now) {
            "leased_waiting_reply"
        } else if attempts == 0 {
            "pending_never_leased"
        } else {
            "pending_after_attempt"
        };

        Ok(Some(MessageTrace {
            id,
            sender,
            recipient,
            in_reply_to,
            attempts,
            created_at_ms,
            lease_until_ms,
            acknowledged_at_ms,
            dead_lettered_at_ms,
            linked_replies,
            state,
        }))
    }

    pub(crate) fn open_inspection_queue(path: &Path) -> Result<Connection> {
        // SQLite can create WAL sidecars even with a read-only connection. Check the header before
        // the first statement. Bytes 18 and 19 must indicate the rollback journal format.
        let (connection, header) =
            private_file::open_sqlite_header::<20>(path).map_err(|fault| match fault {
                HeaderFault::NotPrivate => Error::Invalid("owner_private_queue_required"),
                HeaderFault::Open(error) => Error::Database(error),
                HeaderFault::Read => Error::Invalid("queue_header_unavailable"),
            })?;
        if !header.starts_with(b"SQLite format 3\0") {
            return Err(Error::Invalid("not a SQLite database"));
        }
        if header[18..] != [1, 1] {
            return Err(Error::Invalid("unsupported_queue_journal_mode"));
        }
        connection.busy_timeout(Duration::from_secs(5))?;
        validate_schema(&connection)?;
        validate_queue_journal(&connection)?;
        crate::mailbox_generation::scope_connection(&connection)?;
        Ok(connection)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Envelope;
    use std::os::unix::fs::PermissionsExt;

    fn temp_queue() -> (tempfile::TempDir, std::path::PathBuf, Queue) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let db = dir.path().join("queue.sqlite3");
        let queue = Queue::open(&db).unwrap();
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
        (dir, db, queue)
    }

    #[test]
    fn inspect_peer_activity_reports_backlog_acks_and_missing_dot_tables() {
        let (_dir, db, mut queue) = temp_queue();
        let m1 = queue
            .send(Envelope {
                sender: "orca".into(),
                recipient: "cue".into(),
                body: "secret-body-1".into(),
                correlation_id: None,
                in_reply_to: None,
                idempotency_key: None,
            })
            .unwrap();
        let _m2 = queue
            .send(Envelope {
                sender: "orca".into(),
                recipient: "cue".into(),
                body: "secret-body-2".into(),
                correlation_id: None,
                in_reply_to: None,
                idempotency_key: None,
            })
            .unwrap();
        let m3 = queue
            .send(Envelope {
                sender: "orca".into(),
                recipient: "muse".into(),
                body: "secret-body-3".into(),
                correlation_id: None,
                in_reply_to: None,
                idempotency_key: None,
            })
            .unwrap();
        // Claim and ACK muse's message.
        let delivery = queue
            .receive("muse", Duration::from_secs(60))
            .unwrap()
            .unwrap();
        assert_eq!(delivery.message.id, m3.message.id);
        queue
            .ack("muse", &delivery.message.id, &delivery.receipt)
            .unwrap();

        // A reply (in_reply_to IS NOT NULL) must not count as an unclaimed request.
        queue
            .send(Envelope {
                sender: "cue".into(),
                recipient: "orca".into(),
                body: "reply".into(),
                correlation_id: Some(m1.message.id.clone()),
                in_reply_to: Some(m1.message.id.clone()),
                idempotency_key: None,
            })
            .unwrap();

        let report = Queue::inspect_peer_activity(&db).unwrap();
        assert_eq!(report.dot_events, None);

        let cue = report.by_recipient.get("cue").unwrap();
        assert_eq!(cue.unclaimed_count, 2);
        assert_eq!(cue.unclaimed_since_last_ack, 2);
        assert!(cue.oldest_unclaimed_age_ms.is_some());
        assert_eq!(cue.oldest_unclaimed_seq, Some(1));
        assert_eq!(cue.last_ack_age_ms, None);

        let muse = report.by_recipient.get("muse").unwrap();
        assert_eq!(muse.unclaimed_count, 0);
        assert_eq!(muse.oldest_unclaimed_age_ms, None);
        assert_eq!(muse.oldest_unclaimed_seq, None);
        assert!(muse.last_ack_age_ms.is_some());

        let orca = report.by_recipient.get("orca").unwrap();
        assert_eq!(orca.unclaimed_count, 0);
        assert_eq!(orca.oldest_unclaimed_seq, None);
    }

    #[test]
    fn inspect_peer_activity_reads_dot_events_tables_when_present() {
        let (_dir, db, _queue) = temp_queue();
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(
            "CREATE TABLE dot_event_subscriptions(
                 id TEXT PRIMARY KEY, owner TEXT NOT NULL, url TEXT NOT NULL,
                 secret TEXT NOT NULL, previous_secret TEXT, rotation_until REAL,
                 expires REAL NOT NULL, active INTEGER NOT NULL
             );
             CREATE TABLE dot_event_outbox(
                 subscription_id TEXT NOT NULL, message_id TEXT NOT NULL,
                 event_id TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                 next_at REAL NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'pending',
                 PRIMARY KEY(subscription_id, message_id)
             );",
        )
        .unwrap();
        let now_s = (now_ms().unwrap() as f64) / 1000.0;
        // Two active subscriptions, one retired generation and one expired subscription.
        conn.execute(
            "INSERT INTO dot_event_subscriptions VALUES ('s1','dot','https://a','sec',NULL,NULL,0.0,1)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO dot_event_subscriptions VALUES ('s2','999k-cloud-dot','https://b','sec',NULL,NULL,?1,1)",
            params![now_s + 3600.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO dot_event_subscriptions VALUES ('s3','generation/999k-cloud-dot','https://c','sec',NULL,NULL,?1,0)",
            params![now_s + 3600.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO dot_event_subscriptions VALUES ('s4','dot','https://d','sec',NULL,NULL,1.0,1)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO dot_event_outbox(subscription_id,message_id,event_id,state) VALUES ('s3','m1','e1','stopped')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO dot_event_outbox(subscription_id,message_id,event_id,state) VALUES ('s1','m2','e2','pending')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO dot_event_outbox(subscription_id,message_id,event_id,state) VALUES ('s1','m3','e3','pending')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO dot_event_outbox(subscription_id,message_id,event_id,state) VALUES ('s1','m4','e4','delivered')",
            [],
        )
        .unwrap();
        drop(conn);

        let report = Queue::inspect_peer_activity(&db).unwrap();
        assert_eq!(
            report.dot_events,
            Some(DotEventsSnapshot {
                active_subscriptions: 2,
                inactive_subscriptions: 1,
                mismatched_active_subscriptions: 2,
                invalid_active_cutoffs: 2,
                last_subscribe_rejected_reason: None,
                outbox_stopped: 0,
                outbox_pending: 0,
            })
        );
    }
}
