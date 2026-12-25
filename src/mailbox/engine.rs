//! Transaction machinery shared by mailbox completion strategies.
//! Callers retain validation, connection setup, replay decisions and authorization timing.
use crate::{Envelope, Message};
use rusqlite::{Connection, Transaction, params};
use uuid::Uuid;

pub(crate) const PLAIN_MESSAGE: &str = "(m.in_reply_to IS NULL OR EXISTS (
 SELECT 1 FROM messages parent WHERE parent.id=m.in_reply_to
 AND parent.sender=m.recipient AND parent.recipient=m.sender AND parent.in_reply_to IS NULL
 AND m.correlation_id=COALESCE(parent.correlation_id,parent.id)
 AND NOT EXISTS(SELECT 1 FROM rpc_requests r WHERE r.message_id=parent.id)))
 AND NOT EXISTS(SELECT 1 FROM rpc_requests r WHERE r.message_id=m.id)";

#[derive(Clone, Copy)]
pub(crate) enum ReplyTable {
    Muse,
    Grok,
    Dot,
}
impl ReplyTable {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Muse => "muse_mailbox_replies",
            Self::Grok => "grok_mailbox_replies",
            Self::Dot => "dot_event_replies",
        }
    }
}

/// Strategies select the existing ACK shape. No strategy adopts a native claim here.
pub(crate) enum Ack {
    Unchanged,
    Timestamp { now: i64 },
    DeferredClaim { now: i64, until: i64 },
}
pub(crate) struct ReplyCommit<'a> {
    pub original_id: &'a str,
    pub reply_id: &'a str,
    pub reply_new: bool,
    pub ack: Ack,
    pub binding: Option<ReplyTable>,
}

/// Inserts only inside the caller's transaction. It does not authorize or commit.
pub(crate) fn insert_message(
    tx: &Transaction<'_>,
    envelope: Envelope,
    created_at_ms: i64,
    thread: Option<&str>,
) -> rusqlite::Result<Message> {
    let id = Uuid::new_v4().to_string();
    let message = Message {
        conversation_id: thread.unwrap_or(&id).into(),
        id,
        envelope,
        created_at_ms,
    };
    let e = &message.envelope;
    let sender = crate::mailbox_generation::current_storage(tx, &e.sender)?
        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    let recipient = crate::mailbox_generation::current_storage(tx, &e.recipient)?
        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if let Some(parent) = &e.in_reply_to {
        crate::mailbox_generation::check_link(tx, parent)?;
    }
    tx.execute(
        "INSERT INTO main.messages(id,sender,recipient,body,correlation_id,in_reply_to,idempotency_key,created_at_ms,conversation_id) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![message.id,sender,recipient,e.body,e.correlation_id,e.in_reply_to,e.idempotency_key,message.created_at_ms,message.conversation_id],
    )?;
    Ok(message)
}

/// [`commit_reply_on`] for a caller whose final check does not read the queue.
pub(crate) fn commit_reply<E>(
    tx: Transaction<'_>,
    plan: ReplyCommit<'_>,
    authorize: impl FnOnce() -> Result<(), E>,
    storage: impl Fn(rusqlite::Error) -> E,
) -> Result<(), E> {
    commit_reply_on(tx, plan, |_| authorize(), storage)
}

/// Writes ACK and binding after the reply, then checks final authority and commits.
/// Dropping the transaction rolls back all writes on any error. Traces follow commit only.
pub(crate) fn commit_reply_on<E>(
    tx: Transaction<'_>,
    plan: ReplyCommit<'_>,
    authorize: impl FnOnce(&Connection) -> Result<(), E>,
    storage: impl Fn(rusqlite::Error) -> E,
) -> Result<(), E> {
    let ack_new = !matches!(plan.ack, Ack::Unchanged);
    if !plan.reply_new {
        // A stored reply can acquire the canonical ID only after the completion
        // path validates the relationship and rechecks authority below.
        let thread = crate::conversation::parent_thread(&tx, plan.original_id).map_err(&storage)?;
        tx.execute(
            "UPDATE main.messages SET conversation_id=?1 WHERE id=?2 AND in_reply_to=?3 AND conversation_id<>?1",
            params![thread, plan.reply_id, plan.original_id],
        ).map_err(&storage)?;
    }
    match plan.ack {
        Ack::Unchanged => {}
        Ack::Timestamp { now } => {
            tx.execute(
                "UPDATE main.messages SET acknowledged_at_ms=?1 WHERE id=?2",
                params![now, plan.original_id],
            )
            .map_err(&storage)?;
        }
        Ack::DeferredClaim { now, until } => {
            tx.execute(
                "UPDATE main.messages SET receipt=?1,lease_until_ms=?2,attempts=1,acknowledged_at_ms=?3 WHERE id=?4",
                params![Uuid::new_v4().to_string(), until, now, plan.original_id],
            ).map_err(&storage)?;
        }
    }
    if let Some(table) = plan.binding {
        tx.execute(
            &format!(
                "INSERT INTO {}(message_id,reply_id) VALUES (?1,?2)",
                table.name()
            ),
            params![plan.original_id, plan.reply_id],
        )
        .map_err(&storage)?;
    }
    authorize(&tx)?;
    tx.commit().map_err(storage)?;
    crate::trace_reply_commit(plan.original_id, plan.reply_id, plan.reply_new, ack_new);
    Ok(())
}
