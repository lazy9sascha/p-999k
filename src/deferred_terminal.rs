//! Shared deferred terminal confirmation. Callback delivery/read alone never calls this.
use crate::{
    Envelope, Error, Message, Queue, Result,
    deferred_mailbox::{Mailbox, blank},
    mailbox_engine::ReplyTable,
    now_ms,
    open_mail::reply_table_of,
    queue_read::{has_completed_original, ordinary, sender_of},
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

type TerminalState = (Option<String>, i64, Option<i64>, Option<i64>);

/// Called only inside the authenticated host's completion transaction. An answer with
/// `blank_body` gets no new ACK.
fn confirm(
    tx: &Transaction<'_>,
    recipient: &str,
    id: &str,
    blank_body: bool,
    now: i64,
) -> Result<bool> {
    let state: Option<TerminalState> = tx.query_row(
        "SELECT in_reply_to,attempts,lease_until_ms,acknowledged_at_ms FROM messages WHERE id=?1 AND recipient=?2 AND dead_lettered_at_ms IS NULL",
        params![id,recipient], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let (parent, attempts, lease, ack) = state.ok_or(Error::NotFound)?;
    if parent.is_none() {
        return Err(Error::Invalid("terminal_answer_required"));
    }
    // An answer that has its ACK keeps its result.
    if blank_body && ack.is_none() {
        return Err(Error::NotFound);
    }
    crate::runtime_admission::validate_terminal(tx, id, recipient)?;
    if attempts != 0 || lease.unwrap_or(0) > now {
        return Err(Error::Invalid("reconciliation_required"));
    }
    let duplicate = ack.is_some();
    if !duplicate {
        if !has_completed_original(tx, id)? {
            return Err(Error::Invalid("reconciliation_required"));
        }
        tx.execute("UPDATE main.messages SET acknowledged_at_ms=?1 WHERE id=?2 AND id IN (SELECT id FROM messages WHERE id=?2 AND recipient=?3) AND acknowledged_at_ms IS NULL AND attempts=0",params![now,id,recipient])?;
    }
    Ok(duplicate)
}

/// Whether a confirmation accepts the links of this open answer.
pub(crate) fn links_confirmable(c: &Connection, id: &str, recipient: &str) -> Result<bool> {
    match crate::runtime_admission::validate_terminal(c, id, recipient) {
        Ok(()) => Ok(has_completed_original(c, id)?),
        Err(Error::Invalid(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Muse, GrokBot and Dot: refuse an answer that their `read` or their wait refuses. The creation
/// time and the key are not in this check, because neither of them uses those values.
fn observe_deferred(
    connection: &Connection,
    id: &str,
    recipient: &str,
    table: ReplyTable,
) -> Result<()> {
    let message = connection
        .query_row(
            "SELECT id,sender,recipient,body,correlation_id,in_reply_to,conversation_id,receipt
             FROM messages WHERE id=?1 AND recipient=?2 AND dead_lettered_at_ms IS NULL
             AND typeof(attempts)='integer' AND typeof(receipt) IN ('text','null')
             AND typeof(lease_until_ms) IN ('integer','null')",
            params![id, recipient],
            |r| {
                // The type can be text when the bytes are not UTF-8. `read` refuses that, but
                // not for Dot.
                if !matches!(table, ReplyTable::Dot) {
                    r.get::<_, Option<String>>(7)?;
                }
                Ok(Message {
                    id: r.get(0)?,
                    envelope: Envelope {
                        sender: r.get(1)?,
                        recipient: r.get(2)?,
                        body: r.get(3)?,
                        correlation_id: r.get(4)?,
                        in_reply_to: r.get(5)?,
                        idempotency_key: None,
                    },
                    created_at_ms: 0,
                    conversation_id: r.get(6)?,
                })
            },
        )
        .optional()?;
    match message {
        Some(message) if Mailbox::new(table).readable(&message) => Ok(()),
        _ => Err(Error::NotFound),
    }
}

impl Queue {
    /// The caller confirms exact answer receipt and reauthorizes before and after mutation.
    /// `authorize` gets the sender before this function reads the other values of the row, so
    /// that a sender without access does not show that the row is damaged.
    /// No reply, claim, schema preparation, or native-admission evidence is created.
    pub fn confirm_terminal_checked(
        &mut self,
        recipient: &str,
        id: &str,
        mut authorize: impl FnMut(&str) -> Result<()>,
    ) -> Result<bool> {
        authorize(&self.ordinary_sender(id, recipient)?)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let sender = sender_of(&tx, id, recipient)?;
        authorize(&sender)?;
        // The shared reader uses more columns than the readers of Muse, GrokBot and Dot, so it
        // must not refuse an answer that their wait returns.
        // `observe_deferred` also refuses a blank body. The shared reader does not.
        let blank_body = match reply_table_of(recipient) {
            Some(table) => {
                observe_deferred(&tx, id, recipient, table)?;
                false
            }
            None => {
                let answer = ordinary(&tx, id, recipient)?.ok_or(Error::NotFound)?;
                blank(&answer.envelope.body)
            }
        };
        let duplicate = confirm(&tx, recipient, id, blank_body, now_ms()?)?;
        authorize(&sender)?;
        tx.commit()?;
        crate::trace_terminal_commit(id, duplicate);
        Ok(duplicate)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEFERRED: [&str; 3] = ["muse", "grok-bot", "dot"];
    const SHARED: [&str; 5] = [
        "codex-cloud",
        "cue",
        "instinct",
        "project-cli",
        "orca-relay",
    ];

    /// An open answer to `mailbox`, with one stored value replaced.
    fn answer(mailbox: &str, damage: &str) -> (tempfile::TempDir, Queue, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite3");
        let queue = Queue::open(&path).unwrap();
        let other = Connection::open(&path).unwrap();
        other
            .execute_batch(&format!(
                "INSERT INTO messages(id,conversation_id,sender,recipient,body,created_at_ms,acknowledged_at_ms)
                 VALUES('question','question','{mailbox}','peer','synthetic',1,2);
                 INSERT INTO messages(id,conversation_id,sender,recipient,body,correlation_id,
                     in_reply_to,created_at_ms)
                 VALUES('answer','question','peer','{mailbox}','synthetic','question','question',1);"
            ))
            .unwrap();
        other.execute_batch(damage).unwrap();
        (dir, queue, other)
    }

    fn acknowledged(connection: &Connection) -> bool {
        connection
            .query_row(
                "SELECT acknowledged_at_ms IS NOT NULL FROM messages WHERE id='answer'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn set(column: &str, value: &str) -> String {
        format!("UPDATE messages SET {column}={value} WHERE id='answer'")
    }

    #[test]
    fn a_direct_confirmation_ignores_the_values_that_read_does_not_use() {
        for mailbox in DEFERRED {
            for (column, value) in [
                ("created_at_ms", "X'ff00'"),
                ("created_at_ms", "'damaged'"),
                ("idempotency_key", "X'ff00'"),
            ] {
                let (_dir, mut queue, other) = answer(mailbox, &set(column, value));
                for duplicate in [false, true] {
                    let result = queue.confirm_terminal_checked(mailbox, "answer", |_| Ok(()));
                    assert_eq!(result.unwrap(), duplicate, "{mailbox} {column}={value}");
                }
                assert!(acknowledged(&other));
            }
        }
    }

    #[test]
    fn a_direct_confirmation_refuses_an_answer_that_read_refuses() {
        for mailbox in DEFERRED.into_iter().chain(SHARED) {
            for (column, value) in [
                ("body", "X'ff00'"),
                ("body", "' '"),
                ("body", "printf('%.*c',17000,'x')"),
                ("receipt", "X'ff00'"),
                ("receipt", "CAST(X'ff' AS TEXT)"),
                ("lease_until_ms", "0.5"),
            ] {
                if !["muse", "grok-bot"].contains(&mailbox) && value.starts_with("CAST") {
                    // Dot and the shared routes read such a row, so they can also confirm it.
                    continue;
                }
                let damage = set(column, value);
                let (_dir, mut queue, other) = answer(mailbox, &damage);
                let result = queue.confirm_terminal_checked(mailbox, "answer", |_| Ok(()));
                assert!(result.is_err(), "{mailbox} {column}={value}: {result:?}");
                assert!(!acknowledged(&other), "{mailbox} {column}={value}");

                // The value changes after the first check and before the write lock.
                let (_dir, mut queue, other) = answer(mailbox, "");
                let mut calls = 0;
                let result = queue.confirm_terminal_checked(mailbox, "answer", |_| {
                    calls += 1;
                    if calls == 1 {
                        other.execute_batch(&damage).unwrap();
                    }
                    Ok(())
                });
                assert!(result.is_err(), "{mailbox} late {column}: {result:?}");
                assert!(!acknowledged(&other), "{mailbox} late {column}={value}");
            }
        }
    }
}
