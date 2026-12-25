//! The mailbox engine: one implementation of the eight mailbox tools, and the transaction
//! machinery that each reply strategy shares.
//!
//! An [`Adapter`] checks the credential of its route and tells if the request is still open.
//! A [`Profile`] is data. The engine does the rest. The generic, receiver and A2A routes do
//! not use the engine. They share only the transaction machinery at the end of this file.
use crate::{
    Envelope, Error, Message, Queue,
    conversation::{self, Context, ThreadScope},
    deferred_mailbox::{self, Mailbox, MailboxError},
    inbox_page,
    mailbox_catalog::accepts_requests,
    mailbox_tools::{READ_THREAD, correlation_is_readable},
    mailbox_waits::WaitRooms,
    mcp_request::{registered_send, registered_wait},
    open_mail::{self, Select, is_busy, is_row_fault, lock_budget},
    private_file,
};
use rusqlite::{Connection, Transaction, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    cell::{Cell, OnceCell},
    path::Path,
    time::{Duration, Instant},
};
use uuid::Uuid;

/// An HTTP status for the transport, and the public name of the error.
pub type Fault = (u16, &'static str);

const NOT_AVAILABLE: Fault = (404, "message_not_available");
const INVALID_FIELDS: Fault = (400, "invalid_fields");
const FORBIDDEN: Fault = (403, "forbidden");
const INTERNAL: Fault = (500, "internal_error");
/// The largest answer that a route can store, except where the profile gives a smaller limit.
pub const MAX_REPLY_BYTES: usize = 16384;
const MAX_ID_BYTES: usize = 128;
/// The lock wait of one exact read by a client with [`Compatibility::dot`].
const DOT_READ_LOCK_LIMIT: Duration = Duration::from_millis(50);

/// The eight mailbox tools.
pub const TOOLS: [&str; 8] = [
    "p-999k_inbox",
    "p-999k_recipients",
    "p-999k_confirm_terminal",
    "p-999k_wait",
    "p-999k_reply",
    "p-999k_send",
    "p-999k_read",
    READ_THREAD,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Read,
    Wait,
    Reply,
    Send,
}

/// What a credential permits at this moment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Authority {
    pub mailbox: String,
    /// The peers whose mail this mailbox can read.
    pub read_peers: Vec<String>,
    /// The peers that this mailbox can send to and reply to.
    pub send_peers: Vec<String>,
    /// Registered peers without access. They only select the name of an error.
    pub revoked_peers: Vec<String>,
}

/// The part of a route that the engine cannot share.
pub trait Adapter {
    /// Check the credential for each of `operations`, from the current policy and registration.
    /// The engine calls it at the start, before it returns a body and before each commit.
    fn authorize(&self, operations: &[Operation]) -> Result<Authority, Fault>;
    /// Fails when the caller cancelled the request or when the request ended.
    fn check_open(&self) -> Result<(), Fault>;
    /// The room for blocking waits that this route shares with all the routes of its hub.
    fn waits(&self) -> &WaitRooms;
}

/// The differences between routes that are data.
pub struct Profile {
    /// The permitted tools, from [`TOOLS`].
    pub tools: Vec<&'static str>,
    /// Where the route records its replies. The shared routes have no such table.
    pub reply_table: Option<ReplyTable>,
    /// The largest request that this mailbox sends to a recipient, in UTF-8 bytes. All reads
    /// have the one limit [`crate::MAX_BODY_READ_BYTES`].
    pub request_write_limit: fn(&str) -> usize,
    /// The largest answer that this mailbox stores, in UTF-8 bytes.
    pub reply_limit: usize,
    /// `wait` accepts `cursor`, the ID of an answer. With `in_reply_to`, it then skips the
    /// answers up to that one. Without it, there is no answer to skip. This needs a
    /// [`Self::reply_table`].
    pub wait_cursor: bool,
    /// `send` accepts `conversation`, and `read` and `wait` show it.
    pub conversation: bool,
    pub compatibility: Compatibility,
}

/// Old behavior that saved clients use. Each flag leaves when those clients are gone.
pub struct Compatibility {
    /// The message of a `read` and a `wait` also has its nested `envelope`.
    pub envelope: bool,
    /// The message of a `send` also has its nested `envelope`.
    pub sent_envelope: bool,
    /// The registered mailboxes, Muse and GrokBot. They keep the names of their argument
    /// errors, one name for each refused peer, and `not_found`. A queue file that others can
    /// read stops only `read_thread`.
    pub registered: bool,
    /// Dot. An error keeps the detailed reason of the queue, and `storage_busy` except in
    /// `inbox` and `wait`. An exact read waits only 50 milliseconds for a lock. A queue file
    /// that others can read stops nothing.
    pub dot: bool,
}

/// Run one tool call for the route of `adapter`.
pub fn call(
    adapter: &impl Adapter,
    profile: &Profile,
    db: &Path,
    deadline: Instant,
    tool: &str,
    arguments: Value,
) -> Result<Value, Fault> {
    adapter.check_open()?;
    let mailbox = adapter.authorize(&[])?.mailbox;
    if !profile.tools.contains(&tool) {
        return Err((404, "tool_not_found"));
    }
    if !arguments.is_object() {
        return Err(INVALID_FIELDS);
    }
    if !profile.compatibility.registered && !profile.compatibility.dot {
        private_file::open_private_file(db)?;
    }
    let call = Call {
        adapter,
        profile,
        db,
        deadline,
        mailbox: &mailbox,
    };
    match tool {
        "p-999k_inbox" => call.inbox(&arguments),
        "p-999k_recipients" => call.recipients(&arguments),
        "p-999k_confirm_terminal" => call.confirm_terminal(fields(arguments)?),
        "p-999k_wait" => call.wait(arguments),
        "p-999k_reply" => call.reply(fields(arguments)?),
        "p-999k_send" => call.send(arguments),
        "p-999k_read" => call.read(fields(arguments)?),
        READ_THREAD => call.read_thread(&arguments),
        _ => Err((404, "tool_not_found")),
    }
}

struct Call<'a, A> {
    adapter: &'a A,
    profile: &'a Profile,
    db: &'a Path,
    deadline: Instant,
    mailbox: &'a str,
}

impl<A: Adapter> Call<'_, A> {
    /// The authority for `operations`, for a request that is still open.
    fn enter(&self, operations: &[Operation]) -> Result<Authority, Fault> {
        self.adapter.check_open()?;
        self.adapter.authorize(operations)
    }

    fn queue(&self) -> Result<Queue, Fault> {
        Queue::open_existing(self.db).map_err(|error| self.unopened(error))
    }

    /// The public error of a queue that does not open.
    fn unopened(&self, error: Error) -> Fault {
        match error {
            Error::Invalid(_) if self.dot() => (503, "storage_unavailable"),
            error if self.dot() => self.mapped(error),
            error => mapped(error),
        }
    }

    /// The reader and the reply transaction of a mailbox with its own reply table.
    fn deferred(&self) -> Option<Mailbox> {
        self.profile.reply_table.map(|table| Mailbox {
            table,
            conversation: self.profile.conversation,
        })
    }

    fn dot(&self) -> bool {
        self.profile.compatibility.dot
    }

    /// The public error of a read, a reply or a confirmation.
    fn exact_fault(&self, error: MailboxError) -> Fault {
        if self.dot() && error.reason == "storage_busy" {
            return (503, "storage_busy");
        }
        deferred_fault(error)
    }

    /// The lock wait of an operation. Only Dot limits it to the time of the request.
    fn lock_wait(&self, limit: Duration) -> Duration {
        if self.dot() {
            lock_budget(self.deadline, limit)
        } else {
            deferred_mailbox::LOCK_LIMIT
        }
    }

    fn registered(&self) -> bool {
        self.profile.compatibility.registered
    }

    /// The name for a message or an original that the caller cannot see.
    fn hidden(&self) -> Fault {
        if self.registered() {
            (404, "not_found")
        } else {
            NOT_AVAILABLE
        }
    }

    /// The public error of a send or a confirmation.
    fn mapped(&self, error: Error) -> Fault {
        match error {
            Error::NotFound => self.hidden(),
            Error::Invalid(reason) if self.dot() => (400, reason),
            Error::Database(error) if self.dot() && is_busy(&error) => (503, "storage_busy"),
            Error::Json(_) | Error::Schema(_) if self.registered() => (500, "internal_error"),
            error => mapped(error),
        }
    }

    /// A confirmation must not show an answer that a read hides.
    fn confirmation_fault(&self, error: Error) -> Fault {
        match error {
            Error::Invalid(reason) if self.dot() => (409, reason),
            Error::Invalid("terminal_answer_required") => (400, "terminal_answer_required"),
            Error::Invalid("existing_claim_requires_reconciliation") => {
                (409, "existing_claim_requires_reconciliation")
            }
            Error::Invalid("invalid_terminal_relationship") => self.hidden(),
            error => self.mapped(error),
        }
    }

    fn inbox(&self, arguments: &Value) -> Result<Value, Fault> {
        if let Some(mailbox) = self.deferred() {
            return self.deferred_inbox(mailbox, arguments);
        }
        self.enter(&[Operation::Read])?;
        let queue = Queue::open_existing_until(self.db, self.deadline).map_err(mapped)?;
        inbox_page::list_with(
            self.db,
            self.mailbox,
            arguments,
            self.deadline,
            || Ok(self.enter(&[Operation::Read])?.read_peers),
            || Ok(()),
            |id, peers| {
                let metadata = queue
                    .wait_for_locks_until(self.deadline)
                    .and_then(|()| queue.observe_ordinary(id, self.mailbox))
                    .and_then(|message| self.visible(&queue, &message, peers))
                    .and_then(|()| queue.ordinary_metadata(id, self.mailbox));
                match metadata {
                    Ok(metadata) => Ok((metadata["state"] != "dead_lettered")
                        .then(|| inbox_page::metadata_fields(&metadata))),
                    // One bad row must not hide the others. Doctor counts the open ones.
                    Err(Error::NotFound | Error::Invalid(_)) => Ok(None),
                    Err(Error::Database(error)) if is_row_fault(&error) => Ok(None),
                    Err(error) => Err(mapped(error)),
                }
            },
        )
    }

    /// The page shows the state in the reply table. An argument error comes before the grant.
    fn deferred_inbox(&self, mailbox: Mailbox, arguments: &Value) -> Result<Value, Fault> {
        let reader = OnceCell::new();
        let open = || {
            if reader.get().is_none() {
                let opened = mailbox.open_until(self.db, self.deadline);
                let _ = reader.set(opened.map_err(deferred_fault)?);
            }
            reader.get().ok_or(INTERNAL)
        };
        inbox_page::list_with(
            self.db,
            self.mailbox,
            arguments,
            self.deadline,
            || Ok(self.enter(&[Operation::Read])?.read_peers),
            || {
                // Dot gives an empty page also when its reply table does not exist.
                if self.dot() { Ok(()) } else { open().map(drop) }
            },
            |id, peers| {
                mailbox
                    .listed(open()?, id, peers, self.deadline)
                    .map_err(deferred_fault)?
                    .map(|message| Ok(inbox_page::metadata_fields(&json(message)?)))
                    .transpose()
            },
        )
    }

    fn recipients(&self, arguments: &Value) -> Result<Value, Fault> {
        if arguments
            .as_object()
            .is_none_or(|fields| !fields.is_empty())
        {
            return Err(INVALID_FIELDS);
        }
        let mut recipients = self.enter(&[Operation::Send])?.send_peers;
        // A comma separates the recipients of one send, so it is not part of a name here.
        recipients.retain(|peer| {
            peer != self.mailbox
                && valid_name(peer)
                && !peer.contains(',')
                && accepts_requests(peer)
        });
        Ok(json!({"recipients":recipients,"connection_status":"unknown"}))
    }

    fn read_thread(&self, arguments: &Value) -> Result<Value, Fault> {
        conversation::read_thread_tool(
            self.db,
            self.mailbox,
            arguments,
            || Ok(self.enter(&[Operation::Read])?.read_peers),
            |error| match error {
                Error::Database(error) if self.dot() && is_busy(&error) => (503, "storage_busy"),
                _ => (503, "storage_unavailable"),
            },
        )
    }

    fn wait(&self, arguments: Value) -> Result<Value, Fault> {
        let wait = if self.registered() {
            let (timeout_ms, original) = registered_wait(&arguments)?;
            Wait {
                timeout_ms,
                in_reply_to: original.map(str::to_owned),
                cursor: None,
            }
        } else {
            if !self.profile.wait_cursor && arguments.get("cursor").is_some() {
                return Err(INVALID_FIELDS);
            }
            fields(arguments)?
        };
        let original = wait.in_reply_to.as_deref();
        let cursor = wait.cursor.as_deref();
        if [original, cursor]
            .into_iter()
            .flatten()
            .any(|id| id.is_empty() || id.len() > MAX_ID_BYTES)
        {
            return Err(INVALID_FIELDS);
        }
        let select = match original {
            Some(original) => Select::AnswerTo { original, after: 0 },
            None => Select::Requests,
        };
        // A check with no wait takes no room, so it never meets a blocking wait.
        let _room = if wait.timeout_ms > 0 {
            self.enter(&[Operation::Wait])?;
            let any_request = original.is_none().then_some(self.mailbox);
            Some(self.adapter.waits().enter(any_request)?)
        } else {
            None
        };
        let message = open_mail::poll(
            Instant::now() + Duration::from_millis(wait.timeout_ms),
            self.deadline,
            || (503, "check_incomplete"),
            || self.adapter.check_open(),
            || Ok(self.enter(&[Operation::Wait])?.read_peers),
            |senders| {
                if let Some(mailbox) = self.deferred() {
                    return mailbox
                        .check(self.db, senders, select, cursor, self.deadline)
                        .map_err(deferred_fault)?
                        .map(json)
                        .transpose();
                }
                let mut queue =
                    Queue::open_existing_until(self.db, self.deadline).map_err(mapped)?;
                queue
                    .open_mail(self.mailbox, senders, select, self.deadline)
                    .map_err(|fault| deferred_fault(MailboxError::new(fault.reason())))?
                    .map(|message| {
                        // The check returns only open mail.
                        let state = if message.envelope.in_reply_to.is_some() {
                            "reply_received"
                        } else {
                            "pending"
                        };
                        shown(message, &json!({"state":state}), self.envelope())
                    })
                    .transpose()
            },
        )?;
        let state = if message.is_some() {
            "message"
        } else {
            "timeout"
        };
        Ok(json!({"state":state,"message":message}))
    }

    fn read(&self, read: Read) -> Result<Value, Fault> {
        if let Some(mailbox) = self.deferred() {
            let peers = self.enter(&[Operation::Read])?.read_peers;
            let message = mailbox
                .read(
                    self.db,
                    &read.message_id,
                    &peers,
                    self.lock_wait(DOT_READ_LOCK_LIMIT),
                )
                .map_err(|error| self.exact_fault(error))?;
            let peers = self.enter(&[Operation::Read])?.read_peers;
            if !peers.contains(&message.sender) {
                return Err(if self.registered() {
                    FORBIDDEN
                } else {
                    NOT_AVAILABLE
                });
            }
            return json(message);
        }
        let id = read.valid()?;
        let peers = self.enter(&[Operation::Read])?.read_peers;
        let queue = self.queue()?;
        // The sender comes before the row, so that a damaged row of a revoked peer does not show.
        let sender = queue.ordinary_sender(id, self.mailbox).map_err(mapped)?;
        if !peers.contains(&sender) {
            return Err(NOT_AVAILABLE);
        }
        let message = queue.observe_ordinary(id, self.mailbox).map_err(mapped)?;
        let peers = self.enter(&[Operation::Read])?.read_peers;
        self.visible(&queue, &message, &peers).map_err(mapped)?;
        if queue.is_dead_lettered(id, self.mailbox).map_err(mapped)? {
            return Err(NOT_AVAILABLE);
        }
        let state = delivery(&queue, id, self.mailbox)?;
        shown(message, &state, self.envelope())
    }

    fn confirm_terminal(&self, read: Read) -> Result<Value, Fault> {
        let id = read.valid()?;
        let grants = [Operation::Reply, Operation::Read];
        let peers = self.enter(&grants)?.read_peers;
        let visible = |sender: &str| {
            let authority = self.enter(&grants)?;
            if authority.read_peers.iter().any(|peer| peer == sender) {
                Ok(())
            } else {
                Err(self.hidden())
            }
        };
        if let Some(mailbox) = self.deferred() {
            // Its reader has stricter limits. A confirmation must not show a row that a read
            // refuses.
            let refusal = |error: MailboxError| match error.reason {
                "message_not_available" | "invalid_identifier" => self.hidden(),
                "invalid_body" if !self.dot() => self.hidden(),
                _ => self.exact_fault(error),
            };
            let lock_wait = self.lock_wait(deferred_mailbox::LOCK_LIMIT);
            let (sender, answer) = if self.dot() {
                // It also confirms an answer with a damaged conversation context.
                mailbox.kind(self.db, id, &peers, lock_wait)
            } else {
                mailbox
                    .read(self.db, id, &peers, lock_wait)
                    .map(|message| (message.sender, message.in_reply_to.is_some()))
            }
            .map_err(refusal)?;
            if !answer {
                visible(&sender)?;
                return Err((400, "terminal_answer_required"));
            }
        }
        let refused = Refusal::default();
        let mut queue = if self.dot() {
            let until = Instant::now() + deferred_mailbox::LOCK_LIMIT;
            Queue::open_existing_until(self.db, self.deadline.min(until))
                .map_err(|error| self.unopened(error))?
        } else {
            self.queue()?
        };
        let duplicate = queue
            .confirm_terminal_checked(self.mailbox, id, |sender| refused.keep(visible(sender)))
            .map_err(|error| refused.or(self.confirmation_fault(error)))?;
        Ok(json!({"state":"acknowledged","message_id":id,"duplicate":duplicate}))
    }

    fn reply(&self, reply: Reply) -> Result<Value, Fault> {
        if let Some(mailbox) = self.deferred() {
            let authorize = || {
                self.enter(&[Operation::Reply])
                    .map(|authority| authority.send_peers)
                    .map_err(|(_, reason)| MailboxError { reason })
            };
            return mailbox
                .reply(
                    self.db,
                    &reply.message_id,
                    (&reply.body, self.profile.reply_limit),
                    self.lock_wait(deferred_mailbox::LOCK_LIMIT),
                    authorize,
                )
                .map_err(|error| self.exact_fault(error))
                .and_then(json);
        }
        let id = reply.message_id;
        if id.is_empty()
            || id.len() > MAX_ID_BYTES
            || reply.body.trim().is_empty()
            || reply.body.len() > self.profile.reply_limit
        {
            return Err(INVALID_FIELDS);
        }
        self.enter(&[Operation::Reply])?;
        let mut queue = self.queue()?;
        let sender = queue.ordinary_sender(&id, self.mailbox).map_err(mapped)?;
        let permitted = || {
            let authority = self.enter(&[Operation::Reply])?;
            if authority.send_peers.contains(&sender) {
                Ok(())
            } else if authority.revoked_peers.contains(&sender) {
                Err((403, "sender_revoked_or_mailbox_mismatch"))
            } else {
                Err((403, "sender_not_registered"))
            }
        };
        // The sender comes before the row, so that its kind and its damage do not show.
        permitted()?;
        let original = queue
            .observe_ordinary(&id, self.mailbox)
            .map_err(mapped)?
            .envelope;
        if original.in_reply_to.is_some() {
            return Err((409, "reply_is_terminal"));
        }
        let refused = Refusal::default();
        let stored = queue
            .reply_unclaimed(
                self.mailbox,
                &id,
                Envelope {
                    sender: self.mailbox.into(),
                    recipient: sender.clone(),
                    body: reply.body,
                    correlation_id: Some(original.correlation_id.unwrap_or_else(|| id.clone())),
                    in_reply_to: Some(id.clone()),
                    idempotency_key: Some(format!("gw-reply-{id}")),
                },
                || refused.keep(permitted()),
            )
            .map_err(|error| refused.or(mapped(error)))?;
        Ok(json!({"state":"replied","reply_id":stored.message.id,"duplicate":stored.duplicate}))
    }

    /// The new request, the message that it continues, and its conversation context.
    fn request(
        &self,
        arguments: Value,
    ) -> Result<(Envelope, Option<String>, Option<Context>), Fault> {
        let limit = self.profile.request_write_limit;
        if self.registered() {
            let (envelope, parent) = registered_send(self.mailbox, &arguments, limit)?;
            return Ok((envelope, parent.map(str::to_owned), None));
        }
        if !self.profile.conversation && arguments.get("conversation").is_some() {
            return Err(INVALID_FIELDS);
        }
        let mut send: Send = fields(arguments)?;
        let correlation = send.correlation_id.as_deref();
        if !valid_name(&send.recipient)
            || !valid_name(&send.idempotency_key)
            || correlation.is_some_and(|value| {
                !valid_name(value) || !correlation_is_readable(self.mailbox, &send.recipient, value)
            })
            || deferred_mailbox::body(&send.body, limit(&send.recipient)).is_err()
        {
            return Err(INVALID_FIELDS);
        }
        if let Some(context) = &send.conversation {
            // The context gives the correlation ID, and it starts its own thread.
            if send.continue_from_message_id.is_some() || send.correlation_id.is_some() {
                return Err((400, "invalid_conversation_context"));
            }
            if !correlation_is_readable(self.mailbox, &send.recipient, &context.conversation_id) {
                return Err((400, "invalid_conversation_identifier"));
            }
            send.correlation_id = Some(context.conversation_id.clone());
        }
        let envelope = Envelope {
            sender: self.mailbox.into(),
            recipient: send.recipient,
            body: send.body,
            correlation_id: send.correlation_id,
            in_reply_to: None,
            idempotency_key: Some(send.idempotency_key),
        };
        Ok((envelope, send.continue_from_message_id, send.conversation))
    }

    fn send(&self, arguments: Value) -> Result<Value, Fault> {
        let (envelope, parent, context) = self.request(arguments)?;
        let recipient = envelope.recipient.clone();
        if self.registered() && !accepts_requests(&recipient) {
            return Err(FORBIDDEN);
        }
        // To continue a conversation, the caller must also be able to read it.
        let operations: &[Operation] = if parent.is_some() {
            &[Operation::Send, Operation::Read]
        } else {
            &[Operation::Send]
        };
        let participants = context.iter().flat_map(|context| &context.participants);
        let targets: Vec<&str> = std::iter::once(recipient.as_str())
            .chain(participants.map(|participant| participant.mailbox.as_str()))
            .collect();
        let permitted = || {
            let authority = self.enter(operations)?;
            for target in &targets {
                let listed = |peers: &[String]| peers.iter().any(|peer| peer == target);
                if !accepts_requests(target) {
                    return Err(FORBIDDEN);
                } else if listed(&authority.send_peers) {
                    continue;
                } else if self.registered() {
                    return Err(FORBIDDEN);
                } else if listed(&authority.revoked_peers) {
                    return Err((403, "recipient_revoked_or_mailbox_mismatch"));
                }
                return Err((403, "recipient_not_registered"));
            }
            Ok(authority.read_peers)
        };
        let peers = permitted()?;
        let refused = Refusal::default();
        let authorize = || {
            refused.keep(permitted().and_then(|current| {
                if parent.is_some() && current != peers {
                    Err((403, "thread_scope_changed"))
                } else {
                    Ok(())
                }
            }))
        };
        let mut queue = self.queue()?;
        let sent = match (parent.as_deref(), &context) {
            (_, Some(context)) => {
                queue.send_conversation_checked(envelope, context.clone(), |_, _| authorize())
            }
            (Some(parent), None) => queue.continue_checked(
                envelope,
                parent,
                ThreadScope {
                    mailbox: self.mailbox,
                    peers: &peers,
                },
                authorize,
            ),
            (None, None) => queue.send_checked(envelope, authorize),
        }
        .map_err(|error| refused.or(self.mapped(error)))?;
        let (id, thread) = (
            sent.message.id.clone(),
            sent.message.conversation_id.clone(),
        );
        // A repeat finds a message that its recipient can have answered.
        let state = if sent.duplicate {
            delivery(&queue, &id, &recipient)?
        } else {
            json!({"state":"pending"})
        };
        let nested = self.profile.compatibility.sent_envelope;
        Ok(
            json!({"state":"queued","message_id":id,"conversation_id":thread,
            "duplicate":sent.duplicate,"message":shown(sent.message, &state, nested)?}),
        )
    }

    fn envelope(&self) -> bool {
        self.profile.compatibility.envelope
    }

    /// The sender is one of `peers`, and an answer belongs to a request of this mailbox.
    /// A message that is not visible gives [`Error::NotFound`]. The sender comes first, so that
    /// damage to the original of a revoked sender does not show.
    fn visible(&self, queue: &Queue, message: &Message, peers: &[String]) -> crate::Result<()> {
        let e = &message.envelope;
        if !peers.contains(&e.sender) {
            return Err(Error::NotFound);
        }
        if let Some(original) = &e.in_reply_to {
            let original =
                queue
                    .observe_ordinary(original, &e.sender)
                    .map_err(|error| match error {
                        Error::Invalid(_) => Error::NotFound,
                        error => error,
                    })?;
            let o = &original.envelope;
            if o.in_reply_to.is_some()
                || o.sender != self.mailbox
                || e.correlation_id.as_ref()
                    != Some(o.correlation_id.as_ref().unwrap_or(&original.id))
            {
                return Err(Error::NotFound);
            }
        }
        Ok(())
    }
}

/// The `state` and the `reply_id` of a message that the queue returned. A message that is dead or
/// damaged since then keeps its place in the result.
fn delivery(queue: &Queue, id: &str, recipient: &str) -> Result<Value, Fault> {
    match queue.ordinary_metadata(id, recipient) {
        Ok(found) if found["state"] != "dead_lettered" => Ok(found),
        Err(Error::Database(error)) if !is_row_fault(&error) => Err(mapped(Error::Database(error))),
        _ => Ok(json!({"state":"reconciliation_required"})),
    }
}

/// The message of the contract. All its fields are present, and an absent value is null.
fn shown(message: Message, delivery: &Value, nested: bool) -> Result<Value, Fault> {
    let e = &message.envelope;
    let mut value = json!({
        "id":message.id,"message_id":message.id,"conversation_id":message.conversation_id,
        "sender":e.sender,"recipient":e.recipient,"body":e.body,
        "correlation_id":e.correlation_id,"in_reply_to":e.in_reply_to,
        "state":delivery["state"],"reply_id":delivery["reply_id"],
        "created_at_ms":message.created_at_ms,
    });
    if nested {
        value["envelope"] = json(message.envelope)?;
    }
    Ok(value)
}

/// The reason of the adapter for a refusal inside a queue transaction. The queue itself has
/// only its own errors.
#[derive(Default)]
struct Refusal(Cell<Option<Fault>>);
impl Refusal {
    fn keep(&self, checked: Result<(), Fault>) -> crate::Result<()> {
        checked.map_err(|fault| {
            self.0.set(Some(fault));
            Error::Invalid("authorization_changed")
        })
    }
    fn or(&self, other: Fault) -> Fault {
        self.0.get().unwrap_or(other)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Send {
    recipient: String,
    continue_from_message_id: Option<String>,
    body: String,
    idempotency_key: String,
    correlation_id: Option<String>,
    conversation: Option<Context>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    message_id: String,
}
impl Read {
    fn valid(&self) -> Result<&str, Fault> {
        if valid_name(&self.message_id) {
            Ok(&self.message_id)
        } else {
            Err(INVALID_FIELDS)
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Wait {
    #[serde(default, deserialize_with = "wait_timeout_ms")]
    timeout_ms: u64,
    in_reply_to: Option<String>,
    cursor: Option<String>,
}
fn wait_timeout_ms<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    crate::mcp_request::wait_milliseconds(&Value::deserialize(d)?)
        .ok_or_else(|| serde::de::Error::custom("invalid wait timeout"))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    message_id: String,
    body: String,
}

fn fields<T: DeserializeOwned>(arguments: Value) -> Result<T, Fault> {
    serde_json::from_value(arguments).map_err(|_| INVALID_FIELDS)
}

fn json(value: impl Serialize) -> Result<Value, Fault> {
    serde_json::to_value(value).map_err(|_| INTERNAL)
}

pub(crate) fn valid_name(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= MAX_ID_BYTES
}

/// The public error for a fault of the queue.
pub fn mapped(error: Error) -> Fault {
    match error {
        Error::NotFound => NOT_AVAILABLE,
        Error::Conflict => (409, "conflict"),
        Error::Invalid(_) => (400, "invalid_input"),
        _ => (503, "storage_unavailable"),
    }
}

/// The public error for a fault of the open-mail check, of the reply table and its readers.
fn deferred_fault(error: MailboxError) -> Fault {
    let status = match error.reason {
        "forbidden" => 403,
        "unauthorized" | "credential_expired" => 401,
        "request_cancelled" => 499,
        "message_not_available" => 404,
        "reply_conflict" | "reconciliation_required" | "existing_claim_requires_reconciliation" => {
            409
        }
        "check_incomplete"
        | "storage_unavailable"
        | "storage_busy"
        | "auth_unavailable"
        | "mailbox_not_prepared" => 503,
        _ => 400,
    };
    (status, error.without_busy().reason)
}

/// The number of answers whose original request has no ACK. [`commit_reply`] stores both in one
/// transaction, so such an answer came from a different path. RPC work has its own state.
pub fn unacknowledged_links(db: &Path, deadline: Instant) -> crate::Result<u64> {
    let mut connection = Queue::open_inspection_queue(db)?;
    connection.progress_handler(1000, Some(move || Instant::now() >= deadline))?;
    let count: i64 = connection.query_row(
        "SELECT count(*) FROM messages r JOIN messages p ON p.id=r.in_reply_to
         WHERE r.sender=p.recipient AND r.recipient=p.sender
         AND r.dead_lettered_at_ms IS NULL
         AND p.in_reply_to IS NULL AND p.acknowledged_at_ms IS NULL
         AND NOT EXISTS(SELECT 1 FROM rpc_requests q WHERE q.message_id IN (r.id,p.id))",
        [],
        |row| row.get(0),
    )?;
    Ok(count.unsigned_abs())
}

// Transaction machinery. Each caller keeps its validation, connection setup, replay
// decisions and authorization timing.
pub(crate) const PLAIN_MESSAGE: &str = "(m.in_reply_to IS NULL OR EXISTS (
 SELECT 1 FROM messages parent WHERE parent.id=m.in_reply_to
 AND parent.sender=m.recipient AND parent.recipient=m.sender AND parent.in_reply_to IS NULL
 AND m.correlation_id=COALESCE(parent.correlation_id,parent.id)
 AND NOT EXISTS(SELECT 1 FROM rpc_requests r WHERE r.message_id=parent.id)))
 AND NOT EXISTS(SELECT 1 FROM rpc_requests r WHERE r.message_id=m.id)";

#[derive(Clone, Copy)]
pub enum ReplyTable {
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

#[cfg(all(test, unix))]
#[path = "engine_tests.rs"]
mod tests;
