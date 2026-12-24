//! Per-agent compatibility surface for the shared deferred mailbox engine.
use crate::deferred_mailbox::{self as engine, Mailbox};
use serde::Serialize;
use std::{path::Path, time::Instant};
pub const MAX_REQUEST_BYTES: usize = 16384;
pub const MAX_REPLY_BYTES: usize = 16384;
/// Host checks authenticated principal, mailbox and operation before constructing this.
/// Deliberately not deserializable from client JSON.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MuseScope {
    pub allowed_senders: Vec<String>,
}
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
impl From<rusqlite::Error> for MailboxError {
    fn from(_: rusqlite::Error) -> Self {
        Self::new("storage_unavailable")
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
}
#[derive(Debug, Serialize)]
pub struct Completion {
    pub state: &'static str,
    pub reply_id: String,
    pub duplicate: bool,
}
impl From<engine::MailboxError> for MailboxError {
    fn from(error: engine::MailboxError) -> Self {
        Self::new(error.reason)
    }
}
impl From<engine::ObservedMessage> for ObservedMessage {
    fn from(message: engine::ObservedMessage) -> Self {
        Self {
            message_id: message.id.clone(),
            id: message.id,
            conversation_id: message.conversation_id,
            sender: message.sender,
            recipient: message.recipient,
            body: message.body,
            correlation_id: message.correlation_id,
            in_reply_to: message.in_reply_to,
            state: message.state,
            reply_id: message.reply_id,
        }
    }
}
impl From<engine::Completion> for Completion {
    fn from(completion: engine::Completion) -> Self {
        Self {
            state: completion.state,
            reply_id: completion.reply_id,
            duplicate: completion.duplicate,
        }
    }
}
pub fn prepare(p: impl AsRef<Path>) -> Result<()> {
    Mailbox::Muse.prepare(p).map_err(Into::into)
}
pub fn is_prepared(p: impl AsRef<Path>) -> Result<bool> {
    Mailbox::Muse.is_prepared(p).map_err(Into::into)
}
pub fn read(p: impl AsRef<Path>, id: &str, s: &MuseScope) -> Result<ObservedMessage> {
    Mailbox::Muse
        .read(p, id, &s.allowed_senders)
        .map(Into::into)
        .map_err(Into::into)
}
/// The complete open-mail check of one wait poll.
pub fn check(
    p: impl AsRef<Path>,
    s: &MuseScope,
    original: Option<&str>,
    deadline: Instant,
) -> Result<Option<ObservedMessage>> {
    Mailbox::Muse
        .check(p, &s.allowed_senders, original, deadline)
        .map(|message| message.map(Into::into))
        .map_err(Into::into)
}
pub fn reply(
    p: impl AsRef<Path>,
    id: &str,
    text: &str,
    mut authorize: impl FnMut() -> Result<MuseScope>,
) -> Result<Completion> {
    Mailbox::Muse
        .reply(p, id, text, || {
            authorize()
                .map(|scope| scope.allowed_senders)
                .map_err(|error| engine::MailboxError::new(error.reason))
        })
        .map(Into::into)
        .map_err(Into::into)
}
