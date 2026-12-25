//! The mailbox of Muse: its engine profile and its reply table.
use crate::{
    deferred_mailbox::Mailbox,
    mailbox_engine::{Compatibility, Profile, ReplyTable, TOOLS},
    mailbox_tools::request_write_limit,
};
use std::path::Path;

pub use crate::deferred_mailbox::{MailboxError, Result};

pub const MAX_REQUEST_BYTES: usize = 16384;
pub const MAX_REPLY_BYTES: usize = 16384;
/// Host checks authenticated principal, mailbox and operation before constructing this.
/// Deliberately not deserializable from client JSON.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MuseScope {
    pub allowed_senders: Vec<String>,
}

const MAILBOX: Mailbox = Mailbox::new(ReplyTable::Muse);

pub fn profile() -> Profile {
    Profile {
        tools: TOOLS.to_vec(),
        reply_table: Some(ReplyTable::Muse),
        request_write_limit,
        reply_limit: MAX_REPLY_BYTES,
        plain_wait_returns_answers: true,
        wait_cursor: false,
        conversation: false,
        compatibility: Compatibility {
            envelope: false,
            registered: true,
            dot: false,
        },
    }
}
pub fn prepare(p: impl AsRef<Path>) -> Result<()> {
    MAILBOX.prepare(p)
}
pub fn is_prepared(p: impl AsRef<Path>) -> Result<bool> {
    MAILBOX.is_prepared(p)
}
