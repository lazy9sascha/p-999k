//! The mailbox of Dot: its engine profile.
use crate::{
    MAX_REQUEST_WRITE_BYTES,
    mailbox_engine::{Compatibility, Profile, ReplyTable, TOOLS},
};

/// The largest answer that Dot stores. The host refuses a larger one before the engine.
pub const MAX_REPLY_BYTES: usize = 8192;

pub fn profile() -> Profile {
    Profile {
        tools: TOOLS.to_vec(),
        reply_table: Some(ReplyTable::Dot),
        request_write_limit: |_| MAX_REQUEST_WRITE_BYTES,
        reply_limit: MAX_REPLY_BYTES,
        plain_wait_returns_answers: true,
        wait_cursor: true,
        conversation: true,
        compatibility: Compatibility {
            envelope: false,
            registered: false,
            dot: true,
        },
    }
}
