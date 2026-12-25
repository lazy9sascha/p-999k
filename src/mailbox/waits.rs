//! The room for the waits that can block. All the routes of one hub use one [`WaitRooms`].
use crate::mailbox_engine::Fault;
use std::{
    collections::HashSet,
    sync::{Mutex, MutexGuard, PoisonError},
};

/// All blocking waits of a hub together. The hub gives half of its HTTP workers to them, so
/// that the other calls always get a worker.
pub const MAX_BLOCKING_WAITS: usize = 8;

#[derive(Default)]
pub struct WaitRooms(Mutex<Rooms>);

#[derive(Default)]
struct Rooms {
    total: usize,
    /// The mailboxes with a blocking wait for any request.
    mailboxes: HashSet<String>,
}

impl WaitRooms {
    /// Take the room of one blocking wait, or refuse it immediately. `mailbox` is the owner of
    /// a wait without `in_reply_to`, because one mailbox can have one of them.
    pub(crate) fn enter(&self, mailbox: Option<&str>) -> Result<WaitRoom<'_>, Fault> {
        let mut rooms = self.rooms();
        if rooms.total >= MAX_BLOCKING_WAITS
            || mailbox.is_some_and(|name| !rooms.mailboxes.insert(name.into()))
        {
            return Err((409, "wait_busy"));
        }
        rooms.total += 1;
        Ok(WaitRoom {
            rooms: self,
            mailbox: mailbox.map(str::to_owned),
        })
    }

    /// The number of blocking waits at this moment.
    pub fn active(&self) -> usize {
        self.rooms().total
    }

    /// Each change is complete before the lock ends, so a panic elsewhere leaves good values.
    fn rooms(&self) -> MutexGuard<'_, Rooms> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The room of one wait. The end of the call releases it, also after an error or a panic.
pub(crate) struct WaitRoom<'a> {
    rooms: &'a WaitRooms,
    mailbox: Option<String>,
}
impl Drop for WaitRoom<'_> {
    fn drop(&mut self) {
        let mut rooms = self.rooms.rooms();
        rooms.total -= 1;
        if let Some(mailbox) = &self.mailbox {
            rooms.mailboxes.remove(mailbox);
        }
    }
}
