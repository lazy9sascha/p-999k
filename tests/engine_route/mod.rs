//! The Muse, GrokBot or Dot route of the mailbox engine, with an authority that the test
//! gives. No transport and no credential.
#![allow(dead_code)]
use p_999k::{
    dot_mailbox, grok_mailbox,
    mailbox_engine::{self as engine, Adapter, Authority, Fault, Operation, Profile},
    mailbox_waits::WaitRooms,
    muse_mailbox,
};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    time::{Duration, Instant},
};

pub type Result<T> = std::result::Result<T, &'static str>;

/// Make the queue file private, as the hub and the engine need it.
pub fn private(db: &Path) {
    let mode = |path, mode| fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    mode(db.parent().unwrap(), 0o700);
    mode(db, 0o600);
}

struct Route<'a, F> {
    mailbox: &'a str,
    authorize: RefCell<F>,
    waits: WaitRooms,
}
impl<F: FnMut() -> Result<Vec<String>>> Adapter for Route<'_, F> {
    fn authorize(&self, operations: &[Operation]) -> std::result::Result<Authority, Fault> {
        // Without an operation, the engine asks only whose mailbox it is.
        let peers = if operations.is_empty() {
            Vec::new()
        } else {
            (self.authorize.borrow_mut())().map_err(|reason| (403, reason))?
        };
        Ok(Authority {
            mailbox: self.mailbox.into(),
            read_peers: peers.clone(),
            send_peers: peers,
        })
    }
    fn check_open(&self) -> std::result::Result<(), Fault> {
        Ok(())
    }
    fn waits(&self) -> &WaitRooms {
        &self.waits
    }
}

pub fn profile(mailbox: &str) -> Profile {
    match mailbox {
        "muse" => muse_mailbox::profile(),
        "grok-bot" => grok_mailbox::profile(),
        "dot" => dot_mailbox::profile(),
        _ => panic!("no profile for {mailbox}"),
    }
}

pub fn call(
    mailbox: &str,
    db: &Path,
    deadline: Instant,
    tool: &str,
    arguments: Value,
    authorize: impl FnMut() -> Result<Vec<String>>,
) -> Result<Value> {
    let route = Route {
        mailbox,
        authorize: RefCell::new(authorize),
        waits: WaitRooms::default(),
    };
    let tool = format!("p-999k_{tool}");
    engine::call(&route, &profile(mailbox), db, deadline, &tool, arguments)
        .map_err(|(_, reason)| reason)
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

pub fn read(mailbox: &str, db: &Path, id: &str, peers: &[String]) -> Result<Value> {
    let arguments = json!({"message_id":id});
    call(
        mailbox,
        db,
        soon(),
        "read",
        arguments,
        || Ok(peers.to_vec()),
    )
}

/// One look of a wait: the message, or none.
pub fn check(
    mailbox: &str,
    db: &Path,
    peers: &[String],
    original: Option<&str>,
    deadline: Instant,
) -> Result<Option<Value>> {
    let mut arguments = json!({"timeout_ms":0});
    if let Some(original) = original {
        arguments["in_reply_to"] = json!(original);
    }
    let result = call(mailbox, db, deadline, "wait", arguments, || {
        Ok(peers.to_vec())
    })?;
    let message = result["message"].clone();
    let state = if message.is_null() {
        "timeout"
    } else {
        "message"
    };
    assert_eq!(result["state"], state);
    Ok((!message.is_null()).then_some(message))
}

/// `authorize` runs before the queue opens, under the write lock and before the commit.
pub fn reply(
    mailbox: &str,
    db: &Path,
    id: &str,
    body: &str,
    authorize: impl FnMut() -> Result<Vec<String>>,
) -> Result<Value> {
    let arguments = json!({"message_id":id,"body":body});
    call(mailbox, db, soon(), "reply", arguments, authorize)
}
