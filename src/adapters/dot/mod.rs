//! Connect the Dot MCP host to the standalone durable queue.
pub mod events;

use crate::{
    Queue, dot_mailbox,
    dot_mcp_host::{Backend, Context, Fault, Host},
    dot_service_preflight::DotPolicy,
    mailbox_engine::{self as engine, Authority, Operation, Profile},
    private_file::open_private_file,
};
use serde_json::Value;
use std::{
    cell::Cell,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

pub type DotHost = Host<DotBackend>;
pub struct DotBackend {
    db: PathBuf,
    policy: PathBuf,
    profile: Profile,
    /// Dot has room for one wait that can block.
    waiting: Mutex<()>,
    events: Option<Arc<events::Runtime>>,
}
impl DotBackend {
    pub fn host(db: PathBuf, policy: PathBuf) -> DotHost {
        Self::host_with_events(db, policy, None)
    }
    pub fn host_with_events(
        db: PathBuf,
        policy: PathBuf,
        events: Option<Arc<events::Runtime>>,
    ) -> DotHost {
        Host::new(Self::new(db, policy, events))
    }
    pub fn new(db: PathBuf, policy: PathBuf, events: Option<Arc<events::Runtime>>) -> Self {
        Self {
            db,
            policy,
            profile: dot_mailbox::profile(),
            waiting: Mutex::new(()),
            events,
        }
    }
}

pub fn check(db: &Path, policy: &Path, prepare: bool) -> std::io::Result<()> {
    check_with_generation(db, policy, prepare, None).map(|_| ())
}

pub fn check_with_generation(
    db: &Path,
    policy: &Path,
    prepare: bool,
    generation: Option<&str>,
) -> std::io::Result<Option<events::Runtime>> {
    DotPolicy::load(policy).map_err(|error| std::io::Error::other(error.reason))?;
    open_private_file(db).map_err(|_| std::io::Error::other("private database required"))?;
    let queue = Queue::open_existing(db).map_err(std::io::Error::other)?;
    // Validate optional settings before any schema write.
    let events = events::Runtime::new_with_generation(db, policy, generation)
        .map_err(|e| std::io::Error::other(e.reason))?;
    if prepare {
        if let Some(events) = &events {
            events
                .prepare()
                .map_err(|e| std::io::Error::other(e.reason))?;
        } else {
            queue.connection.execute_batch(
                "CREATE TABLE IF NOT EXISTS dot_event_replies(message_id TEXT PRIMARY KEY,reply_id TEXT NOT NULL UNIQUE);",
            ).map_err(std::io::Error::other)?;
        }
    }
    queue
        .connection
        .prepare("SELECT message_id,reply_id FROM dot_event_replies LIMIT 0")
        .map_err(|_| std::io::Error::other("Dot storage unprepared"))?;
    if let Some(events) = &events {
        events
            .check()
            .map_err(|e| std::io::Error::other(e.reason))?;
    }
    Ok(events)
}

/// One tool call of the signed-in owner.
struct DotRoute<'a> {
    backend: &'a DotBackend,
    owner: &'a str,
    bearer: &'a str,
    context: &'a Context<'a>,
    /// The last refusal of the policy. The engine has no JSON-RPC codes.
    refused: Cell<Option<Fault>>,
    waiting: Cell<Option<MutexGuard<'a, ()>>>,
}
impl DotRoute<'_> {
    fn policy(&self) -> Result<DotPolicy, Fault> {
        let policy = DotPolicy::load(&self.backend.policy)?;
        if policy.authorize(self.bearer)? != self.owner {
            return Err(Fault::new(-32001, "unauthorized"));
        }
        Ok(policy)
    }
    /// The JSON-RPC code and the reason of Dot for an error of the engine.
    fn fault(&self, (status, reason): engine::Fault) -> Fault {
        if let Some(refused) = self.refused.take()
            && refused.reason == reason
        {
            return refused;
        }
        let (code, reason) = match (status, reason) {
            (499, _) => (-32021, "wait_cancelled"),
            (_, "conflict") => (-32009, "send_conflict"),
            (
                _,
                "forbidden" | "recipient_not_registered" | "recipient_revoked_or_mailbox_mismatch",
            ) => (-32003, "recipient_not_authorized"),
            (_, "mailbox_not_prepared") => (-32603, "storage_unavailable"),
            (_, "wait_already_active") => (-32020, reason),
            (409, _) | (_, "terminal_answer_required" | "reply_is_terminal") => (-32009, reason),
            (404, _) => (-32004, reason),
            (403, _) => (-32003, reason),
            (500.., _) => (-32603, reason),
            _ => (-32602, reason),
        };
        Fault::new(code, reason)
    }
}
impl engine::Adapter for DotRoute<'_> {
    /// The owner has all operations. The registration gives the peers.
    fn authorize(&self, _: &[Operation]) -> Result<Authority, engine::Fault> {
        let policy = self.policy().map_err(|fault| {
            let status = if fault.code == -32001 { 401 } else { 403 };
            let reason = fault.reason;
            self.refused.set(Some(fault));
            (status, reason)
        })?;
        let peers = policy.allowed_senders().to_vec();
        Ok(Authority {
            mailbox: "dot".into(),
            read_peers: peers.clone(),
            send_peers: peers,
            revoked_peers: Vec::new(),
        })
    }
    /// The failure count of the hub leaves out the code of this error.
    fn check_open(&self) -> Result<(), engine::Fault> {
        if self.context.cancelled() {
            return Err((499, "request_cancelled"));
        }
        Ok(())
    }
    fn start_wait(&self) -> Result<(), engine::Fault> {
        let room = self.backend.waiting.try_lock();
        self.waiting
            .set(Some(room.map_err(|_| (409, "wait_already_active"))?));
        Ok(())
    }
}

impl Backend for DotBackend {
    fn events_enabled(&self) -> Result<bool, Fault> {
        if let Some(events) = &self.events {
            events.authorize()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }
    fn event(
        &self,
        bearer: &str,
        method: &str,
        params: &Value,
        context: &Context<'_>,
    ) -> Result<Value, Fault> {
        self.events
            .as_ref()
            .ok_or_else(|| Fault::new(-32601, "events_disabled"))?
            .event(bearer, method, params, context)
    }

    fn authorize(&self, bearer: &str) -> Result<String, Fault> {
        Ok(DotPolicy::load(&self.policy)?.authorize(bearer)?.to_owned())
    }
    fn validate_owner(&self, owner: &str) -> Result<(), Fault> {
        if DotPolicy::load(&self.policy)?.principal() != owner {
            return Err(Fault::new(-32001, "unauthorized"));
        }
        Ok(())
    }
    fn call_tool(
        &self,
        owner: &str,
        bearer: &str,
        name: &str,
        args: &Value,
        context: &Context<'_>,
    ) -> Result<Value, Fault> {
        let route = DotRoute {
            backend: self,
            owner,
            bearer,
            context,
            refused: Cell::new(None),
            waiting: Cell::new(None),
        };
        engine::call(
            &route,
            &self.profile,
            &self.db,
            context.deadline,
            name,
            args.clone(),
        )
        .map_err(|fault| route.fault(fault))
    }
}
