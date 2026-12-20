// Muse is a separate authenticated profile of the existing loopback transport.
// This path never creates a queue, emits Events, starts a model, or uses dot ACLs.
use super::{
    Fault, Input, MAX_HTTP_CONNECTION_WORKERS, mapped, terminal_confirmation_fault,
    terminal_observation_fault,
};
#[cfg(test)]
use super::{MAX_MUSE_ENVELOPE, route_body_limit, transport};
use crate::{auth, mcp_sdk};
#[cfg(test)]
use p_999k::Envelope;
use p_999k::mailbox_catalog as catalog;
use p_999k::muse_mailbox::{self, MailboxError, MuseScope};
use p_999k::{Error, Queue, inbox_page};
use p_999k::{
    mailbox_tools::registered_mailbox_tools,
    mcp_request::{
        accepted_cancellation, check_streamable_mailbox_body, registered_mailbox_fields,
        registered_send, registered_wait,
    },
};
use rmcp::{
    ErrorData,
    model::{ErrorCode, RequestId},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};
use std::{
    io,
    path::PathBuf,
    time::{Duration, Instant},
};
pub(super) struct MuseState {
    db: PathBuf,
    pub(super) policy: PathBuf,
    deadline: Option<Instant>,
    waiting: AtomicBool,
    active: Mutex<HashMap<RequestId, Arc<AtomicBool>>>,
}
struct ActiveMuseRequest<'a> {
    state: &'a MuseState,
    key: RequestId,
    cancelled: Arc<AtomicBool>,
}
impl Drop for ActiveMuseRequest<'_> {
    fn drop(&mut self) {
        if let Ok(mut active) = self.state.active.lock() {
            active.remove(&self.key);
        }
    }
}
struct MuseWaitGuard<'a>(&'a AtomicBool);
impl Drop for MuseWaitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}
impl MuseState {
    pub(super) fn new(db: PathBuf, policy: PathBuf, deadline: Option<Instant>) -> Self {
        Self {
            db,
            policy,
            deadline,
            waiting: AtomicBool::new(false),
            active: Mutex::new(HashMap::new()),
        }
    }
    fn begin(&self, key: RequestId) -> Result<ActiveMuseRequest<'_>, Fault> {
        let mut active = self
            .active
            .lock()
            .map_err(|_| (503, "request_state_unavailable"))?;
        if active.contains_key(&key) || active.len() >= MAX_HTTP_CONNECTION_WORKERS {
            return Err((409, "request_already_active"));
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        active.insert(key.clone(), cancelled.clone());
        Ok(ActiveMuseRequest {
            state: self,
            key,
            cancelled,
        })
    }
    fn check_open(&self, active: &ActiveMuseRequest<'_>, deadline: Instant) -> Result<(), Fault> {
        if active.cancelled.load(Ordering::Acquire)
            || Instant::now() >= deadline
            || self.deadline.is_some_and(|end| Instant::now() >= end)
        {
            return Err((499, "request_cancelled"));
        }
        Ok(())
    }
    fn scope(
        &self,
        authorization: &[Vec<u8>],
        operation: auth::MuseOperation,
        active: &ActiveMuseRequest<'_>,
        deadline: Instant,
    ) -> Result<MuseScope, Fault> {
        self.check_open(active, deadline)?;
        auth::authenticate_muse(&self.policy, authorization)?.scope(operation)
    }
    fn send_checkpoint(
        &self,
        authorization: &[Vec<u8>],
        active: &ActiveMuseRequest<'_>,
        deadline: Instant,
        recipient: &str,
        thread_peers: Option<&[String]>,
    ) -> Result<(), Fault> {
        self.check_open(active, deadline)?;
        let principal = auth::authenticate_muse(&self.policy, authorization)?;
        let scope = principal.scope(auth::MuseOperation::Send)?;
        auth::check_registered_send(&scope.allowed_senders, recipient, thread_peers, || {
            self.check_open(active, deadline)?;
            principal.require_operation(auth::MuseOperation::Read)
        })
    }
    fn confirm_scope(
        &self,
        authorization: &[Vec<u8>],
        active: &ActiveMuseRequest<'_>,
        deadline: Instant,
    ) -> Result<MuseScope, Fault> {
        // Reload at each checkpoint, not once per request or per individual grant.
        self.check_open(active, deadline)?;
        let principal = auth::authenticate_muse(&self.policy, authorization)?;
        let scope = principal.scope(auth::MuseOperation::Reply)?;
        self.check_open(active, deadline)?;
        principal.require_operation(auth::MuseOperation::Read)?;
        Ok(scope)
    }
}

fn muse_fault(error: MailboxError) -> Fault {
    let status = match error.reason {
        "forbidden" => 403,
        "unauthorized" | "credential_expired" => 401,
        "request_cancelled" => 499,
        "message_not_available" => 404,
        "wait_busy"
        | "reply_conflict"
        | "reconciliation_required"
        | "existing_claim_requires_reconciliation" => 409,
        "storage_unavailable" | "auth_unavailable" => 503,
        _ => 400,
    };
    (status, error.reason)
}

#[cfg(test)]
#[path = "../inbox_page_host_tests.rs"]
mod inbox_page_host_tests;

pub(super) fn dispatch_muse(
    state: &MuseState,
    authority: &str,
    input: &Input,
    body: &[u8],
    (max_body, deadline): (usize, Instant),
) -> Result<http::Response<Vec<u8>>, Fault> {
    auth::authenticate_muse(&state.policy, &input.authorization)?;
    if Instant::now() >= deadline {
        return Err((499, "request_cancelled"));
    }
    check_streamable_mailbox_body(body)?;
    let request = mcp_sdk::streamable_request(&input.path, &input.sdk_headers, body)?;
    let mut active = None;
    let response = mcp_sdk::dispatch_streamable(
        "999k-muse",
        registered_mailbox_tools("Muse", "muse"),
        request,
        authority,
        (max_body, deadline),
        |id, name, arguments| {
            if active.is_none() {
                active = Some(state.begin(id.clone())?);
            }
            call_muse_tool(
                state,
                &input.authorization,
                active.as_ref().ok_or((500, "internal_error"))?,
                deadline,
                name,
                &arguments,
            )
        },
        |_, _| {
            Ok(Err(ErrorData::new(
                ErrorCode::METHOD_NOT_FOUND,
                "method_not_found",
                None,
            )))
        },
    )?;
    if let Some(id) = accepted_cancellation(response.status(), body)? {
        let active = state
            .active
            .lock()
            .map_err(|_| (503, "request_state_unavailable"))?;
        if let Some(cancelled) = active.get(&id) {
            cancelled.store(true, Ordering::Release);
        }
        // A completion that already committed is not undone.
    }
    Ok(response)
}

fn call_muse_tool(
    state: &MuseState,
    authorization: &[Vec<u8>],
    active: &ActiveMuseRequest<'_>,
    deadline: Instant,
    name: &str,
    arguments: &Value,
) -> Result<Value, Fault> {
    Ok(match name {
        "p-999k_inbox" => inbox_page::list_muse(&state.db, "muse", arguments, deadline, || {
            state
                .scope(authorization, auth::MuseOperation::Read, active, deadline)
                .map(|scope| scope.allowed_senders)
        })?,
        "p-999k_recipients" => {
            registered_mailbox_fields(arguments, &[], &[])?;
            let scope = state.scope(authorization, auth::MuseOperation::Send, active, deadline)?;
            let mut recipients = scope.allowed_senders;
            recipients.retain(|peer| catalog::accepts_requests(peer));
            json!({"recipients":recipients,"connection_status":"unknown"})
        }
        "p-999k_confirm_terminal" => {
            let args = registered_mailbox_fields(arguments, &["message_id"], &[])?;
            let message_id = args["message_id"].as_str().ok_or((400, "invalid_fields"))?;
            if message_id.trim().is_empty() || message_id.len() > 128 {
                return Err((400, "invalid_fields"));
            }
            let confirm_scope = || state.confirm_scope(authorization, active, deadline);
            let visible = |sender: &str| {
                if confirm_scope()?
                    .allowed_senders
                    .iter()
                    .any(|peer| peer == sender)
                {
                    Ok(())
                } else {
                    Err((404, "not_found"))
                }
            };
            let observed = muse_mailbox::read(&state.db, message_id, &confirm_scope()?)
                .map_err(|error| terminal_observation_fault(muse_fault(error)))?;
            if observed.in_reply_to.is_none() {
                visible(&observed.sender)?;
                return Err((400, "terminal_answer_required"));
            }
            let mut queue = Queue::open_existing(&state.db).map_err(mapped)?;
            let mut fault = None;
            let result = queue.confirm_terminal_checked("muse", message_id, |sender| {
                visible(sender).map_err(|error| {
                    fault = Some(error);
                    Error::Invalid("authorization_changed")
                })
            });
            let duplicate = result.map_err(|error| {
                fault.unwrap_or_else(|| terminal_confirmation_fault(error, mapped))
            })?;
            json!({"state":"acknowledged","message_id":message_id,"duplicate":duplicate})
        }
        p_999k::mailbox_tools::READ_THREAD => p_999k::conversation::read_thread_tool(
            &state.db,
            "muse",
            muse_mailbox::MAX_REQUEST_BYTES as i64,
            arguments,
            || {
                state
                    .scope(authorization, auth::MuseOperation::Read, active, deadline)
                    .map(|s| s.allowed_senders)
            },
        )?,
        "p-999k_read" => {
            let args = registered_mailbox_fields(arguments, &["message_id"], &[])?;
            let message_id = args["message_id"].as_str().ok_or((400, "invalid_fields"))?;
            let scope = state.scope(authorization, auth::MuseOperation::Read, active, deadline)?;
            let observed = muse_mailbox::read(&state.db, message_id, &scope).map_err(muse_fault)?;
            let current =
                state.scope(authorization, auth::MuseOperation::Read, active, deadline)?;
            if !current.allowed_senders.contains(&observed.sender) {
                return Err((403, "forbidden"));
            }
            serde_json::to_value(observed).map_err(|_| (500, "serialization_failed"))?
        }
        "p-999k_wait" => {
            let (timeout, original) = registered_wait(arguments)?;
            state.scope(authorization, auth::MuseOperation::Wait, active, deadline)?;
            if state
                .waiting
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return Err((409, "wait_busy"));
            }
            let _waiting = MuseWaitGuard(&state.waiting);
            let until = deadline.min(Instant::now() + Duration::from_millis(timeout));
            // Internal raw-page position only. It is never accepted from
            // clients, persisted, returned as a cursor, or treated as ACK.
            // Requests take priority so a repeated terminal answer cannot
            // hide a pending request. Terminal observation still does not ACK.
            // A wait for one original reads only terminal pages.
            let mut after_seq = 0;
            let mut terminal = original.is_some();
            loop {
                let scope =
                    state.scope(authorization, auth::MuseOperation::Wait, active, deadline)?;
                if timeout != 0 && Instant::now() >= until {
                    break json!({"state":"timeout","message":null});
                }
                let page = match original {
                    Some(original) => {
                        muse_mailbox::scan_replies_page(&state.db, &scope, after_seq, original)
                    }
                    None => muse_mailbox::scan_page(&state.db, &scope, after_seq, terminal),
                }
                .map_err(muse_fault)?;
                let current =
                    state.scope(authorization, auth::MuseOperation::Wait, active, deadline)?;
                if timeout != 0 && Instant::now() >= until {
                    break json!({"state":"timeout","message":null});
                }
                if let Some(observed) = page.message {
                    if !current.allowed_senders.contains(&observed.sender) {
                        return Err((403, "forbidden"));
                    }
                    break json!({"state":"message","message":observed});
                }
                if page.scanned == muse_mailbox::SCAN_PAGE_SIZE {
                    if timeout == 0 {
                        // Do not misreport an incomplete zero-wait scan as
                        // an empty mailbox. Use a bounded wait or read by ID.
                        return Err((503, "observation_budget_exhausted"));
                    }
                    after_seq = page.next_seq;
                    continue;
                }
                if !terminal {
                    terminal = true;
                    after_seq = 0;
                    continue;
                }
                let now = Instant::now();
                if timeout == 0 || now >= until {
                    break json!({"state":"timeout","message":null});
                }
                after_seq = 0;
                terminal = original.is_some();
                thread::sleep((until - now).min(Duration::from_millis(100)));
            }
        }
        "p-999k_reply" => {
            let args = registered_mailbox_fields(arguments, &["message_id", "body"], &[])?;
            let message_id = args["message_id"].as_str().ok_or((400, "invalid_fields"))?;
            let body = args["body"].as_str().ok_or((400, "invalid_fields"))?;
            let result = muse_mailbox::reply(&state.db, message_id, body, || {
                state
                    .scope(authorization, auth::MuseOperation::Reply, active, deadline)
                    .map_err(|(_, reason)| MailboxError { reason })
            })
            .map_err(muse_fault)?;
            serde_json::to_value(result).map_err(|_| (500, "serialization_failed"))?
        }
        "p-999k_send" => send_registered(
            &state.db,
            "muse",
            muse_mailbox::MAX_REQUEST_BYTES as i64,
            arguments,
            || {
                state
                    .scope(authorization, auth::MuseOperation::Read, active, deadline)
                    .map(|scope| scope.allowed_senders)
            },
            |recipient, peers| {
                state.send_checkpoint(authorization, active, deadline, recipient, peers)
            },
        )?,
        _ => return Err((404, "unknown_tool")),
    })
}

pub(super) fn send_registered(
    db: &std::path::Path,
    mailbox: &str,
    request_bytes: i64,
    arguments: &Value,
    read_peers: impl FnOnce() -> Result<Vec<String>, Fault>,
    mut send_checkpoint: impl FnMut(&str, Option<&[String]>) -> Result<(), Fault>,
) -> Result<Value, Fault> {
    let (envelope, parent) = registered_send(mailbox, arguments)?;
    let recipient = envelope.recipient.clone();
    if !catalog::accepts_requests(&recipient) {
        return Err((403, "forbidden"));
    }
    let peers = parent.map(|_| read_peers()).transpose()?;
    let mut fault = None;
    // The queue calls this before locking, after locking and before committing.
    // Never carry a policy or registry snapshot across those boundaries.
    let authorize = || {
        send_checkpoint(&recipient, peers.as_deref()).map_err(|error| {
            fault = Some(error);
            Error::Invalid("forbidden")
        })
    };
    let mut queue = Queue::open_existing(db).map_err(mapped)?;
    let result = match (parent, peers.as_deref()) {
        (Some(parent), Some(peers)) => queue.continue_checked(
            envelope,
            parent,
            p_999k::conversation::ThreadScope {
                mailbox,
                peers,
                request_bytes,
            },
            authorize,
        ),
        _ => queue.send_checked(envelope, authorize),
    };
    let result = result.map_err(|error| fault.unwrap_or_else(|| mapped(error)))?;
    serde_json::to_value(result).map_err(|_| (500, "internal_error"))
}

/// Read-only readiness. A policy file is configuration, not permission to create credentials.
pub fn check_muse(db: &std::path::Path, policy: &std::path::Path) -> io::Result<bool> {
    auth::require_private_file(db).map_err(|_| io::Error::other("private database required"))?;
    auth::validate_muse(policy)
        .map_err(|(_, reason)| auth::local_policy_error(reason, "invalid Muse policy"))?;
    muse_mailbox::is_prepared(db).map_err(|_| io::Error::other("Muse storage unavailable"))
}

/// Explicit approved installation. Never called implicitly by check or serve.
pub fn prepare_muse(db: &std::path::Path, policy: &std::path::Path) -> io::Result<()> {
    auth::require_private_file(db).map_err(|_| io::Error::other("private database required"))?;
    auth::local_muse_scope(policy, auth::MuseOperation::Reply)
        .map_err(|(_, reason)| auth::local_policy_error(reason, "Muse preparation forbidden"))?;
    muse_mailbox::prepare(db).map_err(|_| io::Error::other("Muse preparation failed"))
}
