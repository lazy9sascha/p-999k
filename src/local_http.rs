//! Loopback RPC transport and authenticated ordinary-message ingress.
use crate::mailbox_startup::Binding;
use crate::mcp_sdk;
use catalog::Adapter;

use crate::auth::{self, Operation, Principal};
use p_999k::mailbox_waits::{MAX_BLOCKING_WAITS, WaitRooms};
use p_999k::{
    DeadLetterInspection, Envelope, Error, Outcome, Queue, mailbox_catalog as catalog,
    mailbox_generation,
};
use p_999k::{
    mailbox_tools::generic_message_is_writable, mcp_request::check_streamable_mailbox_body,
    muse_mailbox,
};
use serde::{
    Deserialize, Serialize,
    de::{DeserializeOwned, IgnoredAny},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{File, OpenOptions},
    io::{self, Write},
    net::{Ipv4Addr, TcpListener},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};
pub mod a2a_inbound;
mod access;
mod cloudflare_access;
#[cfg(test)]
mod dot_wire;
mod muse;
#[cfg(test)]
mod tests;
use muse::{MuseState, dispatch_muse};
pub use muse::{check_muse, prepare_muse};
pub(crate) mod demo;
mod transport;
#[cfg(test)]
use std::io::Read;
#[cfg(test)]
use std::net::TcpStream;
use transport::{
    Fault, Input, MAX_HEADERS, ProfileHandler, ProfileListener, ProfileStream, WireResponse,
    serve_profile_listeners,
};
const MAX_HTTP_CONNECTION_WORKERS: usize = 16;
const _: () = assert!(MAX_BLOCKING_WAITS * 2 == MAX_HTTP_CONNECTION_WORKERS);
const MAX_BODY: usize = 16384;
// The managed hub ticks the Orca relay drain on its own thread.
const RELAY_DRAIN_INTERVAL: Duration = Duration::from_secs(5);
// JSON may encode one body byte as six ASCII bytes (\uXXXX).
const MAX_MUSE_ENVELOPE: usize = catalog::default_body_limit(MAX_HEADERS);

#[path = "adapters/grok_bot/mod.rs"]
mod grok_bot;
pub(crate) use grok_bot::validate_grok_setup_policy;
pub use grok_bot::{check_grok, prepare_grok};
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestBody {
    sender: String,
    recipient: String,
    body: String,
    correlation_id: Option<String>,
    in_reply_to: Option<String>,
    idempotency_key: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiveBody {
    recipient: String,
    #[serde(default = "default_rpc_lease_seconds")]
    lease_seconds: u64,
}
fn default_rpc_lease_seconds() -> u64 {
    // Match the receive-request CLI default in main.rs.
    30
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RespondBody {
    recipient: String,
    id: String,
    receipt: String,
    result: Outcome,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusBody {
    requester: String,
    id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DlqBody {
    id: Option<String>,
    continuation: Option<String>,
}

const GENERIC_ROUTES: &[(&str, usize)] = &[
    ("/mcp", MAX_MUSE_ENVELOPE),
    ("/rpc/request", MAX_BODY),
    ("/rpc/receive", MAX_BODY),
    ("/rpc/respond", MAX_BODY),
    ("/rpc/status", MAX_BODY),
    ("/messages/send", MAX_BODY),
    ("/messages/dlq", MAX_BODY),
];

#[cfg(test)]
fn route_body_limit(path: &str) -> Result<usize, Fault> {
    catalog::http_by_route(path)
        .map(|profile| profile.body_limit(MAX_HEADERS))
        .or_else(|| {
            GENERIC_ROUTES
                .iter()
                .find(|(route, _)| *route == path)
                .map(|(_, limit)| *limit)
        })
        .ok_or((404, "route_not_found"))
}
#[cfg(test)]
fn parse_head(bytes: &[u8], authority: &str) -> Result<Input, Fault> {
    transport::parse_head(bytes, authority, None, route_body_limit)
}
fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, Fault> {
    serde_json::from_slice(body).map_err(|_| (400, "invalid_json_or_fields"))
}
fn mapped(error: Error) -> Fault {
    match error {
        Error::Invalid(_) => (400, "invalid_input"),
        Error::NotFound => (404, "not_found"),
        Error::Conflict => (409, "conflict"),
        Error::StaleReceipt => (409, "stale_receipt"),
        Error::Database(_) => (503, "storage_unavailable"),
        Error::Json(_) | Error::Schema(_) => (500, "internal_error"),
    }
}

fn mcp_tools() -> Value {
    json!([
        {"name":"p-999k_send","description":"Enqueue an ordinary message. Requires authenticated send authority; does not run an agent or acknowledge a message. Single recipient only: central registration-backed subset preflight is unavailable in this generic profile.","inputSchema":{"type":"object","properties":{"sender":{"type":"string"},"recipient":{"type":"string"},"body":{"type":"string"},"correlation_id":{"type":"string"},"in_reply_to":{"type":"string"},"idempotency_key":{"type":"string"}},"required":["sender","recipient","body"],"additionalProperties":false}},
        {"name":"p-999k_request","description":"Enqueue an RPC request. Returns message ID as request ID.","inputSchema":{"type":"object","properties":{"sender":{"type":"string"},"recipient":{"type":"string"},"body":{"type":"string"},"correlation_id":{"type":"string"},"in_reply_to":{"type":"string"},"idempotency_key":{"type":"string"}},"required":["sender","recipient","body"],"additionalProperties":false}},
        {"name":"p-999k_receive","description":"Claim one RPC request for a recipient with a lease.","inputSchema":{"type":"object","properties":{"recipient":{"type":"string"},"lease_seconds":{"type":"integer"}},"required":["recipient"],"additionalProperties":false}},
        {"name":"p-999k_respond","description":"Store a result and atomically end the claim.","inputSchema":{"type":"object","properties":{"recipient":{"type":"string"},"id":{"type":"string"},"receipt":{"type":"string"},"result":{"type":"object"}},"required":["recipient","id","receipt","result"],"additionalProperties":false}},
        {"name":"p-999k_status","description":"Check request state and result.","inputSchema":{"type":"object","properties":{"requester":{"type":"string"},"id":{"type":"string"}},"required":["requester","id"],"additionalProperties":false}}
    ])
}

fn call_mcp_tool(
    queue: &mut Queue,
    principal: &Principal,
    name: &str,
    args: Value,
) -> Result<Value, Fault> {
    Ok(match name {
        "p-999k_send" => {
            let b: RequestBody =
                serde_json::from_value(args).map_err(|_| (400, "invalid_params"))?;
            send_message(queue, b, principal)?
        }
        "p-999k_request" => {
            let b: RequestBody =
                serde_json::from_value(args).map_err(|_| (400, "invalid_params"))?;
            principal.operation(Operation::Request)?;
            principal.identity(&b.sender)?;
            principal.target(&b.recipient)?;
            serde_json::to_value(
                queue
                    .request(Envelope {
                        sender: b.sender,
                        recipient: b.recipient,
                        body: b.body,
                        correlation_id: b.correlation_id,
                        in_reply_to: b.in_reply_to,
                        idempotency_key: b.idempotency_key,
                    })
                    .map_err(mapped)?,
            )
            .map_err(|_| (500, "internal_error"))?
        }
        "p-999k_receive" => {
            let b: ReceiveBody =
                serde_json::from_value(args).map_err(|_| (400, "invalid_params"))?;
            principal.operation(Operation::Receive)?;
            principal.mailbox(&b.recipient)?;
            serde_json::to_value(
                queue
                    .receive_request(&b.recipient, Duration::from_secs(b.lease_seconds))
                    .map_err(mapped)?,
            )
            .map_err(|_| (500, "internal_error"))?
        }
        "p-999k_respond" => {
            let b: RespondBody =
                serde_json::from_value(args).map_err(|_| (400, "invalid_params"))?;
            principal.operation(Operation::Respond)?;
            principal.mailbox(&b.recipient)?;
            serde_json::to_value(
                queue
                    .respond(&b.recipient, &b.id, &b.receipt, b.result)
                    .map_err(mapped)?,
            )
            .map_err(|_| (500, "internal_error"))?
        }
        "p-999k_status" => {
            let b: StatusBody =
                serde_json::from_value(args).map_err(|_| (400, "invalid_params"))?;
            principal.operation(Operation::Status)?;
            principal.identity(&b.requester)?;
            serde_json::to_value(queue.status(&b.requester, &b.id).map_err(mapped)?)
                .map_err(|_| (500, "internal_error"))?
        }
        _ => return Err((404, "unknown_tool")),
    })
}

// Both wire formats use the same authority check before the first queue write.
fn send_message(
    queue: &mut Queue,
    body: RequestBody,
    principal: &Principal,
) -> Result<Value, Fault> {
    principal.operation(Operation::Send)?;
    principal.identity(&body.sender)?;
    principal.target(&body.recipient)?;
    let envelope = Envelope {
        sender: body.sender,
        recipient: body.recipient,
        body: body.body,
        correlation_id: body.correlation_id,
        in_reply_to: body.in_reply_to,
        idempotency_key: body.idempotency_key,
    };
    // The limits are for new messages. The queue decides about the repeat of a stored one.
    if !generic_message_is_writable(&envelope) && !queue.has_key_of(&envelope).map_err(mapped)? {
        return Err((400, "invalid_input"));
    }
    serde_json::to_value(queue.send(envelope).map_err(mapped)?).map_err(|_| (500, "internal_error"))
}

fn dispatch(
    queue: &mut Queue,
    path: &str,
    body: &[u8],
    principal: &Principal,
) -> Result<Value, Fault> {
    let result = match path {
        "/messages/send" => return send_message(queue, decode(body)?, principal),
        "/rpc/request" => {
            let b: RequestBody = decode(body)?;
            principal.operation(Operation::Request)?;
            principal.identity(&b.sender)?;
            principal.target(&b.recipient)?;
            serde_json::to_value(
                queue
                    .request(Envelope {
                        sender: b.sender,
                        recipient: b.recipient,
                        body: b.body,
                        correlation_id: b.correlation_id,
                        in_reply_to: b.in_reply_to,
                        idempotency_key: b.idempotency_key,
                    })
                    .map_err(mapped)?,
            )
        }
        "/rpc/receive" => {
            let b: ReceiveBody = decode(body)?;
            principal.operation(Operation::Receive)?;
            principal.mailbox(&b.recipient)?;
            serde_json::to_value(
                queue
                    .receive_request(&b.recipient, Duration::from_secs(b.lease_seconds))
                    .map_err(mapped)?,
            )
        }
        "/rpc/respond" => {
            let b: RespondBody = decode(body)?;
            principal.operation(Operation::Respond)?;
            principal.mailbox(&b.recipient)?;
            serde_json::to_value(
                queue
                    .respond(&b.recipient, &b.id, &b.receipt, b.result)
                    .map_err(mapped)?,
            )
        }
        "/rpc/status" => {
            let b: StatusBody = decode(body)?;
            principal.operation(Operation::Status)?;
            principal.identity(&b.requester)?;
            serde_json::to_value(queue.status(&b.requester, &b.id).map_err(mapped)?)
        }
        _ => return Err((404, "route_not_found")),
    };
    result.map_err(|_| (500, "internal_error"))
}

/// One listener/origin, fixed paths and separate authentication profiles.
/// No token-based fallback, routing headers, new queue, credential or tunnel setup.
struct ReceiverProfile {
    policy: PathBuf,
    registration: PathBuf,
    identity: (u64, u64),
}
impl ReceiverProfile {
    fn new(db: &std::path::Path, policy: PathBuf, registration: PathBuf) -> Result<Self, Fault> {
        use std::os::unix::fs::MetadataExt;
        auth::validate_private(&policy)?;
        auth::require_private_file(&registration)?;
        let metadata = p_999k::private_file::open_private_file(db)?
            .metadata()
            .map_err(|_| (503, "storage_unavailable"))?;
        Ok(Self {
            policy,
            registration,
            identity: (metadata.dev(), metadata.ino()),
        })
    }
    fn check_queue(&self, db: &std::path::Path) -> Result<(), Fault> {
        use std::os::unix::fs::MetadataExt;
        let metadata = p_999k::private_file::open_private_file(db)?
            .metadata()
            .map_err(|_| (503, "storage_unavailable"))?;
        if self.identity != (metadata.dev(), metadata.ino()) {
            return Err((503, "queue_identity_changed"));
        }
        Ok(())
    }
}
enum RouteHandler {
    A2a(Arc<a2a_inbound::InboundConfig>),
    Disabled,
    Generic(Arc<PathBuf>),
    Muse(Arc<MuseState>),
    Dot(p_999k::dot_profile::DotHost),
    Grok(grok_bot::GrokState),
    Mailbox(
        crate::codex_mcp::Profile,
        Option<Arc<crate::codex_events::Runtime>>,
    ),
    Receiver(ReceiverProfile),
}

#[derive(Clone)]
struct BoundGeneration {
    mailbox: &'static str,
    storage: String,
}

impl BoundGeneration {
    fn load(db: &Path, binding: &Binding) -> io::Result<Option<Self>> {
        if binding.descriptor.adapter == Adapter::Receiver {
            if binding.generation.is_some() {
                return Err(io::Error::other(
                    "receiver does not support managed mailbox generations",
                ));
            }
            return Ok(None);
        }
        if binding
            .generation
            .as_deref()
            .is_some_and(|storage| !mailbox_generation::valid_storage(storage))
        {
            return Err(io::Error::other("invalid mailbox generation"));
        }
        let mailbox = binding.descriptor.id;
        let generation = Self {
            mailbox,
            storage: binding.generation.clone().unwrap_or_else(|| mailbox.into()),
        };
        match generation.check(db) {
            Ok(()) => Ok(Some(generation)),
            Err((_, reason)) => Err(io::Error::other(reason)),
        }
    }

    fn check(&self, db: &Path) -> Result<(), Fault> {
        self.check_until(db, Instant::now() + Duration::from_secs(2))
    }

    fn check_until(&self, db: &Path, deadline: Instant) -> Result<(), Fault> {
        let active = mailbox_generation::active_storage_until(db, self.mailbox, deadline)
            .map_err(|_| (503, "mailbox_generation_unavailable"))?;
        if active.as_deref() != Some(self.storage.as_str()) {
            return Err((403, "mailbox_generation_retired"));
        }
        Ok(())
    }

    fn enter(&self, db: &Path) -> Result<Option<std::fs::File>, Fault> {
        let lock = mailbox_generation::lock_dispatch(db)
            .map_err(|_| (503, "mailbox_generation_unavailable"))?;
        self.check(db)?;
        Ok(lock)
    }

    /// [`Self::enter`] for one request: the lock waits end at its `deadline`.
    fn enter_until(&self, db: &Path, deadline: Instant) -> Result<Option<std::fs::File>, Fault> {
        let lock = mailbox_generation::lock_dispatch_until(db, deadline)
            .map_err(|_| (503, "mailbox_generation_unavailable"))?;
        self.check_until(db, deadline)?;
        Ok(lock)
    }
}

pub(crate) fn protect_pairing_generation(
    db: &Path,
    mailbox: &'static str,
    storage: &str,
) -> io::Result<Option<std::fs::File>> {
    BoundGeneration {
        mailbox,
        storage: storage.to_owned(),
    }
    .enter(db)
    .map_err(|(_, reason)| io::Error::other(reason))
}

struct HubRoute {
    body_limit: usize,
    handler: RouteHandler,
    generation: Option<BoundGeneration>,
    access: Option<access::MailboxAccess>,
    /// Served on the private socket only; TCP and hosted listeners answer 404.
    private_only: bool,
    tool_failures: Mutex<BTreeMap<&'static str, ToolFailures>>,
}

/// The failed calls of one tool since this hub started. Counts only: no message, ID, token,
/// path or caller text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ToolFailures {
    pub(crate) failures: u64,
    /// The failures after the last call that succeeded.
    pub(crate) consecutive: u64,
}
/// The failures of each tool of each mailbox.
pub(crate) type FailureSummary = BTreeMap<String, BTreeMap<String, ToolFailures>>;

/// The private socket serves [`FailureSummary`] on this path to a process of the same user.
pub(crate) const TOOL_FAILURES_PATH: &str = "/status/tool-failures";

impl HubRoute {
    /// The mailbox whose tools this route serves. The generic routes have no fixed mailbox.
    fn mailbox(&self) -> Option<&str> {
        match &self.handler {
            RouteHandler::Muse(_) => Some("muse"),
            RouteHandler::Grok(_) => Some("grok-bot"),
            RouteHandler::Dot(_) => Some("dot"),
            RouteHandler::Mailbox(profile, _) => Some(profile.mailbox()),
            RouteHandler::A2a(_)
            | RouteHandler::Disabled
            | RouteHandler::Generic(_)
            | RouteHandler::Receiver(_) => None,
        }
    }

    /// Count the result of a tool call. Each handler checks the credential first. A caller
    /// without one must not change the counts. A cancelled call and a hub without room for a
    /// blocking wait are not failures of the tool.
    fn count_tool_call(&self, body: &[u8], result: &Result<http::Response<Vec<u8>>, Fault>) {
        #[derive(Deserialize)]
        struct Request {
            method: String,
            params: Params,
        }
        #[derive(Deserialize)]
        struct Params {
            name: String,
        }
        #[derive(Deserialize)]
        struct Response {
            result: Option<Outcome>,
            error: Option<IgnoredAny>,
        }
        #[derive(Deserialize)]
        struct Outcome {
            #[serde(default, rename = "isError")]
            is_error: bool,
        }
        #[derive(Deserialize)]
        struct Reason {
            error: String,
        }
        /// The hub had no room for a blocking wait. Only the name of the error is read.
        fn busy(body: &[u8]) -> bool {
            serde_json::from_slice::<Value>(body).is_ok_and(|response| {
                let text = response["result"]["content"][0]["text"].as_str();
                text.and_then(|text| serde_json::from_str::<Reason>(text).ok())
                    .is_some_and(|reason| reason.error == "wait_busy")
            })
        }
        /// Only the code of an error. Its message and data are never kept.
        #[derive(Deserialize)]
        struct Refused {
            error: Code,
        }
        #[derive(Deserialize)]
        struct Code {
            code: i64,
        }
        /// Dot gives these codes with status 200 when the caller cancelled, and when the hub
        /// has no room for the wait.
        const NOT_FAILED: [i64; 2] = [-32021, -32020];
        let status = match result {
            Ok(response) => response.status().as_u16(),
            Err((status, _)) => *status,
        };
        if matches!(status, 401 | 499) {
            return;
        }
        let Ok(request) = serde_json::from_slice::<Request>(body) else {
            return;
        };
        if request.method != "tools/call" {
            return;
        }
        let failed = match result {
            Ok(response) if response.status().is_success() => {
                if serde_json::from_slice::<Refused>(response.body())
                    .is_ok_and(|refused| NOT_FAILED.contains(&refused.error.code))
                {
                    return;
                }
                let failed = serde_json::from_slice::<Response>(response.body()).is_ok_and(|r| {
                    r.error.is_some() || r.result.is_some_and(|outcome| outcome.is_error)
                });
                if failed && busy(response.body()) {
                    return;
                }
                failed
            }
            _ => true,
        };
        // The caller selects the name, so only a known one is a key.
        let name = p_999k::mailbox_tools::canonical_tool_name(&request.params.name);
        let tool = p_999k::mailbox_engine::TOOLS
            .into_iter()
            .find(|tool| *tool == name)
            .unwrap_or("unknown");
        let mut counts = self
            .tool_failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if failed {
            let count = counts.entry(tool).or_default();
            count.failures = count.failures.saturating_add(1);
            count.consecutive = count.consecutive.saturating_add(1);
        } else if let Some(count) = counts.get_mut(tool) {
            count.consecutive = 0;
        }
    }
}

/// The kernel tells which user opened this Unix socket.
fn same_user(socket: &impl AsRawFd) -> bool {
    #[cfg(target_os = "macos")]
    {
        let (mut uid, mut gid) = (0, 0);
        // SAFETY: The descriptor is open and both results are live. geteuid cannot fail.
        unsafe {
            libc::getpeereid(socket.as_raw_fd(), &mut uid, &mut gid) == 0 && uid == libc::geteuid()
        }
    }
    #[cfg(target_os = "linux")]
    {
        let mut peer = libc::ucred {
            pid: 0,
            uid: 0,
            gid: 0,
        };
        let mut length = std::mem::size_of_val(&peer) as libc::socklen_t;
        // SAFETY: The kernel writes only into the live buffer of the declared length.
        unsafe {
            libc::getsockopt(
                socket.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&mut peer as *mut libc::ucred).cast(),
                &mut length,
            ) == 0
                && length as usize == std::mem::size_of_val(&peer)
                && peer.uid == libc::geteuid()
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = socket;
        false
    }
}

#[derive(Default)]
struct HubRoutes {
    by_path: HashMap<String, HubRoute>,
    /// The one count of the blocking waits, for all the routes.
    waits: Arc<WaitRooms>,
}

impl HubRoutes {
    fn mount(&mut self, path: &str, body_limit: usize, handler: RouteHandler) -> io::Result<()> {
        self.mount_bound(path, body_limit, handler, None)
    }

    fn mount_bound(
        &mut self,
        path: &str,
        body_limit: usize,
        handler: RouteHandler,
        generation: Option<BoundGeneration>,
    ) -> io::Result<()> {
        use std::collections::hash_map::Entry;
        let Entry::Vacant(route) = self.by_path.entry(path.into()) else {
            return Err(io::Error::other("duplicate hub route"));
        };
        route.insert(HubRoute {
            body_limit,
            handler,
            generation,
            access: None,
            private_only: false,
            tool_failures: Mutex::default(),
        });
        Ok(())
    }

    fn restrict_to_private_socket(&mut self, path: &str) {
        if let Some(route) = self.by_path.get_mut(path) {
            route.private_only = true;
        }
    }

    fn disable(&mut self, path: &str) {
        if let Some(route) = self.by_path.get_mut(path) {
            tracing::warn!(
                route = path,
                "mailbox configuration unavailable; disabling route"
            );
            route.handler = RouteHandler::Disabled;
            route.access = None;
        }
    }

    fn mount_generic(&mut self, policy: PathBuf) -> io::Result<()> {
        let policy = Arc::new(policy);
        for &(path, limit) in GENERIC_ROUTES {
            self.mount(path, limit, RouteHandler::Generic(policy.clone()))?;
        }
        Ok(())
    }

    fn get(&self, path: &str) -> Result<&HubRoute, Fault> {
        self.by_path.get(path).ok_or((404, "route_not_found"))
    }

    fn failure_summary(&self) -> FailureSummary {
        let mut summary = FailureSummary::new();
        for route in self.by_path.values() {
            let counts = route
                .tool_failures
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let Some(mailbox) = route.mailbox().filter(|_| !counts.is_empty()) else {
                continue;
            };
            // More than one route can serve a mailbox.
            let tools = summary.entry(mailbox.into()).or_default();
            for (tool, count) in counts.iter() {
                let total = tools.entry((*tool).into()).or_default();
                total.failures = total.failures.saturating_add(count.failures);
                total.consecutive = total.consecutive.max(count.consecutive);
            }
        }
        summary
    }
}

struct HubState {
    db: PathBuf,
    routes: HubRoutes,
    deadline: Option<Instant>,
}

fn dispatch_generic_hub(
    state: &HubState,
    policy: &std::path::Path,
    input: &Input,
    body: &[u8],
    authority: &str,
    limits: (usize, Instant),
) -> Result<WireResponse, Fault> {
    let principal = auth::authenticate_private(policy, &input.authorization)?;
    if input.path == "/messages/dlq" {
        principal.operation(Operation::InspectDlq)?;
        let request: DlqBody = decode(body)?;
        let result = match (request.id.as_deref(), request.continuation.as_deref()) {
            (Some(_), Some(_)) => return Err((400, "invalid_json_or_fields")),
            (Some(id), None) => {
                Queue::inspect_mailbox_dead_letter(&state.db, principal.mailboxes(), id).map(
                    |entry| match entry {
                        Some(entry) => json!(entry),
                        None => json!(DeadLetterInspection::NotDeadLetteredOrMissing),
                    },
                )
            }
            (None, continuation) => {
                Queue::list_mailbox_dead_letters(&state.db, principal.mailboxes(), continuation)
                    .map(|page| json!(page))
            }
        };
        return result
            .map(|value| (Ok(Some(value)), 200).into())
            .map_err(|error| match error {
                Error::Invalid(
                    "names, identifiers and keys must not be blank" | "message ID too long",
                ) => (400, "invalid_input"),
                Error::Invalid("invalid_continuation") => (400, "invalid_continuation"),
                _ => (503, "storage_unavailable"),
            });
    }
    // Generic policy snapshots retain their existing in-flight revocation semantics.
    // They never authorize a Muse deferred operation or a different profile.
    auth::require_private_file(&state.db)?;
    let mut queue = Queue::open_existing(&state.db).map_err(mapped)?;
    if state.deadline.is_some_and(|end| Instant::now() >= end) {
        return Err((499, "request_cancelled"));
    }
    if input.path == "/mcp" {
        check_streamable_mailbox_body(body)?;
        let request = mcp_sdk::streamable_request(&input.path, &input.sdk_headers, body)?;
        return mcp_sdk::dispatch_generic_streamable(
            mcp_tools(),
            request,
            authority,
            limits,
            |name, args| call_mcp_tool(&mut queue, &principal, name, args),
        )
        .map(WireResponse::Sdk);
    }
    dispatch(&mut queue, &input.path, body, &principal).map(|value| (Ok(Some(value)), 200).into())
}
fn dispatch_receiver(
    state: &HubState,
    profile: &ReceiverProfile,
    input: &Input,
    body: &[u8],
    context: &p_999k::mcp_request::Context<'_>,
) -> Result<Value, Fault> {
    use p_999k::receiver_api::{Action, Request};
    let principal = auth::authenticate_private(&profile.policy, &input.authorization)?;
    let request: Request = decode(body)?;
    let operation = if matches!(&request.action, Action::Complete { .. }) {
        Operation::Reply
    } else {
        Operation::Receive
    };
    let denied = std::cell::Cell::new(None);
    let recipient = request.recipient.clone();
    let authorize = || {
        let checked = (|| {
            if context.cancelled() {
                return Err((499, "request_cancelled"));
            }
            let latest = auth::authenticate_private(&profile.policy, &input.authorization)?;
            if latest.id != principal.id {
                return Err((403, "forbidden"));
            }
            latest.operation(operation)?;
            latest.mailbox(&recipient)?;
            profile.check_queue(&state.db)
        })();
        checked.map_err(|fault| {
            denied.set(Some(fault));
            Error::Invalid("receiver_authorization_failed")
        })
    };
    authorize().map_err(|_| denied.get().unwrap_or((403, "forbidden")))?;
    p_999k::receiver_api::execute(
        &state.db,
        &profile.registration,
        &principal.id,
        request,
        authorize,
    )
    .map_err(|error| {
        denied.get().unwrap_or_else(|| match error {
            Error::Invalid(
                reason @ ("sender_revoked_or_mailbox_mismatch"
                | "recipient_revoked_or_mailbox_mismatch"
                | "sender_not_registered"
                | "recipient_not_registered"
                | "runtime_owner_mismatch"),
            ) => (403, reason),
            Error::Invalid("auth_unavailable") => (503, "auth_unavailable"),
            error => mapped(error),
        })
    })
}
fn dispatch_pairing(
    state: &HubState,
    authority: &str,
    input: &Input,
    body: &[u8],
    peer_closed: &(dyn Fn() -> bool + Sync),
    hosted: Option<uuid::Uuid>,
) -> transport::WireResponse {
    let Some((peer, mcp)) = crate::pairing::by_path(&input.path) else {
        return (Err((404, "route_not_found")), 200).into();
    };
    let Ok(route) = state.routes.get(mcp) else {
        return (Err((404, "route_not_found")), 200).into();
    };
    if !input.authorization.is_empty()
        || !input.access_assertions.is_empty()
        || state
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        || peer_closed()
    {
        return (Err((401, "pairing_denied")), 200).into();
    }
    // Fence retirement across authentication and single-use consumption.
    let _generation = match &route.generation {
        Some(generation) => match generation.enter(&state.db) {
            Ok(guard) => guard,
            Err(_) => return (Err((401, "pairing_denied")), 200).into(),
        },
        None => None,
    };
    let result = crate::pairing::redeem(&state.db, peer, mcp, body, |bearer| {
        let initialize = br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"p-999k-pairing","version":"1"}}}"#;
        let probe = transport::mcp_probe_input(authority, mcp, bearer);
        let registered = match &route.handler {
            RouteHandler::Muse(muse) if peer == "muse" => {
                auth::authenticate_muse(&muse.policy, &probe.authorization)
                    .and_then(|principal| principal.validate_pairing_registration())
            }
            RouteHandler::Grok(grok) if peer == "grok-bot" => {
                grok.validate_pairing_registration(&probe.authorization)
            }
            RouteHandler::Mailbox(profile, _) if profile.mailbox() == peer => {
                p_999k::registration::validate_registration(&profile.registration, peer, peer)
            }
            _ => return false,
        };
        if registered.is_err() {
            return false;
        }
        match dispatch_hub_request(state, authority, &probe, initialize, peer_closed, hosted) {
            transport::WireResponse::Sdk(response) if response.status().is_success() => {
                p_999k::mcp_request::strict_json(response.body()).is_ok_and(|reply| {
                    reply["id"] == 1
                        && reply["result"]["protocolVersion"] == "2025-03-26"
                        && reply.get("error").is_none()
                })
            }
            _ => false,
        }
    });
    (result.map(Some), 200).into()
}

fn dispatch_hub_request(
    state: &HubState,
    authority: &str,
    input: &Input,
    body: &[u8],
    peer_closed: &(dyn Fn() -> bool + Sync),
    hosted: Option<uuid::Uuid>,
) -> transport::WireResponse {
    let route = match state.routes.get(&input.path) {
        Ok(route) => route,
        Err(error) => return (Err(error), 200).into(),
    };
    // Only the managed hosted Unix listener provides an installation ID.
    // The shared guard also fences switching opt-in mode and rotating the grant.
    let mut hosted_guard = None;
    let mut scoped_cue = None;
    if let Some(installation) = hosted.filter(|_| input.path == "/cue/mcp") {
        let Some(home) = state.db.parent() else {
            return (Err((401, "unauthorized")), 200).into();
        };
        let scope = crate::hosted_mailbox_bearer::Scope::new(home, installation);
        let Ok(guard) = scope.lock(false) else {
            return (Err((401, "unauthorized")), 200).into();
        };
        hosted_guard = Some(guard);
        match crate::lifecycle::hosted_cue_mode(home, installation) {
            Ok(true) => scoped_cue = Some(scope),
            Ok(false) => {}
            Err(_) => return (Err((401, "unauthorized")), 200).into(),
        }
    }
    let _hosted_guard = hosted_guard;
    let projected;
    let authorization = match &route.access {
        Some(access) if !input.access_assertions.is_empty() => {
            projected = match access.authorization(&input.access_assertions) {
                Ok(header) => [header],
                Err(fault) => return (Err(fault), 200).into(),
            };
            &projected[..]
        }
        _ => &input.authorization,
    };
    let now = Instant::now();
    // Dot and Codex Events apply the request deadline inside their wire handlers.
    let handles_deadline = match &route.handler {
        RouteHandler::Dot(_) => true,
        RouteHandler::Mailbox(profile, _) => profile
            .definition()
            .is_ok_and(|definition| definition.events == catalog::EventsCapability::Codex),
        _ => false,
    };
    if !handles_deadline && state.deadline.is_some_and(|end| now >= end) {
        return (Err((499, "request_cancelled")), 200).into();
    }
    let deadline = state
        .deadline
        .unwrap_or(now + Duration::from_secs(15))
        .min(now + Duration::from_secs(15));
    let context = p_999k::mcp_request::Context::new(deadline, peer_closed);
    // Retire and activate take the exclusive side of this lock. The current
    // binding remains stable for the request, including deferred waits.
    let _generation = match &route.generation {
        Some(generation) => match generation.enter_until(&state.db, deadline) {
            Ok(lock) => lock,
            Err(fault) => return (Err(fault), 200).into(),
        },
        None => None,
    };
    let result = match &route.handler {
        RouteHandler::A2a(config) => {
            let (status, value) = if input.path == a2a_inbound::CARD_PATH {
                (200, a2a_inbound::agent_card(config))
            } else {
                a2a_inbound::handle(config, &input.authorization, body)
            };
            return (Ok(Some(value)), status).into();
        }
        RouteHandler::Disabled => return (Err((404, "profile_disabled")), 200).into(),
        RouteHandler::Generic(policy) => {
            return dispatch_generic_hub(
                state,
                policy,
                input,
                body,
                authority,
                (route.body_limit, deadline),
            )
            .unwrap_or_else(|fault| (Err(fault), 200).into());
        }
        RouteHandler::Receiver(receiver) => {
            let result = dispatch_receiver(state, receiver, input, body, &context);
            return (result.map(Some), 200).into();
        }
        RouteHandler::Muse(muse) => {
            dispatch_muse(muse, authority, input, body, (route.body_limit, deadline))
        }
        RouteHandler::Grok(grok) => {
            grok_bot::dispatch_grok(grok, authority, input, body, route.body_limit)
        }
        RouteHandler::Dot(host) => {
            dispatch_dot(host, authority, input, authorization, body, &context)
        }
        RouteHandler::Mailbox(profile, events) => {
            let scoped_profile;
            let (profile, events) = if let Some(scope) = scoped_cue {
                scoped_profile = match profile.hosted_cue(scope) {
                    Ok(value) => value,
                    Err(fault) => return (Err(fault), 200).into(),
                };
                (&scoped_profile, None)
            } else {
                (profile, events.as_deref())
            };
            profile.dispatch_streamable_http(
                (authority, &input.path),
                &input.sdk_headers,
                authorization,
                body,
                events,
                (route.body_limit, &context, &state.routes.waits),
            )
        }
    };
    route.count_tool_call(body, &result);
    match result {
        Ok(response) => transport::WireResponse::Sdk(response),
        Err(error) => (Err(error), 200).into(),
    }
}

fn dispatch_dot(
    host: &p_999k::dot_profile::DotHost,
    authority: &str,
    input: &Input,
    authorization: &[Vec<u8>],
    body: &[u8],
    context: &p_999k::mcp_request::Context<'_>,
) -> Result<http::Response<Vec<u8>>, Fault> {
    let bearer = match authorization {
        [value] => std::str::from_utf8(value)
            .ok()
            .and_then(|v| v.strip_prefix("Bearer ")),
        _ => None,
    }
    .ok_or((401, "unauthorized"))?;
    host.dispatch_streamable_http(
        (authority, &input.path),
        &input.sdk_headers,
        bearer,
        body,
        context,
    )
}

fn handle_hub_connection(stream: impl Into<ProfileStream>, authority: &str, state: &HubState) {
    handle_hub_routes(stream.into(), authority, state, None, None, false)
}

const DOT_MCP_PATH: &str = "/dot/mcp";

#[derive(Clone, Copy)]
struct HostedIngress<'a> {
    installation: uuid::Uuid,
    authority: &'a str,
    dot_oauth_only: bool,
}

fn handle_hub_routes(
    stream: ProfileStream,
    authority: &str,
    state: &HubState,
    allowed: Option<&[String]>,
    hosted: Option<HostedIngress<'_>>,
    private_socket: bool,
) {
    let dot_oauth_only =
        |path: &str| path == DOT_MCP_PATH && hosted.is_some_and(|ingress| ingress.dot_oauth_only);
    // The permission of the owner-private socket and this check are the credential.
    let reads_status = private_socket && same_user(&stream);
    transport::handle_connection(
        stream,
        authority,
        hosted.map(|ingress| ingress.authority),
        |path| {
            if path == TOOL_FAILURES_PATH && reads_status {
                return Ok("{}".len());
            }
            let pairing = crate::pairing::by_path(path);
            let mcp = pairing.map_or(path, |(_, mcp)| mcp);
            if (private_socket && pairing.is_some())
                || (allowed.is_some_and(|allowed| !allowed.iter().any(|route| route == mcp))
                    && !dot_oauth_only(mcp))
            {
                return Err((404, "route_not_found"));
            }
            state.routes.get(mcp).and_then(|route| {
                if route.private_only && !private_socket {
                    return Err((404, "route_not_found"));
                }
                if matches!(route.handler, RouteHandler::Disabled) {
                    return Err((404, "profile_disabled"));
                }
                Ok(pairing.map_or(route.body_limit, |_| crate::pairing::BODY_LIMIT))
            })
        },
        |input, body, peer_closed| {
            if input.path == TOOL_FAILURES_PATH && reads_status {
                let summary = json!({"tool_failures":state.routes.failure_summary()});
                return (Ok(Some(summary)), 200).into();
            }
            let hosted = hosted.map(|ingress| ingress.installation);
            if dot_oauth_only(&input.path) {
                if input.access_assertions.is_empty() {
                    return (Err((401, "unauthorized")), 200).into();
                }
                if !state
                    .routes
                    .get(DOT_MCP_PATH)
                    .is_ok_and(|route| route.access.is_some())
                {
                    return (Err((403, "unauthorized")), 200).into();
                }
            }
            if crate::pairing::by_path(&input.path).is_some() {
                return dispatch_pairing(state, authority, input, body, peer_closed, hosted);
            }
            let mut response =
                dispatch_hub_request(state, authority, input, body, peer_closed, hosted);
            if private_socket
                && !input.current_tool_names
                && let transport::WireResponse::Sdk(sdk) = &mut response
                && sdk.status().is_success()
                && let Ok(mut value) = serde_json::from_slice(sdk.body())
                && p_999k::mailbox_tools::translate_tool_list(
                    &mut value,
                    p_999k::mailbox_tools::legacy_tool_name,
                )
                && let Ok(encoded) = serde_json::to_vec(&value)
            {
                *sdk.body_mut() = encoded;
            }
            response
        },
    );
}

enum HubMode {
    A2a(String, String, PathBuf),
    Explicit,
    Managed,
}

#[allow(
    clippy::too_many_arguments,
    reason = "Keep the existing hub entry point and explicit socket configuration"
)]
pub fn serve_hub(
    inbound: Option<(String, String, PathBuf)>,
    db: PathBuf,
    generic_policy: Option<PathBuf>,
    bindings: Vec<Binding>,
    local_profiles: Vec<crate::codex_mcp::Profile>,
    manifest_fingerprint: Option<&str>,
    port: u16,
    seconds: Option<u64>,
    local_stdio: bool,
) -> io::Result<()> {
    serve_hub_on(
        db,
        generic_policy,
        bindings,
        local_profiles,
        manifest_fingerprint,
        (
            port,
            seconds,
            inbound.map_or(HubMode::Explicit, |(mailbox, url, policy)| {
                HubMode::A2a(mailbox, url, policy)
            }),
        ),
        local_stdio,
        None,
        None,
    )
}

/// The managed hub keeps its loopback listener after the last profile is removed.
pub(crate) fn serve_managed_hub(
    db: PathBuf,
    bindings: Vec<Binding>,
    port: u16,
    local_stdio: bool,
) -> io::Result<()> {
    serve_hub_on(
        db,
        None,
        bindings,
        Vec::new(),
        Some("managed"),
        (port, None, HubMode::Managed),
        local_stdio,
        None,
        None,
    )
}

pub(crate) fn hub_queue_lock_path(db: &Path) -> PathBuf {
    let mut lock = db.as_os_str().to_owned();
    lock.push(".hub.lock");
    PathBuf::from(lock)
}

// Keep the sibling file. Unlinking a live lock lets another hub lock a new file.
pub(crate) fn lock_hub_queue(db: &Path) -> io::Result<(File, PathBuf)> {
    use p_999k::private_file::open_private_file;
    let private_db = |path: &Path| {
        open_private_file(path).map_err(|_| io::Error::other("private database required"))
    };
    let before = private_db(db)?.metadata()?;
    let db = db.canonicalize()?;
    let lock = hub_queue_lock_path(&db);
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&lock)
    {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(_) => return Err(io::Error::other("hub_queue_lock_unavailable")),
    }
    let owner =
        open_private_file(&lock).map_err(|_| io::Error::other("hub_queue_lock_unavailable"))?;
    // SAFETY: The descriptor holds the exclusive lock until the last owner drops it.
    if unsafe { libc::flock(owner.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let error = io::Error::last_os_error();
        return Err(if error.kind() == io::ErrorKind::WouldBlock {
            io::Error::new(error.kind(), "hub_queue_already_owned")
        } else {
            io::Error::other("hub_queue_lock_unavailable")
        });
    }
    let current = private_db(&db)?.metadata()?;
    if (current.dev(), current.ino()) != (before.dev(), before.ino()) {
        return Err(io::Error::other("queue_identity_changed"));
    }
    Ok((owner, db))
}

/// Hosted transport uses the existing managed hub, queue lock, and route state.
struct HostedSocket<'a> {
    installation: uuid::Uuid,
    scope: &'a crate::hosted_registration::OriginDescriptor,
    public_authority: &'a str,
    #[cfg(test)]
    fixture_root: Option<&'a Path>,
}

impl HostedSocket<'_> {
    fn bind(&self) -> io::Result<crate::hosted_origin_local::OriginListener> {
        let origin = self.scope.origin().map_err(io::Error::other)?;
        #[cfg(test)]
        if let Some(root) = self.fixture_root {
            return crate::hosted_origin_local::bind_in(root, &origin, self.installation);
        }
        crate::hosted_origin_local::bind_system(&origin, self.installation)
    }
}

pub(crate) fn serve_managed_hosted_hub(
    db: PathBuf,
    bindings: Vec<Binding>,
    port: u16,
    installation: uuid::Uuid,
    scope: &crate::hosted_registration::OriginDescriptor,
    public_authority: &str,
    local_stdio: bool,
) -> io::Result<()> {
    serve_hub_on(
        db,
        None,
        bindings,
        Vec::new(),
        Some("managed"),
        (port, None, HubMode::Managed),
        local_stdio,
        None,
        Some(HostedSocket {
            installation,
            scope,
            public_authority,
            #[cfg(test)]
            fixture_root: None,
        }),
    )
}

#[derive(Default)]
struct ProfileWorkers {
    waits: Arc<WaitRooms>,
    dot: Option<(String, Arc<p_999k::dot_profile::events::Runtime>)>,
    codex: Option<(String, Arc<crate::codex_events::Runtime>)>,
    grok: Option<(PathBuf, Option<PathBuf>, Option<BoundGeneration>)>,
}

impl ProfileWorkers {
    fn prepare(
        &mut self,
        binding: &Binding,
        db: &Path,
        deadline: Option<Instant>,
    ) -> io::Result<(RouteHandler, Option<BoundGeneration>)> {
        let descriptor = binding.descriptor;
        let generation = BoundGeneration::load(db, binding)?;
        let handler = match descriptor.adapter {
            Adapter::Muse => {
                auth::validate_muse(&binding.policy).map_err(|(_, reason)| {
                    auth::local_policy_error(reason, "invalid Muse policy")
                })?;
                if !muse_mailbox::is_prepared(db)
                    .map_err(|_| io::Error::other("Muse storage unavailable"))?
                {
                    return Err(io::Error::other("Muse storage unprepared"));
                }
                RouteHandler::Muse(Arc::new(MuseState::new(
                    db.to_owned(),
                    binding.policy.clone(),
                    deadline,
                    self.waits.clone(),
                )))
            }
            Adapter::Dot => {
                let events = p_999k::dot_profile::check_with_generation(
                    db,
                    &binding.policy,
                    false,
                    binding.generation.as_deref(),
                )?
                .map(Arc::new);
                self.dot = events.clone().map(|events| (binding.route.clone(), events));
                RouteHandler::Dot(p_999k::dot_profile::DotBackend::host_with_events(
                    db.to_owned(),
                    binding.policy.clone(),
                    events,
                    self.waits.clone(),
                ))
            }
            Adapter::Grok => {
                if !check_grok(db, &binding.policy)? {
                    return Err(io::Error::other("Grok storage unprepared"));
                }
                self.grok = Some((
                    binding.policy.clone(),
                    binding.wake_files_dir.clone(),
                    generation.clone(),
                ));
                RouteHandler::Grok(grok_bot::GrokState::new(
                    db.to_owned(),
                    binding.policy.clone(),
                    deadline,
                    self.waits.clone(),
                ))
            }
            Adapter::SharedMailbox => {
                let profile = binding
                    .mailbox(db)
                    .ok_or_else(|| io::Error::other("missing mailbox binding"))?;
                profile
                    .validate()
                    .map_err(|(_, reason)| io::Error::other(reason))?;
                let events = if descriptor
                    .mailbox
                    .as_ref()
                    .is_some_and(|profile| profile.events == catalog::EventsCapability::Codex)
                {
                    let events = crate::codex_events::Runtime::new_with_generation(
                        &profile,
                        binding.generation.as_deref(),
                    )
                    .map_err(|(_, reason)| io::Error::other(reason))?
                    .map(Arc::new);
                    if let Some(events) = &events {
                        events
                            .check()
                            .map_err(|error| io::Error::other(error.reason))?;
                    }
                    self.codex = events.clone().map(|events| (binding.route.clone(), events));
                    events
                } else {
                    None
                };
                RouteHandler::Mailbox(profile, events)
            }
            Adapter::Receiver => {
                let registration = binding
                    .registration
                    .clone()
                    .ok_or_else(|| io::Error::other("missing receiver registration"))?;
                let receiver = ReceiverProfile::new(db, binding.policy.clone(), registration)
                    .map_err(|(_, reason)| io::Error::other(reason))?;
                RouteHandler::Receiver(receiver)
            }
        };
        Ok((handler, generation))
    }
}

fn start_profile_events<R, W>(
    pending: Option<(String, Arc<R>)>,
    routes: &mut HubRoutes,
    managed: bool,
    start: impl FnOnce(Arc<R>) -> io::Result<W>,
) -> io::Result<Option<W>> {
    let Some((path, runtime)) = pending else {
        return Ok(None);
    };
    let route = routes
        .by_path
        .get(&path)
        .expect("prepared route is mounted");
    if matches!(route.handler, RouteHandler::Disabled) {
        return Ok(None);
    }
    match start(runtime) {
        Ok(worker) => Ok(Some(worker)),
        Err(_) if managed => {
            routes.disable(&path);
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "Both startup modes pass their explicit configuration to this shared listener"
)]
fn serve_hub_on(
    db: PathBuf,
    generic_policy: Option<PathBuf>,
    bindings: Vec<Binding>,
    local_profiles: Vec<crate::codex_mcp::Profile>,
    manifest_fingerprint: Option<&str>,
    (port, seconds, mode): (u16, Option<u64>, HubMode),
    local_stdio: bool,
    prebound: Option<TcpListener>,
    hosted: Option<HostedSocket<'_>>,
) -> io::Result<()> {
    let managed = matches!(mode, HubMode::Managed);
    if port == 0
        || seconds.is_some_and(|value| !(1..=3600).contains(&value))
        || (matches!(mode, HubMode::Explicit)
            && generic_policy.is_none()
            && bindings.is_empty()
            && local_profiles.is_empty())
    {
        return Err(io::Error::other(
            "explicit policy, port and lifetime limit required",
        ));
    }
    let local_mailbox_enabled = !local_profiles.is_empty();
    if local_mailbox_enabled
        && (seconds.is_none()
            || manifest_fingerprint.is_some()
            || generic_policy.is_some()
            || !bindings.is_empty()
            || prebound.is_some())
    {
        return Err(io::Error::other(
            "local mailboxes require a separate bounded loopback hub",
        ));
    }
    if manifest_fingerprint.is_some() && generic_policy.is_some() {
        return Err(io::Error::other(
            "a profile manifest cannot mount the generic API",
        ));
    }
    let (queue_owner, db) = lock_hub_queue(&db)?;
    let queue_owner = Arc::new(queue_owner);
    Queue::open_existing(&db).map_err(|_| io::Error::other("existing queue unavailable"))?;
    let deadline = seconds.map(|value| Instant::now() + Duration::from_secs(value));
    let generic_enabled = generic_policy.is_some();
    let mut routes = HubRoutes::default();
    if let HubMode::A2a(mailbox, url, policy) = mode {
        auth::validate_private(&policy).map_err(|_| io::Error::other("invalid A2A policy"))?;
        let config = Arc::new(
            a2a_inbound::InboundConfig::new(policy, db.clone(), mailbox, &url)
                .map_err(io::Error::other)?,
        );
        routes.mount(a2a_inbound::CARD_PATH, 0, RouteHandler::A2a(config.clone()))?;
        routes.mount(
            "/a2a",
            a2a_inbound::MAX_WIRE_BYTES,
            RouteHandler::A2a(config),
        )?;
    }
    if let Some(policy) = generic_policy {
        auth::validate_private(&policy).map_err(|_| io::Error::other("invalid generic policy"))?;
        routes.mount_generic(policy)?;
    }
    for descriptor in catalog::http_profiles() {
        let mounted = bindings
            .iter()
            .any(|binding| binding.descriptor == descriptor);
        if !mounted && !managed && manifest_fingerprint.is_none() && !local_mailbox_enabled {
            routes.mount(
                descriptor.route,
                descriptor.body_limit(MAX_HEADERS),
                RouteHandler::Disabled,
            )?;
        }
    }
    let mut workers = ProfileWorkers {
        waits: routes.waits.clone(),
        ..ProfileWorkers::default()
    };
    for binding in &bindings {
        let (handler, generation) = match workers.prepare(binding, &db, deadline) {
            Ok(route) => route,
            Err(_) if managed => {
                tracing::warn!(
                    profile = binding.descriptor.id,
                    "mailbox configuration unavailable; disabling route"
                );
                (RouteHandler::Disabled, None)
            }
            Err(error) => return Err(error),
        };
        routes.mount_bound(
            &binding.route,
            binding.descriptor.body_limit(MAX_HEADERS),
            handler,
            generation,
        )?;
        // Keyed by descriptor because a manifest can rename the route.
        if binding.descriptor.private_only {
            routes.restrict_to_private_socket(&binding.route);
        }
    }
    for profile in local_profiles {
        let path = profile
            .route()
            .map_err(|(_, reason)| io::Error::other(reason))?
            .to_owned();
        routes.mount(
            &path,
            MAX_MUSE_ENVELOPE,
            RouteHandler::Mailbox(profile, None),
        )?;
    }
    let hosted_dot = if hosted.as_ref().is_some_and(|socket| {
        socket
            .scope
            .mcp_paths
            .iter()
            .any(|path| path == DOT_MCP_PATH)
    }) {
        let home = db
            .parent()
            .ok_or_else(|| io::Error::other("hub home required"))?;
        match crate::hosted_enrollment::has_selectable_reservation(home) {
            Ok(selectable) => selectable,
            Err(_) if managed => {
                routes.disable(DOT_MCP_PATH);
                true
            }
            Err(reason) => return Err(io::Error::other(reason)),
        }
    } else {
        false
    };
    if !local_mailbox_enabled && prebound.is_none() {
        access::mount(&db, &mut routes, hosted_dot, managed)?;
    }
    let hosted_listener = if let Some(socket) = &hosted {
        if !managed
            || socket.scope.hub_port != port
            || socket
                .scope
                .mcp_paths
                .iter()
                .any(|path| routes.get(path).is_err())
        {
            return Err(io::Error::other(
                "hosted Unix origin does not match the managed hub",
            ));
        }
        // The existing queue lock has already been acquired. Hold socket custody
        // until this hub and its accepted connection workers have stopped.
        match socket.bind() {
            Ok(listener) => Some(listener),
            Err(_) => {
                tracing::warn!("hosted Unix origin unavailable; local hub stays active");
                None
            }
        }
    } else {
        None
    };
    let listener = match prebound {
        Some(listener) => listener,
        None => TcpListener::bind((Ipv4Addr::LOCALHOST, port))?,
    };
    let dot_worker = start_profile_events(workers.dot, &mut routes, managed, |events| {
        events
            .start(deadline)
            .map_err(|e| io::Error::other(e.reason))
    })?;
    let codex_worker = start_profile_events(workers.codex, &mut routes, managed, |events| {
        events
            .start(deadline)
            .map_err(|e| io::Error::other(e.reason))
    })?;
    let stdio_routes: Vec<String> = routes
        .by_path
        .iter()
        .filter(|(path, route)| {
            crate::stdio_mcp::named_route(path) && !matches!(route.handler, RouteHandler::Disabled)
        })
        .map(|(path, _)| path.clone())
        .collect();
    let stdio_listener = if local_stdio {
        let home = db
            .parent()
            .ok_or_else(|| io::Error::other("queue parent required"))?;
        match crate::stdio_mcp::bind(home, &stdio_routes) {
            Ok(listener) => Some(listener),
            Err(_) if managed => {
                tracing::warn!(
                    "managed stdio socket unavailable; other hub transports stay active"
                );
                None
            }
            Err(error) => return Err(error),
        }
    } else {
        None
    };
    // Best-effort wake on its own thread. It never blocks a commit.
    let grok_wake = if let Some((policy, files_dir, generation)) = workers.grok {
        use p_999k::grok_wake::WakeConfig;
        let config = match files_dir {
            Some(dir) => Some(WakeConfig::from_files_dir(&db, &dir)),
            None => WakeConfig::discover_with_keychain(
                &db,
                crate::cloud_credentials::read_grok_wake_keychain,
            ),
        };
        let queue = db.clone();
        let spawned = config
            .map(|config| {
                let owner = queue_owner.clone();
                p_999k::grok_wake::spawn(config, deadline, move |id| {
                    // The wake thread can outlive the listener.
                    let _keep_queue_owner = &owner;
                    generation.as_ref()?.check(&queue).ok()?;
                    let scope = grok_bot::observation_scope(&policy).ok()?;
                    let (sender, conversation_id) =
                        p_999k::grok_mailbox::wake_candidate(&queue, id, &scope).ok()??;
                    let latest = grok_bot::observation_scope(&policy).ok()?;
                    latest
                        .allowed_senders
                        .contains(&sender)
                        .then_some(conversation_id)
                })
            })
            .transpose();
        match spawned {
            Ok(worker) => worker.is_some(),
            Err(_) if managed => {
                tracing::warn!("Grok wake unavailable");
                false
            }
            Err(error) => return Err(error),
        }
    } else {
        false
    };
    // Best-effort periodic drain for relayed Orca questions. It never blocks
    // hub traffic, and an unused home costs one file stat per tick.
    let relay_drain = if managed {
        let home = db.parent().map(Path::to_path_buf);
        let owner = Arc::downgrade(&queue_owner);
        std::thread::Builder::new()
            .name("relay-drain".into())
            .spawn(move || {
                let Some(home) = home else { return };
                let journal = home.join(crate::async_relay::JOURNAL);
                let mut warned = String::new();
                let mut next = Instant::now();
                while deadline.is_none_or(|end| Instant::now() < end) {
                    if Instant::now() >= next {
                        next = Instant::now() + RELAY_DRAIN_INTERVAL;
                        if let Some(_owner) = owner.upgrade() {
                            // No journal means nothing was ever asked through this
                            // home: skip the lock, credentials, and CLI entirely.
                            if journal.symlink_metadata().is_ok()
                                && let Err(error) = crate::async_relay::sweep(&home)
                            {
                                let reason = error.to_string();
                                if warned != reason {
                                    tracing::warn!(
                                        component = "relay_drain",
                                        event = "sweep_failed",
                                        error = reason.as_str()
                                    );
                                    warned = reason;
                                }
                            }
                        } else {
                            break;
                        }
                    }
                    std::thread::sleep(RELAY_DRAIN_INTERVAL);
                }
            })
            .is_ok()
    } else {
        false
    };
    let state = Arc::new(HubState {
        db,
        routes,
        deadline,
    });
    let public_state = state.clone();
    let mut listeners: Vec<(ProfileListener, Arc<ProfileHandler>)> = vec![(
        ProfileListener::Tcp(listener),
        Arc::new(move |stream, authority| {
            handle_hub_connection(stream, authority, &public_state);
        }),
    )];
    if let (Some(holder), Some(socket)) = (&hosted_listener, &hosted) {
        let allowed = socket.scope.mcp_paths.clone();
        let installation = socket.installation;
        let public_authority = socket.public_authority.to_owned();
        let hosted_state = state.clone();
        let dot_oauth_only = hosted_dot
            || (hosted_state
                .routes
                .get(DOT_MCP_PATH)
                .is_ok_and(|route| route.access.is_some())
                && hosted_state.db.parent().is_some_and(|home| {
                    crate::orca_onboard::dot_oauth_endpoint(home, DOT_MCP_PATH).is_ok_and(
                        |endpoint| {
                            endpoint.is_some_and(|url| {
                                url.origin().ascii_serialization()
                                    == format!("https://{public_authority}")
                            })
                        },
                    )
                }));
        listeners.push((
            ProfileListener::Unix(holder.listener.try_clone()?, format!("127.0.0.1:{port}")),
            Arc::new(move |stream, authority| {
                handle_hub_routes(
                    stream,
                    authority,
                    &hosted_state,
                    Some(&allowed),
                    Some(HostedIngress {
                        installation,
                        authority: &public_authority,
                        dot_oauth_only,
                    }),
                    false,
                );
            }),
        ));
    }
    if let Some(holder) = &stdio_listener {
        let stdio_state = state.clone();
        listeners.push((
            ProfileListener::Unix(
                holder.listener.try_clone()?,
                crate::stdio_mcp::AUTHORITY.into(),
            ),
            Arc::new(move |stream, authority| {
                handle_hub_routes(
                    stream,
                    authority,
                    &stdio_state,
                    Some(&stdio_routes),
                    None,
                    true,
                );
            }),
        ));
    }
    let mut ready = json!({
        "transport":"hub-local-http",
        "url":format!("http://127.0.0.1:{port}"),
        "generic_enabled":generic_enabled,
        "local_mailbox_enabled":local_mailbox_enabled,
        "local_mailbox_port":local_mailbox_enabled.then_some(port),
        "dot_events_enabled":dot_worker.is_some(),
        "codex_events_enabled":codex_worker.is_some(),
        "grok_wake_enabled":grok_wake,
        "relay_drain_enabled":relay_drain,
        "runtime_verified":false,"remote_verified":false,
    });
    for descriptor in catalog::http_profiles() {
        let active = bindings
            .iter()
            .filter(|binding| binding.descriptor == descriptor)
            .any(|binding| {
                state
                    .routes
                    .get(&binding.route)
                    .is_ok_and(|route| !matches!(route.handler, RouteHandler::Disabled))
            });
        ready[descriptor.enabled_key] = json!(active);
    }
    if local_stdio {
        ready["local_stdio_socket"] = json!(stdio_listener.is_some());
    }
    if let Some(fingerprint) = manifest_fingerprint {
        ready["profiles_fingerprint"] = json!(fingerprint);
    }
    println!("{ready}");
    io::stdout().flush()?;
    let mut next_refresh = Instant::now();
    serve_profile_listeners(listeners, deadline, MAX_HTTP_CONNECTION_WORKERS, || {
        if let Some(holder) = &hosted_listener
            && Instant::now() >= next_refresh
        {
            let _ = holder.refresh_custody();
            next_refresh = Instant::now() + Duration::from_secs(3600);
        }
    })
}

#[cfg(test)]
mod tool_failure_tests {
    use super::*;

    fn route(tools: &[(&'static str, u64, u64)]) -> HubRoute {
        HubRoute {
            body_limit: 0,
            handler: RouteHandler::Disabled,
            generation: None,
            access: None,
            private_only: false,
            tool_failures: Mutex::new(
                tools
                    .iter()
                    .map(|&(tool, failures, consecutive)| {
                        (
                            tool,
                            ToolFailures {
                                failures,
                                consecutive,
                            },
                        )
                    })
                    .collect(),
            ),
        }
    }

    fn answer(status: u16, body: Value) -> Result<http::Response<Vec<u8>>, Fault> {
        Ok(http::Response::builder()
            .status(status)
            .body(body.to_string().into_bytes())
            .unwrap())
    }

    #[test]
    fn only_the_result_of_an_authenticated_tool_call_changes_a_count() {
        let route = route(&[]);
        let request = |method: &str, name: &str| {
            json!({"jsonrpc":"2.0","id":1,"method":method,
                "params":{"name":name,"arguments":{"body":"private-text"}}})
            .to_string()
        };
        let read = request("tools/call", "p-999k_read");
        let refused = || {
            answer(
                200,
                json!({"result":{"isError":true,"content":["private-text"]}}),
            )
        };
        for (body, result) in [
            (read.as_str(), Err((401, "unauthorized"))),
            (&read, Err((499, "request_cancelled"))),
            (&read, answer(401, json!({}))),
            (&read, answer(200, json!({"result":{"content":[]}}))),
            (&request("tools/list", "p-999k_read"), refused()),
            ("private-text", refused()),
        ] {
            route.count_tool_call(body.as_bytes(), &result);
        }
        assert!(route.tool_failures.lock().unwrap().is_empty());

        for result in [
            refused(),
            answer(
                200,
                json!({"error":{"code":-32602,"message":"private-text"}}),
            ),
            answer(400, json!({"error":"private-text"})),
            Err((503, "auth_unavailable")),
        ] {
            route.count_tool_call(read.as_bytes(), &result);
        }
        // The old name of a tool counts for the tool. The text of a caller is never a key.
        for name in ["pigeonmq_read", "private-text", "/private/path"] {
            route.count_tool_call(request("tools/call", name).as_bytes(), &refused());
        }
        let count = |failures, consecutive| ToolFailures {
            failures,
            consecutive,
        };
        let counts = || route.tool_failures.lock().unwrap().clone();
        assert_eq!(
            counts(),
            BTreeMap::from([("p-999k_read", count(5, 5)), ("unknown", count(2, 2))])
        );
        // Dot reports a cancellation in an answer with status 200. It is not a failure, and it
        // does not end a run of failures.
        let failed = |code: i64| {
            answer(
                200,
                json!({"error":{"code":code,"message":"private-text","data":{"x":1}}}),
            )
        };
        route.count_tool_call(read.as_bytes(), &failed(-32021));
        assert_eq!(counts()["p-999k_read"], count(5, 5));
        route.count_tool_call(read.as_bytes(), &failed(-32603));
        assert_eq!(counts()["p-999k_read"], count(6, 6));
        // A hub without room for the wait does not start, continue or end a run of failures.
        let wait = request("tools/call", "p-999k_wait");
        let busy = |is_error: bool, text: &str| {
            answer(
                200,
                json!({"result":{"isError":is_error,"content":[{"type":"text","text":text}]}}),
            )
        };
        let name = r#"{"error":"wait_busy"}"#;
        for body in [&read, &wait] {
            route.count_tool_call(body.as_bytes(), &busy(true, name));
            route.count_tool_call(body.as_bytes(), &failed(-32020));
        }
        assert_eq!(counts()["p-999k_read"], count(6, 6));
        assert!(!counts().contains_key("p-999k_wait"));
        // The other names are failures, also when the text contains the name.
        for text in [r#"{"error":"check_incomplete"}"#, "wait_busy", ""] {
            route.count_tool_call(wait.as_bytes(), &busy(true, text));
        }
        assert_eq!(counts()["p-999k_wait"], count(3, 3));
        route.count_tool_call(wait.as_bytes(), &busy(true, name));
        assert_eq!(counts()["p-999k_wait"], count(3, 3));
        route.count_tool_call(read.as_bytes(), &answer(200, json!({"result":{}})));
        assert_eq!(counts()["p-999k_read"], count(6, 0));
        assert_eq!(counts()["unknown"], count(2, 2));
    }

    #[test]
    fn the_summary_leaves_out_a_route_without_a_fixed_mailbox() {
        let routes = HubRoutes {
            by_path: HashMap::from([("/mcp".to_owned(), route(&[("p-999k_read", 1, 1)]))]),
            ..HubRoutes::default()
        };
        assert!(routes.failure_summary().is_empty());
    }

    #[test]
    fn the_kernel_names_the_user_of_a_socket() {
        let (ours, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
        assert!(same_user(&ours));
        assert!(!same_user(&File::open("/dev/null").unwrap()));
    }
}
