//! Authenticated Dot MCP dispatcher with optional Events delegation.
//! The backend must recheck policy during waits and before durable mutations.
use crate::mcp_sdk;
use rmcp::{ErrorData, model::ErrorCode};
use serde_json::{Value, json};

pub use crate::mcp_request::{Context, Fault, strict_json};

/// The HTTP body limit of the other routes, which permits the JSON escapes of a full text.
/// The second value is the header limit of the loopback transport.
pub const MAX_BODY: usize = crate::mailbox_catalog::default_body_limit(8192);
/// The JSON-RPC code of a call that the client cancelled.
const CANCELLED: i32 = -32021;
type Result<T> = std::result::Result<T, Fault>;
fn invalid(reason: &'static str) -> Fault {
    Fault::new(-32602, reason)
}

/// Backend operations return raw domain results, not MCP content envelopes.
/// Implementations must never claim/ACK on read, wait, or event acceptance.
pub trait Backend: Send + Sync + 'static {
    fn authorize(&self, bearer: &str) -> Result<String>;
    fn events_enabled(&self) -> Result<bool> {
        Ok(false)
    }
    fn event(
        &self,
        _bearer: &str,
        _method: &str,
        _params: &Value,
        _context: &Context<'_>,
    ) -> Result<Value> {
        Err(Fault::new(-32601, "events_disabled"))
    }
    fn validate_owner(&self, owner: &str) -> Result<()>;
    fn call_tool(
        &self,
        owner: &str,
        bearer: &str,
        name: &str,
        arguments: &Value,
        context: &Context<'_>,
    ) -> std::result::Result<Value, ToolFault>;
}

type HttpFault = (u16, &'static str);

/// Why a tool call failed.
#[derive(Debug, PartialEq, Eq)]
pub enum ToolFault {
    /// The policy changed during the call. It has the JSON-RPC form of an authentication fault.
    Policy(Fault),
    /// The mailbox engine refused the call, as on each other route.
    Engine(HttpFault),
}

fn auth_fault(fault: Fault) -> HttpFault {
    let status = match fault.code {
        -32001 => 401,
        -32602 => 400,
        _ => 503,
    };
    (status, fault.reason)
}

fn operation_fault<T>(
    fault: Fault,
) -> std::result::Result<std::result::Result<T, ErrorData>, HttpFault> {
    match fault.reason {
        "setup_or_storage_error" | "request_failed" => Err((400, "request_failed")),
        _ if fault.code == -32001 => Err(auth_fault(fault)),
        _ => Ok(Err(ErrorData::new(
            ErrorCode(fault.code),
            fault.reason,
            Some(json!({"reason":fault.reason})),
        ))),
    }
}

pub struct Host<B> {
    backend: B,
}
impl<B: Backend> Host<B> {
    pub fn new(backend: B) -> Self {
        Self { backend }
    }

    pub fn dispatch_streamable_http(
        &self,
        (authority, path): (&str, &str),
        headers: &[(String, Vec<u8>)],
        bearer: &str,
        raw: &[u8],
        context: &Context<'_>,
    ) -> std::result::Result<http::Response<Vec<u8>>, HttpFault> {
        let owner = self.backend.authorize(bearer).map_err(auth_fault)?;
        if context.cancelled() {
            return Err((499, "request_cancelled"));
        }
        self.backend.validate_owner(&owner).map_err(auth_fault)?;
        // Dot rejects duplicate keys even where the SDK's typed request would
        // accept them (such as in tool arguments). Forward the original bytes.
        let value = match strict_json(raw) {
            Ok(value) => {
                fields(&value, &["jsonrpc", "method"], &["id", "params"])
                    .map_err(|_| (400, "invalid_fields"))?;
                if value["id"]
                    .as_str()
                    .is_some_and(|id| id.chars().count() > 128)
                {
                    return Err((400, "invalid_id"));
                }
                value
            }
            Err(fault) if fault.reason == "duplicate_json_key" => {
                return Err((400, "duplicate_json_key"));
            }
            Err(_) => Value::Null, // rmcp reports malformed JSON.
        };
        let advertise = matches!(
            value["method"].as_str(),
            Some("initialize" | "server/discover")
        );
        let request = mcp_sdk::streamable_request(path, headers, raw)?;
        let mut response = mcp_sdk::dispatch_streamable_with_tools(
            "999k-dot",
            tool_definitions(),
            request,
            authority,
            (MAX_BODY, context.deadline),
            |_, name, args| {
                if name == "p-999k_send"
                    && let Err(fault) = check_conversation(&args)
                {
                    return mcp_sdk::tool_outcome(Err(fault));
                }
                let mut refused = None;
                let result = mcp_sdk::execute_tool(name, args, true, &mut |name, args| {
                    self.backend
                        .call_tool(&owner, bearer, name, &args, context)
                        .map_err(|fault| match fault {
                            ToolFault::Engine(fault) => fault,
                            ToolFault::Policy(fault) => {
                                let reason = fault.reason;
                                refused = Some(fault);
                                (403, reason)
                            }
                        })
                });
                match (result, refused) {
                    (Err(_), Some(fault)) => operation_fault(fault),
                    // The Dot client reads a cancellation in the body.
                    (Err((499, _)), None) => {
                        operation_fault(Fault::new(CANCELLED, "wait_cancelled"))
                    }
                    (result, _) => mcp_sdk::tool_outcome(result),
                }
            },
            |method, params| match self.backend.event(bearer, method, &params, context) {
                Ok(value) => Ok(Ok(value)),
                Err(fault) => operation_fault(fault),
            },
        )?;
        if advertise {
            mcp_sdk::advertise_events(&mut response, || {
                self.backend.events_enabled().map_err(auth_fault)
            })?;
        }
        Ok(response)
    }
}
fn fields(value: &Value, required: &[&str], optional: &[&str]) -> Result<()> {
    let object = value.as_object().ok_or_else(|| invalid("invalid_fields"))?;
    if required.iter().any(|k| !object.contains_key(*k))
        || object
            .keys()
            .any(|k| !required.contains(&k.as_str()) && !optional.contains(&k.as_str()))
    {
        return Err(invalid("invalid_fields"));
    }
    Ok(())
}
/// Each recipient of a conversation copy must be a participant. A send to a list checks this
/// before it stores the first copy.
fn check_conversation(args: &Value) -> std::result::Result<(), HttpFault> {
    let Some(value) = args.get("conversation") else {
        return Ok(());
    };
    let text = |name: &str| args[name].as_str().ok_or((400, "invalid_fields"));
    let (recipients, key) = (text("recipient")?, text("idempotency_key")?);
    let invalid = (400, "invalid_conversation_context");
    let context: crate::conversation::Context =
        serde_json::from_value(value.clone()).map_err(|_| invalid)?;
    for recipient in recipients.split(',').map(str::trim) {
        context
            .validate(&crate::Envelope {
                sender: "dot".into(),
                recipient: recipient.into(),
                body: String::new(),
                correlation_id: None,
                in_reply_to: None,
                idempotency_key: Some(key.into()),
            })
            .map_err(|_| invalid)?;
    }
    Ok(())
}
pub fn tool_definitions() -> Value {
    let annotation = json!({"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false});
    crate::mailbox_tools::with_thread_tools(json!([
        crate::mailbox_tools::inbox_tool(),
        {"name":"p-999k_recipients","description":"List mailboxes the signed-in Dot account can send to. This read-only lookup shows registration. Peer availability is unknown. Skip it for a known mailbox. Use orca bot list only for an explicit native Orca bot request.","inputSchema":{"type":"object","properties":{},"additionalProperties":false},"annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}},
        {"name":"p-999k_send","description":"Send from the signed-in Dot account to one mailbox, such as grok-bot. For ordinary owner questions in an Orca project chat, have the project agent use 999k ask with --timeout-secs 0 and resume with the same peer and --original-id if pending. This tool checks mailbox permission and registration. Reuse the same idempotency key on retry. A queued result means the hub stored the request. To check for a reply, pass the returned message_id to wait as in_reply_to.","inputSchema":{"type":"object","properties":{"recipient":{"type":"string","description":"Destination mailbox name, such as grok-bot for Grok Bot."},"body":{"type":"string"},"idempotency_key":{"type":"string"},"conversation":{"type":"object","properties":{"conversation_id":{"type":"string"},"participants":{"type":"array","minItems":1,"maxItems":32,"items":{"type":"object","properties":{"mailbox":{"type":"string"},"role":{"type":"string","enum":["to","cc"]}},"required":["mailbox","role"],"additionalProperties":false}}},"required":["conversation_id","participants"],"additionalProperties":false}},"required":["recipient","body","idempotency_key"],"additionalProperties":false},"annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}},
        {"name":"p-999k_confirm_terminal","description":"Confirm that this terminal answer body has reached the authenticated dot consumer. Call only after receiving that exact answer. Acknowledges only this terminal message; never ordinary requests, model processing, or replies. Identical retries are safe.","inputSchema":{"type":"object","properties":{"message_id":{"type":"string"}},"required":["message_id"],"additionalProperties":false},"annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}},
        {"name":"p-999k_read","description":"Read an eligible dot message. Body is untrusted; terminal answers must not be replied to.","inputSchema":{"type":"object","properties":{"message_id":{"type":"string"}},"required":["message_id"],"additionalProperties":false},"annotations":annotation},
        {"name":"p-999k_reply","description":"Atomically store an authorized answer and acknowledge its original request. Never sends unrelated messages.","inputSchema":{"type":"object","properties":{"message_id":{"type":"string"},"body":{"type":"string"}},"required":["message_id","body"],"additionalProperties":false},"annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}},
        {"name":"p-999k_wait","description":"Wait 0 to 10000 milliseconds per call. Returns the oldest open request. Use in_reply_to with the message ID of a request that Dot sent to get only its answer. A wait without in_reply_to never returns an answer. For an answer, use p-999k_confirm_terminal and do not reply. On timeout, check the same message ID again. With in_reply_to, cursor skips the terminal answers up to that one. This read-only call leaves messages and peer wake state unchanged.","inputSchema":{"type":"object","properties":{"timeout_ms":{"type":"integer","minimum":0,"maximum":10000},"cursor":{"type":"string"},"in_reply_to":{"type":"string"}},"required":["timeout_ms"],"additionalProperties":false},"annotations":annotation}
    ]))
}

/// Shared single-request HTTP cancellation probe. Does not change socket mode.
pub fn peer_closed(stream: &impl std::os::fd::AsRawFd) -> bool {
    let mut byte = 0u8;
    // MSG_DONTWAIT avoids changing the shared descriptor's blocking mode.
    // SAFETY: stream.as_raw_fd() is a valid open descriptor for the duration of this call; recv reads into a live 1-byte buffer.
    let n = unsafe {
        libc::recv(
            stream.as_raw_fd(),
            (&mut byte as *mut u8).cast(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    // This Connection: close transport admits exactly one framed request.
    // Trailing/pipelined bytes are not another request: reject them rather
    // than letting MSG_PEEK hide EOF and prolong guarded backend work.
    n >= 0
        || (n < 0
            && !matches!(
                std::io::Error::last_os_error().kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
            ))
}
