//! Opt-in queue adapter. A transport must explicitly mount it and enforce its
//! Host/Origin policy and wire-size limit while receiving the request.

use crate::auth::{self, Operation};
use radio999k::{Envelope, Error, Queue};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};
use std::path::PathBuf;
use url::Url;

pub const CARD_PATH: &str = "/.well-known/agent-card.json";
pub const MAX_BODY_BYTES: usize = 8192;
pub const MAX_WIRE_BYTES: usize = MAX_BODY_BYTES * 6 + 4096;

pub struct InboundConfig {
    pub policy_path: PathBuf,
    pub queue_path: PathBuf,
    pub mailbox: String,
    public_url: Url,
    pub max_pending_per_mailbox: u32,
}

impl InboundConfig {
    pub fn new(
        policy_path: PathBuf,
        queue_path: PathBuf,
        mailbox: String,
        public_url: &str,
    ) -> Result<Self, &'static str> {
        if !radio999k::grok_wake::valid_id(&mailbox) {
            return Err("invalid_mailbox");
        }
        let url = Url::parse(public_url).map_err(|_| "invalid_public_url")?;
        if url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("invalid_public_url");
        }
        Ok(Self {
            policy_path,
            queue_path,
            mailbox,
            public_url: url,
            max_pending_per_mailbox: 64,
        })
    }
}

pub fn agent_card(config: &InboundConfig) -> Value {
    json!({"name":"999K", "description":"Queue text tasks for a local agent.",
        "url":config.public_url.as_str(), "version":env!("CARGO_PKG_VERSION"),
        "supportedInterfaces":[{"url":config.public_url.as_str(),"protocolBinding":"JSONRPC","protocolVersion":"1.0"}],
        "capabilities":{"streaming":false,"pushNotifications":false,"stateTransitionHistory":false},
        "defaultInputModes":["text/plain"], "defaultOutputModes":["text/plain"], "skills":[],
        "securitySchemes":{"bearer":{"httpAuthSecurityScheme":{"scheme":"bearer"}}},
        "securityRequirements":[{"schemes":{"bearer":{"list":[]}}}],
        "authentication":{"schemes":["Bearer"]}})
}

type Fault = (u16, i32, &'static str);
const INVALID: Fault = (200, -32602, "invalid_params");
const INTERNAL: Fault = (500, -32603, "internal_error");
const FULL: &str = "backlog_full";

fn error(id: &Value, (status, code, message): Fault) -> (u16, Value) {
    (
        status,
        json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}}),
    )
}

fn auth_error((status, _): (u16, &str)) -> Fault {
    match status {
        401 => (401, -32000, "unauthorized"),
        403 => (403, -32000, "forbidden"),
        _ => (503, -32603, "auth_unavailable"),
    }
}

pub fn handle(
    config: &InboundConfig,
    authorization_headers: &[Vec<u8>],
    body: &[u8],
) -> (u16, Value) {
    let principal = match auth::authenticate_private(&config.policy_path, authorization_headers) {
        Ok(p) => p,
        Err(e) => return error(&Value::Null, auth_error(e)),
    };
    if let Err(e) = principal.mailbox(&config.mailbox) {
        return error(&Value::Null, auth_error(e));
    }
    if body.len() > MAX_WIRE_BYTES {
        return error(&Value::Null, (413, -32602, "request_too_large"));
    }
    let Ok(request) = serde_json::from_slice::<Value>(body) else {
        return error(&Value::Null, (400, -32700, "parse_error"));
    };
    let id = &request["id"];
    if request["jsonrpc"] != "2.0"
        || !request["method"].is_string()
        || !(id.is_number() || id.is_string() || id.is_null())
    {
        return error(&Value::Null, (400, -32600, "invalid_request"));
    }
    let op = match request["method"].as_str() {
        Some("message/send") => Operation::Send,
        Some("tasks/get") => Operation::Read,
        _ => return error(id, (200, -32601, "method_not_found")),
    };
    if let Err(e) = principal.operation(op) {
        return error(id, auth_error(e));
    }
    let params = &request["params"];
    let result = if op == Operation::Send {
        if let Err(e) = principal.target(&config.mailbox) {
            return error(id, auth_error(e));
        }
        if params
            .pointer("/configuration/pushNotificationConfig")
            .is_some()
            || params.get("pushNotificationConfig").is_some()
            || request.get("pushNotificationConfig").is_some()
        {
            return error(id, (200, -32602, "push_notifications_unsupported"));
        }
        send(config, principal.id, &params["message"])
    } else {
        get(config, &principal.id, params)
    };
    match result {
        Ok(task) => (200, json!({"jsonrpc":"2.0","id":id,"result":task})),
        Err(e) => error(id, e),
    }
}

fn send(config: &InboundConfig, sender: String, message: &Value) -> Result<Value, Fault> {
    let parts = message["parts"].as_array().ok_or(INVALID)?;
    let mut body = String::new();
    for (i, part) in parts.iter().enumerate() {
        let fields = part.as_object().ok_or(INVALID)?;
        if fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "text" | "kind" | "metadata" | "mediaType" | "filename"
            )
        }) || fields.get("kind").is_some_and(|kind| kind != "text")
        {
            return Err(INVALID);
        }
        let text = part["text"].as_str().ok_or(INVALID)?;
        if i > 0 {
            body.push('\n');
        }
        if body.len() + text.len() > MAX_BODY_BYTES {
            return Err(INVALID);
        }
        body.push_str(text);
    }
    if body.trim().is_empty() {
        return Err(INVALID);
    }
    let key = message
        .get("messageId")
        .map(|id| {
            id.as_str()
                .filter(|s| !s.trim().is_empty() && s.len() <= 128)
                .ok_or(INVALID)
        })
        .transpose()?;
    let envelope = Envelope {
        sender: sender.clone(),
        recipient: config.mailbox.clone(),
        body,
        correlation_id: None,
        in_reply_to: None,
        idempotency_key: key.map(str::to_owned),
    };
    let mut queue = Queue::open_existing(&config.queue_path).map_err(|_| INTERNAL)?;
    let reader = Connection::open_with_flags(&config.queue_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| INTERNAL)?;
    // send_checked repeats this check under its IMMEDIATE writer transaction.
    // The reader sees committed rows, excluding this transaction's own insert.
    let sent = queue
        .send_checked(envelope, || {
            let allowed: bool = reader.query_row(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE sender=?1 AND recipient=?2 AND idempotency_key=?3)
                 OR (SELECT count(*) FROM (SELECT 1 FROM messages WHERE recipient=?2
                     AND acknowledged_at_ms IS NULL AND dead_lettered_at_ms IS NULL LIMIT ?4)) < ?4",
                params![sender, config.mailbox, key, config.max_pending_per_mailbox],
                |row| row.get(0),
            )?;
            if allowed {
                Ok(())
            } else {
                Err(Error::Invalid(FULL))
            }
        })
        .map_err(|error| match error {
            Error::Invalid(FULL) => (429, -32002, FULL),
            Error::Conflict => (409, -32602, "message_id_conflict"),
            _ => INTERNAL,
        })?;
    Ok(submitted(&sent.message.id))
}

fn submitted(id: &str) -> Value {
    json!({"id":id,"status":{"state":"submitted"}})
}

fn get(config: &InboundConfig, caller: &str, params: &Value) -> Result<Value, Fault> {
    let id = params["id"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 128)
        .ok_or(INVALID)?;
    let queue = Queue::open_existing(&config.queue_path).map_err(|_| INTERNAL)?;
    let original = queue
        .observe_ordinary(id, &config.mailbox)
        .map_err(|e| match e {
            Error::NotFound => (200, -32001, "task_not_found"),
            _ => INTERNAL,
        })?;
    if original.envelope.in_reply_to.is_some() || original.envelope.sender != caller {
        return Err((200, -32001, "task_not_found"));
    }
    let reader = Connection::open_with_flags(&config.queue_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| INTERNAL)?;
    let reply_id: Option<String> = reader
        .query_row(
            "SELECT r.id FROM messages r JOIN messages m ON m.id=r.in_reply_to
         WHERE m.id=?1 AND m.recipient=?2
         AND r.sender=m.recipient AND r.recipient=m.sender
         AND r.correlation_id=COALESCE(m.correlation_id,m.id)
         AND NOT EXISTS(SELECT 1 FROM rpc_requests WHERE message_id=r.id) LIMIT 1",
            params![id, config.mailbox],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| INTERNAL)?;
    if let Some(reply_id) = reply_id {
        let reply = queue
            .observe_ordinary(&reply_id, &original.envelope.sender)
            .map_err(|_| INTERNAL)?;
        Ok(
            json!({"id":id,"status":{"state":"completed"},"artifacts":[{"parts":[{"kind":"text","text":reply.envelope.body}]}]}),
        )
    } else if queue
        .is_dead_lettered(id, &config.mailbox)
        .map_err(|_| INTERNAL)?
    {
        Ok(json!({"id":id,"status":{"state":"failed"}}))
    } else {
        Ok(submitted(id))
    }
}
