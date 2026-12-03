//! Opt-in queue adapter. A transport must explicitly mount it and enforce its
//! Host/Origin policy and wire-size limit while receiving the request.

use crate::auth::{self, Operation};
use radio999k::{Envelope, Error, Queue};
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
        let local_http =
            url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"));
        if (url.scheme() != "https" && !local_http)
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
        "version":env!("CARGO_PKG_VERSION"),
        "supportedInterfaces":[{"url":config.public_url.as_str(),"protocolBinding":"JSONRPC","protocolVersion":"1.0"}],
        "capabilities":{"streaming":false,"pushNotifications":false},
        "defaultInputModes":["text/plain"], "defaultOutputModes":["text/plain"], "skills":[],
        "securitySchemes":{"bearer":{"httpAuthSecurityScheme":{"scheme":"bearer"}}},
        "securityRequirements":[{"schemes":{"bearer":{"list":[]}}}]})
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
        Some("SendMessage") => Operation::Send,
        Some("GetTask") => Operation::Read,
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
            return error(id, (200, -32003, "push_notifications_unsupported"));
        }
        send(config, principal.id, &params["message"]).map(|task| json!({"task":task}))
    } else {
        if let Err(e) = principal
            .mailbox(&config.mailbox)
            .or_else(|_| principal.target(&config.mailbox))
        {
            return error(id, auth_error(e));
        }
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
        if fields
            .keys()
            .any(|key| !matches!(key.as_str(), "text" | "metadata" | "mediaType" | "filename"))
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
        correlation_id: message["contextId"]
            .as_str()
            .filter(|s| !s.trim().is_empty() && s.len() <= 128)
            .map(str::to_owned),
        in_reply_to: None,
        idempotency_key: key.map(str::to_owned),
    };
    let mut queue = Queue::open_existing(&config.queue_path).map_err(|_| INTERNAL)?;
    let reader = Queue::open_existing(&config.queue_path).map_err(|_| INTERNAL)?;
    let sent = queue
        .send_checked(envelope, || {
            reader.check_pending_limit(
                &sender,
                &config.mailbox,
                key,
                config.max_pending_per_mailbox,
            )
        })
        .map_err(|error| match error {
            Error::Invalid(FULL) => (429, -32000, FULL),
            Error::Conflict => (409, -32602, "message_id_conflict"),
            _ => INTERNAL,
        })?;
    Ok(submitted(
        &sent.message.id,
        sent.message
            .envelope
            .correlation_id
            .as_deref()
            .unwrap_or(&sent.message.id),
    ))
}

fn submitted(id: &str, context: &str) -> Value {
    json!({"id":id,"contextId":context,"status":{"state":"TASK_STATE_SUBMITTED"}})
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
    let context = original.envelope.correlation_id.as_deref().unwrap_or(id);
    let reply_id = queue
        .acknowledged_reply_id(id, &config.mailbox)
        .map_err(|_| INTERNAL)?;
    if let Some(reply_id) = reply_id {
        let reply = queue
            .observe_ordinary(&reply_id, &original.envelope.sender)
            .map_err(|_| INTERNAL)?;
        Ok(
            json!({"id":id,"contextId":context,"status":{"state":"TASK_STATE_COMPLETED"},"artifacts":[{"artifactId":reply_id,"parts":[{"text":reply.envelope.body}]}]}),
        )
    } else if queue
        .is_dead_lettered(id, &config.mailbox)
        .map_err(|_| INTERNAL)?
    {
        Ok(json!({"id":id,"contextId":context,"status":{"state":"TASK_STATE_FAILED"}}))
    } else {
        Ok(submitted(id, context))
    }
}
