use super::{Fault, auth, transport::Input};
use crate::mcp_sdk;
use p_999k::{
    grok_mailbox,
    mailbox_engine::{self as engine, Authority, Operation},
    mailbox_tools::registered_mailbox_tools,
    mailbox_waits::WaitRooms,
    mcp_request::{Context, accepted_cancellation, check_streamable_mailbox_body},
};
use rmcp::{
    ErrorData,
    model::{ErrorCode, RequestId},
};
use std::{
    collections::HashMap,
    io,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

mod policy;
pub(crate) use policy::validate_grok_setup_policy;

// Grok-bot is a separate authenticated profile of the existing loopback transport.
// This path never creates a queue, emits Events, starts a model, or uses dot ACLs.
const GROK_PROCESSING_BUDGET: Duration = Duration::from_secs(15);

pub(super) struct GrokState {
    db: PathBuf,
    policy: PathBuf,
    deadline: Option<Instant>,
    waits: Arc<WaitRooms>,
    active: Mutex<HashMap<RequestId, Arc<AtomicBool>>>,
}
struct ActiveGrokRequest<'a> {
    state: &'a GrokState,
    key: RequestId,
    cancelled: Arc<AtomicBool>,
}
impl Drop for ActiveGrokRequest<'_> {
    fn drop(&mut self) {
        if let Ok(mut active) = self.state.active.lock() {
            active.remove(&self.key);
        }
    }
}
impl GrokState {
    pub(super) fn validate_pairing_registration(
        &self,
        authorization: &[Vec<u8>],
    ) -> Result<(), Fault> {
        let principal = policy::authenticate_grok(&self.policy, authorization)?;
        let path = principal
            .registration_path()
            .ok_or((503, "registration_unavailable"))?;
        p_999k::registration::validate_registration(
            std::path::Path::new(path),
            "grok-bot",
            "grok-bot",
        )
    }
    pub(super) fn new(
        db: PathBuf,
        policy: PathBuf,
        deadline: Option<Instant>,
        waits: Arc<WaitRooms>,
    ) -> Self {
        Self {
            db,
            policy,
            deadline,
            waits,
            active: Mutex::new(HashMap::new()),
        }
    }

    fn begin(&self, key: RequestId) -> Result<ActiveGrokRequest<'_>, Fault> {
        let mut active = self
            .active
            .lock()
            .map_err(|_| (503, "request_state_unavailable"))?;
        if active.contains_key(&key) || active.len() >= super::MAX_HTTP_CONNECTION_WORKERS {
            return Err((409, "request_already_active"));
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        active.insert(key.clone(), cancelled.clone());
        Ok(ActiveGrokRequest {
            state: self,
            key,
            cancelled,
        })
    }
}

/// The adapter of one tool call.
struct GrokRoute<'a> {
    state: &'a GrokState,
    authorization: &'a [Vec<u8>],
    active: &'a ActiveGrokRequest<'a>,
    deadline: Instant,
    /// The connection of the request. A client can close it and send no notification.
    context: &'a Context<'a>,
}
impl engine::Adapter for GrokRoute<'_> {
    /// Load the policy and the registration at each check, not one time for each request.
    fn authorize(&self, operations: &[Operation]) -> Result<Authority, Fault> {
        let principal = policy::authenticate_grok(&self.state.policy, self.authorization)?;
        let mut peers = Vec::new();
        for (index, operation) in operations.iter().enumerate() {
            let operation = match operation {
                Operation::Read => policy::GrokOperation::Read,
                Operation::Wait => policy::GrokOperation::Wait,
                Operation::Reply => policy::GrokOperation::Reply,
                Operation::Send => policy::GrokOperation::Send,
            };
            if index == 0 {
                peers = principal.scope(operation)?.allowed_senders;
            } else {
                principal.require_operation(operation)?;
            }
        }
        Ok(Authority {
            mailbox: "grok-bot".into(),
            read_peers: peers.clone(),
            send_peers: peers,
        })
    }
    fn check_open(&self) -> Result<(), Fault> {
        let now = Instant::now();
        if self.active.cancelled.load(Ordering::Acquire)
            || self.context.cancelled()
            || now >= self.deadline
            || self.state.deadline.is_some_and(|end| now >= end)
        {
            return Err((499, "request_cancelled"));
        }
        Ok(())
    }
    fn waits(&self) -> &WaitRooms {
        &self.state.waits
    }
}

pub(super) fn dispatch_grok(
    state: &GrokState,
    authority: &str,
    input: &Input,
    body: &[u8],
    (max_body, context): (usize, &Context<'_>),
) -> Result<http::Response<Vec<u8>>, Fault> {
    let authorization = &input.authorization;
    policy::authenticate_grok(&state.policy, authorization)?;
    let now = Instant::now();
    let budget = now + GROK_PROCESSING_BUDGET;
    let deadline = state.deadline.map_or(budget, |end| end.min(budget));
    if now >= deadline {
        return Err((499, "request_cancelled"));
    }
    check_streamable_mailbox_body(body)?;
    let request = mcp_sdk::streamable_request(&input.path, &input.sdk_headers, body)?;
    let mut active = None;
    let response = mcp_sdk::dispatch_streamable(
        "999k-grok-bot",
        registered_mailbox_tools("Grok Bot", "grok-bot"),
        request,
        authority,
        (max_body, deadline),
        |id, name, arguments| {
            // Retain the same guard through all preflight and fan-out calls.
            let active = match &active {
                Some(active) => active,
                None => active.insert(state.begin(id.clone())?),
            };
            let route = GrokRoute {
                state,
                authorization,
                active,
                deadline,
                context,
            };
            engine::call(
                &route,
                &grok_mailbox::profile(),
                &state.db,
                deadline,
                name,
                arguments,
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
    if let Some(key) = accepted_cancellation(response.status(), body)? {
        let active = state
            .active
            .lock()
            .map_err(|_| (503, "request_state_unavailable"))?;
        if let Some(cancelled) = active.get(&key) {
            cancelled.store(true, Ordering::Release);
        }
        // Best effort only. A completion that already committed is not rolled back.
    }
    Ok(response)
}

/// Read-only readiness. A policy file is configuration, not permission to create credentials.
pub fn check_grok(db: &std::path::Path, policy: &std::path::Path) -> io::Result<bool> {
    auth::require_private_queue(db).map_err(|_| io::Error::other("private database required"))?;
    policy::validate_grok(policy)
        .map_err(|(_, reason)| auth::local_policy_error(reason, "invalid Cloud Grok Bot policy"))?;
    grok_mailbox::is_prepared(db)
        .map_err(|_| io::Error::other("Cloud Grok Bot storage unavailable"))
}

/// Read scope for the wake notifier, with Wait as the fallback.
pub(super) fn observation_scope(path: &std::path::Path) -> Result<grok_mailbox::GrokScope, Fault> {
    match policy::local_grok_scope(path, policy::GrokOperation::Read) {
        Err((403, "forbidden")) => policy::local_grok_scope(path, policy::GrokOperation::Wait),
        result => result,
    }
}

/// Explicit approved installation. Never called implicitly by check or serve.
pub fn prepare_grok(db: &std::path::Path, policy: &std::path::Path) -> io::Result<()> {
    auth::require_private_queue(db).map_err(|_| io::Error::other("private database required"))?;
    policy::local_grok_scope(policy, policy::GrokOperation::Reply).map_err(|(_, reason)| {
        auth::local_policy_error(reason, "Cloud Grok Bot preparation forbidden")
    })?;
    grok_mailbox::prepare(db).map_err(|_| io::Error::other("Cloud Grok Bot preparation failed"))
}
#[cfg(all(test, unix))]
mod grok_authority_tests {
    use super::super::tests::revoke_during_a_reply;
    use super::*;
    use p_999k::Queue;
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::{os::unix::fs::PermissionsExt, thread};
    fn private(path: &std::path::Path, value: &Value) {
        std::fs::write(path, value.to_string()).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    const ACCEPT: &str = "Accept: application/json, text/event-stream\r\n";
    fn post(
        state: &GrokState,
        token: &str,
        headers: &str,
        body: &[u8],
    ) -> Result<http::Response<Vec<u8>>, Fault> {
        let authority = "127.0.0.1:1234";
        let head = format!(
            "POST /grok/mcp HTTP/1.1\r\nHost: {authority}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{headers}\r\n",
            body.len()
        );
        let input = super::super::parse_head(head.as_bytes(), authority)?;
        let context = Context::new(Instant::now() + GROK_PROCESSING_BUDGET, &|| false);
        dispatch_grok(
            state,
            authority,
            &input,
            body,
            (
                p_999k::mailbox_catalog::by_adapter(p_999k::mailbox_catalog::Adapter::Grok)
                    .body_limit(super::super::MAX_HEADERS),
                &context,
            ),
        )
    }

    #[test]
    fn grok_wait_cancels_only_after_authenticated_sdk_acceptance() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let db = dir.path().join("queue.db");
        drop(Queue::open(&db).unwrap());
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
        grok_mailbox::prepare(&db).unwrap();
        let policy = dir.path().join("policy.json");
        let registry = dir.path().join("registration.json");
        private(
            &registry,
            &json!({
                "grok-bot":{"mailbox":"grok-bot","revoked":false},
                "hermes":{"mailbox":"hermes","revoked":false}
            }),
        );
        let hash = Sha256::digest(b"public-fixture")
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        private(
            &policy,
            &json!({"principal":"grok-bot","mailbox":"grok-bot","token_sha256":hash,
            "operations":["wait"],"enabled":true,"expires_at_ms":u64::MAX,"registration":registry}),
        );
        let state = GrokState::new(db, policy, None, Arc::default());
        let cancel =
            br#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"42"}}"#;
        let wait = br#"{"jsonrpc":"2.0","id":"42","method":"tools/call","params":{"name":"p-999k_wait","arguments":{"timeout_ms":10000}}}"#;
        let send = |token, headers, body| post(&state, token, headers, body);
        thread::scope(|scope| {
            let in_flight = scope.spawn(|| send("public-fixture", ACCEPT, wait));
            let until = Instant::now() + Duration::from_secs(3);
            while state.waits.active() == 0 {
                assert!(Instant::now() < until && !in_flight.is_finished());
                thread::sleep(Duration::from_millis(10));
            }

            assert_eq!(
                send("wrong", ACCEPT, cancel).unwrap_err(),
                (401, "unauthorized")
            );
            assert_eq!(
                send("public-fixture", "", cancel).unwrap().status(),
                http::StatusCode::NOT_ACCEPTABLE
            );
            let numeric = br#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":42}}"#;
            assert_eq!(
                send("public-fixture", ACCEPT, numeric).unwrap().status(),
                http::StatusCode::ACCEPTED
            );
            assert_eq!(
                send("public-fixture", ACCEPT, wait).unwrap_err(),
                (409, "request_already_active")
            );

            let accepted = send("public-fixture", ACCEPT, cancel).unwrap();
            assert_eq!(accepted.status(), http::StatusCode::ACCEPTED);
            assert!(accepted.body().is_empty());
            assert_eq!(
                in_flight.join().unwrap().unwrap_err(),
                (499, "request_cancelled")
            );
            assert_eq!(state.waits.active(), 0);
        });
    }

    #[test]
    fn central_authority_send_read_wait_and_revocation() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let db = dir.path().join("queue.db");
        let mut queue = Queue::open(&db).unwrap();
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
        grok_mailbox::prepare(&db).unwrap();
        let registry = dir.path().join("registration.json");
        let mut entries = json!({"grok-bot":{"mailbox":"grok-bot","revoked":false},"hermes":{"mailbox":"hermes","revoked":false}});
        private(&registry, &entries);
        let policy_path = dir.path().join("policy.json");
        let mut policy = json!({"principal":"grok-bot","mailbox":"grok-bot","token_sha256":Sha256::digest(b"public-fixture").iter().map(|b| format!("{b:02x}")).collect::<String>(),"operations":["read","wait","reply"],"enabled":true,"expires_at_ms":u64::MAX,"registration":registry});
        private(&policy_path, &policy);
        let state = GrokState {
            db: db.clone(),
            policy: policy_path.clone(),
            deadline: None,
            waits: Arc::default(),
            active: Mutex::new(HashMap::new()),
        };
        let active = state.begin(RequestId::String("test".into())).unwrap();
        let context = Context::new(Instant::now() + Duration::from_secs(120), &|| false);
        let auth = vec![b"Bearer public-fixture".to_vec()];
        let call = |name: &str, args: Value| {
            let deadline = Instant::now() + Duration::from_secs(10);
            let route = GrokRoute {
                state: &state,
                authorization: &auth,
                active: &active,
                deadline,
                context: &context,
            };
            let profile = grok_mailbox::profile();
            engine::call(&route, &profile, &db, deadline, name, args)
        };
        let rpc = |id: Value, method: &str, params: Value| {
            let request = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
            let response = post(
                &state,
                "public-fixture",
                ACCEPT,
                request.to_string().as_bytes(),
            )
            .unwrap();
            assert_eq!(response.status(), http::StatusCode::OK);
            let response: Value = serde_json::from_slice(response.body()).unwrap();
            assert_eq!(response["id"], id);
            response
        };
        let tool = |name: &str, arguments: Value| {
            rpc(
                json!(i64::MAX),
                "tools/call",
                json!({"name":name,"arguments":arguments}),
            )
        };
        let failed = |value: Value, reason: &str| {
            assert_eq!(value["result"]["isError"], true);
            assert!(value.get("error").is_none());
            let details: Value =
                serde_json::from_str(value["result"]["content"][0]["text"].as_str().unwrap())
                    .unwrap();
            assert_eq!(details["error"], reason);
        };
        assert_eq!(rpc(json!("ping"), "ping", json!({}))["result"], json!({}));
        assert_eq!(
            rpc(json!("unknown"), "unknown_method", json!({}))["error"]["code"],
            -32601
        );
        assert_eq!(tool("unknown_tool", json!({}))["error"]["code"], -32602);
        assert_eq!(
            tool("p-999k_read", json!({"message_id":8}))["error"]["code"],
            -32602
        );
        failed(
            tool("p-999k_read", json!({"message_id":"missing-fixture"})),
            "message_not_available",
        );
        let send = json!({"recipient":"hermes","body":"fixture","idempotency_key":"fixture-send"});
        failed(tool("p-999k_send", send.clone()), "forbidden");
        assert_eq!(call("p-999k_send", send.clone()), Err((403, "forbidden")));
        assert!(
            queue
                .receive("hermes", Duration::from_secs(1))
                .unwrap()
                .is_none()
        );
        policy["operations"] = json!(["wait"]);
        private(&policy_path, &policy);
        assert!(
            super::policy::local_grok_scope(&policy_path, super::policy::GrokOperation::Read)
                .is_err()
        );
        policy["operations"] = json!(["send", "read", "wait", "reply"]);
        private(&policy_path, &policy);
        assert!(call("p-999k_send", send.clone()).is_ok());
        failed(
            tool(
                "p-999k_send",
                json!({"recipient":"hermes,unknown,hermes","body":"fixture","idempotency_key":"multi"}),
            ),
            "subset_recipient_not_authorized",
        );
        active.cancelled.store(true, Ordering::Release);
        assert_eq!(
            call("p-999k_send", send.clone()),
            Err((499, "request_cancelled"))
        );
        active.cancelled.store(false, Ordering::Release);

        assert_eq!(
            call(
                "p-999k_send",
                json!({"recipient":"hermes","body":"x","idempotency_key":"fixture-invalid","correlation_id":3})
            ),
            Err((400, "invalid_fields"))
        );
        let envelope = |sender: &str, recipient: &str| p_999k::Envelope {
            sender: sender.into(),
            recipient: recipient.into(),
            body: "fixture".into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        };
        let id = queue
            .send(envelope("hermes", "grok-bot"))
            .unwrap()
            .message
            .id;
        assert!(call("p-999k_read", json!({"message_id":id})).is_ok());
        assert_eq!(
            call("p-999k_wait", json!({"timeout_ms":0})).unwrap()["message"]["id"],
            id
        );
        let unknown = queue
            .send(envelope("unknown", "grok-bot"))
            .unwrap()
            .message
            .id;
        assert!(call("p-999k_read", json!({"message_id":unknown})).is_err());
        let other = queue.send(envelope("hermes", "dot")).unwrap().message.id;
        assert!(call("p-999k_read", json!({"message_id":other})).is_err());
        let inbox = call("p-999k_inbox", json!({})).unwrap();
        let messages = inbox["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["id"], id);
        assert_eq!(messages[0]["recipient"], "grok-bot");
        assert!(messages[0].get("body").is_none());
        assert_eq!(inbox["metadata_only"], true);
        policy["operations"] = json!(["wait"]);
        private(&policy_path, &policy);
        assert_eq!(call("p-999k_inbox", json!({})), Err((403, "forbidden")));
        policy["operations"] = json!(["send", "read", "wait", "reply"]);
        private(&policy_path, &policy);
        let completion = call("p-999k_reply", json!({"message_id":id,"body":"reply"})).unwrap();
        assert_eq!(completion["state"], "replied");
        assert_eq!(completion["duplicate"], false);
        let replay = call("p-999k_reply", json!({"message_id":id,"body":"reply"})).unwrap();
        assert_eq!(replay["duplicate"], true);
        assert_eq!(replay["reply_id"], completion["reply_id"]);
        failed(
            tool(
                "p-999k_reply",
                json!({"message_id":id,"body":"different reply"}),
            ),
            "reply_conflict",
        );
        let replay = call("p-999k_reply", json!({"message_id":id,"body":"reply"})).unwrap();
        assert_eq!(replay["reply_id"], completion["reply_id"]);
        entries["hermes"]["revoked"] = json!(true);
        private(&registry, &entries);
        assert!(call("p-999k_read", json!({"message_id":id})).is_err());
        assert!(call("p-999k_send", send).is_err());
        assert!(call("p-999k_reply", json!({"message_id":id,"body":"reply"})).is_err());
        assert_eq!(
            call("p-999k_wait", json!({"timeout_ms":0})).unwrap()["state"],
            "timeout"
        );
        policy["enabled"] = json!(false);
        private(&policy_path, &policy);
        assert_eq!(
            call("p-999k_read", json!({"message_id":id})),
            Err((401, "unauthorized"))
        );
        policy["enabled"] = json!(true);
        policy["expires_at_ms"] = json!(0);
        private(&policy_path, &policy);
        assert_eq!(
            call(
                "p-999k_send",
                json!({"recipient":"hermes","body":"x","idempotency_key":"fixture-expired"})
            ),
            Err((401, "unauthorized"))
        );
        policy["expires_at_ms"] = json!(u64::MAX);
        private(&policy_path, &policy);
        std::fs::write(&registry, "invalid").unwrap();
        assert_eq!(
            call("p-999k_read", json!({"message_id":id})),
            Err((503, "auth_unavailable"))
        );
        std::fs::remove_file(&registry).unwrap();
        assert!(call("p-999k_wait", json!({"timeout_ms":0})).is_err());
    }

    #[test]
    fn a_peer_that_is_revoked_during_a_reply_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let db = dir.path().join("queue.db");
        drop(Queue::open(&db).unwrap());
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o600)).unwrap();
        grok_mailbox::prepare(&db).unwrap();
        let registry = dir.path().join("registration.json");
        let policy = dir.path().join("policy.json");
        let hash = Sha256::digest(b"public-fixture")
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        private(
            &policy,
            &json!({"principal":"grok-bot","mailbox":"grok-bot","token_sha256":hash,
            "operations":["reply"],"enabled":true,"expires_at_ms":u64::MAX,"registration":registry}),
        );
        let state = GrokState::new(db.clone(), policy, None, Arc::default());
        let active = state.begin(RequestId::String("revoked".into())).unwrap();
        let context = Context::new(Instant::now() + Duration::from_secs(120), &|| false);
        let authorization = [b"Bearer public-fixture".to_vec()];
        revoke_during_a_reply(
            &db,
            "grok-bot",
            &grok_mailbox::profile(),
            &|revoked| {
                private(
                    &registry,
                    &json!({
                        "grok-bot":{"mailbox":"grok-bot","revoked":false},
                        "hermes":{"mailbox":"hermes","revoked":revoked}
                    }),
                );
            },
            |deadline| GrokRoute {
                state: &state,
                authorization: &authorization,
                active: &active,
                deadline,
                context: &context,
            },
        );
    }
}
