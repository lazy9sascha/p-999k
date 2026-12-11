use super::{HubRoutes, HubState, ReceiverProfile, RouteHandler, handle_hub_connection};
use radio999k::{Delivery, Message, Queue, SendResult, hub_http};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, io, net::TcpListener, os::unix::fs::PermissionsExt, thread, time::Duration};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const ASK: &str = "demo-asker";
const PEER: &str = "demo-peer";
const QUESTION: &str = "Which checklist should we use?";
const ANSWER: &str = "Use the local release checklist.";

fn sha256(input: &str) -> String {
    Sha256::digest(input)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn exchange(port: u16, sender: &str, peer: &str) -> Result<(String, String)> {
    let post = |route, token, body: Value| -> Result<Value> {
        let (status, result) = hub_http::post(port, route, token, &body)?;
        if status != 200 {
            return Err(format!("Demo {route} returned HTTP {status}").into());
        }
        Ok(result)
    };
    let sent: SendResult = serde_json::from_value(post(
        "/messages/send",
        sender,
        json!({"sender":ASK,"recipient":PEER,"body":QUESTION}),
    )?)?;
    let receive = |action| {
        post(
            "/receiver",
            peer,
            json!({"recipient":PEER,"session_id":"demo","profile_id":"demo","action":action}),
        )
    };
    let delivery: Delivery =
        serde_json::from_value(receive(json!({"operation":"claim","lease_seconds":30}))?)?;
    let id = sent.message.id;
    if delivery.message.id != id {
        return Err("Unexpected leased message".into());
    }
    let receipt = delivery.receipt;
    let digest = |body: &str| sha256(&json!(body).to_string());
    let mut record = receive(
        json!({"operation":"begin","message_id":id,"receipt":receipt,"payload_digest":digest(QUESTION)}),
    )?;
    record["admission_id"] = json!("demo-run");
    record["stage"] = json!("admitted");
    record = receive(json!({"operation":"update","receipt":receipt,"record":record}))?;
    record["stage"] = json!("model_completed");
    record["answer_digest"] = json!(digest(ANSWER));
    receive(json!({"operation":"update","receipt":receipt,"record":record}))?;
    let reply: Message = serde_json::from_value(receive(
        json!({"operation":"complete","message_id":id,"receipt":receipt,"body":ANSWER}),
    )?)?;
    Ok((id, reply.id))
}

pub(crate) fn run(json_output: bool) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let home = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let db = home.path().join("queue.sqlite3");
    drop(Queue::open(&db)?);
    let policy = home.path().join("policy.json");
    let registration = home.path().join("registration.json");
    let sender = uuid::Uuid::new_v4().to_string();
    let peer = uuid::Uuid::new_v4().to_string();
    let principal = |id, token: &str, ops, targets| {
        json!({
            "id": id, "token_sha256": sha256(token), "operations": ops,
            "send_to": targets, "mailboxes": [id], "revoked": false
        })
    };
    let principals = [
        principal(ASK, &sender, json!(["send"]), json!([PEER])),
        principal(PEER, &peer, json!(["receive", "reply"]), json!([])),
    ];
    fs::write(&policy, json!({"principals": principals}).to_string())?;
    fs::write(
        &registration,
        json!({(ASK):{"mailbox":ASK,"revoked":false},(PEER):{"mailbox":PEER,"revoked":false}})
            .to_string(),
    )?;
    for path in [&db, &policy, &registration] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    let mut routes = HubRoutes::default();
    routes.mount_generic(policy.clone())?;
    let receiver = ReceiverProfile::new(&db, policy, registration).map_err(|(_, reason)| reason)?;
    routes.mount(
        "/receiver",
        super::MAX_BODY,
        RouteHandler::Receiver(receiver),
    )?;
    let state = HubState {
        db: db.clone(),
        routes,
        deadline: None,
    };
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    listener.set_nonblocking(true)?;
    let address = listener.local_addr()?;
    let (id, reply) = thread::scope(|scope| -> Result<_> {
        let client = scope.spawn(|| exchange(address.port(), &sender, &peer));
        while !client.is_finished() {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false)?;
                    handle_hub_connection(stream, &address.to_string(), &state);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2))
                }
                Err(e) => return Err(e.into()),
            }
        }
        client.join().map_err(|_| "Demo client stopped")?
    })
    .map_err(|e| io::Error::other(e.to_string()))?;
    drop(listener);
    drop(state);
    let trace = Queue::trace_message(&db, &id)?.ok_or("Missing original question")?;
    if trace.state != "answered_and_acked"
        || trace.linked_replies.len() != 1
        || trace.linked_replies[0].id != reply
        || Queue::open_existing(&db)?
            .receive(PEER, Duration::from_secs(30))?
            .is_some()
    {
        return Err("Restart verification failed".into());
    }
    home.close()?;
    if json_output {
        println!(
            "{}",
            json!({"message_id":id,"reply_id":reply,"atomic_ack":true,"restart_verified":true,"next_step":"docs/quickstart.md"})
        );
    } else {
        println!(
            "Sent to demo-peer: {id}\nLinked reply: {reply}\nAtomic ACK confirmed.\nRestart verified: reply persisted and question was not redelivered.\nNext: run 999k init --orca or 999k quickstart"
        );
    }
    Ok(())
}
