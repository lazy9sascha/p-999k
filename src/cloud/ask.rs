//! Direct request/reply through the hub's authenticated, peer-scoped MCP client.
use crate::orca_onboard::{CLI_SENDER as SENDER, LEGACY_SENDER};
use crate::{cloud_setup, orca_onboard, stdio_mcp};
use p_999k::{
    MAX_REQUEST_WRITE_BYTES, Queue, mailbox_generation,
    mailbox_tools::common_ordinary_body_is_valid,
    old_names::{self, file},
};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::mpsc,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, &'static str>;

/// The time between two tries when the hub has no room for the wait.
const RETRY_INTERVAL: Duration = Duration::from_millis(250);

#[derive(clap::Args)]
pub struct Options {
    #[arg(long)]
    home: Option<PathBuf>,
    #[arg(long, value_parser = clap::builder::PossibleValuesParser::new(orca_onboard::PEERS.map(|(id, _)| id)))]
    peer: String,
    /// Reuse this key and the same body to retry a send.
    #[arg(long, required_unless_present = "original_id")]
    request_key: Option<String>,
    /// Read UTF-8 text from a file or from stdin (-).
    #[arg(long, required_unless_present = "original_id")]
    body_file: Option<PathBuf>,
    /// Resume without sending another request.
    #[arg(long, conflicts_with_all = ["request_key", "body_file"])]
    original_id: Option<String>,
    /// Total wait time in seconds. Zero checks once.
    #[arg(long, default_value_t = 180)]
    timeout_secs: u64,
}

fn read_body(path: &Path) -> Result<String> {
    let input: Box<dyn Read> = if path == Path::new("-") {
        Box::new(io::stdin().lock())
    } else {
        Box::new(File::open(path).map_err(|_| "body_file_unavailable")?)
    };
    let mut body = String::new();
    input
        .take(MAX_REQUEST_WRITE_BYTES as u64 + 1)
        .read_to_string(&mut body)
        .map_err(|_| "invalid_body")?;
    if !common_ordinary_body_is_valid(&body) {
        return Err("invalid_body");
    }
    Ok(body)
}

/// A home without its queue file has no stored row to compare with.
fn local_queue(home: &Path) -> Result<Option<PathBuf>> {
    let path = file(home, old_names::QUEUE);
    match path.symlink_metadata() {
        Ok(_) => Ok(Some(path)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err("queue_read_unavailable"),
    }
}

/// Whether a send must stop for reconciliation. `ask` and the Orca relay used
/// codex-cloud before, so codex-cloud may already have sent this exact request
/// and a new sender would send it twice. A request that `sender` already
/// stored under this key is its own retry and continues. A codex-cloud row
/// with another body is another request. This reads the local queue only and
/// uses no codex-cloud authority.
pub(crate) fn legacy_may_have_sent(
    home: &Path,
    sender: &str,
    peer: &str,
    key: &str,
    body: &str,
) -> Result<bool> {
    let Some(path) = local_queue(home)? else {
        return Ok(false);
    };
    let read = || -> rusqlite::Result<bool> {
        let connection = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        connection.busy_timeout(Duration::from_secs(5))?;
        mailbox_generation::scope_connection(&connection)?;
        // Only an active mailbox pair can retry its own key.
        let own: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages
                 WHERE sender=?1 AND recipient=?2 AND idempotency_key=?3)",
            [sender, peer, key],
            |row| row.get(0),
        )?;
        if own {
            return Ok(false);
        }
        mailbox_generation::historical_send_exists(&connection, LEGACY_SENDER, peer, key, body)
    };
    read().map_err(|_| "queue_read_unavailable")
}

/// Refuse to resume an original that this command did not send to this peer.
/// Returns whether the stored row proves the sender.
fn verify_original(home: &Path, peer: &str, id: &str) -> Result<bool> {
    let Some(path) = local_queue(home)? else {
        // The hub still returns only replies addressed to this sender.
        return Ok(false);
    };
    let trace = Queue::trace_message(&path, id)
        .map_err(|_| "queue_read_unavailable")?
        .ok_or("original_not_found")?;
    if trace.sender != SENDER {
        return Err("original_sender_mismatch");
    }
    if trace.recipient != peer {
        return Err("original_peer_mismatch");
    }
    Ok(true)
}

fn valid_original(id: &str) -> bool {
    !id.trim().is_empty() && id.len() <= 128
}

/// `sender` is set only when a stored or received envelope proves it.
fn exchange(
    options: &Options,
    original: &mut Option<String>,
    sender: &mut Option<&'static str>,
) -> Result<Option<Answer>> {
    let home = cloud_setup::require_home(&cloud_setup::resolve_home(options.home.clone()))
        .map_err(|_| "home_unavailable")?;
    if let Some(id) = original.as_deref() {
        if !valid_original(id) {
            return Err("invalid_original_id");
        }
        if verify_original(&home, &options.peer, id)? {
            *sender = Some(SENDER);
        }
    }
    let bearer = orca_onboard::resolve_bearer_file(&home, SENDER)
        .map_err(|_| "sender_credential_unavailable")?;
    let peer = options.peer.clone();
    let stored = home.clone();
    let call = move |tool: &str, args| {
        stdio_mcp::orca_call(&home, SENDER, &bearer, Some(&peer), tool, args)
    };
    if original.is_none() {
        let key = options
            .request_key
            .as_deref()
            .filter(|key| !key.trim().is_empty() && key.len() <= 128)
            .ok_or("invalid_request_key")?;
        let body = read_body(options.body_file.as_deref().ok_or("missing_body_file")?)?;
        if legacy_may_have_sent(&stored, SENDER, &options.peer, key, &body)? {
            return Err("legacy_request_needs_reconciliation");
        }
        let receipt = call(
            "p-999k_send",
            json!({
                "recipient":options.peer, "idempotency_key":key, "body":body
            }),
        )
        .map_err(|err| match err.kind() {
            io::ErrorKind::AlreadyExists => "request_key_conflict",
            _ => "send_failed",
        })?;
        match receipt["message"]["envelope"]["sender"].as_str() {
            Some(SENDER) => *sender = Some(SENDER),
            Some(_) => return Err("sender_mismatch"),
            None => {}
        }
        *original = receipt["message"]["id"]
            .as_str()
            .or(receipt["message_id"].as_str())
            .map(str::to_owned);
    }
    let id = original
        .clone()
        .filter(|id| valid_original(id))
        .ok_or("invalid_original_id")?;
    let timeout = Duration::from_secs(options.timeout_secs);
    let answer = wait(timeout, move |timeout_ms| {
        call(
            "p-999k_wait",
            json!({"in_reply_to":id, "timeout_ms":timeout_ms}),
        )
    })?;
    if answer.is_some() {
        // The scoped wait matched the reply's recipient to this sender.
        *sender = Some(SENDER);
    }
    Ok(answer)
}

struct Answer {
    body: String,
    responder: String,
}

/// Fixed next steps for refusals that a retry cannot fix.
fn action(error: &str) -> Option<&'static str> {
    match error {
        "sender_credential_unavailable" => Some(
            "Set up the project-cli mailbox on this hub. No other mailbox is used in its place.",
        ),
        "legacy_request_needs_reconciliation" => Some(
            "codex-cloud already stored this request and may have sent it. It was not sent again. Read its answer with the codex-cloud mailbox. Use a new request key only for a separate request.",
        ),
        "original_sender_mismatch" => Some(
            "Another mailbox sent this original. Wait for its answer with that mailbox. Nothing was sent.",
        ),
        "original_peer_mismatch" => Some("Pass the peer that this original was sent to."),
        "original_not_found" => Some("Check the original ID and the hub home."),
        _ => None,
    }
}

// The socket's own timeouts cover initialization and transport separately.
// Bound the whole read-only wait, including a stalled hub. A zero timeout
// explicitly requests a single poll. Sending is never raced against a timer.
fn wait(
    timeout: Duration,
    poll: impl Fn(u64) -> io::Result<Value> + Send + 'static,
) -> Result<Option<Answer>> {
    let start = Instant::now();
    let remaining = move || timeout.saturating_sub(start.elapsed());
    let observe = move || loop {
        let timeout_ms = remaining().as_millis().min(10_000) as u64;
        let observed = match poll(timeout_ms) {
            Ok(observed) => observed,
            // The hub is busy or it did not complete the check. That is not an answer and not
            // a refusal, so the question stays pending.
            Err(error) if error.kind() == io::ErrorKind::ResourceBusy => {
                std::thread::sleep(remaining().min(RETRY_INTERVAL));
                if remaining().is_zero() {
                    return Ok(None);
                }
                continue;
            }
            Err(_) => return Err("wait_failed"),
        };
        // Scope::exchange only returns messages matching peer, sender and original.
        if !observed["message"].is_null() {
            let envelope = &observed["message"]["envelope"];
            return match (envelope["body"].as_str(), envelope["sender"].as_str()) {
                (Some(body), Some(responder)) => Ok(Some(Answer {
                    body: body.to_owned(),
                    responder: responder.to_owned(),
                })),
                _ => Err("invalid_answer"),
            };
        }
        // A filtered reply can return immediately. Avoid spinning on it.
        std::thread::sleep(remaining().min(Duration::from_millis(50)));
        if remaining().is_zero() {
            return Ok(None);
        }
    };
    if timeout.is_zero() {
        return observe();
    }
    let (tx, rx) = mpsc::channel();
    std::thread::Builder::new()
        .spawn(move || {
            let _ = tx.send(observe());
        })
        .map_err(|_| "wait_failed")?;
    match rx.recv_timeout(remaining()) {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Timeout) => Ok(None),
        Err(mpsc::RecvTimeoutError::Disconnected) => Err("wait_failed"),
    }
}

pub fn run(options: &Options) -> i32 {
    let mut original = options.original_id.clone();
    let mut sender = None;
    let (code, mut output) = match exchange(options, &mut original, &mut sender) {
        Ok(Some(answer)) => (
            0,
            json!({"state":"answered", "body":answer.body, "responder":answer.responder}),
        ),
        Ok(None) => (2, json!({"state":"pending"})),
        Err(error) => {
            let mut output = json!({"state":"error", "error":error});
            if let Some(action) = action(error) {
                output["action"] = json!(action);
            }
            (1, output)
        }
    };
    output["peer"] = json!(options.peer);
    output["original_id"] = Value::from(original);
    if let Some(sender) = sender {
        output["sender"] = json!(sender);
    }
    println!("{output}");
    code
}

#[cfg(test)]
mod tests {
    use super::*;
    use p_999k::{Envelope, mailbox_generation as generation};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    /// Run a wait whose first `busy` polls find no room. The later ones find the answer.
    fn busy_first(timeout: Duration, busy: usize) -> (Result<Option<Answer>>, usize) {
        let polls = Arc::new(AtomicUsize::new(0));
        let counted = polls.clone();
        let result = wait(timeout, move |_| {
            if counted.fetch_add(1, Ordering::SeqCst) < busy {
                Err(io::ErrorKind::ResourceBusy.into())
            } else {
                Ok(json!({"message":{"envelope":{"body":"answer","sender":"dot"}}}))
            }
        });
        (result, polls.load(Ordering::SeqCst))
    }

    #[test]
    fn a_busy_hub_does_not_end_the_wait() {
        let (result, polls) = busy_first(Duration::from_secs(20), 2);
        let answer = result.unwrap().unwrap();
        assert_eq!((answer.body.as_str(), polls), ("answer", 3));
        assert_eq!(answer.responder, "dot");
    }

    #[test]
    fn a_hub_that_stays_busy_gives_the_pending_result_at_the_deadline() {
        let started = Instant::now();
        let (result, polls) = busy_first(Duration::from_millis(900), usize::MAX);
        assert!(result.unwrap().is_none());
        assert!((900..2000).contains(&started.elapsed().as_millis()));
        // It waits between the tries.
        assert!((2..=4).contains(&polls), "{polls}");
    }

    #[test]
    fn a_single_check_of_a_busy_hub_does_not_try_again() {
        let (result, polls) = busy_first(Duration::ZERO, usize::MAX);
        assert!(result.unwrap().is_none());
        assert_eq!(polls, 1);
    }

    #[test]
    fn another_error_ends_the_wait_without_its_text() {
        for timeout in [Duration::ZERO, Duration::from_secs(20)] {
            let refused = wait(timeout, |_| Err(io::Error::other("text of the hub")));
            assert_eq!(refused.err(), Some("wait_failed"));
        }
    }

    fn send(path: &Path, sender: &str) {
        Queue::open(path)
            .unwrap()
            .send(Envelope {
                sender: sender.into(),
                recipient: "dot".into(),
                body: "question".into(),
                idempotency_key: Some("key".into()),
                correlation_id: None,
                in_reply_to: None,
            })
            .unwrap();
    }

    #[test]
    fn legacy_send_survives_mailbox_replacement() {
        for version in [p_999k::SCHEMA_VERSION, old_names::OLD_SCHEMA_VERSION] {
            for replaced in [&[LEGACY_SENDER][..], &["dot"], &[LEGACY_SENDER, "dot"]] {
                let dir = tempfile::tempdir().unwrap();
                let home = dir.path().canonicalize().unwrap();
                let path = file(&home, old_names::QUEUE);
                Queue::open(&path).unwrap();
                generation::convert(&path, version).unwrap();
                let check =
                    |peer, key, body| legacy_may_have_sent(&home, SENDER, peer, key, body).unwrap();
                for name in replaced {
                    generation::retire(&path, name).unwrap();
                    generation::reactivate(&path, name).unwrap();
                }
                send(&path, "other");
                assert!(!check("dot", "key", "question"));
                send(&path, LEGACY_SENDER);
                for name in replaced {
                    generation::retire(&path, name).unwrap();
                }
                assert!(check("dot", "key", "question"), "{version} {replaced:?}");
                assert!(!check("dot", "key", "question "));
                assert!(!check("dot", "other", "question"));
                assert!(!check("muse", "key", "question"));

                for name in replaced {
                    generation::reactivate(&path, name).unwrap();
                }
                assert!(check("dot", "key", "question"));
                send(&path, SENDER);
                assert!(!check("dot", "key", "question"));
                generation::retire(&path, SENDER).unwrap();
                assert!(check("dot", "key", "question"));
            }
        }
    }

    #[test]
    fn legacy_send_without_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        let path = file(&home, old_names::QUEUE);
        send(&path, LEGACY_SENDER);
        Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TABLE p999k_mailbox_generations")
            .unwrap();
        assert!(legacy_may_have_sent(&home, SENDER, "dot", "key", "question").unwrap());
        assert!(!legacy_may_have_sent(&home, SENDER, "dot", "key", "other").unwrap());
    }
}
