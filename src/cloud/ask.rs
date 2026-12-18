//! Direct request/reply through the hub's authenticated, peer-scoped MCP client.
use crate::{cloud_setup, orca_onboard, stdio_mcp};
use radio999k::{MAX_ORDINARY_REQUEST_BYTES, mailbox_tools::common_ordinary_body_is_valid};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::mpsc,
    time::{Duration, Instant},
};

const SENDER: &str = "codex-cloud";
type Result<T> = std::result::Result<T, &'static str>;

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
        .take(MAX_ORDINARY_REQUEST_BYTES as u64 + 1)
        .read_to_string(&mut body)
        .map_err(|_| "invalid_body")?;
    if !common_ordinary_body_is_valid(&body) {
        return Err("invalid_body");
    }
    Ok(body)
}

fn exchange(options: &Options, original: &mut Option<String>) -> Result<Option<String>> {
    let home = cloud_setup::require_home(&cloud_setup::resolve_home(options.home.clone()))
        .map_err(|_| "home_unavailable")?;
    let bearer = orca_onboard::resolve_bearer_file(&home, SENDER)
        .map_err(|_| "sender_credential_unavailable")?;
    let peer = options.peer.clone();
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
        *original = receipt["message"]["id"]
            .as_str()
            .or(receipt["message_id"].as_str())
            .map(str::to_owned);
    }
    let id = original
        .clone()
        .filter(|id| !id.trim().is_empty() && id.len() <= 128)
        .ok_or("invalid_original_id")?;
    let timeout = Duration::from_secs(options.timeout_secs);
    wait(timeout, move |timeout_ms| {
        call(
            "p-999k_wait",
            json!({"in_reply_to":id, "timeout_ms":timeout_ms}),
        )
    })
}

// The socket's own timeouts cover initialization and transport separately.
// Bound the whole read-only wait, including a stalled hub. A zero timeout
// explicitly requests a single poll. Sending is never raced against a timer.
fn wait(
    timeout: Duration,
    poll: impl Fn(u64) -> io::Result<Value> + Send + 'static,
) -> Result<Option<String>> {
    let start = Instant::now();
    let remaining = move || timeout.saturating_sub(start.elapsed());
    let observe = move || loop {
        let timeout_ms = remaining().as_millis().min(10_000) as u64;
        let observed = poll(timeout_ms).map_err(|_| "wait_failed")?;
        // Scope::exchange only returns messages matching peer, sender and original.
        if !observed["message"].is_null() {
            return observed["message"]["envelope"]["body"]
                .as_str()
                .map(|body| Some(body.to_owned()))
                .ok_or("invalid_answer");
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
    let (code, mut output) = match exchange(options, &mut original) {
        Ok(Some(body)) => (0, json!({"state":"answered", "body":body})),
        Ok(None) => (2, json!({"state":"pending"})),
        Err(error) => (1, json!({"state":"error", "error":error})),
    };
    output["peer"] = json!(options.peer);
    output["original_id"] = Value::from(original);
    println!("{output}");
    code
}
