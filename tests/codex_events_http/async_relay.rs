//! Scoped Orca relay integration checks. Uses only temporary state and a fake CLI.
use super::{ChildGuard, wait_for_hub};
use radio999k::private_file::replace_private;
use radio999k::{Envelope, Queue};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{ChildStdin, Command, Stdio},
    time::Duration,
};
use tempfile::TempDir;

const PEER: &str = "grok-bot";
const QUESTION_ID: &str = "msg_0123456789ab";
const QUESTION: &str = "  plan first — review this\r\nsecond line  \n";
const ANSWER: &str = "synthetic exact answer — 🕊\nsecond line\n";
const TOKEN: &str = "ask-fixture";

struct Harness {
    home: TempDir,
    queue: Queue,
    fake: PathBuf,
    _child: ChildGuard,
}

impl Harness {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let db = home.path().join("queue.db");
        let queue = Queue::open(&db).unwrap();
        fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
        let bearer = home.path().join("pigeonmq-cloud-codex-header");
        replace_private(&bearer, format!("Bearer {TOKEN}").as_bytes()).unwrap();
        let digest = Sha256::digest(TOKEN.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let policy = home
            .path()
            .join(radio999k::mailbox_catalog::codex_http().policy_file);
        replace_private(
            &policy,
            json!({
                "principals":[{
                    "id":"codex-cloud",
                    "token_sha256":digest,
                    "operations":["read","send","wait","reply"],
                    "mailboxes":["codex-cloud"],
                    "send_to":[],
                    "revoked":false
                }]
            })
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        let registration = json!({
            "codex-cloud":{"mailbox":"codex-cloud","revoked":false},
            PEER:{"mailbox":PEER,"revoked":false}
        });
        replace_private(
            &home.path().join("pigeonmq-cloud-registration.json"),
            registration.to_string().as_bytes(),
        )
        .unwrap();
        let fake = write_fake(home.path());
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let child = Command::new(env!("CARGO_BIN_EXE_999k"))
            .env_clear()
            .args(["serve-hub", "--queue"])
            .arg(&db)
            .args([
                "--bundled-profiles",
                "--stdio-socket",
                "--port",
                &port.to_string(),
                "--seconds",
                "30",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut child = ChildGuard(child);
        let ready = wait_for_hub(&mut child.0).0;
        assert_eq!(ready["local_stdio_socket"], true);
        Self {
            home,
            queue,
            fake,
            _child: child,
        }
    }

    fn start_mcp(&self) -> McpSession {
        let mut command = Command::new(env!("CARGO_BIN_EXE_999k"));
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("ORCA_CLI_COMMAND", &self.fake)
            .args([
                "stdio-mcp",
                "--home",
                self.home.path().to_str().unwrap(),
                "--mailbox",
                "codex-cloud",
                "--bearer-file",
                self.home
                    .path()
                    .join("pigeonmq-cloud-codex-header")
                    .to_str()
                    .unwrap(),
                "--peer",
                PEER,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        McpSession::spawn(command)
    }

    fn drain(&self) -> std::process::Output {
        Command::new(env!("CARGO_BIN_EXE_999k"))
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("ORCA_CLI_COMMAND", &self.fake)
            .args(["relay-drain", "--home", self.home.path().to_str().unwrap()])
            .output()
            .unwrap()
    }

    fn fail_replies(&self) {
        fs::write(self.home.path().join("orca-reply-fail"), b"").unwrap();
    }

    fn confirm_answer(&self) -> std::process::Output {
        fs::remove_file(self.home.path().join("orca-reply-fail")).unwrap();
        Command::new(env!("CARGO_BIN_EXE_999k"))
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("ORCA_CLI_COMMAND", &self.fake)
            .args([
                "relay-drain",
                "--home",
                self.home.path().to_str().unwrap(),
                "--confirm-undelivered",
                QUESTION_ID,
            ])
            .output()
            .unwrap()
    }

    fn answer(&mut self) -> String {
        let lease = self
            .queue
            .receive(PEER, Duration::from_secs(30))
            .unwrap()
            .expect("question was not queued");
        let id = lease.message.id.clone();
        assert_eq!(lease.message.envelope.body, QUESTION);
        assert_eq!(
            lease.message.envelope.idempotency_key.as_deref(),
            Some(QUESTION_ID)
        );
        self.queue
            .reply_and_ack(
                PEER,
                &id,
                &lease.receipt,
                Envelope {
                    sender: PEER.into(),
                    recipient: "codex-cloud".into(),
                    body: ANSWER.into(),
                    correlation_id: Some(id.clone()),
                    in_reply_to: Some(id.clone()),
                    idempotency_key: None,
                },
            )
            .unwrap();
        id
    }

    fn sent_questions(&self) -> i64 {
        let connection = rusqlite::Connection::open(self.home.path().join("queue.db")).unwrap();
        connection
            .query_row(
                "SELECT count(*) FROM messages WHERE sender='codex-cloud'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn replies(&self) -> Vec<OrcaReply> {
        let path = self.home.path().join("orca-replies.log");
        let Ok(log) = fs::read_to_string(path) else {
            return Vec::new();
        };
        log.lines()
            .filter_map(|line| {
                let mut fields = line.splitn(4, '\t');
                let from = fields.next()?.to_owned();
                let id = fields.next()?.to_owned();
                let index = fields.next()?.to_owned();
                let body_file = fields.next()?.to_owned();
                let body = fs::read_to_string(
                    self.home
                        .path()
                        .join("orca-reply-bodies")
                        .join(format!("{index}.body")),
                )
                .unwrap_or_default();
                Some(OrcaReply {
                    from,
                    id,
                    body_file,
                    body,
                })
            })
            .collect()
    }
}

#[derive(Debug)]
struct OrcaReply {
    from: String,
    id: String,
    body_file: String,
    body: String,
}

impl OrcaReply {
    fn assert_delivered(&self, id: &str, body: &str) {
        assert_eq!(self.from, "orca_session_id:fakechat");
        assert_eq!(self.id, id);
        assert_eq!(self.body_file, "-");
        assert_eq!(self.body, body);
    }
}

struct McpSession {
    child: ChildGuard,
    stdin: ChildStdin,
    stdout: BufReader<std::process::ChildStdout>,
    next_id: i64,
}

impl McpSession {
    fn spawn(mut command: Command) -> Self {
        let mut child = command.spawn().unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self {
            child: ChildGuard(child),
            stdin,
            stdout,
            next_id: 1,
        }
    }

    fn initialize(&mut self) {
        let request = json!({
            "jsonrpc":"2.0", "id":self.next_id,
            "method":"initialize",
            "params":{
                "protocolVersion":"2025-03-26",
                "capabilities":{},
                "clientInfo":{"name":"async-relay-fixture","version":"1"}
            }
        });
        self.next_id += 1;
        self.send(&request);
        let response = self.read();
        assert_eq!(response["id"], request["id"]);
        assert_eq!(response["result"]["protocolVersion"], "2025-03-26");
        self.send(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
    }

    fn call(&mut self, name: &str, arguments: Value) -> Value {
        let request = json!({
            "jsonrpc":"2.0", "id":self.next_id,
            "method":"tools/call",
            "params":{"name":name,"arguments":arguments}
        });
        self.next_id += 1;
        self.send(&request);
        self.read()
    }

    fn tools(&mut self) -> Value {
        let request = json!({
            "jsonrpc":"2.0", "id":self.next_id,
            "method":"tools/list",
            "params":{}
        });
        self.next_id += 1;
        self.send(&request);
        self.read()
    }

    fn send(&mut self, request: &Value) {
        writeln!(self.stdin, "{}", serde_json::to_string(request).unwrap()).unwrap();
        self.stdin.flush().unwrap();
    }

    fn read(&mut self) -> Value {
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        assert!(line.ends_with('\n'), "MCP response was not one JSON line");
        serde_json::from_str(&line).unwrap()
    }

    fn disconnect(mut self) {
        drop(self.stdin);
        self.child.0.kill().unwrap();
        self.child.0.wait().unwrap();
    }
}

fn write_fake(home: &Path) -> PathBuf {
    let script = home.join("orca");
    let log = sh_quote(&home.join("orca-calls.log").display().to_string());
    let replies = sh_quote(&home.join("orca-replies.log").display().to_string());
    let bodies = sh_quote(&home.join("orca-reply-bodies").display().to_string());
    let reply_fail = sh_quote(&home.join("orca-reply-fail").display().to_string());
    let question = serde_json::to_string(QUESTION).unwrap();
    let source = r#"#!/bin/sh
set -u
LOG=__LOG__
REPLIES=__REPLIES__
BODY_DIR=__BODY_DIR__
REPLY_FAIL=__REPLY_FAIL__
if [ ! -d "$BODY_DIR" ]; then mkdir -p "$BODY_DIR"; fi
if [ ! -e "$REPLIES" ]; then : > "$REPLIES"; fi
printf 'CALL' >> "$LOG"
for arg in "$@"; do printf '\t%s' "$arg" >> "$LOG"; done
printf '\n' >> "$LOG"

bot=''
terminal=''
msg_id=''
from=''
body_file=''
previous=''
for arg in "$@"; do
  case "$previous" in
    --bot) bot=$arg ;;
    --terminal) terminal=$arg ;;
    --id) msg_id=$arg ;;
    --from) from=$arg ;;
    --body-file) body_file=$arg ;;
  esac
  case "$arg" in
    --bot=*) bot=${arg#--bot=} ;;
    --terminal=*) terminal=${arg#--terminal=} ;;
    --id=*) msg_id=${arg#--id=} ;;
    --from=*) from=${arg#--from=} ;;
    --body-file=*) body_file=${arg#--body-file=} ;;
  esac
  previous=$arg
done

if [ "${1:-}" = "bot" ] && [ "${2:-}" = "chats" ]; then
  printf '%s\n' '{"ok":true,"result":{"chats":[{"id":"fakechat","closed":false}]}}'
  exit 0
fi
if [ "${1:-}" = "bot" ] && [ "${2:-}" = "list" ]; then
  printf '%s\n' '{"ok":true,"result":{"bots":[{"id":"fakechat","name":"GrokBot","specialty":"999K relay for grok-bot."}]}}'
  exit 0
fi
if [ "${1:-}" = "orchestration" ] && [ "${2:-}" = "inbox" ]; then
  printf '%s\n' '{"ok":true,"result":{"messages":[{"id":"msg_0123456789ab","type":"question","to_handle":"orca_session_id:fakechat","body":__QUESTION__}]}}'
  exit 0
fi
if [ "${1:-}" = "orchestration" ] && [ "${2:-}" = "reply" ]; then
  if [ -e "$REPLY_FAIL" ]; then
    if [ "$body_file" = "-" ]; then cat >/dev/null; fi
    exit 1
  fi
  count=$(wc -l < "$REPLIES" | tr -d '[:space:]')
  count=$((count + 1))
  printf '%s\t%s\t%s\t%s\n' "$from" "$msg_id" "$count" "$body_file" >> "$REPLIES"
  if [ "$body_file" = "-" ]; then
    cat > "$BODY_DIR/$count.body"
  elif [ -n "$body_file" ]; then
    cp "$body_file" "$BODY_DIR/$count.body"
  else
    : > "$BODY_DIR/$count.body"
  fi
  printf '%s\n' '{"ok":true,"result":{}}'
  exit 0
fi
printf '%s\n' '{"ok":true,"result":{}}'
"#;
    let source = source
        .replace("__LOG__", &log)
        .replace("__REPLIES__", &replies)
        .replace("__BODY_DIR__", &bodies)
        .replace("__REPLY_FAIL__", &reply_fail)
        .replace("__QUESTION__", &question);
    fs::write(&script, source).unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
    script
}

fn sh_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn assert_rejected(response: &Value) {
    let rejected =
        response.get("error").is_some() || response["result"]["isError"].as_bool() == Some(true);
    assert!(rejected, "request was not rejected: {response}");
}

#[test]
fn ask_queues_the_exact_question_and_posts_the_queued_receipt() {
    let mut harness = Harness::new();
    let mut session = harness.start_mcp();
    session.initialize();
    let listed = session.tools();
    let tools = listed["result"]["tools"].as_array().unwrap();
    let ask = tools
        .iter()
        .find(|tool| tool["name"] == "p-999k_ask")
        .unwrap_or_else(|| panic!("p-999k_ask missing from {listed}"));
    let properties = ask["inputSchema"]["properties"].as_object().unwrap();
    assert_eq!(
        properties.keys().cloned().collect::<Vec<_>>(),
        vec!["question_id"]
    );
    assert!(
        tools.iter().any(|tool| tool["name"] == "p-999k_send")
            && tools.iter().any(|tool| tool["name"] == "p-999k_wait")
    );

    let response = session.call("p-999k_ask", json!({"question_id":QUESTION_ID}));
    assert_eq!(response["result"]["isError"], false, "{response}");
    let receipt: Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
            .unwrap_or_else(|_| panic!("invalid receipt: {response}"));
    assert_eq!(receipt["state"], "pending");
    let original = receipt["original_id"].as_str().unwrap().to_string();
    assert!(!original.is_empty());

    let lease = harness
        .queue
        .receive(PEER, Duration::from_secs(30))
        .unwrap()
        .expect("question was not queued");
    assert_eq!(lease.message.id, original);
    assert_eq!(lease.message.envelope.body, QUESTION);
    assert_eq!(
        lease.message.envelope.idempotency_key.as_deref(),
        Some(QUESTION_ID)
    );
    assert_eq!(harness.sent_questions(), 1);

    let replies = harness.replies();
    assert_eq!(replies.len(), 1, "{replies:?}");
    assert_eq!(replies[0].from, "orca_session_id:fakechat");
    assert_eq!(replies[0].id, QUESTION_ID);
    assert_eq!(replies[0].body_file, "-");
    assert!(
        replies[0].body.to_ascii_lowercase().contains("queued"),
        "unexpected queued receipt: {:?}",
        replies[0].body
    );

    session.disconnect();
    harness.drain();
    assert_eq!(
        harness.replies().len(),
        1,
        "pending drain reposted the receipt"
    );
    assert_eq!(harness.sent_questions(), 1);
}

#[test]
fn ask_retry_reuses_the_message_and_drain_delivers_the_answer_once() {
    let mut harness = Harness::new();
    let mut first = harness.start_mcp();
    first.initialize();
    let response = first.call("p-999k_ask", json!({"question_id":QUESTION_ID}));
    let receipt: Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(receipt["state"], "pending");
    let original = receipt["original_id"].as_str().unwrap().to_string();
    first.disconnect();
    assert_eq!(harness.replies().len(), 1);

    let mut retry = harness.start_mcp();
    retry.initialize();
    let response = retry.call("p-999k_ask", json!({"question_id":QUESTION_ID}));
    assert_eq!(response["result"]["isError"], false, "{response}");
    let receipt: Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(receipt["state"], "pending");
    assert_eq!(receipt["original_id"], original);
    assert_eq!(
        harness.sent_questions(),
        1,
        "retry enqueued a second question"
    );
    assert_eq!(
        harness.replies().len(),
        1,
        "retry reposted the queued receipt"
    );
    retry.disconnect();

    assert_eq!(harness.answer(), original);
    let output = harness.drain();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let replies = harness.replies();
    assert_eq!(replies.len(), 2, "{replies:?}");
    replies[1].assert_delivered(QUESTION_ID, ANSWER);

    harness.drain();
    assert_eq!(
        harness.replies().len(),
        2,
        "repeated drain reposted the linked answer"
    );
}

#[test]
fn uncertain_answer_requires_explicit_recovery_to_repost_once() {
    let mut harness = Harness::new();
    let mut session = harness.start_mcp();
    session.initialize();
    let response = session.call("p-999k_ask", json!({"question_id":QUESTION_ID}));
    assert_eq!(response["result"]["isError"], false, "{response}");
    let receipt: Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let original = receipt["original_id"].as_str().unwrap().to_string();
    session.disconnect();

    assert_eq!(harness.answer(), original);
    harness.fail_replies();
    let failed = harness.drain();
    assert!(
        failed.status.success(),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );
    assert_eq!(
        harness.replies().len(),
        1,
        "failed final reply was recorded"
    );

    harness.drain();
    harness.drain();
    assert_eq!(
        harness.replies().len(),
        1,
        "normal drain reposted an unconfirmed answer"
    );
    assert_eq!(harness.sent_questions(), 1);

    let recovered = harness.confirm_answer();
    assert!(
        recovered.status.success(),
        "{}",
        String::from_utf8_lossy(&recovered.stderr)
    );
    let replies = harness.replies();
    assert_eq!(replies.len(), 2, "{replies:?}");
    replies[1].assert_delivered(QUESTION_ID, ANSWER);

    harness.drain();
    assert_eq!(
        harness.replies().len(),
        2,
        "repeated drain reposted a recovered answer"
    );
    assert_eq!(harness.sent_questions(), 1);
}

#[test]
fn ask_rejects_unknown_questions_and_extra_fields() {
    let harness = Harness::new();
    let mut session = harness.start_mcp();
    session.initialize();

    let wrong = session.call("p-999k_ask", json!({"question_id":"msg_missing"}));
    assert_rejected(&wrong);
    let extra = session.call(
        "p-999k_ask",
        json!({"question_id":QUESTION_ID,"body":"not the question body"}),
    );
    assert_rejected(&extra);

    assert_eq!(harness.sent_questions(), 0);
    assert!(
        harness.replies().is_empty(),
        "rejected calls posted replies"
    );
}
