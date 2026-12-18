use radio999k::mailbox_tools::common_ordinary_body_is_valid;
use serde_json::Value;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
    env, fs,
    io::{Error, ErrorKind, Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

pub(crate) struct Question {
    pub handle: String,
    pub body: String,
}

const SUBPROCESS_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_OUTPUT_BYTES: usize = 4 * 1024 * 1024;

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorKind::InvalidInput, message)
}

fn validate_peer(peer: &str) -> std::io::Result<&'static str> {
    crate::orca_onboard::PEERS
        .iter()
        .filter(|(id, _)| *id != crate::a2a_receiver::MAILBOX)
        .find_map(|(id, name)| (*id == peer).then_some(*name))
        .ok_or_else(|| invalid("Invalid Orca peer"))
}

fn validate_message_id(id: &str) -> std::io::Result<()> {
    let suffix = id
        .strip_prefix("msg_")
        .ok_or_else(|| invalid("Invalid Orca message ID"))?;
    if suffix.is_empty()
        || id.len() > 128
        || !suffix
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric())
    {
        return Err(invalid("Invalid Orca message ID"));
    }
    Ok(())
}

fn validate_chat_id(id: &str) -> std::io::Result<()> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(invalid("Invalid Orca chat handle"));
    }
    Ok(())
}

fn validate_handle(handle: &str) -> std::io::Result<()> {
    let chat_id = handle
        .strip_prefix("orca_session_id:")
        .ok_or_else(|| invalid("Invalid Orca chat handle"))?;
    validate_chat_id(chat_id)
}

fn validate_body(body: &str) -> std::io::Result<()> {
    if !common_ordinary_body_is_valid(body) || body.contains('\0') {
        return Err(invalid("Invalid Orca message body"));
    }
    Ok(())
}

fn absolute_executable(path: &Path) -> bool {
    if !path.is_absolute() || !path.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        fs::metadata(path).is_ok_and(|metadata| metadata.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn resolve_cli() -> std::io::Result<PathBuf> {
    if let Some(raw) = env::var_os("ORCA_CLI_COMMAND") {
        let path = PathBuf::from(raw);
        if absolute_executable(&path) {
            return Ok(path);
        }
        return Err(Error::new(
            ErrorKind::NotFound,
            "The local Orca CLI is unavailable",
        ));
    }
    let path = PathBuf::from("/Applications/Orca.app/Contents/Resources/bin/orca");
    absolute_executable(&path)
        .then_some(path)
        .ok_or_else(|| Error::new(ErrorKind::NotFound, "The local Orca CLI is unavailable"))
}

// Drain both pipes concurrently. A full inbox can exceed the OS pipe buffer,
// and a stalled CLI must not block the managed hub's next sweep indefinitely.
fn wait_bounded(
    mut child: Child,
    stdin_body: Option<&str>,
) -> std::io::Result<(std::process::ExitStatus, Vec<u8>)> {
    let start = Instant::now();
    let stdout = child.stdout.take().expect("Orca stdout is piped");
    let reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout
            .take((MAX_OUTPUT_BYTES + 1) as u64)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_OUTPUT_BYTES {
            return Err(Error::other("Orca output is too large"));
        }
        Ok(bytes)
    });
    let writer = stdin_body.map(|body| {
        let mut stdin = child.stdin.take().expect("Orca stdin is piped for a reply");
        let body = body.to_owned();
        thread::spawn(move || stdin.write_all(body.as_bytes()))
    });
    let status = loop {
        match child.try_wait() {
            Ok(Some(status))
                if reader.is_finished()
                    && writer.as_ref().is_none_or(thread::JoinHandle::is_finished) =>
            {
                break status;
            }
            Ok(_) if start.elapsed() < SUBPROCESS_TIMEOUT => {
                thread::sleep(Duration::from_millis(10))
            }
            result => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(result
                    .err()
                    .unwrap_or_else(|| Error::other("Orca request timed out")));
            }
        }
    };
    if let Some(writer) = writer {
        writer
            .join()
            .map_err(|_| Error::other("Orca input failed"))??;
    }
    let bytes = reader
        .join()
        .map_err(|_| Error::other("Orca output failed"))??;
    Ok((status, bytes))
}

fn run_json(cli: &Path, args: &[&str], stdin_body: Option<&str>) -> std::io::Result<Value> {
    let mut command = Command::new(cli);
    command
        .env_clear()
        .args(args)
        .args(["--json", "--environment", "local"])
        .stdin(if stdin_body.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    if let Some(home) = env::var_os("HOME") {
        command.env("HOME", home);
    }
    let child = command
        .spawn()
        .map_err(|_| Error::new(ErrorKind::NotFound, "The local Orca CLI is unavailable"))?;
    let (status, stdout) = wait_bounded(child, stdin_body)?;
    if !status.success() {
        return Err(Error::other("Orca request failed"));
    }
    let receipt: Value =
        serde_json::from_slice(&stdout).map_err(|_| Error::other("Invalid Orca response"))?;
    if receipt.get("ok") != Some(&Value::Bool(true)) {
        return Err(Error::other("Orca request failed"));
    }
    receipt
        .get("result")
        .cloned()
        .ok_or_else(|| Error::other("Invalid Orca response"))
}

fn matching_question<'a>(messages: &'a [Value], handle: &str, id: &str) -> Option<&'a Value> {
    messages.iter().find(|message| {
        message.get("type").and_then(Value::as_str) == Some("question")
            && message.get("to_handle").and_then(Value::as_str) == Some(handle)
            && message.get("id").and_then(Value::as_str) == Some(id)
    })
}

fn open_handles(cli: &Path, peer: &str) -> std::io::Result<Vec<String>> {
    let bot_name = validate_peer(peer)?;
    let chats = run_json(cli, &["bot", "chats", "--bot", bot_name], None)?;
    let chats = chats
        .get("chats")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::other("Invalid Orca response"))?;

    let mut handles = Vec::new();
    for chat in chats {
        if chat.get("closed").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let chat_id = chat
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::other("Invalid Orca response"))?;
        validate_chat_id(chat_id)?;
        handles.push(format!("orca_session_id:{chat_id}"));
    }
    Ok(handles)
}

// A stopped Orca instance or a missing bot is retryable before a post starts.
pub(crate) fn destination_ready(peer: &str, handle: &str) -> bool {
    resolve_cli()
        .and_then(|cli| open_handles(&cli, peer))
        .is_ok_and(|handles| handles.iter().any(|candidate| candidate == handle))
}

fn find_question(peer: &str, id: &str) -> std::io::Result<Option<Question>> {
    validate_message_id(id)?;
    let cli = resolve_cli()?;
    for handle in open_handles(&cli, peer)? {
        // Orca has no lookup by ID. Use previews first, then request only
        // enough newest-first rows to include the target in its own chat.
        let position = {
            let preview = run_json(
                &cli,
                &[
                    "orchestration",
                    "inbox",
                    "--terminal",
                    &handle,
                    "--limit",
                    "1024",
                ],
                None,
            )?;
            preview["messages"]
                .as_array()
                .ok_or_else(|| Error::other("Invalid Orca response"))?
                .iter()
                .position(|row| row["id"] == id && row["type"] == "question")
        };
        let Some(position) = position else { continue };
        let limit = (position + 1).to_string();
        let inbox = run_json(
            &cli,
            &[
                "orchestration",
                "inbox",
                "--terminal",
                &handle,
                "--limit",
                &limit,
                "--full",
            ],
            None,
        )?;
        let messages = inbox
            .get("messages")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::other("Invalid Orca response"))?;

        if let Some(message) = matching_question(messages, &handle, id) {
            let body = message
                .get("body")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid("Invalid Orca message body"))?;
            validate_body(body)?;
            return Ok(Some(Question {
                handle,
                body: body.to_owned(),
            }));
        }
    }
    Ok(None)
}

pub(crate) fn question(peer: &str, id: &str) -> std::io::Result<Question> {
    find_question(peer, id)?
        .ok_or_else(|| Error::new(ErrorKind::NotFound, "Orca question not found"))
}

pub(crate) fn reply(handle: &str, id: &str, body: &str) -> std::io::Result<()> {
    validate_handle(handle)?;
    validate_message_id(id)?;
    // A linked answer has already passed the mailbox reply policy. The
    // smaller ordinary request size limit applies only on the send path.
    if body.trim().is_empty() || body.contains('\0') {
        return Err(invalid("Invalid Orca reply body"));
    }
    let cli = resolve_cli()?;
    run_json(
        &cli,
        &[
            "orchestration",
            "reply",
            "--from",
            handle,
            "--id",
            id,
            "--body-file",
            "-",
        ],
        Some(body),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_wrong_peer() {
        assert!(validate_peer("unknown").is_err());
        assert!(validate_peer("a2a").is_err());
        assert!(validate_peer("grok-bot").is_ok());
    }

    #[test]
    fn rejects_wrong_handle() {
        assert!(validate_handle("other_session:fakechat").is_err());
        assert!(validate_handle("orca_session_id:bad handle").is_err());
        assert!(validate_handle("orca_session_id:fakechat").is_ok());
    }

    #[test]
    fn rejects_wrong_type_and_mismatched_fields() {
        let messages = [
            serde_json::json!({"id":"msg_0123456789ab","type":"answer","to_handle":"orca_session_id:fakechat","body":"hello"}),
            serde_json::json!({"id":"msg_0123456789ab","type":"question","to_handle":"orca_session_id:wrong","body":"hello"}),
            serde_json::json!({"id":"msg_0123456789ab","type":"question","to_handle":"orca_session_id:fakechat","body":"hello"}),
        ];
        let wanted_handle = "orca_session_id:fakechat";
        let wanted_id = "msg_0123456789ab";
        let matched = matching_question(&messages, wanted_handle, wanted_id);
        assert_eq!(matched, Some(&messages[2]));
    }

    #[test]
    fn validates_input_tokens_and_bodies() {
        assert!(validate_message_id("bad").is_err());
        assert!(validate_message_id("msg_0123456789ab").is_ok());
        assert!(validate_body("").is_err());
        assert!(validate_body("   ").is_err());
        assert!(validate_body("ordinary\nquestion").is_ok());
        assert!(validate_body("bad\0body").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn drains_stdout_larger_than_a_pipe() {
        let script = "printf '{\"ok\":true,\"result\":{\"body\":\"'; \
                      printf '%300000s' '' | tr ' ' x; \
                      printf '\"}}'";
        let result = run_json(Path::new("/bin/sh"), &["-c", script], None).unwrap();
        assert_eq!(result["body"].as_str().unwrap().len(), 300_000);
    }
}
