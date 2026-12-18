//! Durable relay records for incoming Orca questions on a scoped connector.
//!
//! `p-999k_ask` extracts one question unchanged, queues a single peer-scoped
//! request keyed by the Orca message ID, and posts a fixed queued receipt. No
//! model waits: a later drain sweep (the managed hub's periodic pass or
//! `999k relay-drain`) polls only pending originals and posts the exact
//! linked answer. A sweep never sends, so retries never enqueue twice. The
//! journal under the private home keeps per-request metadata only, with no
//! question or answer bodies and no tokens.
use crate::{cloud_setup, orca_mail, orca_onboard, stdio_mcp};
use radio999k::{
    MAX_ORDINARY_REQUEST_BYTES, mailbox_tools::common_ordinary_body_is_valid, private_file,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{self, Read},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

pub(crate) const JOURNAL: &str = "orca-ask-journal.json";
pub(crate) const SENDER: &str = "codex-cloud";
const JOURNAL_LIMIT: u64 = 8 * 1024 * 1024;
const JOURNAL_RESERVED_BYTES: usize = 256;
const QUEUED_NOTICE: &str =
    "Queued. 999K stored your question. The peer’s answer will follow here.";

fn fail(reason: &'static str) -> io::Error {
    io::Error::other(reason)
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |passed| passed.as_secs() as i64)
}

/// Orca orchestration message IDs only: `msg_` plus a short alphanumeric run.
pub(crate) fn valid_question_id(id: &str) -> bool {
    let Some(suffix) = id.strip_prefix("msg_") else {
        return false;
    };
    !suffix.is_empty() && id.len() <= 128 && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    /// The question is on record but the scoped send did not confirm yet.
    Intent,
    /// The original is on record and the queued receipt was never attempted.
    Queued,
    /// A receipt reply may or may not have reached Orca. Never repost blindly.
    ReceiptPosting,
    /// The queued receipt reached Orca. The original is pending.
    ReceiptPosted,
    /// The receipt reply failed or was interrupted. Keep the answer flowing.
    ReceiptUncertain,
    /// An answer reply may or may not have reached Orca. Never repost blindly.
    AnswerPosting,
    /// The exact linked answer reached Orca.
    Answered,
    /// The answer reply failed or was interrupted. Review manually.
    AnswerUncertain,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    peer: String,
    handle: String,
    original_id: Option<String>,
    phase: Phase,
    updated_at: i64,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Journal {
    #[serde(default)]
    requests: BTreeMap<String, Entry>,
}

fn journal_path(home: &Path) -> PathBuf {
    home.join(JOURNAL)
}

const QUESTION_LOCK_STRIPES: u64 = 64;

fn question_stripe(question_id: &str) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in question_id.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash % QUESTION_LOCK_STRIPES
}

fn question_lock(home: &Path, question_id: &str, blocking: bool) -> io::Result<Option<File>> {
    let path = home.join(format!(
        "orca-ask-lock-{:02}.lock",
        question_stripe(question_id)
    ));
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
    {
        Ok(_) => (),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
        Err(error) => return Err(error),
    }
    let file = private_file::open_private_file(&path)
        .map_err(|_| fail("relay journal lock unavailable"))?;
    if blocking {
        file.lock()
            .map_err(|_| fail("relay journal lock unavailable"))?;
        Ok(Some(file))
    } else {
        match file.try_lock() {
            Ok(()) => Ok(Some(file)),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(_)) => Err(fail("relay journal lock unavailable")),
        }
    }
}

fn load(path: &Path) -> io::Result<Journal> {
    match private_file::open_private_file(path) {
        Ok(file) => {
            let mut bytes = Vec::new();
            file.take(JOURNAL_LIMIT + 1).read_to_end(&mut bytes)?;
            if bytes.len() as u64 > JOURNAL_LIMIT {
                return Err(fail("relay journal is too large"));
            }
            serde_json::from_slice(&bytes).map_err(|_| fail("relay journal invalid"))
        }
        Err(_) if path.symlink_metadata().is_err() => Ok(Journal::default()),
        Err(_) => Err(fail("relay journal unavailable")),
    }
}

fn save(path: &Path, journal: &Journal) -> io::Result<()> {
    let bytes = serde_json::to_vec(journal)?;
    if bytes.len() as u64 > JOURNAL_LIMIT {
        return Err(fail("relay journal is too large"));
    }
    private_file::replace_private(path, &bytes)
}

fn journal_lock(home: &Path) -> io::Result<File> {
    let path = home.join("orca-ask-journal.lock");
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
    {
        Ok(_) => (),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
        Err(error) => return Err(error),
    }
    let file = private_file::open_private_file(&path)
        .map_err(|_| fail("relay journal lock unavailable"))?;
    file.lock()
        .map_err(|_| fail("relay journal lock unavailable"))?;
    Ok(file)
}

fn mutate_journal<T>(
    home: &Path,
    mutate: impl FnOnce(&mut Journal) -> io::Result<T>,
) -> io::Result<T> {
    let _guard = journal_lock(home)?;
    let path = journal_path(home);
    let mut journal = load(&path)?;
    let result = mutate(&mut journal)?;
    save(&path, &journal)?;
    Ok(result)
}

fn admit_capacity(journal: &Journal) -> io::Result<()> {
    let bytes = serde_json::to_vec(journal)?;
    let in_flight = journal
        .requests
        .values()
        .filter(|entry| entry.phase != Phase::Answered)
        .count();
    let reserved = (in_flight
        .saturating_add(1)
        .saturating_mul(JOURNAL_RESERVED_BYTES)) as u64;
    if bytes.len() as u64 + reserved > JOURNAL_LIMIT {
        return Err(fail("relay journal is approaching its size limit"));
    }
    Ok(())
}

fn mutate_phase(home: &Path, question_id: &str, phase: Phase) -> io::Result<Option<Entry>> {
    mutate_journal(home, |journal| {
        let Some(entry) = journal.requests.get_mut(question_id) else {
            return Ok(None);
        };
        entry.phase = phase;
        entry.updated_at = now();
        Ok(journal.requests.get(question_id).cloned())
    })
}

/// The posting marker is on record before the external reply. A failure or a
/// crash leaves an ambiguous marker that is never blindly reposted.
fn post_receipt(
    home: &Path,
    question_id: &str,
    reply: impl FnOnce(&str, &str, &str) -> io::Result<()>,
) -> io::Result<()> {
    let handle = mutate_journal(home, |journal| {
        let handle = journal
            .requests
            .get(question_id)
            .map(|entry| entry.handle.clone())
            .ok_or_else(|| fail("missing_journal_entry"))?;
        let entry = journal
            .requests
            .get_mut(question_id)
            .ok_or_else(|| fail("missing_journal_entry"))?;
        entry.phase = Phase::ReceiptPosting;
        entry.updated_at = now();
        Ok(handle)
    })?;
    let phase = match reply(&handle, question_id, QUEUED_NOTICE) {
        Ok(()) => Phase::ReceiptPosted,
        Err(_) => {
            eprintln!("p-999k queued notice did not confirm; kept for review");
            Phase::ReceiptUncertain
        }
    };
    mutate_phase(home, question_id, phase).map(|_| ())
}

fn check_body(body: &str) -> io::Result<()> {
    if body.len() > MAX_ORDINARY_REQUEST_BYTES || !common_ordinary_body_is_valid(body) {
        return Err(fail("invalid_question_body"));
    }
    Ok(())
}

fn ask_with(
    home: &Path,
    peer: &str,
    question_id: &str,
    fetch: impl FnOnce(&str, &str) -> io::Result<orca_mail::Question>,
    send: impl FnOnce(&str, &str) -> io::Result<String>,
    reply: impl FnOnce(&str, &str, &str) -> io::Result<()>,
) -> io::Result<Value> {
    if !valid_question_id(question_id) {
        return Err(fail("invalid_question_id"));
    }
    let Some(_question_guard) = question_lock(home, question_id, true)? else {
        return Err(fail("relay journal question lock unavailable"));
    };
    let journal = load(&journal_path(home))?;
    if let Some(existing) = journal.requests.get(question_id)
        && existing.peer != peer
    {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "question ID already belongs to another peer scope",
        ));
    }
    let needs_send = journal
        .requests
        .get(question_id)
        .is_none_or(|entry| entry.original_id.is_none());
    if !needs_send {
        let entry = journal
            .requests
            .get(question_id)
            .ok_or_else(|| fail("missing_journal_entry"))?;
        if entry.phase == Phase::Queued {
            post_receipt(home, question_id, reply)?;
        } else if entry.phase == Phase::ReceiptPosting {
            mutate_phase(home, question_id, Phase::ReceiptUncertain)?;
        } else {
            let state = match entry.phase {
                Phase::Answered => "answered",
                Phase::AnswerUncertain | Phase::AnswerPosting => "uncertain",
                _ => "pending",
            };
            return Ok(json!({"state": state, "original_id": entry.original_id}));
        }
        let entry = mutate_journal(home, |journal| {
            journal
                .requests
                .get(question_id)
                .cloned()
                .ok_or_else(|| fail("missing_journal_entry"))
        })?;
        let state = match entry.phase {
            Phase::Answered => "answered",
            Phase::AnswerUncertain | Phase::AnswerPosting => "uncertain",
            _ => "pending",
        };
        return Ok(json!({"state": state, "original_id": entry.original_id}));
    }

    let question = fetch(peer, question_id)?;
    check_body(&question.body)?;

    mutate_journal(home, |journal| {
        if let Some(existing) = journal.requests.get(question_id)
            && existing.peer != peer
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "question ID already belongs to another peer scope",
            ));
        }
        if !journal.requests.contains_key(question_id) {
            admit_capacity(journal)?;
            journal.requests.insert(
                question_id.to_owned(),
                Entry {
                    peer: peer.to_owned(),
                    handle: question.handle.clone(),
                    original_id: None,
                    phase: Phase::Intent,
                    updated_at: now(),
                },
            );
            admit_capacity(journal)?;
        }
        Ok(())
    })?;

    let original = send(question_id, &question.body)?;
    if original.trim().is_empty() || original.len() > 128 {
        return Err(fail("invalid_queue_receipt"));
    }
    mutate_journal(home, |journal| {
        let entry = journal
            .requests
            .get_mut(question_id)
            .ok_or_else(|| fail("missing_journal_entry"))?;
        entry.original_id = Some(original);
        entry.phase = Phase::Queued;
        entry.updated_at = now();
        Ok(())
    })?;

    post_receipt(home, question_id, reply)?;
    let journal = load(&journal_path(home))?;
    let entry = journal
        .requests
        .get(question_id)
        .ok_or_else(|| fail("missing_journal_entry"))?;
    let state = match entry.phase {
        Phase::Answered => "answered",
        Phase::AnswerUncertain | Phase::AnswerPosting => "uncertain",
        _ => "pending",
    };
    Ok(json!({"state": state, "original_id": entry.original_id}))
}

#[cfg(test)]
fn sweep_with(
    home: &Path,
    poll: impl Fn(&str, &str) -> io::Result<Option<String>>,
    reply: impl Fn(&str, &str, &str) -> io::Result<()>,
) -> io::Result<Value> {
    sweep_with_ready(home, poll, reply, |_, _| true)
}

fn sweep_with_ready(
    home: &Path,
    poll: impl Fn(&str, &str) -> io::Result<Option<String>>,
    reply: impl Fn(&str, &str, &str) -> io::Result<()>,
    destination_ready: impl Fn(&str, &str) -> bool,
) -> io::Result<Value> {
    let path = journal_path(home);
    if path.symlink_metadata().is_err() {
        return Ok(summary(0, 0, 0, 0));
    }
    let journal = load(&path)?;
    let mut delivered = 0;
    let mut pending = 0;
    let mut uncertain = 0;
    let mut awaiting = 0;
    let snapshot: Vec<(String, Phase)> = journal
        .requests
        .iter()
        .map(|(question_id, entry)| (question_id.clone(), entry.phase))
        .collect();
    for (question_id, snapshot_phase) in snapshot {
        if snapshot_phase == Phase::Answered {
            continue;
        }
        let Some(_guard) = question_lock(home, &question_id, false)? else {
            continue;
        };
        let phase = load(&path)?
            .requests
            .get(&question_id)
            .map(|entry| entry.phase);
        match phase {
            Some(Phase::Intent) => awaiting += 1,
            Some(Phase::Answered) => continue,
            Some(Phase::AnswerUncertain) => {
                uncertain += 1;
                continue;
            }
            Some(Phase::AnswerPosting) => {
                mutate_phase(home, &question_id, Phase::AnswerUncertain)?;
                uncertain += 1;
                continue;
            }
            Some(Phase::Queued) => {
                post_receipt(home, &question_id, |h, q, b| reply(h, q, b))?;
            }
            Some(Phase::ReceiptPosting) => {
                mutate_phase(home, &question_id, Phase::ReceiptUncertain)?;
            }
            Some(Phase::ReceiptPosted | Phase::ReceiptUncertain) | None => {}
        }
        let journal = load(&path)?;
        let Some(entry) = journal.requests.get(&question_id) else {
            continue;
        };
        if !matches!(entry.phase, Phase::ReceiptPosted | Phase::ReceiptUncertain) {
            continue;
        }
        let (peer, handle, original) = (
            entry.peer.clone(),
            entry.handle.clone(),
            entry.original_id.clone(),
        );
        let Some(original) = original else {
            continue;
        };
        // Poll only pending originals. A hub error is temporary downtime: the
        // request simply stays pending for the next sweep.
        match poll(&peer, &original) {
            Err(_) => pending += 1,
            Ok(None) => pending += 1,
            Ok(Some(body)) => {
                if !destination_ready(&peer, &handle) {
                    pending += 1;
                    continue;
                }
                let Some(_entry) = mutate_phase(home, &question_id, Phase::AnswerPosting)? else {
                    continue;
                };
                match reply(&handle, &question_id, &body) {
                    Ok(()) => {
                        mutate_phase(home, &question_id, Phase::Answered)?;
                        delivered += 1;
                    }
                    Err(_) => {
                        eprintln!("p-999k linked answer did not confirm; kept for review");
                        mutate_phase(home, &question_id, Phase::AnswerUncertain)?;
                        uncertain += 1;
                    }
                }
            }
        }
    }
    Ok(summary(delivered, pending, uncertain, awaiting))
}

fn summary(delivered: usize, pending: usize, uncertain: usize, awaiting: usize) -> Value {
    json!({
        "state": "swept",
        "delivered": delivered,
        "pending": pending,
        "uncertain": uncertain,
        "awaiting_retry": awaiting,
    })
}

fn send_scoped(
    home: &Path,
    bearer_file: &Path,
    peer: &str,
    key: &str,
    body: &str,
) -> io::Result<String> {
    let receipt = stdio_mcp::orca_call(
        home,
        SENDER,
        bearer_file,
        Some(peer),
        "p-999k_send",
        json!({"recipient": peer, "idempotency_key": key, "body": body}),
    )?;
    receipt["message"]["id"]
        .as_str()
        .or(receipt["message_id"].as_str())
        .map(str::to_owned)
        .filter(|id| !id.trim().is_empty() && id.len() <= 128)
        .ok_or_else(|| fail("invalid_queue_receipt"))
}

fn poll_scoped(home: &Path, peer: &str, original: &str) -> io::Result<Option<String>> {
    let bearer = orca_onboard::resolve_bearer_file(home, SENDER)
        .map_err(|_| fail("sender_credential_unavailable"))?;
    let observed = stdio_mcp::orca_call(
        home,
        SENDER,
        &bearer,
        Some(peer),
        "p-999k_wait",
        json!({"in_reply_to": original, "timeout_ms": 0}),
    )?;
    if observed["message"].is_null() {
        return Ok(None);
    }
    observed["message"]["envelope"]["body"]
        .as_str()
        .map(|body| Some(body.to_owned()))
        .ok_or_else(|| fail("invalid_linked_reply"))
}

/// Queue one incoming Orca question for the scoped peer through the supplied
/// credential, then post the fixed queued receipt without waiting.
pub(crate) fn ask(
    home: &Path,
    bearer_file: &Path,
    peer: &str,
    question_id: &str,
) -> io::Result<Value> {
    let home = cloud_setup::require_home(home)?;
    ask_with(
        &home,
        peer,
        question_id,
        orca_mail::question,
        |key, body| send_scoped(&home, bearer_file, peer, key, body),
        orca_mail::reply,
    )
}

/// One nonblocking drain sweep. It never sends; it only completes receipts
/// that were never attempted and posts answers for pending originals.
pub(crate) fn sweep(home: &Path) -> io::Result<Value> {
    let home = cloud_setup::require_home(home)?;
    sweep_with_ready(
        &home,
        |peer, original| poll_scoped(&home, peer, original),
        orca_mail::reply,
        crate::orca_mail::destination_ready,
    )
}

fn confirm_undelivered(home: &Path, question_id: &str) -> io::Result<Value> {
    confirm_undelivered_with(
        home,
        question_id,
        |peer, original| poll_scoped(home, peer, original),
        orca_mail::reply,
        crate::orca_mail::destination_ready,
    )
}

fn confirm_undelivered_with(
    home: &Path,
    question_id: &str,
    poll: impl Fn(&str, &str) -> io::Result<Option<String>>,
    reply: impl Fn(&str, &str, &str) -> io::Result<()>,
    destination_ready: impl Fn(&str, &str) -> bool,
) -> io::Result<Value> {
    if !valid_question_id(question_id) {
        return Err(fail("invalid_question_id"));
    }
    let path = journal_path(home);
    if path.symlink_metadata().is_err() {
        return Err(fail("relay journal entry not found"));
    }
    let Some(_guard) = question_lock(home, question_id, true)? else {
        return Err(fail("relay journal lock unavailable"));
    };
    let (peer, handle, original) = mutate_journal(home, |journal| {
        let entry = journal
            .requests
            .get_mut(question_id)
            .ok_or_else(|| fail("relay journal entry not found"))?;
        if !matches!(entry.phase, Phase::AnswerUncertain | Phase::AnswerPosting) {
            return Err(fail("relay answer is not uncertain"));
        }
        entry.phase = Phase::AnswerPosting;
        entry.updated_at = now();
        let peer = entry.peer.clone();
        let handle = entry.handle.clone();
        let original = entry
            .original_id
            .clone()
            .ok_or_else(|| fail("relay original not found"))?;
        Ok((peer, handle, original))
    })?;

    if !destination_ready(&peer, &handle) {
        mutate_phase(home, question_id, Phase::AnswerUncertain)?;
        return Ok(summary(0, 1, 1, 0));
    }
    match poll(&peer, &original) {
        Ok(Some(body)) => match reply(&handle, question_id, &body) {
            Ok(()) => {
                mutate_phase(home, question_id, Phase::Answered)?;
                Ok(summary(1, 0, 0, 0))
            }
            Err(_) => {
                mutate_phase(home, question_id, Phase::AnswerUncertain)?;
                Ok(summary(0, 0, 1, 0))
            }
        },
        Ok(None) => {
            mutate_phase(home, question_id, Phase::AnswerUncertain)?;
            Ok(summary(0, 1, 1, 0))
        }
        Err(_) => {
            mutate_phase(home, question_id, Phase::AnswerUncertain)?;
            Ok(summary(0, 1, 1, 0))
        }
    }
}

/// CLI entry: `999k relay-drain --home DIR`.
pub(crate) fn drain(home: Option<PathBuf>, confirm_id: Option<&str>) -> io::Result<Value> {
    let home = cloud_setup::resolve_home(home);
    match confirm_id {
        Some(question_id) => confirm_undelivered(&home, question_id),
        None => sweep(&home),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    };
    use std::thread;

    const ID: &str = "msg_0123456789ab";
    const HANDLE: &str = "orca_session_id:fakechat";

    fn home() -> (tempfile::TempDir, PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().to_path_buf();
        (dir, path)
    }

    fn fetch_ok(_: &str, _: &str) -> io::Result<orca_mail::Question> {
        Ok(orca_mail::Question {
            handle: HANDLE.to_owned(),
            body: "Question text".to_owned(),
        })
    }

    fn reply_ok(_: &str, _: &str, _: &str) -> io::Result<()> {
        Ok(())
    }

    fn entry(phase: Phase, original: &str) -> Entry {
        Entry {
            peer: "grok-bot".to_owned(),
            handle: HANDLE.to_owned(),
            original_id: (phase != Phase::Intent).then(|| original.to_owned()),
            phase,
            updated_at: 0,
        }
    }

    fn seed(path: &Path, question_id: &str, entry: Entry) {
        let mut journal = load(&journal_path(path)).unwrap();
        journal.requests.insert(question_id.to_owned(), entry);
        save(&journal_path(path), &journal).unwrap();
    }

    fn phase_of(path: &Path, question_id: &str) -> Phase {
        load(&journal_path(path))
            .unwrap()
            .requests
            .get(question_id)
            .map(|entry| entry.phase)
            .expect("journal entry")
    }

    #[test]
    fn question_ids_are_orca_message_ids_only() {
        for id in ["msg_0123456789ab", "msg_1", "msg_ABCDEF123456"] {
            assert!(valid_question_id(id), "{id}");
        }
        for id in [
            "",
            "msg_",
            "ms_1",
            "msg_abc def",
            "other_1",
            &format!("msg_{}", "a".repeat(130)),
        ] {
            assert!(!valid_question_id(id), "{id}");
        }
    }

    #[test]
    fn ask_persists_intent_original_and_posting_marker_in_order() {
        let (guard, path) = home();
        let seen = RefCell::new(Vec::new());
        let send = {
            let path = path.clone();
            let seen = &seen;
            move |key: &str, body: &str| {
                assert_eq!((key, body), (ID, "Question text"));
                // The intent is durable before the external send.
                assert_eq!(phase_of(&path, key), Phase::Intent);
                seen.borrow_mut().push("send");
                Ok("original-1".to_owned())
            }
        };
        let reply = {
            let path = path.clone();
            let seen = &seen;
            move |handle: &str, id: &str, body: &str| {
                assert_eq!(handle, HANDLE);
                assert_eq!(id, ID);
                assert_eq!(body, QUEUED_NOTICE);
                // The posting marker is durable before the external reply.
                assert_eq!(phase_of(&path, id), Phase::ReceiptPosting);
                seen.borrow_mut().push("reply");
                Ok(())
            }
        };
        let receipt = ask_with(&path, "grok-bot", ID, fetch_ok, send, reply).unwrap();
        assert_eq!(
            receipt,
            json!({"state":"pending", "original_id":"original-1"})
        );
        assert_eq!(*seen.borrow(), ["send", "reply"]);
        assert_eq!(phase_of(&path, ID), Phase::ReceiptPosted);
        drop(guard);
    }

    #[test]
    fn repeated_ask_never_resends_and_returns_the_recorded_original() {
        let (guard, path) = home();
        ask_with(
            &path,
            "grok-bot",
            ID,
            fetch_ok,
            |_, _| Ok("original-1".to_owned()),
            reply_ok,
        )
        .unwrap();
        let receipt = ask_with(
            &path,
            "grok-bot",
            ID,
            |_, _| panic!("a repeat must not fetch"),
            |_, _| panic!("a repeat must not send"),
            |_, _, _| panic!("a repeat must not reply"),
        )
        .unwrap();
        assert_eq!(
            receipt,
            json!({"state":"pending", "original_id":"original-1"})
        );
        drop(guard);
    }

    #[test]
    fn interrupted_intent_resends_the_same_key_and_recovers_the_original() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::Intent, ""));
        let keys = Rc::new(RefCell::new(Vec::new()));
        let send_keys = keys.clone();
        let send = move |key: &str, body: &str| {
            send_keys
                .borrow_mut()
                .push((key.to_owned(), body.to_owned()));
            Ok("original-9".to_owned())
        };
        let receipt = ask_with(&path, "grok-bot", ID, fetch_ok, send, reply_ok).unwrap();
        assert_eq!(receipt["original_id"], "original-9");
        assert_eq!(
            *keys.borrow(),
            [(ID.to_owned(), "Question text".to_owned())]
        );
        assert_eq!(phase_of(&path, ID), Phase::ReceiptPosted);
        drop(guard);
    }

    #[test]
    fn interrupted_queue_posts_the_receipt_as_a_first_attempt() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::Queued, "original-1"));
        let posted = Rc::new(RefCell::new(0));
        let posted_count = posted.clone();
        let reply = move |_: &str, _: &str, _: &str| {
            *posted_count.borrow_mut() += 1;
            Ok(())
        };
        let receipt = ask_with(
            &path,
            "grok-bot",
            ID,
            |_, _| panic!("the original is already on record"),
            |_, _| panic!("the original is already on record"),
            reply,
        )
        .unwrap();
        assert_eq!(
            receipt,
            json!({"state":"pending", "original_id":"original-1"})
        );
        assert_eq!(*posted.borrow(), 1);
        assert_eq!(phase_of(&path, ID), Phase::ReceiptPosted);
        drop(guard);
    }

    #[test]
    fn failed_receipt_stays_uncertain_but_ask_still_reports_pending() {
        let (guard, path) = home();
        let receipt = ask_with(
            &path,
            "grok-bot",
            ID,
            fetch_ok,
            |_, _| Ok("original-1".to_owned()),
            |_, _, _| Err(fail("reply_unavailable")),
        )
        .unwrap();
        assert_eq!(receipt["state"], "pending");
        assert_eq!(phase_of(&path, ID), Phase::ReceiptUncertain);
        drop(guard);
    }

    #[test]
    fn duplicate_ask_after_delivery_reports_answered() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::Answered, "original-1"));
        let receipt = ask_with(
            &path,
            "grok-bot",
            ID,
            |_, _| panic!("an answered question must not refetch"),
            |_, _| panic!("an answered question must not resend"),
            |_, _, _| panic!("an answered question must not reply"),
        )
        .unwrap();
        assert_eq!(
            receipt,
            json!({"state":"answered", "original_id":"original-1"})
        );
        drop(guard);
    }

    #[test]
    fn invalid_question_body_is_rejected_before_anything_is_recorded() {
        let (guard, path) = home();
        let big = "x".repeat(MAX_ORDINARY_REQUEST_BYTES + 1);
        let fetch = |_: &str, _: &str| {
            Ok(orca_mail::Question {
                handle: HANDLE.to_owned(),
                body: big,
            })
        };
        let error = ask_with(
            &path,
            "grok-bot",
            ID,
            fetch,
            |_, _| panic!(),
            |_, _, _| panic!(),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "invalid_question_body");
        assert!(!journal_path(&path).exists());
        drop(guard);
    }

    #[test]
    fn send_conflict_keeps_the_intent_for_a_same_key_retry() {
        let (guard, path) = home();
        let error = ask_with(
            &path,
            "grok-bot",
            ID,
            fetch_ok,
            |_, _| Err(io::ErrorKind::AlreadyExists.into()),
            |_, _, _| panic!(),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(phase_of(&path, ID), Phase::Intent);
        drop(guard);
    }

    #[test]
    fn same_question_id_is_rejected_across_peer_scopes_before_send() {
        let (guard, path) = home();
        ask_with(
            &path,
            "grok-bot",
            ID,
            fetch_ok,
            |_, _| Ok("original-1".to_owned()),
            reply_ok,
        )
        .unwrap();
        let error = ask_with(
            &path,
            "dot",
            ID,
            |_, _| panic!("mismatched peer fetch must not run"),
            |_, _| panic!("mismatched peer send must not run"),
            |_, _, _| panic!("mismatched peer reply must not run"),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        let journal = load(&journal_path(&path)).unwrap();
        assert_eq!(journal.requests[ID].peer, "grok-bot");
        assert_eq!(
            journal.requests[ID].original_id.as_deref(),
            Some("original-1")
        );
        drop(guard);
    }

    #[test]
    fn journal_keeps_over_one_hundred_answered_requests() {
        let (guard, path) = home();
        let mut journal = load(&journal_path(&path)).unwrap();
        for index in 0..120usize {
            journal.requests.insert(
                format!("msg_answered_{index:03}"),
                Entry {
                    peer: "grok-bot".to_owned(),
                    handle: HANDLE.to_owned(),
                    original_id: Some(format!("original-{index}")),
                    phase: Phase::Answered,
                    updated_at: 0,
                },
            );
        }
        save(&journal_path(&path), &journal).unwrap();
        assert_eq!(load(&journal_path(&path)).unwrap().requests.len(), 120);
        drop(guard);
    }

    #[test]
    fn sweep_without_a_journal_reports_zero_without_side_effects() {
        let (guard, path) = home();
        let swept = sweep_with(
            &path,
            |_, _| panic!("no poll"),
            |_, _, _| panic!("no reply"),
        )
        .unwrap();
        assert_eq!(swept, summary(0, 0, 0, 0));
        assert!(!journal_path(&path).with_extension("lock").exists());
        drop(guard);
    }

    #[test]
    fn sweep_posts_first_receipts_but_never_reposts_ambiguous_markers() {
        let (guard, path) = home();
        seed(
            &path,
            "msg_000000000001",
            entry(Phase::Queued, "original-1"),
        );
        seed(
            &path,
            "msg_000000000002",
            entry(Phase::ReceiptPosting, "original-2"),
        );
        seed(&path, "msg_000000000003", entry(Phase::Intent, ""));
        seed(
            &path,
            "msg_000000000004",
            entry(Phase::Answered, "original-4"),
        );
        let receipts = Rc::new(RefCell::new(Vec::new()));
        let receipt_ids = receipts.clone();
        let reply = move |handle: &str, id: &str, body: &str| {
            assert_eq!(handle, HANDLE);
            if body == QUEUED_NOTICE {
                receipt_ids.borrow_mut().push(id.to_owned());
            }
            Ok(())
        };
        let poll = |peer: &str, original: &str| {
            assert_eq!(peer, "grok-bot");
            Ok(match original {
                "original-1" => Some("Answer one".to_owned()),
                _ => None,
            })
        };
        let swept = sweep_with(&path, poll, reply).unwrap();
        assert_eq!(
            swept,
            json!({"state":"swept", "delivered":1, "pending":1, "uncertain":0, "awaiting_retry":1})
        );
        // Only the never-attempted receipt was posted; the interrupted one was
        // marked uncertain without a second post.
        assert_eq!(*receipts.borrow(), ["msg_000000000001".to_owned()]);
        assert_eq!(phase_of(&path, "msg_000000000001"), Phase::Answered);
        assert_eq!(phase_of(&path, "msg_000000000002"), Phase::ReceiptUncertain);
        drop(guard);
    }

    #[test]
    fn sweep_tolerates_hub_downtime_without_changing_records() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::ReceiptPosted, "original-1"));
        for _ in 0..2 {
            let swept = sweep_with(
                &path,
                |_, _| Err(fail("hub_unavailable")),
                |_, _, _| panic!("no answer is posted while the hub is down"),
            )
            .unwrap();
            assert_eq!(swept["pending"], 1);
            assert_eq!(phase_of(&path, ID), Phase::ReceiptPosted);
        }
        drop(guard);
    }

    #[test]
    fn unconfirmed_answer_is_surfaced_and_never_reposted() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::ReceiptPosted, "original-1"));
        let first = sweep_with(
            &path,
            |_, _| Ok(Some("Answer text".to_owned())),
            |_, _, _| Err(fail("reply_unavailable")),
        )
        .unwrap();
        assert_eq!(first["uncertain"], 1);
        assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
        // A later sweep counts it for manual reconciliation and never reposts.
        let second = sweep_with(
            &path,
            |_, _| panic!("an uncertain answer is not polled again"),
            |_, _, _| panic!("an uncertain answer is never reposted"),
        )
        .unwrap();
        assert_eq!(second["uncertain"], 1);
        assert_eq!(second["delivered"], 0);
        assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
        drop(guard);
    }

    #[test]
    fn sweep_delivers_the_exact_linked_answer_for_the_recorded_handle() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::ReceiptPosted, "original-1"));
        let answers = Rc::new(RefCell::new(Vec::new()));
        let recorded_answers = answers.clone();
        let reply = move |handle: &str, id: &str, body: &str| {
            recorded_answers
                .borrow_mut()
                .push((handle.to_owned(), id.to_owned(), body.to_owned()));
            Ok(())
        };
        let swept = sweep_with(&path, |_, _| Ok(Some("Exact answer".to_owned())), reply).unwrap();
        assert_eq!(swept["delivered"], 1);
        assert_eq!(
            *answers.borrow(),
            [(HANDLE.to_owned(), ID.to_owned(), "Exact answer".to_owned())]
        );
        assert_eq!(phase_of(&path, ID), Phase::Answered);
        drop(guard);
    }

    #[test]
    fn interrupted_answer_posting_is_uncertain_and_is_not_polled() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::AnswerPosting, "original-1"));
        let swept = sweep_with(
            &path,
            |_, _| panic!("interrupted final posts must not be polled"),
            |_, _, _| panic!("interrupted final posts must not be reposted"),
        )
        .unwrap();
        assert_eq!(swept["uncertain"], 1);
        assert_eq!(swept["delivered"], 0);
        assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
        drop(guard);
    }

    #[test]
    fn destination_not_ready_keeps_answer_pending() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::ReceiptPosted, "original-1"));
        let swept = sweep_with_ready(
            &path,
            |_, _| Ok(Some("Answer text".to_owned())),
            |_, _, _| panic!("offline destination must not receive a final post"),
            |_, _| false,
        )
        .unwrap();
        assert_eq!(swept["pending"], 1);
        assert_eq!(swept["delivered"], 0);
        assert_eq!(phase_of(&path, ID), Phase::ReceiptPosted);
        drop(guard);
    }

    #[test]
    fn explicit_confirmation_reposts_only_one_uncertain_final_answer() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::AnswerUncertain, "original-1"));
        let posted = Rc::new(RefCell::new(Vec::new()));
        let recorded = posted.clone();
        let result = confirm_undelivered_with(
            &path,
            ID,
            |peer, original| {
                assert_eq!((peer, original), ("grok-bot", "original-1"));
                Ok(Some("Confirmed answer".to_owned()))
            },
            move |handle, id, body| {
                recorded
                    .borrow_mut()
                    .push((handle.to_owned(), id.to_owned(), body.to_owned()));
                Ok(())
            },
            |peer, handle| {
                assert_eq!((peer, handle), ("grok-bot", HANDLE));
                true
            },
        )
        .unwrap();
        assert_eq!(result["delivered"], 1);
        assert_eq!(
            *posted.borrow(),
            [(
                HANDLE.to_owned(),
                ID.to_owned(),
                "Confirmed answer".to_owned()
            )]
        );
        assert_eq!(phase_of(&path, ID), Phase::Answered);
        drop(guard);
    }

    #[test]
    fn eight_concurrent_asks_send_and_post_once() {
        let (guard, path) = home();
        let barrier = Arc::new(Barrier::new(8));
        let sends = Arc::new(AtomicUsize::new(0));
        let receipts = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();
        for _ in 0..8 {
            let path = path.clone();
            let barrier = barrier.clone();
            let sends = sends.clone();
            let receipts = receipts.clone();
            threads.push(thread::spawn(move || {
                barrier.wait();
                ask_with(
                    &path,
                    "grok-bot",
                    ID,
                    |_, _| {
                        Ok(orca_mail::Question {
                            handle: HANDLE.to_owned(),
                            body: "Question text".to_owned(),
                        })
                    },
                    |_, _| {
                        sends.fetch_add(1, Ordering::SeqCst);
                        Ok("original-concurrent".to_owned())
                    },
                    |_, _, _| {
                        receipts.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                )
                .unwrap()
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(sends.load(Ordering::SeqCst), 1);
        assert_eq!(receipts.load(Ordering::SeqCst), 1);
        drop(guard);
    }

    #[test]
    fn two_concurrent_sweeps_post_one_answer() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::ReceiptPosted, "original-1"));
        let barrier = Arc::new(Barrier::new(2));
        let replies = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();
        for _ in 0..2 {
            let path = path.clone();
            let barrier = barrier.clone();
            let replies = replies.clone();
            threads.push(thread::spawn(move || {
                barrier.wait();
                sweep_with_ready(
                    &path,
                    |_, _| Ok(Some("Concurrent answer".to_owned())),
                    |_, _, _| {
                        replies.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                    |_, _| true,
                )
                .unwrap()
            }));
        }
        let mut delivered = 0;
        for thread in threads {
            delivered += thread.join().unwrap()["delivered"].as_u64().unwrap();
        }
        assert_eq!(replies.load(Ordering::SeqCst), 1);
        assert_eq!(delivered, 1);
        drop(guard);
    }
}
