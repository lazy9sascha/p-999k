//! Durable relay records for incoming Orca questions on a scoped connector.
//!
//! The sweep wakes the original bot without carrying mailbox data. Only a
//! scoped ask can claim an answer, once. The bot replies under its own identity.
use crate::{cloud_setup, orca_mail, orca_onboard, stdio_mcp};
use p_999k::{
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
const MAX_ATTEMPTS: u8 = 3;
const REVIEW_AFTER_SECS: i64 = 10 * 60;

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
    /// The original is on record. No wake is outstanding.
    Queued,
    /// Legacy receipt phases remain readable. New entries skip receipts.
    ReceiptPosting,
    /// The queued receipt reached Orca. The original is pending.
    ReceiptPosted,
    /// The receipt reply failed or was interrupted. Keep the answer flowing.
    ReceiptUncertain,
    /// Write ahead of agent send. A crash here requires review.
    Waking,
    WakeAccepted,
    /// The one tool response carrying the answer may have left the process.
    Claimed,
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
    #[serde(default)]
    attempts: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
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

fn mutate_phase(home: &Path, question_id: &str, phase: Phase) -> io::Result<()> {
    mutate_journal(home, |journal| {
        let Some(entry) = journal.requests.get_mut(question_id) else {
            return Err(fail("missing_journal_entry"));
        };
        entry.phase = phase;
        if phase == Phase::Answered {
            entry.error = None;
        }
        entry.updated_at = now();
        Ok(())
    })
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
    poll: impl FnOnce(&str, &str) -> io::Result<Option<String>>,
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
    if let Some(entry) = journal.requests.get(question_id)
        && let Some(original) = entry.original_id.as_deref()
    {
        let state = match entry.phase {
            Phase::WakeAccepted => {
                let answer =
                    poll(peer, original)?.ok_or_else(|| fail("linked_answer_unavailable"))?;
                // Never expose a second copy after a lost tool result.
                mutate_phase(home, question_id, Phase::Claimed)?;
                return Ok(json!({"state":"ready","answer":answer}));
            }
            Phase::Answered => "answered",
            Phase::Waking | Phase::Claimed | Phase::AnswerUncertain | Phase::AnswerPosting => {
                "uncertain"
            }
            _ => "pending",
        };
        return Ok(json!({"state":state,"original_id":entry.original_id}));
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
                    attempts: 0,
                    error: None,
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
        entry.original_id = Some(original.clone());
        entry.phase = Phase::Queued;
        entry.updated_at = now();
        Ok(())
    })?;

    Ok(json!({"state":"pending","original_id":original}))
}

pub(crate) fn diagnostics(home: &Path) -> Value {
    let Ok(journal) = load(&journal_path(home)) else {
        return json!({"error":"journal_unavailable"});
    };
    let mut codes = BTreeMap::new();
    let mut review = 0;
    for entry in journal.requests.values() {
        if let Some(code) = &entry.error {
            *codes.entry(orca_mail::safe_code(code)).or_insert(0usize) += 1;
        }
        if matches!(
            entry.phase,
            Phase::AnswerUncertain | Phase::AnswerPosting | Phase::Waking | Phase::Claimed
        ) {
            review += 1;
        }
    }
    json!({"errors":codes,"unconfirmed":review})
}

// Keep read-only Orca failures visible without rewriting the journal every tick.
fn record_error(home: &Path, id: &str, entry: &Entry, error: &io::Error) -> io::Result<()> {
    let code = orca_mail::safe_code(&error.to_string()).to_owned();
    if entry.error.as_ref() == Some(&code) {
        return Ok(());
    }
    eprintln!("999K Orca lookup failed ({code}). Requires Orca 1.4.314 or compatible.");
    mutate_journal(home, |journal| {
        journal
            .requests
            .get_mut(id)
            .ok_or_else(|| fail("missing_journal_entry"))?
            .error = Some(code);
        Ok(())
    })
}

fn sweep_with_ready(
    home: &Path,
    poll: impl Fn(&str, &str) -> io::Result<Option<String>>,
    wake: impl Fn(&str, &str) -> io::Result<()>,
    destination_ready: impl Fn(&str, &str) -> io::Result<bool>,
    delivered: impl Fn(&str, &str, &str) -> io::Result<bool>,
) -> io::Result<Value> {
    let path = journal_path(home);
    let mut confirmed = 0;
    let mut pending = 0;
    let mut uncertain = 0;
    let mut awaiting = 0;
    for (id, snapshot) in load(&path)?.requests {
        if snapshot.phase == Phase::Answered {
            continue;
        }
        if !valid_question_id(&id) {
            return Err(fail("invalid_question_id"));
        }
        let Some(_guard) = question_lock(home, &id, false)? else {
            continue;
        };
        let Some(entry) = load(&path)?.requests.remove(&id) else {
            continue;
        };
        match entry.phase {
            Phase::Intent => {
                awaiting += 1;
                continue;
            }
            Phase::Answered => continue,
            Phase::Waking | Phase::AnswerPosting => {
                mutate_phase(home, &id, Phase::AnswerUncertain)?;
                uncertain += 1;
                continue;
            }
            Phase::AnswerUncertain => {
                uncertain += 1;
                continue;
            }
            Phase::Claimed => {
                if let Some(original) = &entry.original_id
                    && let Ok(Some(body)) = poll(&entry.peer, original)
                    && match delivered(&entry.handle, &id, &body) {
                        Ok(found) => found,
                        Err(error) => {
                            record_error(home, &id, &entry, &error)?;
                            false
                        }
                    }
                {
                    mutate_phase(home, &id, Phase::Answered)?;
                    confirmed += 1;
                } else {
                    if now().saturating_sub(entry.updated_at) > REVIEW_AFTER_SECS {
                        mutate_phase(home, &id, Phase::AnswerUncertain)?;
                    }
                    uncertain += 1;
                }
                continue;
            }
            Phase::WakeAccepted => {
                if now().saturating_sub(entry.updated_at) > REVIEW_AFTER_SECS {
                    mutate_phase(home, &id, Phase::AnswerUncertain)?;
                    uncertain += 1;
                } else {
                    pending += 1;
                }
                continue;
            }
            Phase::Queued
            | Phase::ReceiptPosting
            | Phase::ReceiptPosted
            | Phase::ReceiptUncertain => {}
        }
        let original = entry
            .original_id
            .as_deref()
            .ok_or_else(|| fail("relay original not found"))?;
        if !matches!(poll(&entry.peer, original), Ok(Some(_))) {
            pending += 1;
            continue;
        }
        match destination_ready(&entry.peer, &entry.handle) {
            Ok(true) => {}
            Ok(false) => {
                pending += 1;
                continue;
            }
            Err(error) => {
                record_error(home, &id, &entry, &error)?;
                pending += 1;
                continue;
            }
        }
        mutate_phase(home, &id, Phase::Waking)?;
        let outcome = wake(&entry.handle, &id);
        mutate_journal(home, |journal| {
            let entry = journal
                .requests
                .get_mut(&id)
                .ok_or_else(|| fail("missing_journal_entry"))?;
            entry.attempts = entry.attempts.saturating_add(1);
            entry.updated_at = now();
            match outcome {
                Ok(()) => {
                    entry.phase = Phase::WakeAccepted;
                    entry.error = None;
                    pending += 1;
                }
                Err(error) => {
                    let code = orca_mail::safe_code(&error.to_string()).to_owned();
                    eprintln!(
                        "999K Orca agent send failed ({code}). Requires Orca 1.4.314 or compatible."
                    );
                    entry.error = Some(code);
                    if error.kind() == io::ErrorKind::ConnectionRefused
                        && entry.attempts < MAX_ATTEMPTS
                    {
                        entry.phase = Phase::Queued;
                        pending += 1;
                    } else {
                        entry.phase = Phase::AnswerUncertain;
                        uncertain += 1;
                    }
                }
            }
            Ok(())
        })?;
    }
    Ok(summary(confirmed, pending, uncertain, awaiting))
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
    poll_with_bearer(home, &bearer, peer, original)
}

fn poll_with_bearer(
    home: &Path,
    bearer: &Path,
    peer: &str,
    original: &str,
) -> io::Result<Option<String>> {
    let observed = stdio_mcp::orca_call(
        home,
        SENDER,
        bearer,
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
        |peer, original| poll_with_bearer(&home, bearer_file, peer, original),
    )
}

pub(crate) fn sweep(home: &Path) -> io::Result<Value> {
    let home = cloud_setup::require_home(home)?;
    sweep_with_ready(
        &home,
        |peer, original| poll_scoped(&home, peer, original),
        orca_mail::wake,
        orca_mail::destination_ready,
        orca_mail::delivered,
    )
}

fn confirm_undelivered(home: &Path, id: &str) -> io::Result<Value> {
    let home = cloud_setup::require_home(home)?;
    if !valid_question_id(id) {
        return Err(fail("invalid_question_id"));
    }
    let _guard = question_lock(&home, id, true)?;
    mutate_journal(&home, |journal| {
        let entry = journal
            .requests
            .get_mut(id)
            .ok_or_else(|| fail("relay journal entry not found"))?;
        if !matches!(
            entry.phase,
            Phase::AnswerUncertain | Phase::AnswerPosting | Phase::Waking | Phase::Claimed
        ) {
            return Err(fail("relay answer is not uncertain"));
        }
        entry.phase = Phase::Queued;
        entry.attempts = 0;
        entry.updated_at = now();
        Ok(summary(0, 1, 0, 0))
    })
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

    fn no_poll(_: &str, _: &str) -> io::Result<Option<String>> {
        panic!("unexpected poll")
    }

    fn entry(phase: Phase, original: &str) -> Entry {
        Entry {
            peer: "grok-bot".to_owned(),
            handle: HANDLE.to_owned(),
            original_id: (phase != Phase::Intent).then(|| original.to_owned()),
            phase,
            updated_at: 0,
            attempts: 0,
            error: None,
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
    fn ask_persists_intent_original_in_order() {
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
        let receipt = ask_with(&path, "grok-bot", ID, fetch_ok, send, no_poll).unwrap();
        assert_eq!(
            receipt,
            json!({"state":"pending", "original_id":"original-1"})
        );
        assert_eq!(*seen.borrow(), ["send"]);
        assert_eq!(phase_of(&path, ID), Phase::Queued);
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
            no_poll,
        )
        .unwrap();
        let receipt = ask_with(
            &path,
            "grok-bot",
            ID,
            |_, _| panic!("a repeat must not fetch"),
            |_, _| panic!("a repeat must not send"),
            |_, _| panic!("a repeat must not reply"),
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
        let receipt = ask_with(&path, "grok-bot", ID, fetch_ok, send, no_poll).unwrap();
        assert_eq!(receipt["original_id"], "original-9");
        assert_eq!(
            *keys.borrow(),
            [(ID.to_owned(), "Question text".to_owned())]
        );
        assert_eq!(phase_of(&path, ID), Phase::Queued);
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
            |_, _| panic!("an answered question must not reply"),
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
            |_, _| panic!(),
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
            |_, _| panic!(),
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
            no_poll,
        )
        .unwrap();
        let error = ask_with(
            &path,
            "dot",
            ID,
            |_, _| panic!("mismatched peer fetch must not run"),
            |_, _| panic!("mismatched peer send must not run"),
            |_, _| panic!("mismatched peer reply must not run"),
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
                    attempts: 0,
                    error: None,
                },
            );
        }
        save(&journal_path(&path), &journal).unwrap();
        assert_eq!(load(&journal_path(&path)).unwrap().requests.len(), 120);
        drop(guard);
    }

    #[test]
    fn eight_concurrent_asks_send_once() {
        let (guard, path) = home();
        let barrier = Arc::new(Barrier::new(8));
        let sends = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();
        for _ in 0..8 {
            let path = path.clone();
            let barrier = barrier.clone();
            let sends = sends.clone();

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
                    no_poll,
                )
                .unwrap()
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(sends.load(Ordering::SeqCst), 1);

        drop(guard);
    }

    #[test]
    fn two_concurrent_sweeps_wake_once() {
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
                    |_, _| {
                        replies.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                    |_, _| Ok(true),
                    |_, _, _| panic!(),
                )
                .unwrap()
            }));
        }
        let mut delivered = 0;
        for thread in threads {
            delivered += thread.join().unwrap()["delivered"].as_u64().unwrap();
        }
        assert_eq!(replies.load(Ordering::SeqCst), 1);
        assert_eq!(delivered, 0);
        drop(guard);
    }

    #[test]
    fn restart_at_each_boundary_never_replays_an_external_effect() {
        let (_guard, path) = home();
        for phase in [
            Phase::Intent,
            Phase::Queued,
            Phase::ReceiptPosting,
            Phase::ReceiptUncertain,
            Phase::Waking,
            Phase::WakeAccepted,
            Phase::Claimed,
            Phase::AnswerPosting,
            Phase::AnswerUncertain,
            Phase::Answered,
        ] {
            let mut record = entry(phase, "original");
            record.updated_at = now();
            seed(&path, ID, record);
            let mut expected = 0;
            if matches!(
                phase,
                Phase::Queued | Phase::ReceiptPosting | Phase::ReceiptUncertain
            ) {
                expected = 1;
            }
            let count = AtomicUsize::new(0);
            for _ in 0..2 {
                let result = sweep_with_ready(
                    &path,
                    |_, _| Ok(Some("body".into())),
                    |handle, id| {
                        assert_eq!((handle, id), (HANDLE, ID));
                        assert_eq!(phase_of(&path, id), Phase::Waking);
                        count.fetch_add(1, Ordering::Relaxed);
                        Err(fail("orca_unknown_outcome"))
                    },
                    |_, _| Ok(true),
                    |_, _, _| Ok(false),
                )
                .unwrap();
                assert_eq!(result["delivered"], 0);
            }
            assert_eq!(count.load(Ordering::Relaxed), expected);
            if expected == 1 {
                assert_eq!(diagnostics(&path)["errors"]["orca_unknown_outcome"], 1);
                assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
            }
        }
    }

    #[test]
    fn old_uncertain_entry_needs_owner_rearm_and_closed_chat_stays_pending() {
        let (_guard, path) = home();
        let legacy = json!({"requests":{(ID):{
            "phase":"answer_uncertain","handle":HANDLE,"peer":"grok-bot",
            "original_id":"original","updated_at":0
        }}});
        private_file::replace_private(&journal_path(&path), legacy.to_string().as_bytes()).unwrap();
        let sweep = || {
            sweep_with_ready(
                &path,
                |_, _| Ok(Some("body".into())),
                |_, _| panic!(),
                |_, _| Ok(false),
                |_, _, _| panic!(),
            )
            .unwrap()
        };
        assert_eq!(sweep()["uncertain"], 1);
        confirm_undelivered(&path, ID).unwrap();
        assert!(confirm_undelivered(&path, ID).is_err());
        assert_eq!(sweep()["pending"], 1);
        assert_eq!(phase_of(&path, ID), Phase::Queued);
    }

    #[test]
    fn downtime_leaves_pending_entry_untouched() {
        let (_guard, path) = home();
        assert_eq!(sweep(&path).unwrap(), summary(0, 0, 0, 0));
        seed(&path, ID, entry(Phase::Queued, "original"));
        let result = sweep_with_ready(
            &path,
            |_, _| Err(fail("offline")),
            |_, _| panic!(),
            |_, _| panic!(),
            |_, _, _| panic!(),
        )
        .unwrap();
        assert_eq!(result["pending"], 1);
        assert_eq!(phase_of(&path, ID), Phase::Queued);
    }
}
