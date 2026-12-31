//! Durable relay records for incoming Orca questions on a scoped connector.
//!
//! The sweep wakes the original bot without carrying mailbox data. Only a
//! native `relay-complete` run from the genuine bot chat can claim an
//! answer, once, and it posts under that chat's own identity. Pending stays local.
use crate::orca_onboard::{LEGACY_SENDER, RELAY_SENDER};
use crate::{ask, cloud_setup, orca_mail, orca_onboard, stdio_mcp};
use p_999k::{MAX_REQUEST_WRITE_BYTES, mailbox_tools::common_ordinary_body_is_valid, private_file};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env,
    ffi::OsStr,
    fs::{File, OpenOptions},
    io::{self, Read},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

pub(crate) const JOURNAL: &str = "orca-ask-journal.json";
pub(crate) const JOURNAL_LIMIT: u64 = 8 * 1024 * 1024;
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
    // Older connectors could post a queue receipt before waking the bot.
    ReceiptPosting,
    ReceiptPosted,
    ReceiptUncertain,
    /// Write ahead of agent send. A crash here requires review.
    Waking,
    WakeAccepted,
    /// A native completion command claimed the answer and started one post
    /// attempt. Delivery is unconfirmed until the sweep proves the row.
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
    /// The mailbox that sends the original. An entry without it is older than
    /// orca-relay and belongs to codex-cloud for its whole life.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sender: Option<String>,
    peer: String,
    handle: String,
    original_id: Option<String>,
    phase: Phase,
    /// Set only at creation. Older phases can lose receipt history on wake.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    answer_only: bool,
    updated_at: i64,
    /// The Orca run that owns the question, observed with the question. It
    /// lets verification skip the bot inbox. Entries from older connectors
    /// have none and re-locate the question instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
    #[serde(default)]
    attempts: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

impl Entry {
    fn sender(&self) -> io::Result<&'static str> {
        match self.sender.as_deref() {
            None => Ok(LEGACY_SENDER),
            Some(RELAY_SENDER) => Ok(RELAY_SENDER),
            Some(_) => Err(fail("relay_sender_unknown")),
        }
    }

    /// The phase from which the sweep wakes the chat.
    fn before_wake(&self) -> Phase {
        if self.answer_only {
            Phase::Queued
        } else {
            Phase::ReceiptUncertain
        }
    }
}

/// The mailbox pair of one relayed question.
#[derive(Clone, Copy)]
struct Pair<'a> {
    sender: &'a str,
    peer: &'a str,
}

/// A linked reply. The responder is the sender that the hub set on its envelope.
struct Answer {
    body: String,
    responder: String,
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

/// Move an entry to review with a fixed, redacted code in one write.
/// The hub was busy or it did not complete the check, so the answer is pending.
fn no_answer_now<T>(found: &io::Result<T>) -> bool {
    matches!(found, Err(error) if error.kind() == io::ErrorKind::ResourceBusy)
}

/// The chat stops on `pending`, so the sweep must wake it again. Nothing claimed the answer.
fn wake_again(home: &Path, question_id: &str, entry: &Entry) -> io::Result<()> {
    mutate_phase(home, question_id, entry.before_wake())
}

enum PolledAnswer {
    Pending,
    Failed(io::Error),
    Absent,
    Ready(Answer),
}

/// A busy check rearms the wake and stays quiet while an attempt remains. After
/// the sweep has used every attempt, the entry stays in review and the caller
/// still gets `pending`. Any other poll fault records the hub cause and still
/// returns that fault. A wake does not start here.
fn polled_unclaimed(
    home: &Path,
    question_id: &str,
    entry: &Entry,
    found: io::Result<Option<Answer>>,
) -> io::Result<PolledAnswer> {
    match found {
        Err(error) if error.kind() == io::ErrorKind::ResourceBusy => {
            if entry.attempts < MAX_ATTEMPTS {
                wake_again(home, question_id, entry)?;
            } else {
                let code = recorded_code(&error, true);
                review_with_code(home, question_id, &code)?;
            }
            Ok(PolledAnswer::Pending)
        }
        Err(error) => {
            record_error(home, question_id, entry, &error, true)?;
            if entry.attempts < MAX_ATTEMPTS {
                wake_again(home, question_id, entry)?;
            } else {
                let code = recorded_code(&error, true);
                review_with_code(home, question_id, &code)?;
            }
            Ok(PolledAnswer::Failed(error))
        }
        Ok(None) => Ok(PolledAnswer::Absent),
        Ok(Some(answer)) => Ok(PolledAnswer::Ready(answer)),
    }
}

fn review_with_code(home: &Path, question_id: &str, code: &str) -> io::Result<()> {
    mutate_journal(home, |journal| {
        let entry = journal
            .requests
            .get_mut(question_id)
            .ok_or_else(|| fail("missing_journal_entry"))?;
        entry.phase = Phase::AnswerUncertain;
        entry.error = Some(code.to_owned());
        entry.updated_at = now();
        Ok(())
    })
}

fn check_body(body: &str) -> io::Result<()> {
    if body.len() > MAX_REQUEST_WRITE_BYTES || !common_ordinary_body_is_valid(body) {
        return Err(fail("invalid_question_body"));
    }
    Ok(())
}

/// Bot guidance for one native command. The argv carries the actual
/// binary and home, so a custom hub home needs no extra steps.
fn completion(home: &Path, question_id: &str) -> Value {
    let mut guidance = json!({
        "instruction": "Run argv once from this chat, then stop. It posts the exact linked answer under this chat's own identity. Never retry it or post the answer yourself."
    });
    if let (Some(home), Some(executable)) = (
        home.to_str(),
        std::env::current_exe()
            .ok()
            .as_deref()
            .and_then(Path::to_str),
    ) {
        guidance["argv"] = json!([
            executable,
            "relay-complete",
            "--home",
            home,
            "--question-id",
            question_id
        ]);
    }
    guidance
}

/// Only for recognizing a receipt left by an older connector.
fn legacy_acceptance(peer: &str) -> Option<String> {
    orca_onboard::PEERS
        .iter()
        .find(|(id, _)| *id == peer)
        .map(|(_, name)| format!("999K queued the question. Waiting for {name}."))
}

fn ask_with(
    home: &Path,
    peer: &str,
    question_id: &str,
    fetch: impl FnOnce(&str, &str) -> io::Result<orca_mail::Question>,
    send: impl FnOnce(&str, &str) -> io::Result<String>,
    poll: impl FnOnce(Pair<'_>, &str) -> io::Result<Option<Answer>>,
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
        let sender = entry.sender()?;
        let state = match entry.phase {
            Phase::WakeAccepted => {
                let found = poll(Pair { sender, peer }, original);
                match polled_unclaimed(home, question_id, entry, found)? {
                    PolledAnswer::Pending => {
                        return Ok(json!({
                            "state":"pending","original_id":entry.original_id,"sender":sender
                        }));
                    }
                    PolledAnswer::Failed(error) => return Err(error),
                    PolledAnswer::Absent => return Err(fail("linked_answer_unavailable")),
                    // The answer stays in the queue. A native command completes
                    // it from this chat, so the raw text never crosses a model
                    // or a shell, and the claim is not taken here.
                    PolledAnswer::Ready(answer) => {
                        return Ok(json!({
                            "state":"ready",
                            "original_id": entry.original_id,
                            "sender": sender,
                            "responder": answer.responder,
                            "complete": completion(home, question_id),
                        }));
                    }
                }
            }
            Phase::Answered => "answered",
            Phase::Waking | Phase::Claimed | Phase::AnswerUncertain | Phase::AnswerPosting => {
                "uncertain"
            }
            _ => "pending",
        };
        return Ok(json!({"state":state,"original_id":entry.original_id,"sender":sender}));
    }
    // Without a recorded original, only the recorded sender may try again.
    if let Some(entry) = journal.requests.get(question_id)
        && entry.sender()? != RELAY_SENDER
    {
        return Err(fail("relay_legacy_send_unconfirmed"));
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
                    sender: Some(RELAY_SENDER.to_owned()),
                    peer: peer.to_owned(),
                    handle: question.handle.clone(),
                    original_id: None,
                    phase: Phase::Intent,
                    answer_only: true,
                    updated_at: now(),
                    run_id: Some(question.run_id.clone()),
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

    Ok(json!({"state":"pending","original_id":original,"sender":RELAY_SENDER}))
}

/// A stored hub code uses the hub filter. Anything else uses the Orca filter.
fn shown_code(code: &str) -> String {
    stdio_mcp::hub_error_code(code)
        .map(str::to_owned)
        .unwrap_or_else(|| orca_mail::safe_code(code).to_owned())
}

pub(crate) fn diagnostics(home: &Path) -> Value {
    let Ok(journal) = load(&journal_path(home)) else {
        return json!({"error":"journal_unavailable"});
    };
    let mut codes = BTreeMap::new();
    let mut review = 0;
    for entry in journal.requests.values() {
        if let Some(code) = &entry.error {
            *codes.entry(shown_code(code)).or_insert(0usize) += 1;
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

#[cfg(test)]
thread_local! {
    static LOOKUP_LINES: std::cell::RefCell<Vec<String>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// The text that `record_error` prints. A hub fault names the hub. An Orca fault names Orca.
fn lookup_failure_line(code: &str, hub: bool) -> String {
    if hub {
        format!("999K hub lookup failed ({code}).")
    } else {
        format!("999K Orca lookup failed ({code}). Requires Orca 1.4.314 or compatible.")
    }
}

fn recorded_code(error: &io::Error, hub: bool) -> String {
    let text = error.to_string();
    if hub {
        return stdio_mcp::hub_error_code(&text)
            .unwrap_or("hub_lookup_failed")
            .to_owned();
    }
    orca_mail::safe_code(&text).to_owned()
}

// Keep read-only failures visible without rewriting the journal every tick.
// `hub` is true for every fault of a poll. The error kind does not decide it.
fn record_error(
    home: &Path,
    id: &str,
    entry: &Entry,
    error: &io::Error,
    hub: bool,
) -> io::Result<()> {
    let code = recorded_code(error, hub);
    if entry.error.as_ref() == Some(&code) {
        return Ok(());
    }
    let line = lookup_failure_line(&code, hub);
    eprintln!("{line}");
    #[cfg(test)]
    LOOKUP_LINES.with(|lines| lines.borrow_mut().push(line));
    mutate_journal(home, |journal| {
        journal
            .requests
            .get_mut(id)
            .ok_or_else(|| fail("missing_journal_entry"))?
            .error = Some(code);
        Ok(())
    })
}

fn clear_error(home: &Path, id: &str, entry: &Entry) -> io::Result<()> {
    if entry.error.is_none() {
        return Ok(());
    }
    mutate_journal(home, |journal| {
        journal
            .requests
            .get_mut(id)
            .ok_or_else(|| fail("missing_journal_entry"))?
            .error = None;
        Ok(())
    })
}

fn clear_recorded(home: &Path, id: &str, entry: &mut Entry) -> io::Result<()> {
    clear_error(home, id, entry)?;
    entry.error = None;
    Ok(())
}

/// The journal does not say which check stored a code. The Orca filter only keeps a code with an
/// underscore, and only a hub poll writes a `hub_` code. Any other code with an underscore can
/// be an Orca delivery error.
fn only_a_hub_poll_stores(code: &str) -> bool {
    code.starts_with("hub_") || orca_mail::safe_code(code) != code
}

fn sweep_with_ready(
    home: &Path,
    poll: impl Fn(Pair<'_>, &str) -> io::Result<Option<Answer>>,
    wake: impl Fn(&str, &str) -> io::Result<()>,
    destination_ready: impl Fn(&str, &str) -> io::Result<bool>,
    delivered: impl Fn(&str, &str, Option<&str>, &str, &str) -> io::Result<orca_mail::Delivery>,
) -> io::Result<Value> {
    let path = journal_path(home);
    let mut confirmed = 0;
    let mut pending = 0;
    let mut uncertain = 0;
    let mut awaiting = 0;
    let mut skipped = 0;
    for (id, snapshot) in load(&path)?.requests {
        if snapshot.phase == Phase::Answered {
            continue;
        }
        if !valid_question_id(&id) {
            return Err(fail("invalid_question_id"));
        }
        let Some(_guard) = question_lock(home, &id, false)? else {
            // Another process holds this lock. Its outcome is unknown here.
            skipped += 1;
            continue;
        };
        let Some(mut entry) = load(&path)?.requests.remove(&id) else {
            continue;
        };
        let Ok(sender) = entry.sender() else {
            uncertain += 1;
            continue;
        };
        let pair = Pair {
            sender,
            peer: &entry.peer,
        };
        match entry.phase {
            // An unconfirmed codex-cloud send is never retried.
            Phase::Intent if sender != RELAY_SENDER => {
                uncertain += 1;
                continue;
            }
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
                // A completion command claimed the answer. Only the run
                // inbox decides the outcome; a duplicate always goes to review.
                let found = entry
                    .original_id
                    .as_deref()
                    .map(|original| poll(pair, original));
                if found.as_ref().is_some_and(no_answer_now) {
                    pending += 1;
                    continue;
                }
                // A hub fault keeps the claim, including after the review age.
                // A later sweep only verifies delivery. It does not post again.
                if let Some(Err(error)) = &found {
                    record_error(home, &id, &entry, error, true)?;
                    uncertain += 1;
                    continue;
                }
                // The hub poll succeeded without an answer. An older hub code is stale.
                if matches!(found, Some(Ok(None)))
                    && entry.error.as_deref().is_some_and(only_a_hub_poll_stores)
                {
                    clear_recorded(home, &id, &mut entry)?;
                }
                let answer = found
                    .and_then(|found| found.ok().flatten())
                    .map(|answer| answer.body);
                // An answer with the acceptance's exact text cannot be told
                // apart from it in the run inbox.
                if !entry.answer_only
                    && answer.is_some()
                    && answer == legacy_acceptance(&entry.peer)
                {
                    review_with_code(home, &id, "orca_ambiguous_reply")?;
                    uncertain += 1;
                    continue;
                }
                let verified = answer.as_deref().map(|body| {
                    delivered(
                        &entry.peer,
                        &entry.handle,
                        entry.run_id.as_deref(),
                        &id,
                        body,
                    )
                });
                match verified {
                    Some(Ok(orca_mail::Delivery::Confirmed)) => {
                        mutate_phase(home, &id, Phase::Answered)?;
                        confirmed += 1;
                    }
                    Some(Ok(orca_mail::Delivery::Duplicate)) => {
                        review_with_code(home, &id, "orca_duplicate_reply")?;
                        uncertain += 1;
                    }
                    Some(Ok(orca_mail::Delivery::Pending)) => {
                        // The hub poll succeeded. The cause from the failed poll is stale.
                        clear_recorded(home, &id, &mut entry)?;
                        if now().saturating_sub(entry.updated_at) > REVIEW_AFTER_SECS {
                            mutate_phase(home, &id, Phase::AnswerUncertain)?;
                        }
                        uncertain += 1;
                    }
                    Some(Err(error)) => {
                        record_error(home, &id, &entry, &error, false)?;
                        if now().saturating_sub(entry.updated_at) > REVIEW_AFTER_SECS {
                            mutate_phase(home, &id, Phase::AnswerUncertain)?;
                        }
                        uncertain += 1;
                    }
                    None => {
                        if now().saturating_sub(entry.updated_at) > REVIEW_AFTER_SECS {
                            mutate_phase(home, &id, Phase::AnswerUncertain)?;
                        }
                        uncertain += 1;
                    }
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
        // A busy or incomplete check can succeed later. Record nothing for it.
        // Any other fault stays pending in the same phase, so a later sweep can deliver.
        // Clear a recovered fault only. A destination fault must still see the
        // recorded code, so the same Orca error prints once.
        match poll(pair, original) {
            Ok(None) => {
                clear_recorded(home, &id, &mut entry)?;
                pending += 1;
                continue;
            }
            Ok(Some(_)) => {}
            Err(error) if error.kind() == io::ErrorKind::ResourceBusy => {
                pending += 1;
                continue;
            }
            Err(error) => {
                record_error(home, &id, &entry, &error, true)?;
                pending += 1;
                continue;
            }
        }
        // A journal from an earlier build can hold a queued entry that used every wake.
        if entry.attempts >= MAX_ATTEMPTS {
            let code = entry.error.as_deref().unwrap_or("hub_lookup_failed");
            review_with_code(home, &id, code)?;
            uncertain += 1;
            continue;
        }
        match destination_ready(&entry.peer, &entry.handle) {
            Ok(ready) => {
                clear_recorded(home, &id, &mut entry)?;
                if !ready {
                    pending += 1;
                    continue;
                }
            }
            Err(error) => {
                record_error(home, &id, &entry, &error, false)?;
                pending += 1;
                continue;
            }
        }
        let before = entry.phase;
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
                        // Restore the receipt record with the retry.
                        entry.phase = before;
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
    Ok(summary(confirmed, pending, uncertain, awaiting, skipped))
}

fn summary(
    delivered: usize,
    pending: usize,
    uncertain: usize,
    awaiting: usize,
    skipped: usize,
) -> Value {
    json!({
        "state": "swept",
        "delivered": delivered,
        "pending": pending,
        "uncertain": uncertain,
        "awaiting_retry": awaiting,
        "skipped": skipped,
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
        RELAY_SENDER,
        bearer_file,
        Some(peer),
        "p-999k_send",
        json!({"recipient": peer, "idempotency_key": key, "body": body}),
    )?;
    if receipt["message"]["envelope"]["sender"]
        .as_str()
        .is_some_and(|sender| sender != RELAY_SENDER)
    {
        return Err(fail("invalid_queue_receipt"));
    }
    receipt["message"]["id"]
        .as_str()
        .or(receipt["message_id"].as_str())
        .map(str::to_owned)
        .filter(|id| !id.trim().is_empty() && id.len() <= 128)
        .ok_or_else(|| fail("invalid_queue_receipt"))
}

/// Read with the authority of the recorded sender.
fn poll_scoped(home: &Path, pair: Pair<'_>, original: &str) -> io::Result<Option<Answer>> {
    let bearer = orca_onboard::resolve_bearer_file(home, pair.sender)
        .map_err(|_| fail("sender_credential_unavailable"))?;
    poll_with_bearer(home, &bearer, pair, original)
}

fn poll_with_bearer(
    home: &Path,
    bearer: &Path,
    pair: Pair<'_>,
    original: &str,
) -> io::Result<Option<Answer>> {
    // The scoped wait returns only a reply that links this pair and original.
    let observed = stdio_mcp::orca_call(
        home,
        pair.sender,
        bearer,
        Some(pair.peer),
        "p-999k_wait",
        json!({"in_reply_to": original, "timeout_ms": 0}),
    )?;
    if observed["message"].is_null() {
        return Ok(None);
    }
    let envelope = &observed["message"]["envelope"];
    match (envelope["body"].as_str(), envelope["sender"].as_str()) {
        (Some(body), Some(responder)) => Ok(Some(Answer {
            body: body.to_owned(),
            responder: responder.to_owned(),
        })),
        _ => Err(fail("invalid_linked_reply")),
    }
}

/// `connector` is the mailbox of the calling bot's connector and `bearer_file`
/// its credential.
pub(crate) fn ask(
    home: &Path,
    connector: &str,
    bearer_file: &Path,
    peer: &str,
    question_id: &str,
) -> io::Result<Value> {
    let home = cloud_setup::require_home(home)?;
    // Refuse work the late-answer flow cannot finish: fail closed before
    // the question is queued.
    orca_mail::cli_supported()?;
    if connector != RELAY_SENDER {
        // An old connector may only finish what codex-cloud already recorded.
        let recorded = load(&journal_path(&home))?
            .requests
            .get(question_id)
            .is_some_and(|entry| entry.sender.is_none());
        if !recorded {
            return Err(fail("relay_rebind_required"));
        }
    }
    ask_with(
        &home,
        peer,
        question_id,
        |peer, id| {
            let question = orca_mail::question(peer, id)?;
            // An older bot may have sent this question without a journal entry.
            if ask::legacy_may_have_sent(&home, RELAY_SENDER, peer, id, &question.body)
                .map_err(fail)?
            {
                return Err(fail("relay_legacy_request_exists"));
            }
            Ok(question)
        },
        |key, body| send_scoped(&home, bearer_file, peer, key, body),
        |pair, original| {
            if pair.sender == connector {
                poll_with_bearer(&home, bearer_file, pair, original)
            } else {
                poll_scoped(&home, pair, original)
            }
        },
    )
}

pub(crate) fn sweep(home: &Path) -> io::Result<Value> {
    let home = cloud_setup::require_home(home)?;
    sweep_with_ready(
        &home,
        |pair, original| poll_scoped(&home, pair, original),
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
        entry.phase = entry.before_wake();
        entry.attempts = 0;
        entry.updated_at = now();
        Ok(summary(0, 1, 0, 0, 0))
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

/// Lock one question and load it for its own authenticated bot chat.
fn own_question(
    home: &Path,
    question_id: &str,
    agent_session: Option<&OsStr>,
    tool_session: bool,
) -> io::Result<(PathBuf, File, Entry)> {
    let home = cloud_setup::require_home(home)?;
    if !valid_question_id(question_id) {
        return Err(fail("invalid_question_id"));
    }
    let Some(guard) = question_lock(&home, question_id, true)? else {
        return Err(fail("relay journal question lock unavailable"));
    };
    let Some(entry) = load(&journal_path(&home))?.requests.remove(question_id) else {
        return Err(fail("missing_journal_entry"));
    };
    if !orca_onboard::ask_relay_peer(&entry.peer) {
        return Err(fail("relay_answer_out_of_scope"));
    }
    // Only the genuine bot chat may claim its own question.
    if !orca_mail::caller_matches(&entry.peer, &entry.handle, agent_session, tool_session) {
        return Err(fail("relay_session_mismatch"));
    }
    Ok((home, guard, entry))
}

fn accept_with(
    home: &Path,
    question_id: &str,
    agent_session: Option<&OsStr>,
    tool_session: bool,
) -> io::Result<Value> {
    let (_, _guard, entry) = own_question(home, question_id, agent_session, tool_session)?;
    if entry.original_id.is_none() {
        return Err(fail("relay_original_missing"));
    }
    // Compatibility for cached commands. No reply capability or journal write.
    let sender = entry.sender()?;
    match entry.phase {
        Phase::Queued => Ok(json!({"state":"pending","sender":sender})),
        Phase::ReceiptPosted => Ok(json!({"state":"accepted","sender":sender})),
        Phase::ReceiptPosting | Phase::ReceiptUncertain => Err(fail("relay_acceptance_uncertain")),
        _ => Err(fail("relay_acceptance_not_pending")),
    }
}

fn complete_with(
    home: &Path,
    question_id: &str,
    agent_session: Option<&OsStr>,
    tool_session: bool,
    poll: impl FnOnce(Pair<'_>, &str) -> io::Result<Option<Answer>>,
    reply: impl FnOnce(&str, &str) -> io::Result<()>,
) -> io::Result<Value> {
    let (home, _guard, entry) = own_question(home, question_id, agent_session, tool_session)?;
    if entry.phase != Phase::WakeAccepted {
        return Err(fail("relay_answer_not_ready"));
    }
    let original = entry
        .original_id
        .clone()
        .ok_or_else(|| fail("relay_original_missing"))?;
    let sender = entry.sender()?;
    let pair = Pair {
        sender,
        peer: &entry.peer,
    };
    // Read-only: safe to repeat while nothing has been claimed.
    let found = poll(pair, &original);
    let answer = match polled_unclaimed(&home, question_id, &entry, found)? {
        PolledAnswer::Pending => return Ok(json!({"state":"pending","sender":sender})),
        PolledAnswer::Failed(error) => return Err(error),
        PolledAnswer::Absent => return Err(fail("linked_answer_unavailable")),
        PolledAnswer::Ready(answer) => answer,
    };
    // One write-ahead claim under the lock, before the post attempt. A
    // crash from here on can never silently post a second answer.
    mutate_phase(&home, question_id, Phase::Claimed)?;
    match reply(question_id, &answer.body) {
        // The sweep proves the delivered row before the journal answers.
        Ok(()) => Ok(json!({"state":"posted","sender":sender,"responder":answer.responder})),
        Err(error) => {
            let code = orca_mail::safe_code(&error.to_string()).to_owned();
            eprintln!("999K Orca reply failed ({code}). Requires review before rearm.");
            review_with_code(&home, question_id, &code)?;
            Err(io::Error::new(error.kind(), code))
        }
    }
}

// Check presence only. Orca authenticates the inherited tool session.
fn tool_session() -> io::Result<bool> {
    match env::var_os("ORCA_AGENT_SESSION_TOOL_TOKEN") {
        None => Ok(false),
        Some(token) if token.is_empty() => Err(fail("relay_session_mismatch")),
        Some(_) => Ok(true),
    }
}

/// CLI entry: `999k relay-accept --home DIR --question-id ID`.
///
/// Authenticate a legacy caller and report local status only.
pub(crate) fn accept(home: Option<PathBuf>, question_id: &str) -> io::Result<Value> {
    let home = cloud_setup::resolve_home(home);
    orca_mail::cli_supported()?;
    accept_with(
        &home,
        question_id,
        env::var_os("ORCA_AGENT_SESSION_ID").as_deref(),
        tool_session()?,
    )
}

/// CLI entry: `999k relay-complete --home DIR --question-id ID`.
///
/// Called from the bot's own chat after `p-999k_ask` reported ready. It
/// posts the exact linked answer natively under that chat's identity.
pub(crate) fn complete(home: Option<PathBuf>, question_id: &str) -> io::Result<Value> {
    let home = cloud_setup::resolve_home(home);
    orca_mail::cli_supported()?;
    complete_with(
        &home,
        question_id,
        env::var_os("ORCA_AGENT_SESSION_ID").as_deref(),
        tool_session()?,
        |pair, original| poll_scoped(&home, pair, original),
        orca_mail::reply,
    )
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
    use std::time::Duration;

    const ID: &str = "msg_0123456789ab";
    const HANDLE: &str = "orca_session_id:fakechat";
    const RUN: &str = "run_fixture";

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
            run_id: RUN.to_owned(),
        })
    }

    fn answer(body: &str) -> io::Result<Option<Answer>> {
        Ok(Some(Answer {
            body: body.to_owned(),
            responder: "grok-bot".to_owned(),
        }))
    }

    fn no_poll(_: Pair<'_>, _: &str) -> io::Result<Option<Answer>> {
        panic!("unexpected poll")
    }

    fn entry(phase: Phase, original: &str) -> Entry {
        Entry {
            sender: Some(RELAY_SENDER.to_owned()),
            peer: "grok-bot".to_owned(),
            handle: HANDLE.to_owned(),
            original_id: (phase != Phase::Intent).then(|| original.to_owned()),
            phase,
            answer_only: false,
            updated_at: 0,
            run_id: (phase != Phase::Intent).then(|| RUN.to_owned()),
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

    fn take_lookup_lines() -> Vec<String> {
        LOOKUP_LINES.with(|lines| std::mem::take(&mut *lines.borrow_mut()))
    }

    fn stored_error(path: &Path, question_id: &str) -> Option<String> {
        load(&journal_path(path))
            .unwrap()
            .requests
            .get(question_id)
            .and_then(|entry| entry.error.clone())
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
        assert_eq!(receipt["state"], "pending");
        assert_eq!(receipt["original_id"], "original-1");
        assert!(receipt.get("accept").is_none());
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
        assert_eq!(receipt["state"], "pending");
        assert_eq!(receipt["original_id"], "original-1");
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
            json!({"state":"answered", "original_id":"original-1", "sender":"orca-relay"})
        );
        drop(guard);
    }

    #[test]
    fn invalid_question_body_is_rejected_before_anything_is_recorded() {
        let (guard, path) = home();
        let big = "x".repeat(MAX_REQUEST_WRITE_BYTES + 1);
        let fetch = |_: &str, _: &str| {
            Ok(orca_mail::Question {
                handle: HANDLE.to_owned(),
                body: big,
                run_id: RUN.to_owned(),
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
                    sender: None,
                    peer: "grok-bot".to_owned(),
                    handle: HANDLE.to_owned(),
                    original_id: Some(format!("original-{index}")),
                    phase: Phase::Answered,
                    answer_only: true,
                    updated_at: 0,
                    run_id: Some(RUN.to_owned()),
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
                            run_id: RUN.to_owned(),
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
                    |_, _| answer("Concurrent answer"),
                    |_, _| {
                        replies.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                    |_, _| Ok(true),
                    |_, _, _, _, _| panic!(),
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
                    |_, _| answer("body"),
                    |handle, id| {
                        assert_eq!((handle, id), (HANDLE, ID));
                        assert_eq!(phase_of(&path, id), Phase::Waking);
                        count.fetch_add(1, Ordering::Relaxed);
                        Err(fail("orca_unknown_outcome"))
                    },
                    |_, _| Ok(true),
                    |_, _, _, _, _| Ok(orca_mail::Delivery::Pending),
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
                |_, _| answer("body"),
                |_, _| panic!(),
                |_, _| Ok(false),
                |_, _, _, _, _| panic!(),
            )
            .unwrap()
        };
        assert_eq!(sweep()["uncertain"], 1);
        confirm_undelivered(&path, ID).unwrap();
        assert!(confirm_undelivered(&path, ID).is_err());
        assert_eq!(sweep()["pending"], 1);
        assert_eq!(phase_of(&path, ID), Phase::ReceiptUncertain);
    }

    #[test]
    fn an_interrupted_or_rearmed_acceptance_is_never_posted_again() {
        let (_guard, path) = home();
        let accept = |session: &str| accept_with(&path, ID, Some(OsStr::new(session)), false);
        let refused_wake = || {
            sweep_with_ready(
                &path,
                |_, _| answer("body"),
                |_, _| Err(io::ErrorKind::ConnectionRefused.into()),
                |_, _| Ok(true),
                |_, _, _, _, _| panic!(),
            )
            .unwrap()
        };
        // A crash after the write-ahead record, then a retried wake.
        for phase in [Phase::ReceiptPosting, Phase::ReceiptUncertain] {
            seed(&path, ID, entry(phase, "original"));
            for _ in 0..2 {
                assert_eq!(
                    accept("fakechat").unwrap_err().to_string(),
                    "relay_acceptance_uncertain"
                );
            }
            assert_eq!(refused_wake()["pending"], 1);
            assert_eq!(phase_of(&path, ID), phase);
        }
        // A retried wake keeps a posted acceptance on record.
        seed(&path, ID, entry(Phase::ReceiptPosted, "original"));
        assert_eq!(refused_wake()["pending"], 1);
        assert_eq!(
            accept("fakechat").unwrap(),
            json!({"state":"accepted","sender":"orca-relay"})
        );
        assert_eq!(
            accept("otherchat").unwrap_err().to_string(),
            "relay_session_mismatch"
        );
        for (phase, error) in [
            (Phase::Intent, "relay_original_missing"),
            (Phase::WakeAccepted, "relay_acceptance_not_pending"),
            (Phase::Claimed, "relay_acceptance_not_pending"),
            (Phase::Answered, "relay_acceptance_not_pending"),
        ] {
            seed(&path, ID, entry(phase, "original"));
            assert_eq!(accept("fakechat").unwrap_err().to_string(), error);
        }
    }

    #[test]
    fn downtime_leaves_pending_entry_untouched() {
        let (_guard, path) = home();
        assert_eq!(sweep(&path).unwrap(), summary(0, 0, 0, 0, 0));
        seed(&path, ID, entry(Phase::Queued, "original"));
        let result = sweep_with_ready(
            &path,
            |_, _| Err(fail("offline")),
            |_, _| panic!(),
            |_, _| panic!(),
            |_, _, _, _, _| panic!(),
        )
        .unwrap();
        assert_eq!(result["pending"], 1);
        assert_eq!(phase_of(&path, ID), Phase::Queued);
        assert_eq!(stored_error(&path, ID).as_deref(), Some("offline"));
    }

    #[test]
    fn a_refused_connection_on_a_poll_is_a_hub_fault() {
        let (_guard, path) = home();
        seed(&path, ID, entry(Phase::Queued, "original"));
        let result = sweep_with_ready(
            &path,
            |_, _| Err(io::ErrorKind::ConnectionRefused.into()),
            |_, _| panic!("a refused poll must not wake"),
            |_, _| panic!("a refused poll must not wake"),
            |_, _, _, _, _| panic!("a refused poll must not deliver"),
        )
        .unwrap();
        assert_eq!(result["pending"], 1);
        assert_eq!(phase_of(&path, ID), Phase::Queued);
        assert_eq!(
            stored_error(&path, ID).as_deref(),
            Some("hub_lookup_failed")
        );
    }

    #[test]
    fn a_busy_or_incomplete_poll_stays_pending_and_records_no_error() {
        let (_guard, path) = home();
        let mut waiting = entry(Phase::Queued, "original");
        waiting.error = Some("reconciliation_required".to_owned());
        seed(&path, ID, waiting);
        let result = sweep_with_ready(
            &path,
            |_, _| Err(io::ErrorKind::ResourceBusy.into()),
            |_, _| panic!("a busy check must not wake"),
            |_, _| panic!("a busy check must not wake"),
            |_, _, _, _, _| panic!("a busy check must not deliver"),
        )
        .unwrap();
        assert_eq!(
            (&result["pending"], &result["uncertain"]),
            (&json!(1), &json!(0))
        );
        assert_eq!(phase_of(&path, ID), Phase::Queued);
        // The busy result records nothing. An older fault stays until a later poll succeeds.
        assert_eq!(
            stored_error(&path, ID).as_deref(),
            Some("reconciliation_required")
        );
        seed(&path, ID, entry(Phase::Queued, "original"));
        let result = sweep_with_ready(
            &path,
            |_, _| Err(io::ErrorKind::ResourceBusy.into()),
            |_, _| panic!("a busy check must not wake"),
            |_, _| panic!("a busy check must not wake"),
            |_, _, _, _, _| panic!("a busy check must not deliver"),
        )
        .unwrap();
        assert_eq!(result["pending"], 1);
        assert_eq!(stored_error(&path, ID), None);
    }

    #[test]
    fn a_hub_error_on_a_queued_poll_stays_pending_and_records_its_name() {
        for (phase, name) in [
            (Phase::Queued, "reconciliation_required"),
            (Phase::ReceiptPosted, "message_not_available"),
            (Phase::ReceiptUncertain, "storage_unavailable"),
            (Phase::ReceiptPosting, "forbidden"),
        ] {
            let (_guard, path) = home();
            seed(&path, ID, entry(phase, "original"));
            let result = sweep_with_ready(
                &path,
                |_, _| Err(io::Error::new(io::ErrorKind::InvalidData, name)),
                |_, _| panic!("a hub fault must not wake"),
                |_, _| panic!("a hub fault must not wake"),
                |_, _, _, _, _| panic!("a hub fault must not deliver"),
            )
            .unwrap();
            assert_eq!(result["pending"], 1, "{name}");
            assert_eq!(phase_of(&path, ID), phase, "{name}");
            assert_eq!(stored_error(&path, ID).as_deref(), Some(name), "{name}");
        }
    }

    #[test]
    fn a_hub_error_does_not_keep_a_body_an_id_or_a_token() {
        let (_guard, path) = home();
        seed(&path, ID, entry(Phase::Queued, "original"));
        let leaked = "see body msg_0123456789ab bearer-token";
        sweep_with_ready(
            &path,
            |_, _| Err(io::Error::new(io::ErrorKind::InvalidData, leaked)),
            |_, _| panic!("a hub fault must not wake"),
            |_, _| panic!("a hub fault must not wake"),
            |_, _, _, _, _| panic!("a hub fault must not deliver"),
        )
        .unwrap();
        let code = stored_error(&path, ID).unwrap();
        assert_eq!(code, "hub_lookup_failed");
        assert!(!code.contains("body"));
        assert!(!code.contains("msg_"));
        assert!(!code.contains("token"));
        assert_eq!(phase_of(&path, ID), Phase::Queued);
    }

    #[test]
    fn a_question_id_is_not_a_hub_error_name() {
        let error = io::Error::new(io::ErrorKind::InvalidData, "msg_abcdefghijkl");
        let code = recorded_code(&error, true);
        assert_eq!(code, "hub_lookup_failed");
        assert!(!lookup_failure_line(&code, true).contains("msg_"));
    }

    #[test]
    fn a_later_poll_clears_the_recorded_hub_error() {
        let (_guard, path) = home();
        let mut waiting = entry(Phase::Queued, "original");
        waiting.error = Some("reconciliation_required".to_owned());
        seed(&path, ID, waiting.clone());
        let result = sweep_with_ready(
            &path,
            |_, _| Ok(None),
            |_, _| panic!("no answer must not wake"),
            |_, _| panic!("no answer must not check the destination"),
            |_, _, _, _, _| panic!("no answer must not deliver"),
        )
        .unwrap();
        assert_eq!(result["pending"], 1);
        assert_eq!(phase_of(&path, ID), Phase::Queued);
        assert_eq!(stored_error(&path, ID), None);

        waiting.error = Some("storage_unavailable".to_owned());
        seed(&path, ID, waiting);
        let result = sweep_with_ready(
            &path,
            |_, _| answer("the linked answer"),
            |_, _| panic!("a chat that is not ready must not wake"),
            |_, _| Ok(false),
            |_, _, _, _, _| panic!("a chat that is not ready must not deliver"),
        )
        .unwrap();
        assert_eq!(result["pending"], 1);
        assert_eq!(phase_of(&path, ID), Phase::Queued);
        assert_eq!(stored_error(&path, ID), None);
    }

    #[test]
    fn the_same_orca_error_prints_once_across_two_sweeps() {
        let (_guard, path) = home();
        seed(&path, ID, entry(Phase::ReceiptPosted, "original-1"));
        let _ = take_lookup_lines();
        let sweep = || {
            sweep_with_ready(
                &path,
                |_, _| answer("the linked answer"),
                |_, _| panic!("a destination fault must not wake"),
                |_, _| Err(io::Error::other("orca_cli_unavailable")),
                |_, _, _, _, _| panic!("a destination fault must not deliver"),
            )
            .unwrap()
        };
        for _ in 0..2 {
            let swept = sweep();
            assert_eq!(swept["pending"], 1);
            assert_eq!(phase_of(&path, ID), Phase::ReceiptPosted);
            assert_eq!(
                stored_error(&path, ID).as_deref(),
                Some("orca_cli_unavailable")
            );
        }
        let lines = take_lookup_lines();
        assert_eq!(
            lines,
            vec![lookup_failure_line("orca_cli_unavailable", false)]
        );
    }

    #[test]
    fn diagnostics_shows_each_recorded_hub_code() {
        let (_guard, path) = home();
        seed(&path, ID, entry(Phase::Queued, "original"));
        sweep_with_ready(
            &path,
            |_, _| Err(io::Error::new(io::ErrorKind::InvalidData, "forbidden")),
            |_, _| panic!("a hub fault must not wake"),
            |_, _| panic!("a hub fault must not wake"),
            |_, _, _, _, _| panic!("a hub fault must not deliver"),
        )
        .unwrap();
        assert_eq!(stored_error(&path, ID).as_deref(), Some("forbidden"));
        let report = diagnostics(&path);
        assert_eq!(report["errors"]["forbidden"], 1);
        assert!(report["errors"].get("orca_unknown_outcome").is_none());

        let mut orca = entry(Phase::Queued, "original-2");
        orca.error = Some("orca_cli_unavailable".to_owned());
        seed(&path, "msg_diagnostics01", orca);
        let mut junk = entry(Phase::ReceiptPosted, "original-3");
        junk.error = Some("Not a code".to_owned());
        seed(&path, "msg_diagnostics02", junk);
        let report = diagnostics(&path);
        assert_eq!(report["errors"]["forbidden"], 1);
        assert_eq!(report["errors"]["orca_cli_unavailable"], 1);
        assert_eq!(report["errors"]["orca_unknown_outcome"], 1);
    }

    #[test]
    fn a_hub_fault_names_the_hub_and_an_orca_fault_names_orca() {
        let hub = lookup_failure_line("reconciliation_required", true);
        assert!(hub.contains("hub"), "{hub}");
        assert!(!hub.contains("Orca"), "{hub}");
        assert!(!hub.contains("1.4.314"), "{hub}");
        let orca = lookup_failure_line("orca_cli_unavailable", false);
        assert!(orca.contains("Orca"), "{orca}");
        assert!(orca.contains("1.4.314"), "{orca}");
    }

    #[test]
    fn ready_ask_returns_the_native_completion_and_never_the_answer() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::WakeAccepted, "original-1"));
        let receipt = ask_with(
            &path,
            "grok-bot",
            ID,
            fetch_ok,
            |_, _| panic!("a ready ask must not resend"),
            |_, original| {
                assert_eq!(original, "original-1");
                answer("the linked answer")
            },
        )
        .unwrap();
        assert_eq!(receipt["state"], "ready");
        assert!(receipt.get("answer").is_none(), "ready exposed the answer");
        assert_eq!(receipt["original_id"], "original-1");
        let argv = receipt["complete"]["argv"].as_array().unwrap();
        assert_eq!(argv[1], "relay-complete");
        assert_eq!(argv[5], ID);
        assert!(
            argv[3]
                .as_str()
                .is_some_and(|home| Path::new(home).is_dir())
        );
        // The claim belongs to the completion command, never the ask.
        assert_eq!(phase_of(&path, ID), Phase::WakeAccepted);
        // A vanished answer keeps the entry retryable instead of ready.
        let error = ask_with(
            &path,
            "grok-bot",
            ID,
            fetch_ok,
            |_, _| panic!("a ready ask must not resend"),
            |_, _| Ok(None),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "linked_answer_unavailable");
        assert_eq!(phase_of(&path, ID), Phase::WakeAccepted);
        drop(guard);
    }

    /// The chat stops on `pending`. The entry goes back to the sweep, which wakes the chat again.
    #[test]
    fn a_busy_hub_leaves_the_answer_pending_and_the_chat_gets_a_new_wake() {
        let busy = |_: Pair<'_>, _: &str| Err(io::ErrorKind::ResourceBusy.into());
        for (answer_only, wanted) in [(true, Phase::Queued), (false, Phase::ReceiptUncertain)] {
            for completes in [false, true] {
                let (_guard, path) = home();
                let mut waiting = entry(Phase::WakeAccepted, "original-1");
                waiting.answer_only = answer_only;
                seed(&path, ID, waiting);
                let receipt = if completes {
                    complete(&path, Some("fakechat"), busy, |_, _| {
                        panic!("nothing to post")
                    })
                } else {
                    let resend = |_: &str, _: &str| panic!("an ask with an original sends nothing");
                    ask_with(&path, "grok-bot", ID, fetch_ok, resend, busy)
                }
                .unwrap();
                assert_eq!(receipt["state"], "pending");
                assert_eq!(phase_of(&path, ID), wanted);
                let woken = RefCell::new(0);
                let swept = sweep_with_ready(
                    &path,
                    |_, _| answer("the linked answer"),
                    |_, _| {
                        *woken.borrow_mut() += 1;
                        Ok(())
                    },
                    |_, _| Ok(true),
                    |_, _, _, _, _| panic!("nothing was posted"),
                )
                .unwrap();
                assert_eq!((woken.into_inner(), &swept["pending"]), (1, &json!(1)));
                assert_eq!(phase_of(&path, ID), Phase::WakeAccepted);
            }
        }
    }

    /// A hub fault is not a missing answer. The caller still receives it.
    #[test]
    fn a_hub_fault_after_a_wake_rearms_the_chat_and_keeps_the_cause() {
        let forbidden =
            |_: Pair<'_>, _: &str| Err(io::Error::new(io::ErrorKind::InvalidData, "forbidden"));
        for (answer_only, wanted) in [(true, Phase::Queued), (false, Phase::ReceiptUncertain)] {
            for completes in [false, true] {
                let (_guard, path) = home();
                let mut waiting = entry(Phase::WakeAccepted, "original-1");
                waiting.answer_only = answer_only;
                seed(&path, ID, waiting);
                let error = if completes {
                    complete(&path, Some("fakechat"), forbidden, |_, _| {
                        panic!("a hub fault must not post")
                    })
                } else {
                    ask_with(
                        &path,
                        "grok-bot",
                        ID,
                        fetch_ok,
                        |_, _| panic!("a hub fault must not send"),
                        forbidden,
                    )
                }
                .unwrap_err();
                assert_eq!(error.to_string(), "forbidden");
                assert_eq!(phase_of(&path, ID), wanted);
                assert_eq!(stored_error(&path, ID).as_deref(), Some("forbidden"));

                let mut aged = load(&journal_path(&path))
                    .unwrap()
                    .requests
                    .remove(ID)
                    .unwrap();
                aged.updated_at = 0;
                seed(&path, ID, aged);
                let polls = AtomicUsize::new(0);
                let wakes = AtomicUsize::new(0);
                for _ in 0..2 {
                    let swept = sweep_with_ready(
                        &path,
                        |_, _| {
                            polls.fetch_add(1, Ordering::SeqCst);
                            answer("the linked answer")
                        },
                        |_, _| {
                            wakes.fetch_add(1, Ordering::SeqCst);
                            Ok(())
                        },
                        |_, _| Ok(true),
                        |_, _, _, _, _| panic!("an unclaimed answer must not be posted"),
                    )
                    .unwrap();
                    assert_eq!(swept["uncertain"], 0);
                }
                assert_eq!(polls.load(Ordering::SeqCst), 1);
                assert_eq!(wakes.load(Ordering::SeqCst), 1);
                assert_eq!(phase_of(&path, ID), Phase::WakeAccepted);
                assert_eq!(stored_error(&path, ID), None);
            }
        }
    }

    /// The sweep can read the answer. The bot process cannot. Wakes must stop.
    #[test]
    fn a_hub_fault_in_the_bot_stops_wakes_at_max_attempts() {
        let (_guard, path) = home();
        let mut waiting = entry(Phase::Queued, "original-1");
        waiting.answer_only = true;
        seed(&path, ID, waiting);
        let wakes = AtomicUsize::new(0);
        let mut faults = 0usize;
        for _ in 0..10 {
            sweep_with_ready(
                &path,
                |_, _| answer("the linked answer"),
                |_, _| {
                    wakes.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                |_, _| Ok(true),
                |_, _, _, _, _| panic!("a wake must not post the answer"),
            )
            .unwrap();
            match complete(
                &path,
                Some("fakechat"),
                |_, _| Err(io::Error::new(io::ErrorKind::InvalidData, "forbidden")),
                |_, _| panic!("a hub fault must not post"),
            ) {
                Err(error) if error.to_string() == "forbidden" => faults += 1,
                Err(error) => assert_eq!(error.to_string(), "relay_answer_not_ready"),
                Ok(receipt) => panic!("the bot accepted a failed poll: {receipt}"),
            }
        }
        assert_eq!(wakes.load(Ordering::SeqCst), usize::from(MAX_ATTEMPTS));
        assert_eq!(faults, usize::from(MAX_ATTEMPTS));
        assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
        assert_eq!(diagnostics(&path)["errors"]["forbidden"], 1);
    }

    /// Busy counts toward the same cap. The caller still receives `pending`.
    #[test]
    fn a_busy_bot_poll_stops_wakes_at_max_attempts() {
        fn forbidden() -> io::Error {
            io::Error::new(io::ErrorKind::InvalidData, "forbidden")
        }
        fn busy() -> io::Error {
            io::ErrorKind::ResourceBusy.into()
        }
        let sequences: [&[fn() -> io::Error]; 2] = [
            &[forbidden, forbidden, busy, forbidden],
            &[busy, busy, busy, busy, busy, busy],
        ];
        for completes in [false, true] {
            for sequence in sequences {
                let (_guard, path) = home();
                let mut waiting = entry(Phase::Queued, "original-1");
                waiting.answer_only = true;
                seed(&path, ID, waiting);
                let wakes = AtomicUsize::new(0);
                let polls = AtomicUsize::new(0);
                let mut capped = false;
                for _ in 0..10 {
                    sweep_with_ready(
                        &path,
                        |_, _| answer("the linked answer"),
                        |_, _| {
                            wakes.fetch_add(1, Ordering::SeqCst);
                            Ok(())
                        },
                        |_, _| Ok(true),
                        |_, _, _, _, _| panic!("an unclaimed answer must not be posted"),
                    )
                    .unwrap();
                    let before = polls.load(Ordering::SeqCst);
                    let poll = |_: Pair<'_>, _: &str| {
                        let index = polls.fetch_add(1, Ordering::SeqCst);
                        assert!(
                            index < sequence.len(),
                            "the bot polled past the given results"
                        );
                        Err(sequence[index]())
                    };
                    let outcome = if completes {
                        complete(&path, Some("fakechat"), poll, |_, _| {
                            panic!("a failed poll must not post")
                        })
                    } else {
                        ask_with(
                            &path,
                            "grok-bot",
                            ID,
                            fetch_ok,
                            |_, _| panic!("a recorded original must not send"),
                            poll,
                        )
                    };
                    if polls.load(Ordering::SeqCst) == usize::from(MAX_ATTEMPTS)
                        && before < usize::from(MAX_ATTEMPTS)
                    {
                        let receipt = outcome.expect("a busy poll at the cap stays pending");
                        assert_eq!(receipt["state"], "pending");
                        assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
                        capped = true;
                    }
                }
                assert!(capped, "the cap poll did not run");
                assert_eq!(wakes.load(Ordering::SeqCst), usize::from(MAX_ATTEMPTS));
                assert_eq!(polls.load(Ordering::SeqCst), usize::from(MAX_ATTEMPTS));
                assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
                let code = recorded_code(&busy(), true);
                assert_eq!(stored_error(&path, ID).as_deref(), Some(code.as_str()));
                assert_eq!(diagnostics(&path)["errors"][&code], 1);
            }
        }
    }

    #[test]
    fn a_queued_entry_that_used_every_wake_goes_to_review() {
        for (stored, wanted) in [
            (None, "hub_lookup_failed"),
            (Some("check_incomplete"), "check_incomplete"),
        ] {
            let (_guard, path) = home();
            let mut spent = entry(Phase::Queued, "original-1");
            spent.answer_only = true;
            spent.attempts = MAX_ATTEMPTS;
            spent.error = stored.map(str::to_owned);
            seed(&path, ID, spent);
            let swept = sweep_with_ready(
                &path,
                |_, _| answer("the linked answer"),
                |_, _| panic!("no wake is left"),
                |_, _| panic!("no wake is left to check a destination for"),
                |_, _, _, _, _| panic!("nothing was posted"),
            )
            .unwrap();
            assert_eq!(
                (&swept["pending"], &swept["uncertain"]),
                (&json!(0), &json!(1))
            );
            assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
            assert_eq!(stored_error(&path, ID).as_deref(), Some(wanted));
        }
    }

    #[test]
    fn a_busy_wait_name_becomes_the_review_code() {
        for name in [
            "check_incomplete",
            "wait_busy",
            "observation_budget_exhausted",
            "wait_already_active",
        ] {
            let (_guard, path) = home();
            let mut waiting = entry(Phase::WakeAccepted, "original-1");
            waiting.attempts = MAX_ATTEMPTS;
            seed(&path, ID, waiting);
            let reply = json!({"result":{"isError":true,
                "content":[{"type":"text","text":json!({"error":name}).to_string()}]}});
            let receipt = complete(
                &path,
                Some("fakechat"),
                |_, _| Err(stdio_mcp::tool_call_error("p-999k_wait", &reply).unwrap()),
                |_, _| panic!("nothing to post"),
            )
            .unwrap();
            assert_eq!(receipt["state"], "pending", "{name}");
            assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain, "{name}");
            assert_eq!(diagnostics(&path)["errors"][name], 1, "{name}");
        }
    }

    /// An Orca delivery code and a hub code share one field. Only a code that Orca cannot have
    /// stored goes away.
    #[test]
    fn an_empty_poll_clears_a_claimed_hub_error_and_a_busy_poll_keeps_it() {
        for (code, cleared) in [
            ("forbidden", true),
            ("hub_lookup_failed", true),
            ("orca_cli_unavailable", false),
            ("runtime_unavailable", false),
        ] {
            for (updated_at, wanted) in [(now(), Phase::Claimed), (0, Phase::AnswerUncertain)] {
                let (_guard, path) = home();
                let mut claimed = entry(Phase::Claimed, "original-1");
                claimed.error = Some(code.to_owned());
                claimed.updated_at = updated_at;
                seed(&path, ID, claimed);
                let sweep = |busy: bool| {
                    sweep_with_ready(
                        &path,
                        |_, _| {
                            if busy {
                                Err(io::ErrorKind::ResourceBusy.into())
                            } else {
                                Ok(None)
                            }
                        },
                        |_, _| panic!("a claimed answer needs no wake"),
                        |_, _| panic!("a claimed answer needs no destination"),
                        |_, _, _, _, _| panic!("no answer to compare"),
                    )
                    .unwrap()
                };
                assert_eq!(sweep(true)["pending"], 1, "{code}");
                assert_eq!(phase_of(&path, ID), Phase::Claimed, "{code}");
                assert_eq!(stored_error(&path, ID).as_deref(), Some(code));
                assert_eq!(sweep(false)["uncertain"], 1, "{code}");
                assert_eq!(phase_of(&path, ID), wanted, "{code}");
                assert_eq!(
                    stored_error(&path, ID).as_deref(),
                    (!cleared).then_some(code),
                    "{code}"
                );
            }
        }
    }

    #[test]
    fn a_busy_hub_does_not_send_a_claimed_answer_to_review() {
        let (_guard, path) = home();
        let sweep = |error: io::ErrorKind| {
            let mut claimed = entry(Phase::Claimed, "original-1");
            claimed.updated_at = 0;
            seed(&path, ID, claimed);
            let result = sweep_with_ready(
                &path,
                |_, _| Err(error.into()),
                |_, _| panic!("a claimed answer needs no wake"),
                |_, _| panic!("a claimed answer needs no wake"),
                |_, _, _, _, _| panic!("no answer to compare"),
            )
            .unwrap();
            (result, phase_of(&path, ID))
        };
        let (result, phase) = sweep(io::ErrorKind::ResourceBusy);
        assert_eq!((&result["pending"], phase), (&json!(1), Phase::Claimed));
        let (result, phase) = sweep(io::ErrorKind::Other);
        assert_eq!((&result["uncertain"], phase), (&json!(1), Phase::Claimed));
        assert_eq!(
            stored_error(&path, ID).as_deref(),
            Some("hub_lookup_failed")
        );
    }

    #[test]
    fn a_hub_fault_after_a_claim_keeps_the_claim_and_verifies_once() {
        let (_guard, path) = home();
        let mut claimed = entry(Phase::Claimed, "original-1");
        claimed.updated_at = 0;
        seed(&path, ID, claimed);
        let fault = || {
            sweep_with_ready(
                &path,
                |_, _| Err(io::Error::new(io::ErrorKind::InvalidData, "forbidden")),
                |_, _| panic!("a claimed answer needs no wake"),
                |_, _| panic!("a claimed answer needs no destination"),
                |_, _, _, _, _| panic!("a hub fault must not verify a delivery"),
            )
            .unwrap()
        };
        for _ in 0..2 {
            let swept = fault();
            assert_eq!(
                (&swept["pending"], &swept["uncertain"]),
                (&json!(0), &json!(1))
            );
            assert_eq!(phase_of(&path, ID), Phase::Claimed);
            assert_eq!(stored_error(&path, ID).as_deref(), Some("forbidden"));
            assert_eq!(
                load(&journal_path(&path)).unwrap().requests[ID].updated_at,
                0
            );
        }
        let polls = AtomicUsize::new(0);
        let verifies = AtomicUsize::new(0);
        for round in 0..2 {
            let swept = sweep_with_ready(
                &path,
                |_, _| {
                    polls.fetch_add(1, Ordering::SeqCst);
                    answer("the linked answer")
                },
                |_, _| panic!("verification must not wake"),
                |_, _| panic!("verification must not check a destination"),
                |_, _, _, _, body| {
                    verifies.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(body, "the linked answer");
                    Ok(orca_mail::Delivery::Confirmed)
                },
            )
            .unwrap();
            let delivered = if round == 0 { 1 } else { 0 };
            assert_eq!(swept["delivered"], delivered);
        }
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert_eq!(verifies.load(Ordering::SeqCst), 1);
        assert_eq!(phase_of(&path, ID), Phase::Answered);
        assert_eq!(stored_error(&path, ID), None);
    }

    /// A good poll retires the hub cause. A failed delivery check still prints once.
    #[test]
    fn a_good_poll_clears_a_claimed_hub_error_and_an_orca_fault_prints_once() {
        let (_guard, path) = home();
        let mut claimed = entry(Phase::Claimed, "original-1");
        claimed.error = Some("forbidden".to_owned());
        claimed.updated_at = 0;
        seed(&path, ID, claimed);
        let swept = sweep_with_ready(
            &path,
            |_, _| answer("the linked answer"),
            |_, _| panic!("verification must not wake"),
            |_, _| panic!("verification must not check a destination"),
            |_, _, _, _, body| {
                assert_eq!(body, "the linked answer");
                Ok(orca_mail::Delivery::Pending)
            },
        )
        .unwrap();
        assert_eq!(swept["uncertain"], 1);
        assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
        assert_eq!(stored_error(&path, ID), None);
        assert!(diagnostics(&path)["errors"].get("forbidden").is_none());

        let mut claimed = entry(Phase::Claimed, "original-1");
        claimed.error = Some("forbidden".to_owned());
        claimed.updated_at = now();
        seed(&path, ID, claimed);
        let _ = take_lookup_lines();
        let checks = AtomicUsize::new(0);
        for _ in 0..2 {
            let swept = sweep_with_ready(
                &path,
                |_, _| answer("the linked answer"),
                |_, _| panic!("verification must not wake"),
                |_, _| panic!("verification must not check a destination"),
                |_, _, _, _, _| {
                    checks.fetch_add(1, Ordering::SeqCst);
                    Err(io::Error::other("orca_cli_unavailable"))
                },
            )
            .unwrap();
            assert_eq!(swept["uncertain"], 1);
            assert_eq!(phase_of(&path, ID), Phase::Claimed);
            assert_eq!(
                stored_error(&path, ID).as_deref(),
                Some("orca_cli_unavailable")
            );
        }
        assert_eq!(checks.load(Ordering::SeqCst), 2);
        assert_eq!(
            take_lookup_lines(),
            vec![lookup_failure_line("orca_cli_unavailable", false)]
        );
        assert!(diagnostics(&path)["errors"].get("forbidden").is_none());
        assert_eq!(diagnostics(&path)["errors"]["orca_cli_unavailable"], 1);
    }

    fn complete(
        path: &Path,
        session: Option<&str>,
        poll: impl FnOnce(Pair<'_>, &str) -> io::Result<Option<Answer>>,
        reply: impl FnOnce(&str, &str) -> io::Result<()>,
    ) -> io::Result<Value> {
        complete_with(path, ID, session.map(OsStr::new), false, poll, reply)
    }

    #[test]
    fn complete_claims_under_lock_posts_once_and_fails_closed_afterwards() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::WakeAccepted, "original-1"));
        let receipt = complete(
            &path,
            Some("fakechat"),
            |_, original| {
                assert_eq!(original, "original-1");
                answer("the linked answer")
            },
            |id, body| {
                // The write-ahead claim is durable before the post attempt.
                assert_eq!(phase_of(&path, id), Phase::Claimed);
                assert_eq!((id, body), (ID, "the linked answer"));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            receipt,
            json!({"state":"posted","sender":"orca-relay","responder":"grok-bot"})
        );
        assert_eq!(phase_of(&path, ID), Phase::Claimed);

        // A second invocation, even from the genuine chat, never posts again.
        let error = complete(
            &path,
            Some("fakechat"),
            |_, _| panic!("a claimed answer must not be repolled"),
            |_, _| panic!("a claimed answer must not be reposted"),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "relay_answer_not_ready");
        assert_eq!(phase_of(&path, ID), Phase::Claimed);
        drop(guard);
    }

    #[test]
    fn complete_fails_closed_on_identity_scope_phase_and_missing_work() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::WakeAccepted, "original-1"));
        for session in [Some("otherchat"), None] {
            let error = complete(
                &path,
                session,
                |_, _| panic!("a wrong identity must not poll"),
                |_, _| panic!("a wrong identity must not post"),
            )
            .unwrap_err();
            assert_eq!(error.to_string(), "relay_session_mismatch");
            assert_eq!(phase_of(&path, ID), Phase::WakeAccepted);
        }
        // The full handle spelling identifies the same chat.
        complete(
            &path,
            Some(HANDLE),
            |_, _| answer("the linked answer"),
            |_, _| Ok(()),
        )
        .unwrap();
        assert_eq!(phase_of(&path, ID), Phase::Claimed);

        // A claimed entry, a missing entry, an invalid ID and another scope
        // never post.
        let error = complete(
            &path,
            Some("fakechat"),
            |_, _| panic!("a claimed answer must not be repolled"),
            |_, _| panic!("a claimed answer must not be reposted"),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "relay_answer_not_ready");
        let error = complete_with(
            &path,
            "msg_missingentry1",
            Some(OsStr::new("fakechat")),
            false,
            |_, _| panic!("an unknown question must not poll"),
            |_, _| panic!("an unknown question must not post"),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "missing_journal_entry");
        let error = complete_with(
            &path,
            "not-an-orca-id",
            Some(OsStr::new("fakechat")),
            false,
            |_, _| panic!(),
            |_, _| panic!(),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "invalid_question_id");
        let other = "msg_otherscope01";
        seed(
            &path,
            other,
            Entry {
                peer: crate::a2a_receiver::MAILBOX.to_owned(),
                ..entry(Phase::WakeAccepted, "original-2")
            },
        );
        let error = complete_with(
            &path,
            other,
            Some(OsStr::new("fakechat")),
            false,
            |_, _| panic!("an out-of-scope peer must not poll"),
            |_, _| panic!("an out-of-scope peer must not post"),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "relay_answer_out_of_scope");

        // Wrong phases never post, whatever the caller claims to be.
        for phase in [
            Phase::Queued,
            Phase::Waking,
            Phase::Answered,
            Phase::AnswerUncertain,
        ] {
            seed(&path, other, entry(phase, "original-2"));
            let error = complete_with(
                &path,
                other,
                Some(OsStr::new("fakechat")),
                false,
                |_, _| panic!("a not-ready question must not poll"),
                |_, _| panic!("a not-ready question must not post"),
            )
            .unwrap_err();
            assert_eq!(error.to_string(), "relay_answer_not_ready");
        }

        // A vanished answer stays retryable, and no claim is taken.
        seed(&path, ID, entry(Phase::WakeAccepted, "original-3"));
        let error = complete(
            &path,
            Some("fakechat"),
            |_, _| Ok(None),
            |_, _| panic!("no answer means no post"),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "linked_answer_unavailable");
        assert_eq!(phase_of(&path, ID), Phase::WakeAccepted);
        drop(guard);
    }

    #[test]
    fn a_failed_reply_goes_to_review_and_never_replays() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::WakeAccepted, "original-1"));
        let error = complete(
            &path,
            Some("fakechat"),
            |_, _| answer("the linked answer"),
            |_, _| Err(io::Error::other("orca_reply_refused")),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "orca_reply_refused");
        assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
        let journal = load(&journal_path(&path)).unwrap();
        assert_eq!(
            journal.requests[ID].error.as_deref(),
            Some("orca_reply_refused")
        );
        // No retry without the owner's rearm.
        let error = complete(
            &path,
            Some("fakechat"),
            |_, _| panic!("review must not poll again"),
            |_, _| panic!("review must not post again"),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "relay_answer_not_ready");
        drop(guard);
    }

    #[test]
    fn concurrent_completions_post_once() {
        let (guard, path) = home();
        let mut record = entry(Phase::WakeAccepted, "original-1");
        record.updated_at = now();
        seed(&path, ID, record);
        let barrier = Arc::new(Barrier::new(2));
        let posts = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();
        for _ in 0..2 {
            let path = path.clone();
            let barrier = barrier.clone();
            let posts = posts.clone();
            threads.push(thread::spawn(move || {
                barrier.wait();
                complete_with(
                    &path,
                    ID,
                    Some(OsStr::new("fakechat")),
                    false,
                    |_, _| answer("the linked answer"),
                    |_, _| {
                        posts.fetch_add(1, Ordering::SeqCst);
                        thread::sleep(Duration::from_millis(50));
                        Ok(())
                    },
                )
            }));
        }
        let mut succeeded = 0;
        for thread in threads {
            if thread.join().unwrap().is_ok() {
                succeeded += 1;
            }
        }
        assert_eq!(succeeded, 1);
        assert_eq!(posts.load(Ordering::SeqCst), 1);
        assert_eq!(phase_of(&path, ID), Phase::Claimed);
        drop(guard);
    }

    #[test]
    fn a_lock_contended_question_is_skipped_until_its_holder_finishes() {
        let (_guard, path) = home();
        let neighbor = "msg_neighbor0001";
        assert_ne!(question_stripe(ID), question_stripe(neighbor));
        seed(&path, ID, entry(Phase::WakeAccepted, "original-1"));
        seed(&path, neighbor, entry(Phase::Queued, "original-2"));
        let wakes = RefCell::new(Vec::new());
        let sweep = |delivery: fn() -> orca_mail::Delivery| {
            sweep_with_ready(
                &path,
                |_, _| answer("the linked answer"),
                |_, id| {
                    wakes.borrow_mut().push(id.to_owned());
                    Ok(())
                },
                |_, _| Ok(true),
                move |_, _, _, _, _| Ok(delivery()),
            )
            .unwrap()
        };
        let counts = |delivered: u8, pending: u8, uncertain: u8, skipped: u8| {
            json!({"state":"swept", "delivered":delivered, "pending":pending,
                "uncertain":uncertain, "awaiting_retry":0, "skipped":skipped})
        };
        let mut posts = 0;
        complete(
            &path,
            Some("fakechat"),
            |_, _| answer("the linked answer"),
            |_, _| {
                posts += 1;
                // The completion still holds the question lock. Its claim is
                // not proof of delivery, whatever the inbox would say.
                for _ in 0..2 {
                    assert_eq!(sweep(|| orca_mail::Delivery::Confirmed), counts(0, 1, 0, 1));
                    assert_eq!(phase_of(&path, ID), Phase::Claimed);
                }
                Ok(())
            },
        )
        .unwrap();

        // The released question is checked, and only proof counts it.
        for _ in 0..2 {
            assert_eq!(sweep(|| orca_mail::Delivery::Pending), counts(0, 1, 1, 0));
        }
        assert_eq!(sweep(|| orca_mail::Delivery::Confirmed), counts(1, 1, 0, 0));
        assert_eq!(sweep(|| orca_mail::Delivery::Confirmed), counts(0, 1, 0, 0));
        assert_eq!(phase_of(&path, ID), Phase::Answered);
        assert_eq!(phase_of(&path, neighbor), Phase::WakeAccepted);
        assert_eq!(posts, 1);
        assert_eq!(*wakes.borrow(), [neighbor]);
    }

    #[test]
    fn sweep_sends_duplicate_statuses_to_review() {
        let (guard, path) = home();
        seed(&path, ID, entry(Phase::Claimed, "original-1"));
        let seen = Arc::new(AtomicUsize::new(0));
        let seen_thread = seen.clone();
        let result = sweep_with_ready(
            &path,
            |_, _| answer("the linked answer"),
            |_, _| panic!("a claimed entry must not wake"),
            |_, _| panic!("a claimed entry needs no destination"),
            move |peer, handle, run, id, body| {
                seen_thread.fetch_add(1, Ordering::SeqCst);
                assert_eq!(
                    (peer, handle, run.unwrap_or("none"), id, body),
                    ("grok-bot", HANDLE, RUN, ID, "the linked answer")
                );
                Ok(orca_mail::Delivery::Duplicate)
            },
        )
        .unwrap();
        assert_eq!(result["delivered"], 0);
        assert_eq!(result["uncertain"], 1);
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        assert_eq!(phase_of(&path, ID), Phase::AnswerUncertain);
        let journal = load(&journal_path(&path)).unwrap();
        assert_eq!(
            journal.requests[ID].error.as_deref(),
            Some("orca_duplicate_reply")
        );
        drop(guard);
    }

    fn legacy(phase: Phase) -> Entry {
        Entry {
            sender: None,
            ..entry(phase, "original-old")
        }
    }

    #[test]
    fn a_new_entry_records_the_relay_sender_and_the_receipt_reports_it() {
        let (_guard, path) = home();
        let receipt = ask_with(
            &path,
            "grok-bot",
            ID,
            fetch_ok,
            |_, _| Ok("original-1".to_owned()),
            no_poll,
        )
        .unwrap();
        assert_eq!(receipt["sender"], "orca-relay");
        assert!(receipt.get("responder").is_none());
        let stored: Value =
            serde_json::from_slice(&std::fs::read(journal_path(&path)).unwrap()).unwrap();
        assert_eq!(stored["requests"][ID]["sender"], "orca-relay");
    }

    #[test]
    fn a_ready_receipt_takes_the_responder_from_the_reply() {
        let (_guard, path) = home();
        seed(&path, ID, entry(Phase::WakeAccepted, "original-1"));
        let receipt = ask_with(
            &path,
            "grok-bot",
            ID,
            fetch_ok,
            |_, _| panic!(),
            |_, _| {
                Ok(Some(Answer {
                    body: "text".to_owned(),
                    responder: "envelope-sender".to_owned(),
                }))
            },
        )
        .unwrap();
        assert_eq!(receipt["responder"], "envelope-sender");
        assert_eq!(receipt["sender"], "orca-relay");
    }

    #[test]
    fn a_legacy_entry_finishes_as_codex_cloud_and_is_never_resent() {
        let (_guard, path) = home();
        seed(&path, ID, legacy(Phase::WakeAccepted));
        let ready = ask_with(
            &path,
            "grok-bot",
            ID,
            |_, _| panic!("a recorded original must not refetch"),
            |_, _| panic!("a recorded original must not resend"),
            |pair, original| {
                assert_eq!((pair.sender, original), (LEGACY_SENDER, "original-old"));
                answer("old answer")
            },
        )
        .unwrap();
        assert_eq!(ready["sender"], "codex-cloud");
        let posted = complete(
            &path,
            Some("fakechat"),
            |pair, _| {
                assert_eq!(pair.sender, LEGACY_SENDER);
                answer("old answer")
            },
            |_, _| Ok(()),
        )
        .unwrap();
        assert_eq!(posted["sender"], "codex-cloud");
        let swept = sweep_with_ready(
            &path,
            |pair, _| {
                assert_eq!(pair.sender, LEGACY_SENDER);
                answer("old answer")
            },
            |_, _| panic!(),
            |_, _| panic!(),
            |_, _, _, _, _| Ok(orca_mail::Delivery::Confirmed),
        )
        .unwrap();
        assert_eq!(swept["delivered"], 1);
        // The record keeps its old authority. It never gains a new sender.
        let stored: Value =
            serde_json::from_slice(&std::fs::read(journal_path(&path)).unwrap()).unwrap();
        assert!(stored["requests"][ID].get("sender").is_none());
    }

    #[test]
    fn an_unconfirmed_legacy_intent_is_refused_and_never_sent() {
        let (_guard, path) = home();
        seed(&path, ID, legacy(Phase::Intent));
        let error = ask_with(
            &path,
            "grok-bot",
            ID,
            |_, _| panic!("a legacy intent must not fetch"),
            |_, _| panic!("a legacy intent must not send"),
            no_poll,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "relay_legacy_send_unconfirmed");
        let swept = sweep_with_ready(
            &path,
            |_, _| panic!(),
            |_, _| panic!(),
            |_, _| panic!(),
            |_, _, _, _, _| panic!(),
        )
        .unwrap();
        assert_eq!(swept, summary(0, 0, 1, 0, 0));
        assert_eq!(phase_of(&path, ID), Phase::Intent);
    }
}
