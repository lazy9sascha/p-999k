use p_999k::Queue;
use rusqlite::{Connection, OpenFlags};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

#[derive(clap::Args)]
pub struct Options {
    #[arg(long, conflicts_with = "queue")]
    home: Option<PathBuf>,
    #[arg(long)]
    queue: Option<PathBuf>,
    #[arg(long)]
    original_id: String,
    #[arg(long, default_value_t = 0)]
    timeout_secs: u64,
    #[arg(long)]
    orca_question_id: Option<String>,
    #[arg(long, default_value = "orca")]
    orca_bin: PathBuf,
}

pub fn run(options: &Options) -> Result<i32, &'static str> {
    let path = options.queue.clone().unwrap_or_else(|| {
        p_999k::old_names::file(
            crate::cloud_setup::resolve_home(options.home.clone()),
            p_999k::old_names::QUEUE,
        )
    });
    // The body file and the queue share the canonical parent directory.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let start = Instant::now();
    let timeout = Duration::from_secs(options.timeout_secs);
    let forward = options.orca_question_id.is_some();
    let answer = loop {
        let trace = Queue::trace_message(&path, &options.original_id)
            .map_err(|_| "queue_read_unavailable")?
            .ok_or("original_message_missing")?;
        if let Some(answer) = linked_answer(&path, &trace.sender, &options.original_id, forward)? {
            break Some(answer);
        }
        let remaining = timeout.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            break None;
        }
        std::thread::sleep(remaining.min(Duration::from_millis(100)));
    };
    let mut orca_replied = false;
    if let (Some((_, Some(body))), Some(question)) = (&answer, &options.orca_question_id) {
        let directory = parent
            .canonicalize()
            .map_err(|_| "queue_read_unavailable")?;
        deliver(&options.orca_bin, question, body, &directory)?;
        orca_replied = true;
    }
    let reply_id = answer.map(|(id, _)| id);
    let answered = reply_id.is_some();
    println!(
        "{}",
        serde_json::json!({
            "state": if answered { "answered" } else { "pending" },
            "original_id": options.original_id, "linked_reply_id": reply_id, "orca_replied": orca_replied
        })
    );
    Ok(if answered { 0 } else { 2 })
}

/// The accept rule of `p-999k_wait`. A damaged original is an error. A candidate is a linked message between the same pair
/// as its acknowledged original. Count the candidates first and never choose between them.
/// A sole candidate of another conversation or correlation, with a blank body, or that a wait
/// no longer offers, is not an answer. One snapshot covers the count, the checks and the body.
fn linked_answer(
    path: &Path,
    sender: &str,
    original_id: &str,
    with_body: bool,
) -> Result<Option<(String, Option<String>)>, &'static str> {
    let unavailable = |_| "queue_read_unavailable";
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()
        .map_err(|_| "queue_read_unavailable")?;
    let connection = Connection::open_with_flags(
        parent.join(path.file_name().ok_or("missing_queue_filename")?),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(unavailable)?;
    p_999k::mailbox_generation::scope_connection(&connection).map_err(unavailable)?;
    let snapshot = connection.unchecked_transaction().map_err(unavailable)?;
    p_999k::open_mail::check_original(&snapshot, sender, original_id)
        .map_err(|fault| fault.reason())?;
    let replies = snapshot
        .prepare(
            "SELECT reply.id,
                 COALESCE(reply.conversation_id=original.conversation_id
                     AND reply.correlation_id=COALESCE(original.correlation_id,original.id), 0),
                 CASE WHEN typeof(reply.body)='text'
                     AND length(CAST(reply.body AS BLOB))<=16384 THEN reply.body END,
                 original.sender, original.recipient
             FROM messages reply JOIN messages original ON original.id=reply.in_reply_to
             WHERE original.id=?1 AND original.in_reply_to IS NULL
             AND original.acknowledged_at_ms IS NOT NULL
             AND reply.sender=original.recipient AND reply.recipient=original.sender
             AND NOT EXISTS(SELECT 1 FROM rpc_requests
                 WHERE message_id IN (original.id,reply.id))
             LIMIT 2",
        )
        .and_then(|mut statement| {
            statement
                .query_map([original_id], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, bool>(1)?,
                        // No text within the limit, or not UTF-8.
                        row.get_ref(2)?.as_str().ok().map(str::to_owned),
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(unavailable)?;
    let (id, body, mailbox, peer) = match replies.as_slice() {
        [] | [(_, false, ..)] => return Ok(None),
        [(id, true, Some(body), mailbox, peer)] => (id, body, mailbox, peer),
        [_] => return Err("invalid_linked_reply"),
        _ => return Err("ambiguous_linked_reply"),
    };
    let peers = std::slice::from_ref(peer);
    if p_999k::blank(body)
        || !p_999k::open_mail::has_open_answer(&snapshot, mailbox, peers, original_id)
            .map_err(|_| "queue_read_unavailable")?
    {
        return Ok(None);
    }
    Ok(Some((id.clone(), with_body.then(|| body.clone()))))
}

fn deliver(bin: &Path, question: &str, body: &str, directory: &Path) -> Result<(), &'static str> {
    let path = directory.join(format!(".relay-{}", uuid::Uuid::new_v4()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .map_err(|_| "relay_file_unavailable")?;
    let result = file.write_all(body.as_bytes()).and_then(|()| {
        drop(file);
        Command::new(bin)
            .args(["orchestration", "reply", "--id", question, "--body-file"])
            .arg(&path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
    });
    fs::remove_file(path).map_err(|_| "relay_file_cleanup_failed")?;
    if result.is_ok_and(|status| status.success()) {
        Ok(())
    } else {
        Err("orca_reply_failed")
    }
}
