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
    let start = Instant::now();
    let timeout = Duration::from_secs(options.timeout_secs);
    let reply_id = loop {
        let trace = Queue::trace_message(&path, &options.original_id)
            .map_err(|_| "queue_read_unavailable")?
            .ok_or("original_message_missing")?;
        if let Some(reply) = trace.linked_replies.into_iter().next() {
            break Some(reply.id);
        }
        let remaining = timeout.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            break None;
        }
        std::thread::sleep(remaining.min(Duration::from_millis(100)));
    };
    let mut orca_replied = false;
    if let (Some(id), Some(question)) = (&reply_id, &options.orca_question_id) {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .canonicalize()
            .map_err(|_| "queue_read_unavailable")?;
        let path = parent.join(path.file_name().ok_or("missing_queue_filename")?);
        let connection = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(|_| "queue_read_unavailable")?;
        p_999k::mailbox_generation::scope_connection(&connection)
            .map_err(|_| "queue_read_unavailable")?;
        let body: String = connection
            .query_row(
                "SELECT reply.body FROM messages reply
             JOIN messages original ON original.id=reply.in_reply_to
             WHERE reply.id=?1 AND original.id=?2",
                [id, &options.original_id],
                |row| row.get(0),
            )
            .map_err(|_| "linked_reply_unavailable")?;
        deliver(&options.orca_bin, question, &body, &parent)?;
        orca_replied = true;
    }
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
