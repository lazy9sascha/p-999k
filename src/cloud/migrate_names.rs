//! Move one stopped home from the 0.3.18 names to the current names, or back.
//!
//! The journal records how many steps apply to the home. Each step reaches the same result
//! from a partly finished state, so a repeated command continues after an interruption.
use crate::{
    a2a_receiver, async_relay, auth,
    cloud_credentials::{self, Item, ItemNames, SLUGS, SystemItems},
    cloud_service::{CompanionsManifest, RUN_LOCK},
    cloud_setup, lifecycle_profile,
    lifecycle_service::{LaunchControl, SystemLaunchctl, ensure_plist, installed_args},
    mailbox_startup::ManifestFile,
};
use p_999k::{
    mailbox_generation as generation,
    mcp_request::strict_json,
    old_names::{self, HOSTED_LABEL, HUB_LABEL, LIFECYCLE, MIGRATION, OLD_LIFECYCLE, QUEUE},
    private_file::{
        check_private_file_without_open, exchange, is_unpublished, open_private_file,
        replace_private,
    },
};
use rusqlite::{Connection, OpenFlags};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read},
    os::{
        fd::AsRawFd,
        unix::{
            fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt},
            net::UnixStream,
        },
    },
    path::{Path, PathBuf},
};

#[derive(clap::Args)]
pub(crate) struct Options {
    #[arg(long)]
    home: PathBuf,
    /// Return a migrated home to the names that 0.3.18 uses, with its current data.
    #[arg(long)]
    reverse: bool,
    /// Make the changes. Without this flag, the command only lists them.
    #[arg(long)]
    apply: bool,
}

const STEPS: u64 = 6;
const LOCAL_QUEUE: &str = "local-mailboxes/mailboxes.sqlite3";
const LABELS: [&str; 3] = [HUB_LABEL, HOSTED_LABEL, old_names::RELAY_LABEL];
const LOCAL_MAILBOXES: &str = "local-mailboxes";
const JSON_LIMIT: u64 = 4 << 20;
/// Room for the rewritten JSON files, the plists, the journal, and the guard.
const SPARE_BYTES: u64 = 8 << 20;
/// The journal of the Codex receiver. Its state directory can be anywhere in a home.
const CODEX_JOURNAL: &str = "codex-local-receiver.json";
/// JSON files at the top of a home that 999K writes under one name in every release.
const OWN_JSON: [&str; 6] = [
    "cloudflare-access.json",
    "grok-wake-state.json",
    "grok-wake-status.json",
    "orca-ask-journal.json",
    "orca-ingress.json",
    "orca-pending-offers.json",
];

fn fail(message: impl Into<String>) -> io::Error {
    io::Error::other(message.into())
}

/// What the migration reaches outside the home. Tests replace all of it.
struct Outside<'a> {
    agents: Option<&'a Path>,
    service: &'a dyn LaunchControl,
    items: &'a dyn ItemNames,
    /// Free bytes on the volume of a path.
    free: &'a dyn Fn(&Path) -> io::Result<u64>,
    /// Runs after each durable change. An error here stands for a crash at that point.
    checkpoint: &'a dyn Fn() -> io::Result<()>,
}

struct Move<'a> {
    home: PathBuf,
    reverse: bool,
    outside: &'a Outside<'a>,
}

pub(crate) fn run(options: &Options) -> io::Result<()> {
    // macOS can ask for Keychain access while the changes are only listed. With --apply it
    // must not: an unanswered question would stop the run between two steps.
    let _no_prompts = options
        .apply
        .then(cloud_credentials::without_prompts)
        .transpose()?;
    let agents = std::env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|home| home.is_absolute())
        .map(|home| home.join("Library/LaunchAgents"))
        .filter(|path| path.is_dir());
    let outside = Outside {
        agents: agents.as_deref(),
        service: &SystemLaunchctl,
        items: &SystemItems,
        free: &free_bytes,
        checkpoint: &|| Ok(()),
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&migrate(
            &options.home,
            options.reverse,
            options.apply,
            &outside
        )?)?
    );
    Ok(())
}

fn migrate(home: &Path, reverse: bool, apply: bool, outside: &Outside<'_>) -> io::Result<Value> {
    let home = cloud_setup::private_home(home)?;
    let journal = old_names::journal(&home)?;
    let (done, complete) = match &journal {
        None => (0, true),
        Some(journal) => {
            let done = journal["done"].as_u64().filter(|done| *done <= STEPS);
            match (done, journal["complete"].as_bool(), &journal["home"]) {
                (Some(done), Some(complete), recorded) if *recorded == json!(home) => {
                    (done, complete)
                }
                _ => return Err(fail("the migration journal does not belong to this home")),
            }
        }
    };
    if complete {
        old_names::one_set(&home)?;
        let old = old_names::is_old(&home);
        if old == reverse {
            return Ok(json!({"state": if old { "old" } else { "current" }, "changes": []}));
        }
        if reverse && done != STEPS {
            return Err(fail(
                "Only a home that this command migrated can return to the 0.3.18 names. This home has no completed migration journal",
            ));
        }
    }
    let run = Move {
        home,
        reverse,
        outside,
    };
    let plan = run.plan(complete)?;
    if !apply {
        return Ok(plan);
    }
    if let Some(reason) = plan["blocked"].as_array().and_then(|list| list.first()) {
        return Err(fail(format!(
            "Nothing was changed. {}",
            reason.as_str().unwrap_or_default()
        )));
    }
    // A finished journal describes the last run. A new run starts from its own first step.
    let done = match (complete, reverse) {
        (true, true) => STEPS,
        (true, false) => 0,
        (false, _) => done,
    };
    // No journal refuses other commands until the backup ends. Until then only locks keep the
    // runner and lifecycle commands out, so make theirs when missing. A first forward run sees
    // one spelling of each name. Later runs and reversals have no backup to cover.
    if complete && !reverse {
        run.add_writer_locks()?;
    }
    // Held until the end. This does not stop every writer: one that takes no lock here, or that
    // passed its check before the journal and opens its lock after a rename, is not excluded.
    let _locks = run.hold_locks()?;
    run.sweep(complete)?;
    if complete {
        if !reverse {
            run.back_up()?;
        }
        run.save(done, false)?;
    }
    if reverse {
        for step in (1..=(done + 1).min(STEPS)).rev() {
            run.step(step)?;
            run.save(step - 1, false)?;
        }
        run.save(0, true)?;
    } else {
        for step in done.max(1)..=STEPS {
            run.step(step)?;
            run.save(step, false)?;
        }
        run.save(STEPS, true)?;
    }
    let mut result = plan;
    result["state"] = json!(if reverse { "reversed" } else { "migrated" });
    Ok(result)
}

impl Move<'_> {
    /// The spelling to leave and the spelling to reach.
    fn rename(&self, name: &str) -> Option<String> {
        if self.reverse {
            old_names::old_name(name)
        } else {
            old_names::current_name(name)
        }
    }

    fn pair(&self, old: &'static str, current: &'static str) -> (&'static str, &'static str) {
        if self.reverse {
            (current, old)
        } else {
            (old, current)
        }
    }

    fn step(&self, step: u64) -> io::Result<()> {
        match step {
            1 => self.convert_queues(),
            2 => self.move_items(),
            3 => self.rewrite_json(),
            4 => self.rename_files(),
            5 => self.swap_queue(),
            _ => self.replace_agents(),
        }
    }

    fn save(&self, done: u64, complete: bool) -> io::Result<()> {
        let journal = json!({
            "version": 1, "home": self.home, "reverse": self.reverse,
            "done": done, "complete": complete,
        });
        replace_private(
            &old_names::journal_path(&self.home),
            &serde_json::to_vec_pretty(&journal)?,
        )?;
        self.checkpoint()
    }

    fn checkpoint(&self) -> io::Result<()> {
        (self.outside.checkpoint)()
    }

    // ---- Plan ----

    /// Describe every change and every reason to refuse. This reads only.
    fn plan(&self, fresh: bool) -> io::Result<Value> {
        let mut changes = Vec::new();
        let mut blocked = Vec::new();
        let mut stop = Vec::new();
        let mut start = Vec::new();

        let queues = self.queues()?;
        if fresh {
            let expected = if self.reverse {
                p_999k::SCHEMA_VERSION
            } else {
                old_names::OLD_SCHEMA_VERSION
            };
            for queue in &queues {
                let version = generation::inspect(queue).map_err(|error| {
                    fail(format!(
                        "{} could not be checked ({error}). Nothing was changed. If a hub stopped during a write, start it once, stop it, and repeat the command",
                        self.shown(queue)
                    ))
                })?;
                if version != expected {
                    return Err(fail(format!(
                        "{} has schema version {version}, not {expected}. Nothing was changed",
                        self.shown(queue)
                    )));
                }
            }
        }
        for queue in &queues {
            changes.push(
                json!({"change": "convert_schema", "queue": self.shown(queue),
                "to": self.schema()}),
            );
            // An unfinished run already checked this, and the home was closed since then.
            if self.reverse && fresh {
                blocked.extend(unfinished_work(queue)?);
            }
        }
        if fresh {
            blocked.extend(self.missing_space(&queues)?);
        }
        let (from, to) = self.services()?;
        for (from, to) in from.iter().zip(&to) {
            match (
                self.outside.items.exists(from)?,
                self.outside.items.exists(to)?,
            ) {
                (true, true) => blocked.push(format!(
                    "Keychain holds an item for {} under both service names",
                    slug(from)
                )),
                (true, false) => {
                    changes.push(json!({"change": "rename_keychain_service",
                        "item": slug(from), "from": from.service, "to": to.service}));
                    if !self.outside.items.readable(from)? {
                        blocked.push(format!(
                            "The Keychain is locked, or this program may not use its item for {}. Unlock the login Keychain, run this command without --apply, and answer the macOS question with Always Allow",
                            slug(from)
                        ));
                    }
                }
                _ => {}
            }
        }
        let json = self.json_files()?;
        for (path, _) in &json.changes {
            changes.push(json!({"change": "rewrite_paths", "file": self.shown(path)}));
        }
        blocked.extend(json.unread_reason(self));
        for (from, to) in self.renames()? {
            if to.symlink_metadata().is_ok() && !old_names::is_guard(&to) {
                blocked.push(format!(
                    "{} and {} both exist",
                    self.shown(&from),
                    self.shown(&to)
                ));
            }
            changes.push(json!({"change": "rename", "from": self.shown(&from),
                "to": self.shown(&to)}));
        }
        for (from, to, _) in self.agents()? {
            let directory = self.outside.agents.expect("an installed agent");
            let path = |label: &str| directory.join(format!("{label}.plist"));
            if self.outside.service.loaded(from, &path(from))? {
                blocked.push(format!("The LaunchAgent {from} is loaded. Stop it first"));
                stop.push(format!("launchctl bootout gui/{}/{from}", euid()));
            }
            if fresh && installed_args(directory, to)?.is_some() {
                blocked.push(format!("A LaunchAgent plist for {to} already exists"));
            }
            changes.push(json!({"change": "replace_launch_agent", "from": from, "to": to}));
            start.push(bootstrap(directory, to));
        }
        // A repeated run lists the jobs that the interrupted one already replaced.
        if let Some(directory) = self.outside.agents.filter(|_| !fresh) {
            for label in LABELS {
                let old = old_names::old_label(label).expect("every label has an old spelling");
                let (from, to) = self.pair(old, label);
                let replaced = installed_args(directory, from)?.is_none()
                    && installed_args(directory, to)?.is_some_and(|args| self.owns(&args));
                if replaced {
                    start.push(bootstrap(directory, to));
                }
            }
        }
        self.check_entries()?;
        for lock in self.walk(&|name| name.ends_with(".lock"))? {
            if try_lock(&lock)?.is_none() {
                blocked.push(format!(
                    "{} is in use. Stop the hub and every 999K command for this home",
                    self.shown(&lock)
                ));
            }
        }
        for socket in self.sockets()? {
            if UnixStream::connect(&socket).is_ok() {
                blocked.push(format!("{} is serving. Stop the hub", self.shown(&socket)));
            }
        }
        if self.bridge_lock()? {
            blocked.push("A Codex app bridge holds this queue, or stopped without cleanup".into());
        }
        Ok(json!({
            "state": if blocked.is_empty() { "planned" } else { "blocked" },
            "home": self.home,
            "direction": if self.reverse { "to_0.3.18_names" } else { "to_current_names" },
            "changes": changes,
            "not_changed": self.not_changed(&json)?,
            "blocked": blocked,
            "stop_first": stop,
            "start_after": start,
        }))
    }

    fn shown(&self, path: &Path) -> String {
        path.strip_prefix(&self.home)
            .unwrap_or(path)
            .display()
            .to_string()
    }

    /// Entries that carry an old name but belong to a person or to a stored identity.
    fn not_changed(&self, json: &JsonFiles) -> io::Result<Vec<String>> {
        let mut kept: Vec<_> = self
            .walk(&|name| {
                ["pigeonmq", "radio999k"]
                    .iter()
                    .any(|old| name.contains(old))
                    && old_names::current_name(name).is_none()
            })?
            .iter()
            .map(|path| self.shown(path))
            .collect();
        for (paths, why) in [
            (&json.others, "could not be read as JSON"),
            (
                &json.foreign,
                "not a 999K file, so its paths were not changed",
            ),
        ] {
            kept.extend(
                paths
                    .iter()
                    .map(|path| format!("{} ({why})", self.shown(path))),
            );
        }
        kept.push("queue storage identities and the Dot event owner".into());
        Ok(kept)
    }

    /// Refuse a name that 999K would use but that has an unexpected type, owner, or mode.
    fn check_entries(&self) -> io::Result<()> {
        let mapped = |name: &str| {
            old_names::old_name(name).is_some() || old_names::current_name(name).is_some()
        };
        for path in self.walk(&mapped)? {
            let metadata = path.symlink_metadata()?;
            let kind = metadata.file_type();
            let public_key = path.extension().is_some_and(|kind| kind == "pub");
            let forbidden = if public_key { 0o022 } else { 0o077 };
            if metadata.uid() != euid()
                || !(kind.is_dir() || kind.is_socket() || kind.is_file() && metadata.nlink() == 1)
                || !kind.is_socket() && metadata.mode() & forbidden != 0
            {
                return Err(fail(format!(
                    "{} is not an owner-private 999K file. Nothing was changed",
                    self.shown(&path)
                )));
            }
        }
        Ok(())
    }

    /// Look through the home to the depth that 999K uses. Links are entries, never followed.
    fn walk(&self, select: &dyn Fn(&str) -> bool) -> io::Result<Vec<PathBuf>> {
        let mut found = Vec::new();
        let mut pending = vec![(self.home.clone(), 0)];
        while let Some((directory, depth)) = pending.pop() {
            for entry in fs::read_dir(&directory)? {
                let entry = entry?;
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                if name == MIGRATION {
                    continue;
                }
                if select(&name) {
                    found.push(entry.path());
                }
                if entry.file_type()?.is_dir() && depth < 3 {
                    pending.push((entry.path(), depth + 1));
                }
            }
        }
        found.sort();
        Ok(found)
    }

    // ---- Locks ----

    /// Make the runner and lifecycle locks that are missing, for `hold_locks` to take. They
    /// stay as empty files and follow the renames, as the other lock files do.
    fn add_writer_locks(&self) -> io::Result<()> {
        let lifecycle = old_names::file(&self.home, LIFECYCLE);
        match fs::DirBuilder::new().mode(0o700).create(&lifecycle) {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
            _ => {}
        }
        for path in [
            old_names::file(&self.home, RUN_LOCK),
            lifecycle.join("lifecycle.lock"),
        ] {
            let made = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path);
            match made {
                Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }

    fn hold_locks(&self) -> io::Result<Vec<File>> {
        self.hold_locks_around(|| {})
    }

    /// `enumerated` runs after the first look for lock files. Tests act as another process there.
    fn hold_locks_around(&self, enumerated: impl FnOnce()) -> io::Result<Vec<File>> {
        let mut held = BTreeMap::new();
        self.hold_lock_files(&mut held)?;
        enumerated();
        for queue in self.queues()? {
            // A hub that never ran here left no lock file. Create and hold it. An interrupted
            // run can have renamed the lock before the queue. A second spelling would then stop
            // the rename of the locks, so make none.
            let name = format!("{}.hub.lock", self.shown(&queue));
            let spellings = [
                old_names::old_name(&name),
                old_names::current_name(&name),
                Some(name),
            ];
            if !spellings
                .into_iter()
                .flatten()
                .any(|name| self.home.join(name).symlink_metadata().is_ok())
            {
                let (file, _) = crate::local_http::lock_hub_queue(&queue).map_err(|error| {
                    if error.kind() == io::ErrorKind::WouldBlock {
                        self.in_use(&crate::local_http::hub_queue_lock_path(&queue))
                    } else {
                        error
                    }
                })?;
                held.insert(identity(&file.metadata()?), file);
            }
        }
        // A lock file that exists is not a lock that is held. Another process can have made one,
        // or put one at the path of a held file, after the first look.
        self.hold_lock_files(&mut held)?;
        if self.bridge_lock()? {
            return Err(fail(
                "A Codex app bridge holds this queue. Nothing was changed",
            ));
        }
        Ok(held.into_values().collect())
    }

    /// Lock each lock file that is not held yet. The held files are known by their identity.
    fn hold_lock_files(&self, held: &mut BTreeMap<(u64, u64), File>) -> io::Result<()> {
        for path in self.walk(&|name| name.ends_with(".lock"))? {
            if held.contains_key(&identity(&path.symlink_metadata()?)) {
                continue;
            }
            let file = try_lock(&path)?.ok_or_else(|| self.in_use(&path))?;
            let locked = identity(&file.metadata()?);
            // The path can lead to another file since it was opened.
            if locked != identity(&path.symlink_metadata()?) {
                return Err(self.in_use(&path));
            }
            held.insert(locked, file);
        }
        Ok(())
    }

    fn in_use(&self, lock: &Path) -> io::Error {
        fail(format!(
            "{} is in use. Nothing was changed",
            self.shown(lock)
        ))
    }

    fn sockets(&self) -> io::Result<Vec<PathBuf>> {
        Ok(self
            .walk(&|name| name.ends_with(".sock"))?
            .into_iter()
            .filter(|path| {
                path.symlink_metadata()
                    .is_ok_and(|metadata| metadata.file_type().is_socket())
            })
            .collect())
    }

    /// The app bridge marks its ownership with the existence of this file.
    fn bridge_lock(&self) -> io::Result<bool> {
        Ok(!self
            .walk(&|name| name.ends_with("-cloud-codex.lock"))?
            .is_empty())
    }

    // ---- Step 1: queue schema ----

    fn schema(&self) -> i64 {
        if self.reverse {
            old_names::OLD_SCHEMA_VERSION
        } else {
            p_999k::SCHEMA_VERSION
        }
    }

    /// The hub queue, which must exist, and the queue of added runtime mailboxes.
    fn queues(&self) -> io::Result<Vec<PathBuf>> {
        let main = [QUEUE.to_owned(), old_names::old_queue()]
            .map(|name| self.home.join(name))
            .into_iter()
            .find(|path| path.symlink_metadata().is_ok() && !old_names::is_guard(path))
            .ok_or_else(|| fail("This home has no 999K queue. Nothing was changed"))?;
        let local = self.home.join(LOCAL_QUEUE);
        let mut queues = vec![main];
        if local.symlink_metadata().is_ok() {
            queues.push(local);
        }
        for queue in &queues {
            check_private_file_without_open(queue).map_err(|_| {
                fail(format!(
                    "{} is not an owner-private queue. Nothing was changed",
                    self.shown(queue)
                ))
            })?;
        }
        Ok(queues)
    }

    fn convert_queues(&self) -> io::Result<()> {
        for queue in self.queues()? {
            generation::convert(&queue, self.schema()).map_err(io::Error::other)?;
            self.checkpoint()?;
        }
        Ok(())
    }

    // ---- Step 2: Keychain ----

    fn services(&self) -> io::Result<(Vec<Item>, Vec<Item>)> {
        let (from, to) = self.pair(old_names::OLD_KEYCHAIN_SERVICE, old_names::KEYCHAIN_SERVICE);
        let named = |service: &'static str| {
            SLUGS
                .iter()
                .map(|slug| {
                    let account = cloud_credentials::account_for(&self.home, slug)?.account;
                    Ok(Item { service, account })
                })
                .collect::<io::Result<Vec<_>>>()
        };
        Ok((named(from)?, named(to)?))
    }

    fn move_items(&self) -> io::Result<()> {
        let items = self.outside.items;
        let (from, to) = self.services()?;
        for (from, to) in from.iter().zip(&to) {
            match (items.exists(from)?, items.exists(to)?) {
                (true, false) => {
                    items.change_service(from, to)?;
                    if items.exists(from)? || !items.exists(to)? {
                        return Err(fail(format!(
                            "Keychain did not rename the item for {}",
                            slug(from)
                        )));
                    }
                    self.checkpoint()?;
                }
                (true, true) => {
                    return Err(fail(format!(
                        "Keychain holds an item for {} under both service names",
                        slug(from)
                    )));
                }
                (false, _) => {}
            }
        }
        Ok(())
    }

    // ---- Step 3: paths in JSON files ----

    /// A name is ours at the top of the home and anywhere below the lifecycle directory.
    fn moved_path(&self, text: &str) -> Option<String> {
        let path = Path::new(text);
        if !path.is_absolute() {
            return self.rename(text);
        }
        let root = path.ancestors().skip(1).find(|parent| {
            **parent == *self.home || parent.canonicalize().is_ok_and(|real| real == self.home)
        })?;
        let mut inside = path.strip_prefix(root).ok()?.components();
        let first = inside.next()?.as_os_str().to_str()?;
        let renamed = self.rename(first);
        let mut target = root.join(renamed.as_deref().unwrap_or(first));
        let ours = matches!(first, LIFECYCLE | OLD_LIFECYCLE);
        for part in inside {
            let part = part.as_os_str().to_str()?;
            match self.rename(part).filter(|_| ours) {
                Some(name) => target.push(name),
                None => target.push(part),
            }
        }
        let target = target.to_str()?;
        (target != text).then(|| target.to_owned())
    }

    fn rewrite(&self, value: &mut Value, key: &str) -> bool {
        let (from, to) = self.pair(old_names::OLD_KEYCHAIN_SERVICE, old_names::KEYCHAIN_SERVICE);
        match value {
            Value::String(text) if key == "keychain_service" => {
                let changed = text == from;
                if changed {
                    *text = to.into();
                }
                changed
            }
            Value::String(text) => match self.moved_path(text) {
                Some(path) => {
                    *text = path;
                    true
                }
                None => false,
            },
            Value::Array(list) => list
                .iter_mut()
                .fold(false, |changed, item| self.rewrite(item, "") | changed),
            Value::Object(map) => map.iter_mut().fold(false, |changed, (key, item)| {
                self.rewrite(item, key) | changed
            }),
            _ => false,
        }
    }

    /// A JSON file that 999K writes, known by its place or its name.
    fn writes_json(&self, path: &Path) -> bool {
        let inside = path.strip_prefix(&self.home).unwrap_or(path);
        let first = inside.components().next();
        // The first part is a 999K file at the top, or a directory that 999K owns.
        first
            .and_then(|part| part.as_os_str().to_str())
            .is_some_and(|name| {
                name == LOCAL_MAILBOXES
                    || old_names::old_name(name).is_some()
                    || old_names::current_name(name).is_some()
            })
            || OWN_JSON.iter().any(|name| inside == Path::new(name))
            || inside.file_name().is_some_and(|name| name == CODEX_JOURNAL)
    }

    fn json_files(&self) -> io::Result<JsonFiles> {
        let mut found = JsonFiles::default();
        // The hosted connection files hold a proof and no path of this home.
        let ours = |name: &str| name.ends_with(".json") && !name.starts_with("hosted-");
        for path in self.walk(&ours)? {
            if path.symlink_metadata()?.is_dir() {
                continue;
            }
            // The relay writes its journal up to a larger limit than other files have.
            let limit = if path == self.home.join(async_relay::JOURNAL) {
                async_relay::JOURNAL_LIMIT
            } else {
                JSON_LIMIT
            };
            let Some((bytes, mut value)) = read_json(&path, limit) else {
                if self.writes_json(&path) {
                    found.unread.push(path);
                } else {
                    found.others.push(path);
                }
                continue;
            };
            let ours = self.writes_json(&path) || is_input(&bytes);
            if !self.rewrite(&mut value, "") {
                continue;
            }
            if ours {
                // Compact output keeps the file within the size limit of its reader.
                found.changes.push((path, serde_json::to_vec(&value)?));
            } else {
                found.foreign.push(path);
            }
        }
        Ok(found)
    }

    fn rewrite_json(&self) -> io::Result<()> {
        let json = self.json_files()?;
        if let Some(reason) = json.unread_reason(self).first() {
            return Err(fail(reason.clone()));
        }
        for (path, bytes) in json.changes {
            replace_private(&path, &bytes)?;
            self.checkpoint()?;
        }
        Ok(())
    }

    // ---- Steps 4 and 5: names ----

    /// Everything to rename except the hub queue, with the deepest entries first.
    fn renames(&self) -> io::Result<Vec<(PathBuf, PathBuf)>> {
        let mut found = Vec::new();
        for path in self.walk(&|name| self.rename(name).is_some())? {
            let inside = path.strip_prefix(&self.home).map_err(io::Error::other)?;
            let first = inside.components().next().map(|part| part.as_os_str());
            let top = inside.components().count() == 1;
            let ours = first.is_some_and(|name| name == LIFECYCLE || name == OLD_LIFECYCLE);
            let name = path.file_name().and_then(|name| name.to_str());
            let queue = name.is_some_and(|name| name == QUEUE || name == old_names::old_queue());
            if let Some(to) = name.and_then(|name| self.rename(name))
                && (top && !queue || !top && ours)
            {
                found.push((path.clone(), path.with_file_name(to)));
            }
        }
        found.sort_by_key(|(path, _)| std::cmp::Reverse(path.components().count()));
        Ok(found)
    }

    fn rename_files(&self) -> io::Result<()> {
        for (from, to) in self.renames()? {
            if to.symlink_metadata().is_ok() {
                return Err(fail(format!("{} already exists", self.shown(&to))));
            }
            fs::rename(&from, &to)?;
            sync_directory(&from)?;
            self.checkpoint()?;
        }
        Ok(())
    }

    /// Exchange the queue and the guard in one operation. The old queue name is never free
    /// while the queue is elsewhere, so 0.3.18 cannot create an empty one.
    fn swap_queue(&self) -> io::Result<()> {
        let current = self.home.join(QUEUE);
        let old = self.home.join(old_names::old_queue());
        let (from, to) = if self.reverse {
            (&current, &old)
        } else {
            (&old, &current)
        };
        let present = |path: &Path| path.symlink_metadata().is_ok();
        if self.reverse && !present(to) {
            // The operator already removed the guard.
            fs::rename(from, to)?;
            sync_directory(to)?;
            return self.checkpoint();
        }
        if !present(to) {
            old_names::write_guard(to)?;
            sync_directory(to)?;
            self.checkpoint()?;
        }
        if old_names::is_guard(to) {
            exchange(from, to)?;
            sync_directory(to)?;
            self.checkpoint()?;
        }
        if self.reverse && present(from) {
            if !old_names::is_guard(from) {
                return Err(fail("two queues exist in this home"));
            }
            fs::remove_file(from)?;
            sync_directory(from)?;
            self.checkpoint()?;
        }
        Ok(())
    }

    // ---- Step 6: LaunchAgents ----

    /// A job belongs to this home when one of its arguments is in it.
    fn owns(&self, args: &[String]) -> bool {
        args.iter().map(Path::new).any(|arg| {
            arg.starts_with(&self.home) || arg.canonicalize().is_ok_and(|real| real == self.home)
        })
    }

    /// Installed jobs of this home, with their arguments under the target names.
    fn agents(&self) -> io::Result<Vec<(&'static str, &'static str, Vec<String>)>> {
        let mut found = Vec::new();
        let Some(directory) = self.outside.agents else {
            return Ok(found);
        };
        for current in LABELS {
            let old = old_names::old_label(current).expect("every label has an old spelling");
            let (from, to) = self.pair(old, current);
            let Some(args) = installed_args(directory, from)? else {
                continue;
            };
            if self.owns(&args) {
                let args = args
                    .into_iter()
                    .map(|arg| {
                        Path::new(&arg)
                            .is_absolute()
                            .then(|| self.moved_path(&arg))
                            .flatten()
                            .unwrap_or(arg)
                    })
                    .collect();
                found.push((from, to, args));
            }
        }
        Ok(found)
    }

    fn replace_agents(&self) -> io::Result<()> {
        for (from, to, args) in self.agents()? {
            let directory = self.outside.agents.expect("an installed agent");
            ensure_plist(directory, to, &args)?;
            self.checkpoint()?;
            let old = directory.join(format!("{from}.plist"));
            fs::remove_file(&old)?;
            sync_directory(&old)?;
            self.checkpoint()?;
        }
        Ok(())
    }

    // ---- Backup ----

    /// The backup and the rollback journal of the schema change can each be as large as the
    /// queues. A reversal makes no backup.
    fn missing_space(&self, queues: &[PathBuf]) -> io::Result<Option<String>> {
        let mut size = 0;
        for queue in queues {
            size += queue.metadata()?.len();
        }
        let needed = size * if self.reverse { 1 } else { 2 } + SPARE_BYTES;
        let free = (self.outside.free)(&self.home)?;
        Ok((free < needed).then(|| {
            format!("The volume of this home has {free} bytes free, and the migration needs {needed}. Free some space first")
        }))
    }

    /// Remove what an interrupted run staged and did not publish. While the journal is
    /// unfinished, no other 999K command writes in this home. Otherwise only the migration
    /// directory is cleaned.
    fn sweep(&self, fresh: bool) -> io::Result<()> {
        let mut staged = Vec::new();
        let records = self.home.join(MIGRATION);
        if records.symlink_metadata().is_ok() {
            for entry in fs::read_dir(cloud_setup::private_home(&records)?)? {
                staged.push(entry?.path());
            }
        }
        if !fresh {
            staged.extend(self.walk(&|name| name.ends_with(".tmp"))?);
        }
        for path in staged {
            let guard = path.parent() == Some(&self.home) && old_names::is_staged_guard(&path);
            if guard || is_unpublished(&path) {
                fs::remove_file(&path)?;
                sync_directory(&path)?;
            }
        }
        Ok(())
    }

    /// Copy what the steps rewrite. Credential files only change their names, so they are not
    /// copied.
    fn back_up(&self) -> io::Result<()> {
        let root = self.home.join(MIGRATION);
        match root.symlink_metadata() {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::DirBuilder::new().mode(0o700).create(&root)?;
            }
            _ => {
                cloud_setup::private_home(&root)?;
            }
        }
        let backup = root.join("backup");
        if backup.symlink_metadata().is_ok() {
            cloud_setup::private_home(&backup)?;
            fs::remove_dir_all(&backup)?;
        }
        fs::DirBuilder::new().mode(0o700).create(&backup)?;
        let copy = |name: String| -> io::Result<PathBuf> {
            let path = backup.join(name.replace('/', "__"));
            fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)?;
            Ok(path)
        };
        for queue in self.queues()? {
            let target = copy(self.shown(&queue))?;
            let source = Connection::open_with_flags(&queue, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(io::Error::other)?;
            source
                .execute("VACUUM INTO ?1", [target.to_string_lossy()])
                .map_err(io::Error::other)?;
            generation::inspect(&target).map_err(io::Error::other)?;
            File::open(&target)?.sync_all()?;
        }
        for (path, _) in self.json_files()?.changes {
            replace_private(&copy(self.shown(&path))?, &fs::read(&path)?)?;
        }
        if let Some(directory) = self.outside.agents {
            for (from, _, _) in self.agents()? {
                let name = format!("{from}.plist");
                replace_private(&copy(name.clone())?, &fs::read(directory.join(name))?)?;
            }
        }
        File::open(&backup)?.sync_all()?;
        File::open(&self.home)?.sync_all()?;
        self.checkpoint()
    }
}

#[derive(Default)]
struct JsonFiles {
    /// Files with a name to rewrite, and their new content.
    changes: Vec<(PathBuf, Vec<u8>)>,
    /// Files of 999K that could not be read. They can hold a name, so they stop the migration.
    unread: Vec<PathBuf>,
    /// The same for files that 999K does not write. They are only listed.
    others: Vec<PathBuf>,
    /// A person's documents that hold a name to move. They are only listed.
    foreign: Vec<PathBuf>,
}

impl JsonFiles {
    fn unread_reason(&self, run: &Move<'_>) -> Vec<String> {
        self.unread
            .iter()
            .map(|path| {
                format!(
                    "{} is not an owner-private JSON file. Repair it or move it out of the home",
                    run.shown(path)
                )
            })
            .collect()
    }
}

/// A file over the limit is not read. The start of one can be valid JSON on its own.
fn read_json(path: &Path, limit: u64) -> Option<(Vec<u8>, Value)> {
    let mut bytes = Vec::new();
    open_private_file(path)
        .ok()?
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > limit {
        return None;
    }
    let value = serde_json::from_slice(&bytes).ok()?;
    Some((bytes, value))
}

/// A document that 999K reads from a path that a person chooses. The serde type of a loader
/// must read it, so a wrong type, one more key at any level, or a repeated key leaves it to
/// that person. Values are not checked, so a disabled or expired policy still moves.
fn is_input(bytes: &[u8]) -> bool {
    let Ok(value) = strict_json(bytes) else {
        return false;
    };
    let schemas: &[fn(&Value) -> bool] = &[
        // Hub profile manifest.
        reads::<ManifestFile>,
        // Bearer policy.
        reads::<auth::Policy>,
        // Connector policies. The Muse shape covers Grok Bot and the narrower lifecycle one.
        reads::<auth::MusePolicy>,
        reads::<lifecycle_profile::DotPolicy>,
        reads::<p_999k::adapters::CodexBinding>,
        reads::<a2a_receiver::Binding>,
        reads::<CompanionsManifest>,
    ];
    value.is_object()
        && named(&value)
        // The Muse type only records that this retired list exists. It was a list of names.
        && value.get("senders").is_none_or(reads::<Vec<String>>)
        && schemas.iter().any(|reads| reads(&value))
}

fn reads<T: DeserializeOwned>(value: &Value) -> bool {
    T::deserialize(value).is_ok()
}

/// serde also reads a list where a struct belongs. 999K documents no such form.
fn named(value: &Value) -> bool {
    const STRUCTS: [&str; 5] = [
        "codex_tunnel",
        "dot_tunnel",
        "email_relay",
        "events",
        "queue_identity",
    ];
    match value {
        Value::Object(map) => map.iter().all(|(key, item)| {
            !(item.is_array() && STRUCTS.contains(&key.as_str())) && named(item)
        }),
        Value::Array(list) => list.iter().all(|item| !item.is_array() && named(item)),
        _ => true,
    }
}

fn bootstrap(agents: &Path, label: &str) -> String {
    let plist = agents.join(format!("{label}.plist"));
    format!("launchctl bootstrap gui/{} '{}'", euid(), plist.display())
}

fn free_bytes(path: &Path) -> io::Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: an all-zero statvfs is a valid value for the call to fill.
    let mut volume: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: the path is NUL-terminated and both pointers live for the call.
    if unsafe { libc::statvfs(path.as_ptr(), &mut volume) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // The field types differ between platforms.
    #[allow(clippy::unnecessary_cast)]
    Ok(volume.f_bavail as u64 * volume.f_frsize as u64)
}

fn slug(item: &Item) -> &str {
    item.account.split(':').next().unwrap_or_default()
}

fn unfinished_work(queue: &Path) -> io::Result<Vec<String>> {
    let connection = Connection::open_with_flags(queue, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(io::Error::other)?;
    let mut found = Vec::new();
    for (table, query) in old_names::UNFINISHED_IN_OLD {
        let exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
                [table],
                |row| row.get(0),
            )
            .map_err(io::Error::other)?;
        let count: i64 = if exists {
            connection
                .query_row(query, [], |row| row.get(0))
                .map_err(io::Error::other)?
        } else {
            0
        };
        if count > 0 {
            found.push(format!(
                "{count} unfinished Codex requests in {table} use names that 0.3.18 does not know. Start the hub and finish them first"
            ));
        }
    }
    Ok(found)
}

fn euid() -> u32 {
    // SAFETY: geteuid has no arguments or preconditions.
    unsafe { libc::geteuid() }
}

fn try_lock(path: &Path) -> io::Result<Option<File>> {
    let file = open_private_file(path)
        .map_err(|_| fail(format!("{} is not a private lock file", path.display())))?;
    // SAFETY: the descriptor stays live in the returned file.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(Some(file));
    }
    match io::Error::last_os_error() {
        error if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
        error => Err(error),
    }
}

fn identity(metadata: &fs::Metadata) -> (u64, u64) {
    (metadata.dev(), metadata.ino())
}

fn sync_directory(entry: &Path) -> io::Result<()> {
    File::open(entry.parent().unwrap_or(Path::new(".")))?.sync_all()
}

#[cfg(test)]
#[path = "migrate_names_tests.rs"]
mod tests;
