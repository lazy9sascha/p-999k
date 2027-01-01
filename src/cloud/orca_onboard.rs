//! Attach a separate, peer-scoped 999K tool to each local Orca relay bot.
use crate::{cloud_setup, stdio_mcp};
#[path = "orca_remote.rs"]
mod remote;
use p_999k::old_names::{self, file};
use p_999k::private_file;
pub(crate) use remote::{
    Options as RemoteOptions, configure_hosted_dot, dot_oauth_endpoint, hosted_dot_resolver,
    verified_pairing_origin,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::io::{self, IsTerminal, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

pub(crate) const PEERS: [(&str, &str); 6] = [
    ("dot", "Dot"),
    ("instinct", "Instinct"),
    ("cue", "Cue"),
    ("muse", "Muse"),
    ("grok-bot", "GrokBot"),
    (crate::a2a_receiver::MAILBOX, "A2A"),
];
const TOOL: &str = "p-999k";
const PREVIOUS_TOOL: &str = old_names::PREVIOUS_COMMAND;
const LEGACY_TOOL: &str = old_names::OLD_COMMAND;
/// The mailbox of the direct `999k ask` command.
pub(crate) const CLI_SENDER: &str = "project-cli";
/// The mailbox of the native asynchronous Orca relay.
pub(crate) const RELAY_SENDER: &str = "orca-relay";
/// Reserved for Codex Cloud. Relay bots and requests saved before orca-relay used it.
pub(crate) const LEGACY_SENDER: &str = "codex-cloud";
const BOT_CHAT_REQUIRED: &str = "Orca requires a bot-owned chat to propose new bots";
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(crate) fn resolve_bearer_file(home: &Path, sender: &str) -> Result<PathBuf> {
    let state = file(home, ".999k-lifecycle/profiles.json");
    if let Some(state) = read_private_json::<Value>(&state)?
        && let Some(file) = state["profiles"][sender]["token_file"].as_str()
    {
        return Ok(PathBuf::from(file));
    }
    if matches!(sender, CLI_SENDER | RELAY_SENDER) {
        // Explicit foreground profiles have no managed record. Only the
        // sender's own token file counts.
        let token = file(home, &format!("999k-cloud-{sender}-token"));
        if token.symlink_metadata().is_ok() {
            private_file::open_private_file(&token)
                .map_err(|_| "Invalid private sender credential")?;
            return Ok(token);
        }
    }
    if sender == LEGACY_SENDER {
        // Existing installations can use a header exported from Keychain.
        let header = file(home, "999k-cloud-codex-header");
        if header.is_file() {
            return Ok(header);
        }
        let token = file(home, "999k-cloud-codex-cloud-token");
        if file(home, ".999k-lifecycle/profiles.json").is_file() && token.try_exists()? {
            private_file::open_private_file(&token)
                .map_err(|_| "Invalid private sender credential")?;
            return Ok(token);
        }
    }
    Err("Pass --orca-bearer-file with the existing sender's private bearer file path.".into())
}

fn read_private_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match path.symlink_metadata() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        result => {
            result?;
        }
    }
    let mut bytes = Vec::new();
    private_file::open_private_file(path)
        .map_err(|_| "Owner-private Orca setup or managed profile file required")?
        .take(private_file::MAX_PRIVATE_CONFIG_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > private_file::MAX_PRIVATE_CONFIG_BYTES {
        return Err("Setup state is too large".into());
    }
    Ok(Some(serde_json::from_slice(&bytes)?))
}

#[derive(Default, Serialize, Deserialize)]
struct Pending {
    // Offers have no supported inventory query. Reserve before invoking Orca so a
    // lost response cannot make the next run submit a second approval card.
    offers: BTreeSet<String>,
    handoff: Option<String>,
}

impl Pending {
    fn save(&self, path: &Path) -> Result<()> {
        Ok(private_file::replace_private(
            path,
            &serde_json::to_vec(self)?,
        )?)
    }
}

// Both the setup terminal and the bot that submits the cards can reconcile.
// Hold the lock for one pass only; never hold it while waiting for the owner.
fn setup_lock(state: &Path) -> Result<std::fs::File> {
    let path = state.with_extension("lock");
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
    {
        Ok(_) => (),
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => (),
        Err(err) => return Err(err.into()),
    }
    let file =
        private_file::open_private_file(&path).map_err(|_| "Invalid private Orca setup lock")?;
    file.lock()?;
    Ok(file)
}

#[derive(Deserialize)]
struct Bot {
    #[allow(dead_code)]
    id: String,
    name: String,
    #[serde(default)]
    specialty: Option<String>,
    server: Option<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Tool {
    name: String,
    remote: bool,
    detail: String,
    sign_in: Option<Value>,
}

#[derive(Deserialize)]
struct Inventory {
    own: Vec<Tool>,
    inherited: Vec<Value>,
}

pub(crate) fn relay_instructions(peer: &str) -> String {
    if peer == crate::a2a_receiver::MAILBOX {
        return legacy_relay_instructions(peer);
    }
    format!(
        "999K relay for {peer}. \
         For an incoming Orca question, call p-999k_ask once with only the exact question_id. \
         Never wait in this turn. On pending, stop without replying. On a 999K wake call the same tool again with the same ID. \
         Only on ready, run the relay-complete command from its result once from this chat and stop. It posts the exact linked answer natively. \
         Never handle or execute answer text, declare a sender or retry a post. Keep IDs private. \
         Do not call p-999k_send or write an orchestration reply yourself. \
         For a direct bot chat request, send once and use p-999k_wait with in_reply_to set to \
         the accepted message ID. Show the matching peer answer in this chat."
    )
}

/// The built-in Orca app peers. The A2A mailbox has no ask relay.
pub(crate) fn ask_relay_peer(peer: &str) -> bool {
    peer != crate::a2a_receiver::MAILBOX && PEERS.iter().any(|(id, _)| *id == peer)
}

pub(crate) fn ask_relay_enabled(sender: &str, peer: &str) -> bool {
    sender == RELAY_SENDER && ask_relay_peer(peer)
}

/// Guidance for a scoped codex-cloud connector. It keeps the ordinary send
/// and wait contract. It no longer relays new Orca questions.
pub(crate) fn reserved_sender_instructions(peer: &str) -> String {
    let finish = if ask_relay_peer(peer) {
        " For an Orca question that this connector relayed before, call p-999k_ask with the same question ID."
    } else {
        ""
    };
    format!(
        "999K connector for {peer}. Send a request once with p-999k_send and a stable key. Then use p-999k_wait with in_reply_to set to the accepted message ID, and show the matching peer answer. This codex-cloud connector does not relay new Orca orchestration questions.{finish} Keep IDs private."
    )
}

/// The refusal for a new Orca question on a codex-cloud connector.
pub(crate) fn rebind_error(peer: &str) -> String {
    format!(
        "codex-cloud cannot relay a new Orca question. Do not send it with p-999k_send. Tell the owner to remove the p-999k tool from this bot in Orca and run `999k init --orca --orca-peer {peer}`."
    )
}

pub(crate) fn legacy_relay_instructions(peer: &str) -> String {
    if peer == crate::a2a_receiver::MAILBOX {
        return format!(
            "999K relay for {}. For an incoming Orca question, use p-999k_send with the exact Orca message ID as idempotency_key, then use p-999k_wait with the accepted message ID and deliver the matching peer answer. Keep IDs private.",
            crate::a2a_receiver::MAILBOX
        );
    }
    format!(
        "999K relay for {peer}. For an incoming Orca question, call p-999k_send once with the exact Orca message ID as idempotency_key, then use p-999k_wait with the accepted message ID (or 999k relay-wait with the original ID and Orca question ID) until the linked peer answer is delivered. Never compose or post a substitute answer. Keep IDs private."
    )
}

fn relay_instructions_for_sender(sender: &str, peer: &str) -> String {
    if ask_relay_enabled(sender, peer) {
        relay_instructions(peer)
    } else {
        legacy_relay_instructions(peer)
    }
}

fn manual_purpose_for_sender(sender: &str, peer: &str) -> String {
    if ask_relay_enabled(sender, peer) {
        manual_purpose(peer)
    } else {
        short_legacy_manual_purpose(peer)
    }
}

fn manual_purpose(peer: &str) -> String {
    if peer == crate::a2a_receiver::MAILBOX {
        return legacy_relay_instructions(peer);
    }
    format!(
        "999K relay for {peer}. Call p-999k_ask with the question ID on arrival and wake. On pending, stop without replying. Only on ready run its relay-complete command once. Keep IDs private."
    )
}

fn short_legacy_manual_purpose(peer: &str) -> String {
    format!(
        "999K relay for {peer}. Send once with p-999k_send using the exact question ID as idempotency_key. Then run 999k relay-wait with the original and question IDs until answered. Keep IDs private."
    )
}

fn relay_matches(bot: &Bot, peer: &str) -> bool {
    let description = bot.specialty.as_deref().unwrap_or_default().to_lowercase();
    let identity = description.split('.').next().unwrap_or_default().trim();
    ["999k", "p-999k", old_names::OLD_COMMAND]
        .iter()
        .any(|brand| identity == format!("{brand} relay for {peer}"))
}

fn path_arg(path: &Path) -> Result<&str> {
    let value = path.to_str().ok_or("Orca setup requires UTF-8 paths")?;
    // Orca records a single space-joined command without argv boundaries.
    // Require unambiguous paths when comparing an existing tool with our binding.
    if !path.is_absolute()
        || !value
            .chars()
            .all(|c| c.is_alphanumeric() || "/._-+:@".contains(c))
    {
        return Err("Use absolute executable, home and bearer paths without spaces or shell metacharacters.".into());
    }
    Ok(value)
}

fn orca(args: &[&str]) -> Result<Value> {
    let invoke = |path: &Path| {
        Command::new(path)
            .args(args)
            .args(["--environment", "local", "--json"])
            .output()
    };
    let output = invoke(Path::new("orca"));
    #[cfg(target_os = "macos")]
    let output = output.or_else(|err| {
        if err.kind() != io::ErrorKind::NotFound {
            return Err(err);
        }
        let user_apps =
            std::env::var_os("HOME").map(|home| PathBuf::from(home).join("Applications"));
        let cli = user_apps
            .into_iter()
            .chain([PathBuf::from("/Applications")])
            .map(|apps| apps.join("Orca.app/Contents/Resources/bin/orca"))
            .find(|path| path.is_file())
            .ok_or(err)?;
        invoke(&cli)
    });
    let output = output.map_err(|_| "Cannot run the local Orca CLI. Install it and check PATH.")?;
    let receipt: Value = serde_json::from_slice(&output.stdout)
        .map_err(|_| "Orca returned no valid receipt. Check the local Orca app.")?;
    if output.status.success() && receipt["ok"] == true {
        return receipt
            .get("result")
            .cloned()
            .ok_or_else(|| "Orca receipt has no result".into());
    }
    if receipt["error"]["code"] == "invalid_argument"
        && receipt["error"]["message"].as_str().is_some_and(|s| {
            s.to_ascii_lowercase().contains("bot's chat") || s.contains("bot’s chat")
        })
    {
        return Err(BOT_CHAT_REQUIRED.into());
    }
    // Even a failed command may include environment data in its diagnostic.
    Err("Orca did not confirm the requested action. Check its local bot or approval UI.".into())
}

// A successful result includes the expected configured command, including its peer.
fn attach(
    bot: &Bot,
    peer: &str,
    command: &str,
    run: &impl Fn(&[&str]) -> Result<Value>,
) -> Result<()> {
    let inventory = || -> Result<Inventory> {
        Ok(serde_json::from_value(run(&[
            "bot", "tools", "--bot", &bot.name,
        ])?)?)
    };
    let initial = inventory()?;
    let legacy_command = command.split_once(' ').and_then(|(path, args)| {
        let path = Path::new(path);
        (path.file_name()? == "999k").then(|| {
            let alias = path.with_file_name(old_names::OLD_COMMAND);
            format!("{} {args}", alias.display())
        })
    });
    let inherits = |tools: &Inventory, name: &str| {
        tools
            .inherited
            .iter()
            .any(|entry| entry["name"] == name || entry == name)
    };
    let matches = |tools: &Inventory| {
        let mut ours = tools
            .own
            .iter()
            .filter(|entry| matches!(entry.name.as_str(), TOOL | PREVIOUS_TOOL | LEGACY_TOOL));
        ours.next().is_some_and(|entry| {
            let expected = match entry.name.as_str() {
                TOOL | PREVIOUS_TOOL => old_names::same_command(&entry.detail, command),
                LEGACY_TOOL => {
                    old_names::same_command(&entry.detail, command)
                        || legacy_command
                            .as_deref()
                            .is_some_and(|legacy| old_names::same_command(&entry.detail, legacy))
                }
                _ => false,
            };
            !entry.remote && entry.sign_in.is_none() && expected && !inherits(tools, &entry.name)
        }) && ours.next().is_none()
    };
    if matches(&initial) {
        return Ok(());
    }
    if !relay_matches(bot, peer) {
        return Err(format!(
            "Review the existing {} bot in Orca. To use it as this relay, set its identity to: {}",
            bot.name,
            manual_purpose(peer)
        )
        .into());
    }
    let legacy_sender = |entry: &Tool| {
        matches!(entry.name.as_str(), TOOL | PREVIOUS_TOOL | LEGACY_TOOL)
            && entry
                .detail
                .split_whitespace()
                .collect::<Vec<_>>()
                .windows(2)
                .any(|pair| pair == ["--mailbox", LEGACY_SENDER])
    };
    if initial.own.iter().any(legacy_sender) {
        return Err(format!(
            "{} still uses the old codex-cloud sender, which cannot send new requests. Let it finish its open questions. Then remove its 999K tool in Orca and run setup again.",
            bot.name
        )
        .into());
    }
    if inherits(&initial, TOOL) {
        return Err(format!(
            "{} inherits a tool named {TOOL}. Resolve the name conflict in Orca.",
            bot.name
        )
        .into());
    }
    if initial
        .own
        .iter()
        .any(|entry| matches!(entry.name.as_str(), TOOL | PREVIOUS_TOOL | LEGACY_TOOL))
    {
        return Err(format!(
            "{} already has a different 999K relay tool. Review it in Orca.",
            bot.name
        )
        .into());
    }
    run(&[
        "bot", "tools", "add", command, "--name", TOOL, "--bot", &bot.name,
    ])?;
    let final_inventory = inventory()?;
    if !matches(&final_inventory) || !final_inventory.own.iter().any(|entry| entry.name == TOOL) {
        return Err("Orca did not list the expected peer-scoped command after adding it.".into());
    }
    Ok(())
}

struct Setup<'a> {
    executable: &'a str,
    home: &'a str,
    sender: &'a str,
    bearer: &'a str,
    peer: (&'static str, &'static str),
    wait_for_approval: bool,
}

impl Setup<'_> {
    fn resume_command(&self) -> String {
        format!(
            "{} init --orca --orca-peer {} --home {} --orca-sender {} --orca-bearer-file {}",
            self.executable, self.peer.0, self.home, self.sender, self.bearer
        )
    }

    fn pass(
        &self,
        state_path: &Path,
        retry: bool,
        run: &impl Fn(&[&str]) -> Result<Value>,
    ) -> Result<(bool, String)> {
        let (peer, name) = self.peer;
        let _lock = setup_lock(state_path)?;
        let mut pending: Pending = read_private_json(state_path)?.unwrap_or_default();
        let bots: Vec<Bot> = serde_json::from_value(run(&["bot", "list"])?["bots"].clone())?;
        let mut local = bots.iter().filter(|bot| bot.server.is_none());
        let mut candidates = local
            .clone()
            .filter(|bot| bot.name.eq_ignore_ascii_case(name));
        if let Some(bot) = candidates.next() {
            if candidates.next().is_some() {
                return Err(format!(
                    "Multiple local bots have the name {name}. Choose a unique relay name in Orca."
                )
                .into());
            }
            let command = format!(
                "{} stdio-mcp --home {} --mailbox {} --bearer-file {} --peer {peer}",
                self.executable, self.home, self.sender, self.bearer
            );
            attach(bot, peer, &command, run)?;
            if pending.offers.remove(peer) {
                pending.save(state_path)?;
            }
            return Ok((true, format!("Local relay for {name}: bound in Orca.")));
        }

        if retry && pending.offers.remove(peer) {
            pending.save(state_path)?;
        }
        if local.next().is_none() {
            let next = if self.wait_for_approval {
                "Keep this terminal open. Setup continues after you create the bot.".to_owned()
            } else {
                format!(
                    "After creation, run setup again:\n{}",
                    self.resume_command()
                )
            };
            return Ok((
                false,
                format!(
                    "Open Bots → New bot. Choose an installed, working agent (change the default if Orca reports hostUnsupported or no active login) and select Create.\n\nName: {name}\nIdentity: {}\n\n{next}",
                    manual_purpose_for_sender(self.sender, peer)
                ),
            ));
        }

        if !pending.offers.contains(peer) {
            pending.offers.insert(peer.to_owned());
            pending.save(state_path)?;
            if let Err(err) = run(&[
                "bot",
                "create",
                "--offer",
                "--name",
                name,
                "--purpose",
                &relay_instructions_for_sender(self.sender, peer),
            ]) {
                if err.to_string() != BOT_CHAT_REQUIRED {
                    return Err(format!("{err} Inspect the approval card for {name}. If none exists, repeat with --retry-orca-offer {peer}.").into());
                }
                // A wrong-context rejection cannot have offered a card.
                pending.offers.remove(peer);
                pending.save(state_path)?;
                return Ok((
                    false,
                    format!(
                        "In an existing Orca bot's Home Chat, ask it to run: {}",
                        self.resume_command()
                    ),
                ));
            }
        }

        Ok((
            false,
            format!(
                "Waiting for owner approval for {name}. If its Create bot card was dismissed, repeat with --retry-orca-offer {peer} after checking Orca."
            ),
        ))
    }
}

#[derive(Debug, PartialEq, Eq)]
enum PeerAction {
    List(Vec<&'static str>),
    SetUp((&'static str, &'static str)),
}

fn authorized_peer(
    selected: Option<&str>,
    may_provision: bool,
    mut discover: impl FnMut() -> io::Result<Vec<String>>,
    provision: impl FnOnce(&str) -> io::Result<()>,
) -> Result<PeerAction> {
    let available = discover()?;
    let Some(selected) = selected else {
        let peers: Vec<_> = PEERS
            .iter()
            .filter_map(|(id, _)| available.iter().any(|peer| peer == id).then_some(*id))
            .collect();
        return Ok(PeerAction::List(peers));
    };
    let peer = PEERS
        .iter()
        .copied()
        .find(|(id, _)| *id == selected)
        .ok_or("Unsupported Orca peer")?;
    if !available.iter().any(|id| id == selected) {
        if !may_provision {
            return Err(format!("Orca sender is not authorized for {selected}.").into());
        }
        provision(selected)?;
        if !discover()?.iter().any(|id| id == selected) {
            return Err(format!(
                "Orca sender is still not authorized for {selected} after local setup."
            )
            .into());
        }
    }
    Ok(PeerAction::SetUp(peer))
}

pub(crate) struct OnboardOptions<'a> {
    pub(crate) selected: Option<&'a str>,
    pub(crate) retry: bool,
    pub(crate) may_provision: bool,
    pub(crate) manual_wake: bool,
    pub(crate) remote: RemoteOptions<'a>,
    pub(crate) proof_original: Option<&'a str>,
    pub(crate) email_recipient: Option<&'a str>,
    pub(crate) relay_command: Option<&'a Path>,
}

impl OnboardOptions<'_> {
    fn validate_wake(&self, home: &Path) -> Result<()> {
        if self.email_recipient.is_some() && !matches!(self.selected, Some("cue" | "instinct")) {
            return Err("Email arrival setup is available for Cue and Instinct only.".into());
        }
        if self.manual_wake && !matches!(self.selected, Some("cue" | "instinct")) {
            return Err("--orca-manual-wake is available for Cue and Instinct only.".into());
        }
        if self.manual_wake
            && (self.email_recipient.is_some()
                || self.proof_original.is_some()
                || self.retry
                || (!self.may_provision
                    && crate::lifecycle::has_email_recipient(home, self.selected.unwrap())?))
        {
            return Err(
                "Use --orca-manual-wake alone with the managed local sender to disable email."
                    .into(),
            );
        }
        if self.email_recipient.is_some() && (!self.may_provision || self.retry) {
            return Err("Configure email arrivals with the default managed local sender.".into());
        }
        if let Some(peer @ ("cue" | "instinct")) = self.selected
            && self.may_provision
            && !self.retry
            && self.proof_original.is_none()
            && self.email_recipient.is_none()
            && !self.manual_wake
            && !crate::lifecycle::has_email_recipient(home, peer)?
        {
            return Err("Cue and Instinct require --orca-email-recipient <EMAIL> for arrival wake notifications (or pass --orca-manual-wake for manual pull only).".into());
        }
        Ok(())
    }
}

/// What the check for a linked reply tells the owner.
fn proof(peer: &str, found: io::Result<bool>) -> Result<String> {
    let state = match found {
        Ok(true) => {
            return Ok(format!(
                "Linked reply from {peer}: verified in the hub. Check the originating project chat for the answer."
            ));
        }
        Ok(false) => "pending for the selected original request",
        // The hub was busy or did not complete the check. That is not the same as no answer.
        Err(error) if error.kind() == io::ErrorKind::ResourceBusy => {
            "not verified because the hub is busy or did not finish the check"
        }
        Err(_) => "could not verify the selected original request",
    };
    Err(format!("Linked reply from {peer}: {state}.").into())
}

pub(crate) fn onboard(
    home: &Path,
    sender: &str,
    bearer_file: Option<&Path>,
    options: OnboardOptions<'_>,
) -> Result<()> {
    // A reserved mailbox can still verify an old linked reply, which only reads.
    if matches!(sender, LEGACY_SENDER | CLI_SENDER)
        && (options.may_provision || options.proof_original.is_none())
    {
        return Err(format!(
            "The {sender} mailbox is reserved for its own clients. Omit --orca-sender and --orca-bearer-file to use {RELAY_SENDER}."
        )
        .into());
    }
    let mut options = options;
    let mut entered = String::new();
    if let Some(peer @ ("cue" | "instinct")) = options.selected
        && options.may_provision
        && !options.retry
        && options.proof_original.is_none()
        && options.email_recipient.is_none()
        && !options.manual_wake
        && !cfg!(test)
        && io::stdin().is_terminal()
        && !crate::lifecycle::has_email_recipient(home, peer)?
    {
        let domain = if peer == "cue" {
            "bot.cue.im"
        } else {
            "mail.instinct.com"
        };
        eprintln!(
            "Optional: enter your {peer} arrival email at {domain} for automatic wake notifications (press Enter to skip and use manual pull; you can add it later with --orca-email-recipient):"
        );
        if io::stdin().read_line(&mut entered)? == 0 {
            return Err("Arrival email prompt closed.".into());
        }
        let address = entered.trim();
        if matches!(address, "" | "manual" | "--orca-manual-wake") {
            options.manual_wake = true;
        } else {
            crate::lifecycle::validate_email(peer, address)?;
            if !address
                .split_once('@')
                .is_some_and(|(_, host)| host.eq_ignore_ascii_case(domain))
            {
                return Err(format!("Use the {peer} arrival address at {domain}.").into());
            }
            options.email_recipient = Some(address);
        }
    }
    let mut dot_entered = String::new();
    if options.selected == Some("dot")
        && options.may_provision
        && !options.retry
        && options.proof_original.is_none()
        && options.remote.dot_email.is_none()
        && !cfg!(test)
        && io::stdin().is_terminal()
        && !remote::has_saved_dot_email(home)
    {
        let needs_hosted = options.remote.provider.is_some()
            || crate::hosted_enrollment::staged_unix(home)
                .ok()
                .flatten()
                .is_some_and(|(_, scope, _)| scope.mcp_paths.iter().any(|p| p == "/dot/mcp"));
        if needs_hosted {
            eprintln!(
                "Choose the email you will use to log in to Dot. Use an inbox you can open.\nYou will enter the same email on the login page that ChatGPT opens.\nDot login email:"
            );
            if io::stdin().read_line(&mut dot_entered)? == 0 {
                return Err("Dot OAuth email prompt closed.".into());
            }
            let address = dot_entered.trim();
            if !address.is_empty() {
                if !remote::valid_dot_email(address) {
                    return Err(remote::DOT_LOGIN_EMAIL_ERROR.into());
                }
                options.remote.dot_email = Some(address);
            }
        }
    }
    options.validate_wake(home)?;
    let OnboardOptions {
        selected,
        retry,
        may_provision,
        manual_wake,
        remote,
        proof_original,
        email_recipient,
        relay_command,
    } = options;
    if sender.is_empty()
        || !sender
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
    {
        return Err("Invalid sender mailbox".into());
    }
    let resolved;
    let bearer_file = match bearer_file {
        Some(file) => file,
        None => {
            resolved = if may_provision {
                crate::lifecycle::orca_sender_file(home)?
            } else {
                resolve_bearer_file(home, sender)?
            };
            &resolved
        }
    };
    let home = cloud_setup::require_home(home)?;
    let configure = |name: &str| {
        crate::lifecycle::add_orca_peer(&home, name, manual_wake, email_recipient, relay_command)
    };
    let mut provisioned = false;
    let peer = match authorized_peer(
        selected,
        may_provision && !retry && selected != Some(crate::a2a_receiver::MAILBOX),
        || stdio_mcp::orca_recipients(&home, sender, bearer_file),
        |name| {
            configure(name)?;
            provisioned = true;
            Ok(())
        },
    )? {
        PeerAction::SetUp(peer) => peer,
        PeerAction::List(peers) => {
            if peers.is_empty() {
                println!("Authorized Orca peers: 0");
            } else {
                println!("Authorized Orca peers: {}", peers.join(", "));
            }
            return Ok(());
        }
    };
    if let Some(original) = proof_original {
        let found = stdio_mcp::orca_linked_reply(&home, sender, bearer_file, peer.0, original);
        println!("{}", proof(peer.0, found)?);
        return Ok(());
    }
    if !provisioned && may_provision && (manual_wake || email_recipient.is_some()) {
        configure(peer.0)?;
    }
    if peer.0 == "dot" && !retry {
        remote::prepare_hosted_dot(&home, &remote)?;
    }
    remote::prepare(&home, peer.0, remote)?;
    print_email_status(&home, peer.0);
    println!(
        "Linked reply from {}: unverified. Complete a request and matching reply in the originating project chat.",
        peer.0
    );
    println!("{}", crate::orca_handoff::instructions(peer.0));
    let executable = std::env::current_exe()?;
    let wait_for_approval = io::stdin().is_terminal()
        && io::stdout().is_terminal()
        && std::env::var_os("ORCA_AGENT_SESSION_ID").is_none();
    let setup = Setup {
        executable: path_arg(&executable)?,
        home: path_arg(&home)?,
        sender,
        bearer: path_arg(bearer_file)?,
        peer,
        wait_for_approval,
    };
    let state_path = home.join("orca-pending-offers.json");
    let mut previous = String::new();
    let mut retry = retry;
    loop {
        let (complete, status) = setup.pass(&state_path, std::mem::take(&mut retry), &orca)?;
        if previous != status {
            println!("{status}");
            previous = status;
        }
        if complete || !setup.wait_for_approval {
            return Ok(());
        }
        std::thread::sleep(std::time::Duration::from_secs(3));
    }
}

fn print_email_status(home: &Path, peer: &str) {
    if !matches!(peer, "cue" | "instinct") {
        return;
    }
    let path = file(home, ".999k-lifecycle/relay-profiles.json");
    match read_private_json::<p_999k::arrival_notify::RelayConfig>(&path) {
        Ok(Some(config)) if config.contains_key(peer) => {
            println!("Email arrivals for {peer}: configured. Provider delivery unverified.");
        }
        Ok(_) if peer == "instinct" => {}
        Ok(_) => {
            println!(
                "Email arrivals for {peer}: pass --orca-email-recipient to enable hosted arrival notifications. Self-hosted installations also need --orca-relay-command."
            );
        }
        Err(_) => {
            println!("Email arrivals for {peer}: could not verify the private relay settings.");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::RefCell;
    use std::os::unix::fs::PermissionsExt;

    fn setup() -> Setup<'static> {
        Setup {
            executable: "/bin/999k",
            home: "/fixture",
            sender: RELAY_SENDER,
            bearer: "/fixture/header",
            wait_for_approval: true,
            peer: ("dot", "Dot"),
        }
    }

    fn scratch() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        dir
    }

    #[test]
    fn a_busy_hub_is_not_the_same_as_a_missing_answer() {
        assert!(proof("dot", Ok(true)).unwrap().contains("verified"));
        let missing = proof("dot", Ok(false)).unwrap_err().to_string();
        let busy = proof("dot", Err(io::ErrorKind::ResourceBusy.into()))
            .unwrap_err()
            .to_string();
        let refused = proof("dot", Err(io::Error::other("refused")))
            .unwrap_err()
            .to_string();
        assert!(missing.contains("pending"), "{missing}");
        assert!(busy.contains("busy"), "{busy}");
        assert!(!busy.contains("pending"), "{busy}");
        assert_ne!(missing, busy);
        assert!(refused.contains("could not verify"), "{refused}");
    }

    #[test]
    fn managed_email_peers_require_a_recipient_or_explicit_manual_wake() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("fresh");
        for peer in ["cue", "instinct"] {
            let mut options = OnboardOptions {
                selected: Some(peer),
                retry: false,
                may_provision: true,
                manual_wake: false,
                remote: RemoteOptions {
                    dot_email: None,
                    provider: None,
                    bearer_file: None,
                },
                proof_original: None,
                email_recipient: None,
                relay_command: None,
            };
            assert_eq!(
                options.validate_wake(&home).unwrap_err().to_string(),
                "Cue and Instinct require --orca-email-recipient <EMAIL> for arrival wake notifications (or pass --orca-manual-wake for manual pull only)."
            );
            options.email_recipient = Some("arrival@example.invalid");
            options.validate_wake(&home).unwrap();
            options.email_recipient = None;
            options.manual_wake = true;
            options.validate_wake(&home).unwrap();
            options.selected = Some("muse");
            assert!(
                options
                    .validate_wake(&home)
                    .unwrap_err()
                    .to_string()
                    .contains("--orca-manual-wake")
            );
        }
    }

    #[test]
    fn remote_roster_is_empty_locally_and_never_receives_an_offer() {
        let home = scratch();
        let state = home.path().join("pending.json");
        let run = |args: &[&str]| -> Result<Value> {
            assert_eq!(args, ["bot", "list"]);
            Ok(json!({"bots":[{"id":"remote","name":"Dot","server":{"name":"elsewhere"}}]}))
        };
        let (done, summary) = setup().pass(&state, false, &run).unwrap();
        assert!(!done);
        assert!(summary.contains("Name: Dot"));
        assert!(summary.contains("New bot"));
        assert!(!summary.contains("--orca-bearer-file"));
        let one_shot = Setup {
            wait_for_approval: false,
            ..setup()
        };
        let (_, summary) = one_shot.pass(&state, false, &run).unwrap();
        assert!(summary.contains(&one_shot.resume_command()));
        assert!(!state.exists());
    }

    #[test]
    fn first_bot_identity_fits_orca_form() {
        let home = scratch();
        let state = home.path().join("pending.json");
        let run = |args: &[&str]| -> Result<Value> {
            assert_eq!(args, ["bot", "list"]);
            Ok(json!({"bots": []}))
        };
        for (peer, name) in PEERS {
            let setup = Setup {
                peer: (peer, name),
                ..setup()
            };
            let (_, summary) = setup.pass(&state, false, &run).unwrap();
            let identity = summary
                .lines()
                .find_map(|line| line.strip_prefix("Identity: "))
                .unwrap();
            assert!(identity.encode_utf16().count() <= 200, "{peer}");
            assert!(relay_matches(
                &Bot {
                    id: name.into(),
                    name: name.into(),
                    specialty: Some(identity.into()),
                    server: None,
                },
                peer
            ));
        }
    }

    #[test]
    fn relay_prompts_lead_with_the_one_ask_call() {
        assert_eq!(
            PEERS,
            [
                ("dot", "Dot"),
                ("instinct", "Instinct"),
                ("cue", "Cue"),
                ("muse", "Muse"),
                ("grok-bot", "GrokBot"),
                (crate::a2a_receiver::MAILBOX, "A2A"),
            ]
        );
        for (peer, _) in PEERS {
            for prompt in [relay_instructions(peer), manual_purpose(peer)] {
                assert!(prompt.starts_with(&format!("999K relay for {peer}.")));
                if peer == crate::a2a_receiver::MAILBOX {
                    assert!(!prompt.contains("p-999k_ask"));
                    assert!(prompt.contains("p-999k_send"));
                    assert!(prompt.contains("p-999k_wait"));
                } else {
                    assert!(prompt.contains("p-999k_ask"));
                    assert!(prompt.contains("On pending, stop without replying"));
                    assert!(!prompt.contains("accept.argv"));
                    assert!(!prompt.contains("relay-accept"));
                    // One call replaces the old send plus relay-wait round trip.
                    assert!(!prompt.contains("relay-wait"));
                }
                assert!(!prompt.contains("orca automations create"));
                assert!(!prompt.contains("orca bot chats"));
            }
            if peer != crate::a2a_receiver::MAILBOX {
                assert!(relay_instructions(peer).contains("Never wait in this turn"));
                let eligible = relay_instructions(peer);
                assert!(!eligible.contains(';'));
                assert_eq!(eligible.matches("p-999k_ask").count(), 1);
                // The native command owns the posting step.
                assert_eq!(eligible.matches("relay-complete").count(), 1);
                assert!(!eligible.contains("--body-file"));
                assert!(!eligible.contains("answer verbatim"));
            }
            assert!(relay_instructions(peer).contains("p-999k_wait"));
        }
        assert_eq!(
            relay_instructions(crate::a2a_receiver::MAILBOX),
            legacy_relay_instructions(crate::a2a_receiver::MAILBOX)
        );
    }

    #[test]
    fn legacy_and_custom_sender_prompts_keep_send_wait_workflow() {
        for (peer, _) in PEERS {
            let legacy = legacy_relay_instructions(peer);
            assert!(legacy.starts_with(&format!("999K relay for {peer}.")));
            assert!(legacy.contains("p-999k_send"));
            assert!(legacy.contains("p-999k_wait"));
            assert!(!legacy.contains("p-999k_ask"));
            assert!(legacy.contains("Keep IDs private"));
            assert!(!ask_relay_enabled("custom-sender", peer));
        }
        assert!(ask_relay_enabled("orca-relay", "dot"));
        assert!(ask_relay_enabled("orca-relay", "grok-bot"));
        assert!(!ask_relay_enabled("orca-relay", "a2a"));
        for sender in ["codex-cloud", "project-cli"] {
            assert!(!ask_relay_enabled(sender, "dot"));
        }

        let custom = relay_instructions_for_sender("custom-sender", "dot");
        assert!(custom.contains("p-999k_send"));
        assert!(custom.contains("p-999k_wait"));
        assert!(!custom.contains("p-999k_ask"));

        let legacy_manual = manual_purpose_for_sender("custom-sender", "dot");
        assert!(legacy_manual.contains("p-999k_send"));
        assert!(legacy_manual.contains("relay-wait"));
        assert!(!legacy_manual.contains("p-999k_ask"));
        assert!(legacy_manual.encode_utf16().count() < 200);

        let a2a_manual = manual_purpose_for_sender("orca-relay", crate::a2a_receiver::MAILBOX);
        assert!(a2a_manual.encode_utf16().count() < 200);
        assert!(a2a_manual.contains("p-999k_send"));
        assert!(a2a_manual.contains("relay-wait"));
    }

    #[test]
    fn ambiguous_offer_is_not_repeated_and_recovery_targets_one_peer() {
        let home = scratch();
        let state = home.path().join("pending.json");
        let cards = RefCell::new(Vec::new());
        let run = |args: &[&str]| -> Result<Value> {
            match args {
                ["bot", "list"] => Ok(json!({"bots":[{"id":"local","name":"Coordinator"}]})),
                ["bot", "create", "--offer", "--name", name, "--purpose", _] => {
                    cards.borrow_mut().push(name.to_string());
                    Err("unknown receipt".into())
                }
                _ => panic!("unexpected operation"),
            }
        };
        let initial = Pending {
            offers: BTreeSet::from(["cue".into()]),
            handoff: None,
        };
        initial.save(&state).unwrap();
        assert!(setup().pass(&state, false, &run).is_err());
        assert_eq!(*cards.borrow(), ["Dot"]);
        assert!(!setup().pass(&state, false, &run).unwrap().0);
        assert_eq!(*cards.borrow(), ["Dot"]);
        assert!(setup().pass(&state, true, &run).is_err());
        assert_eq!(*cards.borrow(), ["Dot", "Dot"]);
        assert_eq!(
            read_private_json::<Pending>(&state)
                .unwrap()
                .unwrap()
                .offers,
            BTreeSet::from(["cue".into(), "dot".into()]),
        )
    }

    #[test]
    fn existing_tool_is_reused_only_for_the_same_peer_command() {
        let bot = Bot {
            id: "local-id".into(),
            name: "Dot".into(),
            specialty: Some(relay_instructions("dot")),
            server: None,
        };
        for (tool, path) in [
            (TOOL, "/bin/999k"),
            (PREVIOUS_TOOL, "/bin/999k"),
            (LEGACY_TOOL, "/bin/pigeonmq"),
        ] {
            let run = |args: &[&str]| -> Result<Value> {
                assert_eq!(args, ["bot", "tools", "--bot", "Dot"]);
                Ok(json!({"own":[{"name": tool, "remote": false,
                                  "detail": format!("{path} --peer dot")}],"inherited":[]}))
            };
            attach(&bot, "dot", "/bin/999k --peer dot", &run).unwrap();
            assert!(attach(&bot, "dot", "/bin/999k --peer cue", &run).is_err());
            assert!(attach(&bot, "dot", "/another/bin/999k --peer dot", &run).is_err());
        }
        assert!(relay_matches(&bot, "dot"));
        assert!(!relay_matches(&bot, "cue"));
        let unrelated = Bot {
            specialty: Some("Reviews 999K docs and asks Dot for help".into()),
            id: "unrelated".into(),
            name: "Dot".into(),
            server: None,
        };
        let list_only = |args: &[&str]| -> Result<Value> {
            assert_eq!(args, ["bot", "tools", "--bot", "Dot"]);
            Ok(json!({"own":[],"inherited":[]}))
        };
        assert!(attach(&unrelated, "dot", "/bin/999k --peer dot", &list_only).is_err());
        let old = Bot {
            specialty: Some("PigeonMQ relay for dot.".into()),
            ..bot
        };
        assert!(relay_matches(&old, "dot"));
        assert!(!relay_matches(&old, "cue"));
    }

    #[test]
    fn fresh_bots_attach_the_new_name_beside_an_inherited_legacy_tool() {
        let bot = Bot {
            id: "local-id".into(),
            name: "Dot".into(),
            specialty: Some(relay_instructions("dot")),
            server: None,
        };
        let command = "/bin/999k stdio-mcp --peer dot";
        let added = std::cell::Cell::new(false);
        let run = |args: &[&str]| -> Result<Value> {
            match args {
                ["bot", "tools", "--bot", "Dot"] => {
                    let own = if added.get() {
                        vec![json!({"name": TOOL, "remote": false, "detail": command})]
                    } else {
                        vec![]
                    };
                    Ok(json!({"own": own, "inherited": [{"name": LEGACY_TOOL}]}))
                }
                [
                    "bot",
                    "tools",
                    "add",
                    detail,
                    "--name",
                    TOOL,
                    "--bot",
                    "Dot",
                ] => {
                    assert_eq!(*detail, command);
                    assert!(!added.replace(true));
                    Ok(Value::Null)
                }
                _ => panic!("unexpected operation"),
            }
        };
        attach(&bot, "dot", command, &run).unwrap();
        attach(&bot, "dot", command, &run).unwrap();
        assert!(added.get());
    }

    #[test]
    fn discovery_only_lists_authorized_supported_peers_without_provisioning() {
        for (available, expected) in [
            (vec!["other"], vec![]),
            (vec!["cue", "other", "dot"], vec!["dot", "cue"]),
        ] {
            let discovered = authorized_peer(
                None,
                true,
                || Ok(available.iter().map(|id| (*id).to_owned()).collect()),
                |_| panic!("discovery must not provision"),
            )
            .unwrap();
            assert_eq!(discovered, PeerAction::List(expected));
        }
    }

    #[test]
    fn authorization_fences_provisioning_and_requires_a_fresh_read() {
        let calls = RefCell::new(Vec::new());
        let already = authorized_peer(
            Some("cue"),
            true,
            || Ok(vec!["cue".into()]),
            |_| panic!("an already authorized peer must not be provisioned"),
        )
        .unwrap();
        assert_eq!(already, PeerAction::SetUp(("cue", "Cue")));
        assert!(
            authorized_peer(
                Some("cue"),
                false,
                || Ok(vec!["dot".into()]),
                |_| panic!("an alternate sender or retry must not provision")
            )
            .is_err()
        );
        assert!(
            authorized_peer(
                Some("cue"),
                true,
                || {
                    let mut calls = calls.borrow_mut();
                    calls.push("discover".to_owned());
                    Ok(vec!["dot".into()])
                },
                |id| {
                    calls.borrow_mut().push(id.to_owned());
                    Ok(())
                },
            )
            .is_err()
        );
        assert_eq!(*calls.borrow(), ["discover", "cue", "discover"]);
    }

    #[test]
    fn binding_touches_only_the_selected_local_bot() {
        let home = scratch();
        let state = home.path().join("pending.json");
        let selected = setup();
        let command = "/bin/999k stdio-mcp --home /fixture --mailbox orca-relay --bearer-file /fixture/header --peer dot";
        let run = |args: &[&str]| -> Result<Value> {
            match args {
                ["bot", "list"] => Ok(json!({"bots":[
                    {"id":"dot","name":"Dot","specialty":relay_instructions("dot")},
                    {"id":"cue","name":"Cue","specialty":relay_instructions("cue")},
                ]})),
                ["bot", "tools", "--bot", "Dot"] => Ok(
                    json!({"own":[{"name":TOOL,"remote":false,"detail":command}],"inherited":[]}),
                ),
                _ => panic!("must not access the other bot"),
            }
        };
        let (done, summary) = selected.pass(&state, false, &run).unwrap();
        assert!(done);
        assert_eq!(summary, "Local relay for Dot: bound in Orca.");
        assert!(selected.resume_command().contains("--orca-peer dot"));
    }

    #[test]
    fn onboarding_refuses_the_reserved_senders_before_any_write() {
        let root = scratch();
        let home = root.path().join("absent");
        for sender in [LEGACY_SENDER, CLI_SENDER] {
            let error = onboard(
                &home,
                sender,
                None,
                OnboardOptions {
                    selected: Some("dot"),
                    retry: false,
                    may_provision: false,
                    manual_wake: false,
                    remote: RemoteOptions {
                        dot_email: None,
                        provider: None,
                        bearer_file: None,
                    },
                    proof_original: None,
                    email_recipient: None,
                    relay_command: None,
                },
            )
            .unwrap_err()
            .to_string();
            assert!(error.contains("reserved for its own clients"), "{error}");
            // The read-only proof passes this check and provisions nothing.
            let proof = onboard(
                &home,
                sender,
                Some(&root.path().join("bearer")),
                OnboardOptions {
                    selected: Some("dot"),
                    retry: false,
                    may_provision: false,
                    manual_wake: false,
                    remote: RemoteOptions {
                        dot_email: None,
                        provider: None,
                        bearer_file: None,
                    },
                    proof_original: Some("original"),
                    email_recipient: None,
                    relay_command: None,
                },
            )
            .unwrap_err()
            .to_string();
            assert!(!proof.contains("reserved for its own clients"), "{proof}");
            assert!(!home.exists());
        }
    }

    #[test]
    fn new_senders_never_resolve_a_codex_cloud_credential() {
        let home = scratch();
        let header = home.path().join("999k-cloud-codex-header");
        private_file::replace_private(&header, b"Bearer synthetic-fixture").unwrap();
        assert_eq!(
            resolve_bearer_file(home.path(), LEGACY_SENDER).unwrap(),
            header
        );
        for sender in [CLI_SENDER, RELAY_SENDER] {
            assert!(resolve_bearer_file(home.path(), sender).is_err());
            let token = home.path().join(format!("999k-cloud-{sender}-token"));
            private_file::replace_private(&token, b"synthetic-fixture").unwrap();
            assert_eq!(resolve_bearer_file(home.path(), sender).unwrap(), token);
            std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o644)).unwrap();
            assert!(resolve_bearer_file(home.path(), sender).is_err());
        }
    }

    #[test]
    fn a_bot_bound_to_the_old_sender_is_refused_with_rebind_guidance() {
        let bot = Bot {
            id: "local-id".into(),
            name: "Dot".into(),
            specialty: Some(relay_instructions("dot")),
            server: None,
        };
        let run = |args: &[&str]| -> Result<Value> {
            assert_eq!(args, ["bot", "tools", "--bot", "Dot"]);
            Ok(json!({"own":[{"name": TOOL, "remote": false,
                "detail": "/bin/999k stdio-mcp --mailbox codex-cloud --peer dot"}],"inherited":[]}))
        };
        let error = attach(
            &bot,
            "dot",
            "/bin/999k stdio-mcp --mailbox orca-relay --peer dot",
            &run,
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("old codex-cloud sender"), "{error}");
    }

    #[test]
    fn corrupted_receipt_prevents_another_offer() {
        let home = scratch();
        let state = home.path().join("pending.json");
        private_file::replace_private(&state, b"{broken").unwrap();
        let run = |_args: &[&str]| -> Result<Value> {
            panic!("must stop before contacting Orca");
        };
        assert!(setup().pass(&state, false, &run).is_err());
    }
}
