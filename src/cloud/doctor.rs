use super::{QUEUE, RUNTIME_STATE_LIMIT, STATE_FILE, report, state_file, tunnel_health};
use crate::local_http::{FailureSummary, TOOL_FAILURES_PATH};
use crate::mailbox_startup::{Manifest, selected_policy};
use crate::{cloud_setup, hosted_enrollment, lifecycle, stdio_mcp};
use p_999k::old_names::{self, file};
use p_999k::{
    DotEventsSnapshot, PeerQueueSnapshot, Queue, arrival_notify::RelayConfig, grok_wake,
    mailbox_catalog, mailbox_engine, mailbox_generation, mcp_request, open_mail, private_file,
    registration,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const KNOWN_PEERS: &[&str] = &["dot", "muse", "grok-bot", "cue", "instinct"];
const STALE_UNCLAIMED_SECS: i64 = 300;
const STORAGE_CHECK_BUDGET: Duration = Duration::from_secs(5);
/// This number of failed calls in sequence is more than one mistake of a client.
const REPEATED_TOOL_FAILURES: u64 = 3;
const LATEST_RELEASE_URL: &str = "https://github.com/lazy9sascha/p-999k/releases/latest";
const RELEASE_CHECK_BUDGET: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum WakeMode {
    Events,
    Webhook,
    Email,
    Manual,
    Poll,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum PeerLiveness {
    Ready,
    PendingSetup,
    Attention,
    Degraded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GrokWakeStatus {
    state: String,
    rate_limited_until: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct PeerReport {
    wake_mode: WakeMode,
    state: PeerLiveness,
    unclaimed_count: i64,
    unclaimed_since_last_ack: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    oldest_unclaimed_age_s: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_ack_age_s: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct PeerWarning {
    peer: String,
    state: PeerLiveness,
    hint: String,
}

fn present(path: &Path) -> Result<bool, ()> {
    match path.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(()),
    }
}

fn load_relay_profiles(home: &Path) -> Result<Option<RelayConfig>, ()> {
    let dir = file(home, ".999k-lifecycle");
    if !present(&dir)? {
        return Ok(None);
    }
    let path = cloud_setup::require_home(&dir)
        .map_err(|_| ())?
        .join("relay-profiles.json");
    let Some(value) = read_private_json_value(&path)? else {
        return Ok(None);
    };
    let profiles: RelayConfig = serde_json::from_value(value).map_err(|_| ())?;
    if profiles.len() > 16
        || profiles.iter().any(|(mailbox, target)| {
            !grok_wake::valid_id(mailbox)
                || (target.generation != *mailbox
                    && !mailbox_generation::valid_storage(&target.generation))
                || target.after < 0
                || target.recipient.trim().is_empty()
                || target.recipient.len() > 254
                || target.recipient.chars().any(char::is_control)
        })
    {
        return Err(());
    }
    Ok(Some(profiles))
}

fn relay_profiles(home: &Path) -> Result<Value, ()> {
    match load_relay_profiles(home)? {
        Some(profiles) => Ok(json!({"state":"configured","count":profiles.len()})),
        None => Ok(json!({"state":"absent"})),
    }
}

fn read_private_json_value(path: &Path) -> Result<Option<Value>, ()> {
    if !present(path)? {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    private_file::open_private_file(path)
        .map_err(|_| ())?
        .take(private_file::MAX_PRIVATE_CONFIG_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ())?;
    if bytes.len() as u64 > private_file::MAX_PRIVATE_CONFIG_BYTES {
        return Err(());
    }
    mcp_request::strict_json(&bytes).map(Some).map_err(|_| ())
}

fn load_grok_wake_status(home: &Path) -> Result<Option<GrokWakeStatus>, ()> {
    let Some(value) = read_private_json_value(&home.join(grok_wake::STATUS_FILE))? else {
        return Ok(None);
    };
    let state = value
        .get("state")
        .and_then(Value::as_str)
        .ok_or(())?
        .to_owned();
    let rate_limited_until = value
        .pointer("/detail/until")
        .map(|v| v.as_i64().ok_or(()))
        .transpose()?;
    Ok(Some(GrokWakeStatus {
        state,
        rate_limited_until,
    }))
}

fn load_relay_state_after(home: &Path) -> Result<BTreeMap<String, i64>, ()> {
    let dir = file(home, ".999k-lifecycle");
    if !present(&dir)? {
        return Ok(BTreeMap::new());
    }
    let dir = cloud_setup::require_home(&dir).map_err(|_| ())?;
    let Some(value) = read_private_json_value(&dir.join("relay-state.json"))? else {
        return Ok(BTreeMap::new());
    };
    value
        .get("mailboxes")
        .and_then(Value::as_object)
        .ok_or(())?
        .iter()
        .map(|(peer, entry)| {
            Ok((
                peer.clone(),
                entry.get("after").and_then(Value::as_i64).ok_or(())?,
            ))
        })
        .collect()
}

fn file_warning(peer: &str, filename: &str) -> PeerWarning {
    PeerWarning {
        peer: peer.to_owned(),
        state: PeerLiveness::Degraded,
        hint: format!("Cannot read {filename}. Check its permissions, size, and JSON contents."),
    }
}

/// The relay diagnostics stay redacted; surface them as a warning so a
/// stranded answer or a failed wake is visible even while the hub is healthy.
fn relay_warning(relay: &Value) -> Option<PeerWarning> {
    let errors = relay["errors"]
        .as_object()
        .is_some_and(|codes| !codes.is_empty());
    let unconfirmed = relay["unconfirmed"].as_u64().unwrap_or(0);
    (errors || unconfirmed > 0 || relay.get("error").is_some()).then(|| PeerWarning {
        peer: "relay".to_owned(),
        state: PeerLiveness::Attention,
        hint: "The Orca relay has failed calls or unconfirmed answers. Run 999k relay-drain --home <hub-home> and inspect orca_relay in this report.".to_owned(),
    })
}

fn load_mailboxes(home: &Path) -> Result<Option<registration::Registrations>, ()> {
    load_registration(&file(home, crate::mailbox_startup::REGISTRATION))
}

fn load_registration(path: &Path) -> Result<Option<registration::Registrations>, ()> {
    if !present(path)? {
        return Ok(None);
    }
    registration::load_registrations(path)
        .map(Some)
        .map_err(|_| ())
}

fn discover_peers(
    home: &Path,
    relay_peers: &BTreeSet<String>,
    warnings: &mut Vec<PeerWarning>,
) -> BTreeSet<String> {
    let mut peers = BTreeSet::new();
    match load_mailboxes(home) {
        Ok(Some(registry)) => {
            for (id, entry) in &registry.0 {
                if !entry.revoked && id == &entry.mailbox && KNOWN_PEERS.contains(&id.as_str()) {
                    peers.insert(id.clone());
                }
            }
        }
        Ok(None) => {}
        Err(()) => warnings.push(file_warning(
            "mailboxes",
            crate::mailbox_startup::REGISTRATION,
        )),
    }
    for filename in ["cloudflare-access.json", "orca-ingress.json"] {
        match read_private_json_value(&home.join(filename)) {
            Ok(Some(value)) if value.get("dot").is_some_and(|entry| !entry.is_null()) => {
                peers.insert("dot".to_owned());
            }
            Err(()) => warnings.push(file_warning("dot", filename)),
            _ => {}
        }
    }
    for peer in relay_peers {
        peers.insert(peer.clone());
    }
    peers
}

enum Relay {
    Missing,
    Manual,
    Email(Option<i64>),
}

fn evaluate_peer(
    peer: &str,
    queue: Option<&PeerQueueSnapshot>,
    dot_events: Option<&DotEventsSnapshot>,
    grok_status: Option<&GrokWakeStatus>,
    relay: Relay,
    now_s: i64,
) -> PeerReport {
    let unclaimed_count = queue.map_or(0, |q| q.unclaimed_count);
    let oldest_unclaimed_age_s = queue
        .and_then(|q| q.oldest_unclaimed_age_ms)
        .map(|ms| ms / 1000);
    let oldest_unclaimed_seq = queue.and_then(|q| q.oldest_unclaimed_seq);
    let last_ack_age_s = queue.and_then(|q| q.last_ack_age_ms).map(|ms| ms / 1000);
    let stale_unclaimed = unclaimed_count > 0
        && oldest_unclaimed_age_s.is_some_and(|age| age >= STALE_UNCLAIMED_SECS);

    let (wake_mode, state, detail, hint) = match peer {
        "dot" => {
            let events = dot_events.cloned().unwrap_or_default();
            let detail = dot_events.map(|e| {
                json!({
                    "active_subscriptions": e.active_subscriptions,
                    "inactive_subscriptions": e.inactive_subscriptions,
                    "outbox_stopped": e.outbox_stopped,
                    "outbox_pending": e.outbox_pending,
                    "mismatched_active_subscriptions": e.mismatched_active_subscriptions,
                    "invalid_active_cutoffs": e.invalid_active_cutoffs,
                    "last_subscribe_rejected_reason": e.last_subscribe_rejected_reason,
                })
            });
            let (state, hint) = if events.mismatched_active_subscriptions > 0
                || events.last_subscribe_rejected_reason.as_deref()
                    == Some("unsupported_subscription")
            {
                (PeerLiveness::Degraded, Some("Dot Watch is bound to a retired event name. Refresh the Dot app in ChatGPT and recreate its Watch task for p-999k.message.created.".into()))
            } else if events.invalid_active_cutoffs > 0 {
                (
                    PeerLiveness::Degraded,
                    Some("Dot cannot verify which messages belong to the current Watch. Reconnect the Watch and check Dot’s mailbox for missed requests.".into()),
                )
            } else if events.outbox_stopped > 0 {
                (
                    PeerLiveness::Degraded,
                    Some(
                        "Dot event delivery has stopped callbacks. Check ChatGPT Watch status and reconnect Dot OAuth if needed."
                            .to_owned(),
                    ),
                )
            } else if events.active_subscriptions > 0 && stale_unclaimed {
                (PeerLiveness::Attention, Some("Dot has unclaimed messages waiting longer than 5 minutes. Ask Dot to drain its inbox once, then check ChatGPT Watch status and Dot delivery.".into()))
            } else if events.active_subscriptions > 0 {
                (PeerLiveness::Ready, None)
            } else if events.inactive_subscriptions > 0 {
                (
                    PeerLiveness::Attention,
                    Some(
                        "Dot event subscription is inactive. Reconnect Dot OAuth in ChatGPT if expired, then resume the Watch task."
                            .to_owned(),
                    ),
                )
            } else {
                (
                    PeerLiveness::PendingSetup,
                    Some(
                        "Dot has not subscribed to events yet. Connect Dot in ChatGPT and enable its Watch task."
                            .to_owned(),
                    ),
                )
            };
            (WakeMode::Events, state, detail, hint)
        }
        "grok-bot" => {
            let detail = grok_status.map(|s| json!({"wake_state": s.state}));
            let (state, hint) = if grok_status.is_some_and(|s| s.state == "auth_blocked") {
                (
                    PeerLiveness::Degraded,
                    Some(
                        "GrokBot webhook was rejected (401/403). Update the routine webhook URL and Authorization header."
                            .to_owned(),
                    ),
                )
            } else if grok_status.is_some_and(|s| s.state == "failed") {
                (
                    PeerLiveness::Degraded,
                    Some(
                        "GrokBot webhook delivery failed. Check the GrokBot routine webhook URL and network reachability."
                            .to_owned(),
                    ),
                )
            } else if grok_status.is_some_and(|s| {
                s.state == "rate_limited" && s.rate_limited_until.is_some_and(|until| until > now_s)
            }) {
                (
                    PeerLiveness::Attention,
                    Some(
                        "GrokBot webhook is temporarily rate limited. Wait for cooldown or check routine limits."
                            .to_owned(),
                    ),
                )
            } else if stale_unclaimed {
                (
                    PeerLiveness::Attention,
                    Some(
                        "GrokBot has unclaimed messages older than 5 minutes. Check the GrokBot webhook routine and MCP connection."
                            .to_owned(),
                    ),
                )
            } else {
                (PeerLiveness::Ready, None)
            };
            (WakeMode::Webhook, state, detail, hint)
        }
        "muse" => {
            let (state, hint) = if stale_unclaimed {
                (
                    PeerLiveness::Attention,
                    Some(
                        "Muse has unclaimed messages older than 5 minutes. Check that the Muse VM poller is running and connected."
                            .to_owned(),
                    ),
                )
            } else {
                (PeerLiveness::Ready, None)
            };
            (WakeMode::Poll, state, None, hint)
        }
        _ if matches!(relay, Relay::Manual) => {
            let (state, hint) = if stale_unclaimed {
                (
                    PeerLiveness::Attention,
                    Some(format!(
                        "{peer} uses manual pickup. Ask it to check its P-999K mailbox."
                    )),
                )
            } else {
                (PeerLiveness::Ready, None)
            };
            (
                WakeMode::Manual,
                state,
                Some(json!({"relay_configured":false})),
                hint,
            )
        }
        _ => {
            let relay_configured = matches!(relay, Relay::Email(_));
            let relay_after = match relay {
                Relay::Email(after) => after,
                _ => None,
            };
            let detail = Some(json!({
                "relay_configured": relay_configured,
                "relay_after": relay_after,
                "provider_acceptance": "unknown",
            }));
            let (state, hint) = if !relay_configured {
                (
                    PeerLiveness::Degraded,
                    Some(format!(
                        "Email wake is not configured for {peer}. Check relay-profiles.json and hosted enrollment."
                    )),
                )
            } else if stale_unclaimed {
                if relay_after
                    .zip(oldest_unclaimed_seq)
                    .is_some_and(|(after, seq)| after >= seq)
                {
                    (
                        PeerLiveness::Attention,
                        Some(format!(
                            "The relay cursor passed the unclaimed request for {peer}. Email acceptance is unknown. Check the relay logs, email trigger and MCP connection."
                        )),
                    )
                } else {
                    (
                        PeerLiveness::Degraded,
                        Some(format!(
                            "The relay has no recorded progress past the unclaimed request for {peer}. Check the 999K email-relay service."
                        )),
                    )
                }
            } else {
                (PeerLiveness::Ready, None)
            };
            (WakeMode::Email, state, detail, hint)
        }
    };

    PeerReport {
        wake_mode,
        state,
        unclaimed_count,
        unclaimed_since_last_ack: queue.map_or(0, |q| q.unclaimed_since_last_ack),
        oldest_unclaimed_age_s,
        last_ack_age_s,
        detail,
        hint,
    }
}

fn evaluate_peers(home: &Path) -> (BTreeMap<String, PeerReport>, Vec<PeerWarning>) {
    let mut warnings: Vec<_> = retired_legacy_warning(home).into_iter().collect();
    let mut by_peer = BTreeMap::new();
    let relay_peers = match load_relay_profiles(home) {
        Ok(profiles) => profiles.unwrap_or_default().into_keys().collect(),
        Err(()) => {
            warnings.push(file_warning("relay", "relay-profiles.json"));
            BTreeSet::new()
        }
    };
    let configured = discover_peers(home, &relay_peers, &mut warnings);
    let grok_status = load_grok_wake_status(home);
    if grok_status.is_err() {
        warnings.push(file_warning("grok-bot", grok_wake::STATUS_FILE));
    }
    let relay_after = load_relay_state_after(home);
    if relay_after.is_err() {
        warnings.push(file_warning("relay", "relay-state.json"));
    }
    if configured.is_empty() {
        return (by_peer, warnings);
    }
    let Ok(activity) = Queue::inspect_peer_activity(&file(home, QUEUE)) else {
        warnings.push(PeerWarning {
            peer: "queue".to_owned(),
            state: PeerLiveness::Degraded,
            hint: "Cannot inspect peer activity. Check that the queue database is readable and retry doctor.".to_owned(),
        });
        return (by_peer, warnings);
    };
    let now_s = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    for peer in configured {
        if (peer == "grok-bot" && grok_status.is_err())
            || (relay_peers.contains(&peer) && relay_after.is_err())
        {
            continue;
        }
        let relay = match lifecycle::managed_wake(home, &peer) {
            Ok(Some(lifecycle::ManagedWake::Manual)) => Relay::Manual,
            Ok(Some(lifecycle::ManagedWake::NoProvider)) | Err(_) => Relay::Missing,
            _ if relay_peers.contains(&peer) => Relay::Email(
                relay_after
                    .as_ref()
                    .ok()
                    .and_then(|state| state.get(&peer))
                    .copied(),
            ),
            _ => Relay::Missing,
        };
        let report = evaluate_peer(
            &peer,
            activity.by_recipient.get(&peer),
            activity.dot_events.as_ref(),
            grok_status.as_ref().ok().and_then(Option::as_ref),
            relay,
            now_s,
        );
        if let Some(hint) = &report.hint {
            warnings.push(PeerWarning {
                peer: peer.clone(),
                state: report.state,
                hint: hint.clone(),
            });
        }
        by_peer.insert(peer, report);
    }
    (by_peer, warnings)
}

/// Where doctor reads which mailboxes the hub serves, the most exact source first.
enum Enabled {
    Manifest(Manifest),
    Managed(lifecycle::ActiveMailboxes),
    /// The managed state exists, but doctor cannot read it. Each mailbox can be in use.
    Unknown,
    /// The last state of a foreground hub. The conventional policy files also count.
    Foreground(Value),
}
impl Enabled {
    fn load(home: &Path, profiles_file: Option<&Path>) -> io::Result<Self> {
        if let Some(path) = profiles_file {
            return Manifest::load(path, home).map(Self::Manifest);
        }
        Ok(match lifecycle::active_mailboxes(home) {
            Ok(Some(active)) => Self::Managed(active),
            Err(_) => Self::Unknown,
            Ok(None) => Self::Foreground(
                state_file(&file(home, STATE_FILE), RUNTIME_STATE_LIMIT).unwrap_or(Value::Null),
            ),
        })
    }
    fn contains(&self, home: &Path, profile: &mailbox_catalog::HttpProfile) -> bool {
        let served = match self {
            Self::Manifest(_) | Self::Managed(_) => false,
            Self::Unknown => true,
            Self::Foreground(state) => state["delivery_enabled"][profile.enabled_key] == true,
        };
        served || self.policy(home, profile).is_some()
    }
    fn policy(&self, home: &Path, profile: &mailbox_catalog::HttpProfile) -> Option<PathBuf> {
        match self {
            Self::Manifest(manifest) => selected_policy(home, Some(manifest), profile),
            Self::Managed(active) => active.policies.get(profile.id).cloned(),
            Self::Unknown => None,
            Self::Foreground(_) => selected_policy(home, None, profile),
        }
    }
    /// The registration of each route whose policy does not name one.
    fn registration(&self, home: &Path) -> PathBuf {
        match self {
            Self::Manifest(manifest) => manifest.registration().into(),
            Self::Managed(active) => active.registration.clone(),
            Self::Unknown | Self::Foreground(_) => file(home, crate::mailbox_startup::REGISTRATION),
        }
    }
    /// The registration that the policy of Muse, GrokBot or Dot names. The routes refuse a
    /// relative path, so this does too. A policy that cannot be read hides the path.
    fn own_registration(
        &self,
        home: &Path,
        profile: &mailbox_catalog::HttpProfile,
    ) -> Result<Option<PathBuf>, ()> {
        use mailbox_catalog::Adapter::{Dot, Grok, Muse};
        let Some(policy) = self
            .policy(home, profile)
            .filter(|_| matches!(profile.adapter, Muse | Grok | Dot))
        else {
            return Ok(None);
        };
        match read_private_json_value(&policy)?
            .ok_or(())?
            .as_object()
            .ok_or(())?
            .get("registration")
        {
            None | Some(Value::Null) => Ok(None),
            Some(path) => path
                .as_str()
                .map(PathBuf::from)
                .filter(|path| path.is_absolute())
                .map(Some)
                .ok_or(()),
        }
    }
}

/// The mailboxes that can be checked with one registration. None means that it is absent.
fn load_active(path: &Path) -> Result<Option<Vec<String>>, ()> {
    Ok(load_registration(path)?.as_ref().map(active_ids))
}

/// The active mailboxes of one registration, which are also its permitted senders.
fn active_ids(registry: &registration::Registrations) -> Vec<String> {
    registry
        .0
        .iter()
        .filter(|(id, entry)| !entry.revoked && **id == entry.mailbox)
        .map(|(id, _)| id.clone())
        .collect()
}

/// Run the check behind `p-999k_wait` for each registered mailbox, read-only. It proves
/// that the stored mail can be read. It does not prove that a peer can call the hub.
fn storage_checks(home: &Path, profiles_file: Option<&Path>) -> (Value, Vec<PeerWarning>) {
    let db = file(home, QUEUE);
    let mut warnings = Vec::new();
    let Ok(enabled) = Enabled::load(home, profiles_file) else {
        warnings.push(PeerWarning {
            peer: "hub".to_owned(),
            state: PeerLiveness::Degraded,
            hint: "Cannot use the manifest of --profiles-file, so the storage checks did not run. Give the absolute path of the manifest that the hub uses. Check that the manifest, its policy files and its registration are private and valid.".to_owned(),
        });
        return (json!({"state":"unavailable"}), warnings);
    };
    if matches!(enabled, Enabled::Unknown) {
        warnings.push(file_warning("hub", "the managed profiles.json"));
    }
    let shared = load_active(&enabled.registration(home));
    // Without the managed state, only the conventional file tells which mailboxes exist.
    if matches!(enabled, Enabled::Unknown) && !matches!(shared, Ok(Some(_)))
        || Queue::check_readable(&db).is_err()
    {
        return (json!({"state":"unavailable"}), warnings);
    }
    let mut by_mailbox = BTreeMap::new();
    for profile in mailbox_catalog::http_profiles() {
        if profile.adapter == mailbox_catalog::Adapter::Receiver {
            continue;
        }
        let served = enabled.contains(home, profile);
        let active = match enabled.own_registration(home, profile) {
            Ok(None) => shared.clone(),
            Ok(Some(path)) => load_active(&path),
            Err(()) => Err(()),
        };
        let Ok(Some(active)) = active else {
            if served {
                warnings.push(PeerWarning {
                    peer: profile.id.to_owned(),
                    state: PeerLiveness::Degraded,
                    hint: "Cannot read the registration that this mailbox uses, so its storage check did not run. Check that its policy and its registration exist, are private and are valid.".to_owned(),
                });
                by_mailbox.insert(
                    profile.id,
                    json!({"state":"failed","error":"registration_unavailable"}),
                );
            }
            continue;
        };
        if !active.iter().any(|id| id == profile.id) {
            continue;
        }
        let mut warn = |state, hint| {
            warnings.push(PeerWarning {
                peer: profile.id.to_owned(),
                state,
                hint,
            });
        };
        let checked = open_mail::inspect(
            &db,
            profile.id,
            &active,
            Duration::from_secs(STALE_UNCLAIMED_SECS as u64),
            Instant::now() + STORAGE_CHECK_BUDGET,
        );
        let entry = match checked {
            Err(open_mail::Fault::NotPrepared) if !served => json!({"state":"not_prepared"}),
            Ok(found) => {
                if found.damaged > 0 {
                    warn(
                        PeerLiveness::Degraded,
                        format!(
                            "The storage check found {} open messages that cannot be read. A wait skips them. Ask the senders to send them again.",
                            found.damaged
                        ),
                    );
                }
                if let Some(count @ 1..) = found.unconfirmed_answers {
                    warn(
                        PeerLiveness::Attention,
                        format!(
                            "{count} answers have waited more than 5 minutes for a confirmation. A wait returns an answer only for the ID of its question. Ask this peer to find each answer with p-999k_inbox, to read it and to call p-999k_confirm_terminal for it."
                        ),
                    );
                }
                let mut entry = json!(found);
                entry["state"] = json!("complete");
                entry
            }
            Err(fault) => {
                warn(
                    PeerLiveness::Degraded,
                    format!(
                        "The storage check failed with {}. A wait of this peer can fail in the same way. Check the queue database and run doctor again.",
                        fault.reason()
                    ),
                );
                json!({"state":"failed","error":fault.reason()})
            }
        };
        by_mailbox.insert(profile.id, entry);
    }
    if by_mailbox.is_empty() && shared.is_err() {
        warnings.push(PeerWarning {
            peer: "hub".to_owned(),
            state: PeerLiveness::Degraded,
            hint: "Cannot read the mailbox registration, so the storage checks did not run. Check that it is private and valid.".to_owned(),
        });
        return (json!({"state":"unavailable"}), warnings);
    }
    (json!({"state":"checked","by_mailbox":by_mailbox}), warnings)
}

/// The failed tool calls that a running hub counted. An earlier hub does not serve them, and
/// without the private socket nobody can ask, so their absence is not a warning.
fn tool_failures(home: &Path) -> (Value, Vec<PeerWarning>) {
    let Some(summary) = read_tool_failures(&stdio_mcp::socket_path(home)) else {
        return (json!({"state":"unavailable"}), vec![]);
    };
    let warnings = summary
        .iter()
        .flat_map(|(mailbox, tools)| tools.iter().map(move |(tool, count)| (mailbox, tool, count)))
        .filter(|(_, _, count)| count.consecutive >= REPEATED_TOOL_FAILURES)
        .map(|(mailbox, tool, count)| PeerWarning {
            peer: mailbox.clone(),
            state: PeerLiveness::Attention,
            hint: format!(
                "The last {} calls of {tool} failed. Read the error that this client got. Then check its arguments, its permitted operations and the queue database.",
                count.consecutive
            ),
        })
        .collect();
    (json!({"state":"checked","by_mailbox":summary}), warnings)
}

fn read_tool_failures(socket: &Path) -> Option<FailureSummary> {
    const LIMIT: u64 = 64 * 1024;
    #[derive(Deserialize)]
    struct Status {
        tool_failures: FailureSummary,
    }
    let mut stream = UnixStream::connect(socket).ok()?;
    let limit = Some(Duration::from_secs(2));
    stream.set_read_timeout(limit).ok()?;
    stream.set_write_timeout(limit).ok()?;
    let request = format!(
        "POST {TOOL_FAILURES_PATH} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{{}}",
        stdio_mcp::AUTHORITY
    );
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = String::new();
    stream.take(LIMIT).read_to_string(&mut response).ok()?;
    let (head, body) = response.split_once("\r\n\r\n")?;
    if head.split(' ').nth(1) != Some("200") {
        return None;
    }
    let status: Status = serde_json::from_str(body).ok()?;
    Some(status.tool_failures)
}

/// An answer whose request has no ACK. A plain wait skips that request.
fn unacknowledged_links(home: &Path) -> (Value, Option<PeerWarning>) {
    let deadline = Instant::now() + STORAGE_CHECK_BUDGET;
    // Other checks warn about a queue that cannot be read.
    let Ok(count) = mailbox_engine::unacknowledged_links(&file(home, QUEUE), deadline) else {
        return (json!({"state":"unavailable"}), None);
    };
    let warning = (count > 0).then(|| PeerWarning {
        peer: "queue".to_owned(),
        state: PeerLiveness::Attention,
        hint: format!(
            "{count} answers did not acknowledge their request. A plain p-999k_wait skips that request, and p-999k_reply refuses it with reconciliation_required."
        ),
    });
    (json!({"state":"checked","count":count}), warning)
}

const RETIRED_LEGACY_FILES: &[&str] = &[
    "dot-secure-tunnel",
    "email-relay",
    "email-relay-from",
    "muse-pairing-origin",
];

fn retired_legacy_warning(home: &Path) -> Option<PeerWarning> {
    let found: Vec<&str> = RETIRED_LEGACY_FILES
        .iter()
        .copied()
        .filter(|name| present(&home.join(name)).unwrap_or(false))
        .collect();
    if found.is_empty() {
        return None;
    }
    Some(PeerWarning {
        peer: "legacy".to_owned(),
        state: PeerLiveness::Attention,
        hint: format!(
            "Retired files from earlier releases remain in the 999K home: {}. Remove unused legacy files to avoid config drift.",
            found.join(", ")
        ),
    })
}

fn mailboxes(home: &Path) -> Result<Value, ()> {
    let Some(registry) = load_mailboxes(home)? else {
        return Ok(json!({"state":"absent"}));
    };
    Ok(json!({"state":"configured","active_count":active_ids(&registry).len()}))
}

fn grok_config(home: &Path) -> Result<Value, ()> {
    let marker = home.join(grok_wake::KEYCHAIN_MARKER);
    if present(&marker)? {
        private_file::open_private_file(&marker).map_err(|_| ())?;
        return Ok(json!({"state":"configured","source":"keychain_marker"}));
    }
    let url = home.join(grok_wake::URL_FILE);
    let auth = home.join(grok_wake::AUTH_FILE);
    if !present(&url)? && !present(&auth)? {
        return Ok(json!({"state":"absent"}));
    }
    grok_wake::parse_url(&grok_wake::read_wake_file(&url).map_err(|_| ())?).map_err(|_| ())?;
    grok_wake::parse_auth(&grok_wake::read_wake_file(&auth).map_err(|_| ())?).map_err(|_| ())?;
    Ok(json!({"state":"configured","source":"files"}))
}

fn peer_diagnostics(home: &Path) -> Value {
    let status = |result: Result<Value, ()>, hint: &str| {
        result.unwrap_or_else(|_| json!({"state":"invalid","hint":hint}))
    };
    json!({
        "email_wake": status(crate::lifecycle::email_wake(home).map_err(|_| ()), "Check the managed peer profiles."),
        "relay_profiles": status(relay_profiles(home), "Check the private relay profile file and its recipients."),
        "mailboxes": status(mailboxes(home), "Check the private mailbox registration file."),
        "grok_wake": status(grok_config(home), "Check the Grok wake marker or both private webhook files.")
    })
}

#[cfg(any(target_os = "macos", test))]
fn connector_health(tunnel: &mut Value, running: io::Result<Option<bool>>) -> bool {
    let state = match running {
        Ok(None) => return true,
        Ok(Some(true)) => "running",
        Ok(Some(false)) => "stopped",
        Err(_) => "unknown",
    };
    tunnel["connector"] = json!({"state": state});
    state == "running"
}

fn parse_semver(value: &str) -> Option<(u64, u64, u64)> {
    let mut parts = value.split('.');
    let segment = |part: Option<&str>| -> Option<u64> {
        let part = part?;
        if part.is_empty()
            || !part.bytes().all(|b| b.is_ascii_digit())
            || (part.len() > 1 && part.starts_with('0'))
        {
            return None;
        }
        part.parse().ok()
    };
    let major = segment(parts.next());
    let minor = segment(parts.next());
    let patch = segment(parts.next());
    match (major, minor, patch, parts.next()) {
        (Some(major), Some(minor), Some(patch), None) => Some((major, minor, patch)),
        _ => None,
    }
}

fn parse_latest_release_location(location: &str) -> Option<(String, (u64, u64, u64))> {
    let raw = location
        .strip_prefix("https://github.com/lazy9sascha/p-999k/releases/tag/v")
        .or_else(|| location.strip_prefix("/lazy9sascha/p-999k/releases/tag/v"))?;
    let parsed = parse_semver(raw)?;
    Some((raw.to_owned(), parsed))
}

async fn fetch_latest_release(url: &str) -> Option<String> {
    let client = super::client()
        .https_only(url.starts_with("https://"))
        .timeout(RELEASE_CHECK_BUDGET)
        .user_agent(concat!("p-999k/", env!("CARGO_PKG_VERSION")))
        .build()
        .ok()?;
    let response = client.head(url).send().await.ok()?;
    if !matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
        return None;
    }
    let location = response
        .headers()
        .get(reqwest::header::LOCATION)?
        .to_str()
        .ok()?;
    parse_latest_release_location(location).map(|(version, _)| version)
}

fn evaluate_cli_update(
    current: &str,
    probe_public: bool,
    latest: Option<&str>,
) -> (Value, Option<PeerWarning>) {
    if !probe_public {
        return (
            json!({"version": current, "latest_check": "not_checked"}),
            None,
        );
    }
    let Some(latest_str) = latest else {
        return (
            json!({"version": current, "latest_check": "unavailable"}),
            None,
        );
    };
    let (Some(current_ver), Some(latest_ver)) = (parse_semver(current), parse_semver(latest_str))
    else {
        return (
            json!({"version": current, "latest_check": "unavailable"}),
            None,
        );
    };
    if latest_ver > current_ver {
        return (
            json!({
                "version": current,
                "latest": latest_str,
                "latest_check": "update_available",
            }),
            Some(PeerWarning {
                peer: "cli".to_owned(),
                state: PeerLiveness::Attention,
                hint: format!(
                    "999k {current} is behind latest release {latest_str}. Download the v{latest_str} install.sh, run `sh ./install.sh --upgrade`, restart the loaded 999K services (hub, hosted-connector, email-relay), then verify `999k --version` and `999k doctor --probe-public`."
                ),
            }),
        );
    }
    (
        json!({
            "version": current,
            "latest": latest_str,
            "latest_check": "up_to_date",
        }),
        None,
    )
}

/// A home that no command opens, because its names need a decision first.
fn blocked_names(home: &Path) -> Option<Value> {
    let error = old_names::check(home).err()?;
    Some(match old_names::stopped(home) {
        Ok(Some(stopped)) => json!({
            "state": "migration_unfinished",
            "direction": if stopped.reverse { "to_0.3.18_names" } else { "to_current_names" },
            "completed_steps": stopped.done,
            "hint": "The name migration stopped before its end. The hub does not start until one of these commands finishes.",
            "resume": stopped.resume,
            "go_back": stopped.go_back,
        }),
        _ => json!({"state": "invalid", "hint": error.to_string()}),
    })
}

/// Information only. A home with the old names is healthy.
fn names(home: &Path) -> Value {
    if !old_names::is_old(home) {
        let strays = old_names::strays(home);
        return if strays.is_empty() {
            json!({"state": "current"})
        } else {
            json!({"state": "current", "unused_old_files": strays})
        };
    }
    json!({
        "state": "old",
        "hint": "This home uses the file and service names from 0.3.18 and earlier. They keep working. To change them, stop the 999K services and use the command.",
        "command": old_names::migrate_command(home),
    })
}

pub(crate) fn doctor(home: &Path, profiles_file: Option<&Path>, probe_public: bool) -> i32 {
    let mut result = json!({
        "healthy":false,
        "cli":{"version":env!("CARGO_PKG_VERSION"),"latest_check":"not_checked"},
        "hub":{"state":"unavailable"}, "socket":{"state":"unknown"},
        "queue":{"state":"unavailable","never_claimed_backlog":null},
        "tunnel":{"state":"unknown","public_reachability":"not_checked"},
        "hosted_registration":{"state":"unknown"}, "peers":{"state":"unknown"},
        "warnings":[]
    });
    if let Some(names) = cloud_setup::private_home(home)
        .ok()
        .and_then(|home| blocked_names(&home))
    {
        result["names"] = names;
    } else if let Ok(home) = cloud_setup::require_home(home)
        && let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    {
        result["names"] = names(&home);
        result["orca_relay"] = crate::async_relay::diagnostics(&home);
        result["peers"] = peer_diagnostics(&home);
        let (by_peer, mut warnings) = evaluate_peers(&home);
        result["peers"]["by_peer"] = json!(by_peer);
        let (checks, found) = storage_checks(&home, profiles_file);
        result["peers"]["storage_checks"] = checks;
        warnings.extend(found);
        let (links, found) = unacknowledged_links(&home);
        result["peers"]["unacknowledged_links"] = links;
        warnings.extend(found);
        let socket = runtime.block_on(stdio_mcp::socket_state(&home));
        let (tool_failures, found) = if socket == "ready" {
            tool_failures(&home)
        } else {
            (json!({"state":"unavailable"}), vec![])
        };
        warnings.extend(found);
        warnings.sort_by(|a, b| a.peer.cmp(&b.peer));
        if let Some(warning) = relay_warning(&result["orca_relay"]) {
            warnings.push(warning);
        }
        let ((health, _), fetched_latest) = runtime.block_on(async {
            tokio::join!(report(&home, probe_public), async {
                if probe_public {
                    fetch_latest_release(LATEST_RELEASE_URL).await
                } else {
                    None
                }
            })
        });
        let (cli_info, cli_warning) = evaluate_cli_update(
            env!("CARGO_PKG_VERSION"),
            probe_public,
            fetched_latest.as_deref(),
        );
        result["cli"] = cli_info;
        if let Some(warning) = cli_warning {
            warnings.push(warning);
            warnings.sort_by(|a, b| a.peer.cmp(&b.peer));
        }
        result["warnings"] = json!(warnings);
        result["queue"] = health["queue"].clone();
        let readable = health["queue"]["state"] == "readable"
            && Queue::check_readable(&file(&home, QUEUE)).is_ok();
        if !readable {
            result["queue"]["state"] = json!("unavailable");
        }
        let mut hub = health["hub"]["state"].as_str().unwrap_or("unavailable");
        let mut tunnel = health["tunnel"].clone();
        let mut socket_required = false;
        let mut peers_ready = true;
        let mut managed_local_only = false;
        if hub == "runner_inactive" {
            match lifecycle::managed_diagnostics(&home) {
                Ok(Some(managed)) => {
                    hub = if let Some(disabled) = &managed.disabled_routes {
                        peers_ready = disabled.is_empty();
                        result["peers"]["disabled_routes"] = json!(disabled);
                        "ready"
                    } else {
                        "managed_hub_not_ready"
                    };
                    socket_required = managed.stdio_required;
                    managed_local_only = managed.tunnel["tunnel_mode"] == "local_only";
                    tunnel = runtime.block_on(tunnel_health(
                        &managed.tunnel,
                        true,
                        managed.disabled_routes.is_some(),
                        probe_public,
                    ));
                }
                Ok(None) => {}
                Err(_) => hub = "managed_config_unavailable",
            }
        }
        let hosted_state = match hosted_enrollment::staged_unix(&home) {
            Ok(None) => None,
            Err(_) => Some("invalid"),
            Ok(Some((_, descriptor, _)))
                if descriptor.mcp_paths.is_empty() || managed_local_only =>
            {
                Some("reserved")
            }
            Ok(Some((id, descriptor, _))) => Some(match descriptor.origin() {
                Ok(origin) => {
                    runtime.block_on(crate::hosted_origin_local::diagnose_system(&origin, id))
                }
                Err(_) => "custody_invalid",
            }),
        };
        if let Some(state) = hosted_state {
            tunnel["hosted_origin"] = json!({"state":state});
        }
        let hosted_ready = matches!(hosted_state, None | Some("ready" | "reserved"));
        #[cfg(target_os = "macos")]
        let hosted_ready =
            connector_health(&mut tunnel, lifecycle::hosted_connector_running(&home))
                && hosted_ready;
        runtime.shutdown_background();
        let registration = hosted_enrollment::local_registration_state(&home).unwrap_or("invalid");
        let healthy = peers_ready
            && hub == "ready"
            && hosted_ready
            && readable
            && (socket == "ready" || (!socket_required && socket == "absent"))
            && registration != "invalid"
            && !matches!(
                tunnel["state"].as_str(),
                Some("failed" | "stopped" | "starting" | "retrying")
            )
            && (!probe_public
                || matches!(
                    tunnel["public_reachability"].as_str(),
                    Some("auth_stage_reached" | "skipped")
                ));
        result["healthy"] = Value::Bool(healthy);
        result["hub"] = json!({"state":hub,"tool_failures":tool_failures});
        result["tunnel"] = tunnel;
        result["socket"]["state"] = json!(socket);
        result["hosted_registration"]["state"] = json!(registration);
    }
    println!("{result}");
    i32::from(result["healthy"] != true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn connector_health_reports_only_owned_job_state() {
        let mut tunnel = json!({});
        assert!(connector_health(&mut tunnel, Ok(None)));
        assert!(tunnel.get("connector").is_none());
        for (running, healthy, state) in [
            (Ok(Some(true)), true, "running"),
            (Ok(Some(false)), false, "stopped"),
            (Err(io::Error::other("private path")), false, "unknown"),
        ] {
            assert_eq!(connector_health(&mut tunnel, running), healthy);
            assert_eq!(tunnel, json!({"connector":{"state":state}}));
        }
    }

    #[test]
    fn relay_diagnostics_become_a_warning_without_private_detail() {
        let quiet = json!({"errors":{},"unconfirmed":0});
        assert!(relay_warning(&quiet).is_none());
        for report in [
            json!({"errors":{"orca_duplicate_reply":2},"unconfirmed":0}),
            json!({"errors":{},"unconfirmed":3}),
            json!({"error":"journal_unavailable"}),
        ] {
            let warning = relay_warning(&report).expect("relay trouble must warn");
            assert_eq!(warning.peer, "relay");
            assert_eq!(warning.state, PeerLiveness::Attention);
            assert!(!warning.hint.contains("msg_"));
        }
    }

    #[test]
    fn old_names_are_information_with_the_command_to_use() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(names(dir.path()), json!({"state": "current"}));
        let state = dir
            .path()
            .join(old_names::old_name("999k-cloud-state.json").unwrap());
        std::fs::write(&state, b"{}").unwrap();
        let report = names(dir.path());
        assert_eq!(report["state"], "old");
        let command = report["command"].as_str().unwrap();
        assert!(command.starts_with("999k migrate-names --home '"));
        assert!(evaluate_peers(dir.path()).1.is_empty());
    }

    #[test]
    fn an_unfinished_migration_names_both_ways_out() {
        use std::os::unix::fs::DirBuilderExt;
        let dir = tempfile::Builder::new().prefix("it's").tempdir().unwrap();
        assert!(blocked_names(dir.path()).is_none());
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(dir.path().join(old_names::MIGRATION))
            .unwrap();
        let journal = old_names::journal_path(dir.path());
        for (reverse, resume, go_back) in [
            (false, " --apply", " --reverse --apply"),
            (true, " --reverse --apply", " --apply"),
        ] {
            let state = json!({"reverse": reverse, "done": 3, "complete": false});
            p_999k::private_file::replace_private(&journal, state.to_string().as_bytes()).unwrap();
            let report = blocked_names(dir.path()).unwrap();
            assert_eq!(report["state"], "migration_unfinished");
            assert_eq!(report["completed_steps"], 3);
            let command = old_names::migrate_command(dir.path());
            assert!(command.contains("it'\\''s"), "{command}");
            assert_eq!(report["resume"], json!(format!("{command}{resume}")));
            assert_eq!(report["go_back"], json!(format!("{command}{go_back}")));
        }
        p_999k::private_file::replace_private(&journal, b"{").unwrap();
        assert_eq!(blocked_names(dir.path()).unwrap()["state"], "invalid");
    }

    #[test]
    fn retired_legacy_warning_flags_only_pre_cutover_files() {
        let dir = tempfile::tempdir().unwrap();
        assert!(retired_legacy_warning(dir.path()).is_none());
        std::fs::create_dir(dir.path().join("dot-secure-tunnel")).unwrap();
        std::fs::write(dir.path().join("email-relay-from"), b"old").unwrap();
        let (peers, warnings) = evaluate_peers(dir.path());
        assert!(peers.is_empty());
        let [warning] = warnings.as_slice() else {
            panic!("{warnings:?}")
        };
        assert_eq!(warning.peer, "legacy");
        assert_eq!(warning.state, PeerLiveness::Attention);
        assert!(warning.hint.contains("dot-secure-tunnel, email-relay-from"));
    }

    #[test]
    fn corrupt_queue_cannot_report_peer_liveness() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
        private_file::replace_private(&home.join("orca-ingress.json"), br#"{"dot":{}}"#).unwrap();
        private_file::replace_private(&home.join(QUEUE), b"invalid database").unwrap();
        let (peers, warnings) = evaluate_peers(home);
        assert!(peers.is_empty());
        assert!(
            warnings
                .iter()
                .any(|w| w.peer == "queue" && w.state == PeerLiveness::Degraded)
        );
    }

    #[test]
    fn missing_and_corrupt_diagnostic_files_have_distinct_results() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
        let lifecycle = home.join(".999k-lifecycle");
        std::fs::create_dir(&lifecycle).unwrap();
        std::fs::set_permissions(&lifecycle, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(evaluate_peers(home).1.is_empty());
        let files = [
            ("grok-bot", grok_wake::STATUS_FILE),
            ("relay", ".999k-lifecycle/relay-state.json"),
            ("mailboxes", crate::mailbox_startup::REGISTRATION),
        ];
        for (_, file) in files {
            private_file::replace_private(&home.join(file), b"{").unwrap();
        }
        let (_, warnings) = evaluate_peers(home);
        for (peer, file) in files {
            assert!(warnings.iter().any(|w| w.peer == peer
                && w.state == PeerLiveness::Degraded
                && w.hint.contains(file.rsplit('/').next().unwrap())));
        }
    }

    fn stale_queue(seq: i64) -> PeerQueueSnapshot {
        PeerQueueSnapshot {
            unclaimed_count: 1,
            unclaimed_since_last_ack: 1,
            oldest_unclaimed_age_ms: Some(360_000),
            oldest_unclaimed_seq: Some(seq),
            last_ack_age_ms: Some(600_000),
        }
    }

    fn fresh_queue(seq: i64) -> PeerQueueSnapshot {
        PeerQueueSnapshot {
            unclaimed_count: 1,
            unclaimed_since_last_ack: 0,
            oldest_unclaimed_age_ms: Some(30_000),
            oldest_unclaimed_seq: Some(seq),
            last_ack_age_ms: Some(10_000),
        }
    }

    #[test]
    fn evaluate_dot_peer_states() {
        let stopped = DotEventsSnapshot {
            active_subscriptions: 1,
            inactive_subscriptions: 0,
            outbox_stopped: 1,
            outbox_pending: 0,
            ..Default::default()
        };
        let r = evaluate_peer("dot", None, Some(&stopped), None, Relay::Missing, 1000);
        assert_eq!(r.wake_mode, WakeMode::Events);
        assert_eq!(r.state, PeerLiveness::Degraded);
        assert!(r.hint.as_deref().unwrap().contains("stopped callbacks"));

        let active = DotEventsSnapshot {
            active_subscriptions: 1,
            inactive_subscriptions: 0,
            outbox_stopped: 0,
            outbox_pending: 0,
            ..Default::default()
        };
        let r = evaluate_peer("dot", None, Some(&active), None, Relay::Missing, 1000);
        assert_eq!(r.state, PeerLiveness::Ready);
        assert_eq!(r.hint, None);

        let blocked = DotEventsSnapshot {
            invalid_active_cutoffs: 1,
            ..active.clone()
        };
        let r = evaluate_peer("dot", None, Some(&blocked), None, Relay::Missing, 1000);
        assert_eq!(r.state, PeerLiveness::Degraded);
        assert_eq!(r.detail.unwrap()["invalid_active_cutoffs"], 1);
        assert!(r.hint.unwrap().contains("Reconnect the Watch"));

        for retired in [
            DotEventsSnapshot {
                mismatched_active_subscriptions: 1,
                ..active.clone()
            },
            DotEventsSnapshot {
                last_subscribe_rejected_reason: Some("unsupported_subscription".into()),
                ..active.clone()
            },
        ] {
            let report = evaluate_peer("dot", None, Some(&retired), None, Relay::Missing, 1000);
            assert_eq!(report.state, PeerLiveness::Degraded);
            assert!(report.hint.unwrap().contains("recreate its Watch"));
        }
        let stale = PeerQueueSnapshot {
            unclaimed_count: 1,
            oldest_unclaimed_age_ms: Some(301000),
            ..Default::default()
        };
        let report = evaluate_peer(
            "dot",
            Some(&stale),
            Some(&active),
            None,
            Relay::Missing,
            1000,
        );
        assert_eq!(report.state, PeerLiveness::Attention);

        let inactive = DotEventsSnapshot {
            active_subscriptions: 0,
            inactive_subscriptions: 2,
            outbox_stopped: 0,
            outbox_pending: 0,
            ..Default::default()
        };
        let r = evaluate_peer("dot", None, Some(&inactive), None, Relay::Missing, 1000);
        assert_eq!(r.state, PeerLiveness::Attention);
        assert!(r.hint.as_deref().unwrap().contains("inactive"));

        let empty = DotEventsSnapshot::default();
        let r = evaluate_peer("dot", None, Some(&empty), None, Relay::Missing, 1000);
        assert_eq!(r.state, PeerLiveness::PendingSetup);
        assert!(r.hint.as_deref().unwrap().contains("not subscribed"));

        let r = evaluate_peer("dot", None, None, None, Relay::Missing, 1000);
        assert_eq!(r.state, PeerLiveness::PendingSetup);
    }

    #[test]
    fn evaluate_grok_bot_peer_states() {
        let auth_blocked = GrokWakeStatus {
            state: "auth_blocked".into(),
            rate_limited_until: None,
        };
        let r = evaluate_peer(
            "grok-bot",
            None,
            None,
            Some(&auth_blocked),
            Relay::Missing,
            1000,
        );
        assert_eq!(r.wake_mode, WakeMode::Webhook);
        assert_eq!(r.state, PeerLiveness::Degraded);
        assert!(r.hint.as_deref().unwrap().contains("401/403"));

        let failed = GrokWakeStatus {
            state: "failed".into(),
            rate_limited_until: None,
        };
        let r = evaluate_peer("grok-bot", None, None, Some(&failed), Relay::Missing, 1000);
        assert_eq!(r.state, PeerLiveness::Degraded);
        assert!(r.hint.as_deref().unwrap().contains("delivery failed"));

        let rate_limited = GrokWakeStatus {
            state: "rate_limited".into(),
            rate_limited_until: Some(1200),
        };
        let r = evaluate_peer(
            "grok-bot",
            None,
            None,
            Some(&rate_limited),
            Relay::Missing,
            1000,
        );
        assert_eq!(r.state, PeerLiveness::Attention);
        assert!(r.hint.as_deref().unwrap().contains("rate limited"));

        // Cooldown expired: falls through to ready when no stale backlog.
        let r = evaluate_peer(
            "grok-bot",
            None,
            None,
            Some(&rate_limited),
            Relay::Missing,
            1200,
        );
        assert_eq!(r.state, PeerLiveness::Ready);
        assert_eq!(r.hint, None);

        let running = GrokWakeStatus {
            state: "running".into(),
            rate_limited_until: None,
        };
        let stale = stale_queue(5);
        let r = evaluate_peer(
            "grok-bot",
            Some(&stale),
            None,
            Some(&running),
            Relay::Missing,
            1000,
        );
        assert_eq!(r.state, PeerLiveness::Attention);
        assert!(r.hint.as_deref().unwrap().contains("older than 5 minutes"));

        let fresh = fresh_queue(5);
        let r = evaluate_peer(
            "grok-bot",
            Some(&fresh),
            None,
            Some(&running),
            Relay::Missing,
            1000,
        );
        assert_eq!(r.state, PeerLiveness::Ready);
        assert_eq!(r.hint, None);
    }

    fn peer_home(peer: &str) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700)).unwrap();
        let lifecycle = home.join(".999k-lifecycle");
        std::fs::create_dir(&lifecycle).unwrap();
        std::fs::set_permissions(&lifecycle, std::fs::Permissions::from_mode(0o700)).unwrap();
        let registry = json!({
            (peer): {"mailbox":peer,"revoked":false},
            "orca": {"mailbox":"orca","revoked":false}
        });
        private_file::replace_private(
            &home.join(crate::mailbox_startup::REGISTRATION),
            &serde_json::to_vec(&registry).unwrap(),
        )
        .unwrap();
        drop(Queue::open(home.join(QUEUE)).unwrap());
        std::fs::set_permissions(home.join(QUEUE), std::fs::Permissions::from_mode(0o600)).unwrap();
        dir
    }

    fn send_old(home: &Path, peer: &str) {
        let db = home.join(QUEUE);
        let message = Queue::open_existing(&db)
            .unwrap()
            .send(p_999k::Envelope {
                sender: "orca".into(),
                recipient: peer.into(),
                body: "synthetic request".into(),
                correlation_id: None,
                in_reply_to: None,
                idempotency_key: None,
            })
            .unwrap()
            .message;
        rusqlite::Connection::open(db)
            .unwrap()
            .execute(
                "UPDATE messages SET created_at_ms=1 WHERE id=?1",
                [message.id],
            )
            .unwrap();
    }

    #[test]
    fn ack_of_a_different_request_cannot_hide_waiting_work() {
        let dir = peer_home("muse");
        let home = dir.path();
        send_old(home, "muse");
        send_old(home, "muse");
        let mut queue = Queue::open_existing(home.join(QUEUE)).unwrap();
        let first = queue
            .receive("muse", std::time::Duration::from_secs(60))
            .unwrap()
            .unwrap();
        queue
            .ack("muse", &first.message.id, &first.receipt)
            .unwrap();
        let (peers, warnings) = evaluate_peers(home);
        let muse = &peers["muse"];
        assert_eq!(muse.unclaimed_count, 1);
        assert_eq!(muse.unclaimed_since_last_ack, 0);
        assert!(muse.oldest_unclaimed_age_s.unwrap() >= STALE_UNCLAIMED_SECS);
        assert_eq!(muse.state, PeerLiveness::Attention);
        assert!(warnings.iter().any(|w| w.peer == "muse"));
    }

    #[test]
    fn storage_checks_count_damaged_mail_and_old_answers_without_message_data() {
        let dir = peer_home("muse");
        let home = dir.path();
        let state = |mailbox: &str| {
            let (checks, warnings) = storage_checks(home, None);
            let text = format!("{checks}{}", json!(warnings));
            for private in ["orca", "synthetic", "fixture-id"] {
                assert!(!text.contains(private), "message data in {text}");
            }
            (checks["by_mailbox"][mailbox].clone(), warnings)
        };
        p_999k::muse_mailbox::prepare(home.join(QUEUE)).unwrap();
        // A pending request is normal work.
        send_old(home, "muse");
        assert_eq!(
            state("muse"),
            (
                json!({"state":"complete","damaged":0,"unconfirmed_answers":0}),
                vec![]
            )
        );

        let db = rusqlite::Connection::open(home.join(QUEUE)).unwrap();
        let insert = |id: &str, from: &str, to: &str, parent: Option<&str>, at: i64, body: &str| {
            db.execute(
                "INSERT INTO messages(id,conversation_id,sender,recipient,body,correlation_id,in_reply_to,created_at_ms)
                 VALUES(?1,'fixture-id',?2,?3,CAST(?4 AS BLOB),?5,?5,?6)",
                rusqlite::params![id, from, to, body, parent, at],
            )
            .unwrap();
        };
        // Each new body is binary. The answers become text below.
        insert("fixture-id-1", "muse", "orca", None, 1, "q");
        db.execute(
            "UPDATE messages SET acknowledged_at_ms=1 WHERE id='fixture-id-1'",
            [],
        )
        .unwrap();
        insert("fixture-id-2", "orca", "muse", Some("fixture-id-1"), 1, "a");
        insert(
            "fixture-id-3",
            "orca",
            "muse",
            Some("fixture-id-1"),
            i64::MAX,
            "a",
        );
        db.execute(
            "UPDATE messages SET body='a' WHERE in_reply_to IS NOT NULL",
            [],
        )
        .unwrap();
        insert("fixture-id-4", "orca", "muse", None, 1, "damaged");
        let (checked, warnings) = state("muse");
        assert_eq!(
            checked,
            json!({"state":"complete","damaged":1,"unconfirmed_answers":1})
        );
        assert_eq!(
            warnings.iter().map(|w| w.state).collect::<Vec<_>>(),
            [PeerLiveness::Degraded, PeerLiveness::Attention]
        );

        db.execute_batch(
            "DROP TABLE muse_mailbox_replies; CREATE TABLE muse_mailbox_replies(wrong TEXT)",
        )
        .unwrap();
        let (checked, warnings) = state("muse");
        assert_eq!(
            checked,
            json!({"state":"failed","error":"storage_unavailable"})
        );
        assert_eq!(warnings.len(), 1);
    }

    #[test]
    fn storage_checks_need_the_reply_table_of_an_enabled_mailbox() {
        let dir = peer_home("muse");
        let home = dir.path();
        let state = || {
            let (checks, warnings) = storage_checks(home, None);
            (checks["by_mailbox"]["muse"].clone(), warnings.len())
        };
        // A registration alone does not enable the route.
        assert_eq!(state(), (json!({"state":"not_prepared"}), 0));
        let policy = home.join(mailbox_catalog::http_by_id("muse").unwrap().policy_file);
        private_file::replace_private(&policy, b"{}").unwrap();
        assert_eq!(
            state(),
            (json!({"state":"failed","error":"mailbox_not_prepared"}), 1)
        );
        let db = rusqlite::Connection::open(home.join(QUEUE)).unwrap();
        db.execute_batch("CREATE TABLE muse_mailbox_replies(message_id TEXT PRIMARY KEY)")
            .unwrap();
        assert_eq!(
            state(),
            (json!({"state":"failed","error":"storage_unavailable"}), 1)
        );
    }

    /// A Muse home without the reply table, and what the check says about it.
    fn unprepared(home: &Path, profiles_file: Option<&Path>) -> (Value, usize) {
        let (checks, warnings) = storage_checks(home, profiles_file);
        let muse = &checks["by_mailbox"]["muse"];
        assert!(!json!(warnings).to_string().contains(home.to_str().unwrap()));
        (
            if muse.is_null() { checks } else { muse.clone() },
            warnings.len(),
        )
    }

    fn failed() -> Value {
        json!({"state":"failed","error":"mailbox_not_prepared"})
    }

    #[test]
    fn storage_checks_use_the_routes_of_the_selected_manifest() {
        let dir = peer_home("muse");
        let home = &dir.path().canonicalize().unwrap();
        let (file, custom) = (home.join("profiles.json"), home.join("custom.json"));
        let manifest = |entry: Value| {
            let text = json!({ "profiles": [entry] }).to_string();
            private_file::replace_private(&file, text.as_bytes()).unwrap();
        };
        private_file::replace_private(&custom, b"{}").unwrap();
        // The route has a policy file with a name of its own.
        manifest(json!({"adapter":"muse","route":"/team-muse/mcp","policy":custom}));
        assert_eq!(unprepared(home, Some(&file)), (failed(), 1));

        // The conventional policy file stays, but the manifest does not mount the route.
        let conventional = mailbox_catalog::http_by_id("muse").unwrap().policy_file;
        private_file::replace_private(&home.join(conventional), b"{}").unwrap();
        manifest(json!({"adapter":"cue","route":"/cue/mcp","policy":custom}));
        assert_eq!(
            unprepared(home, Some(&file)),
            (json!({"state":"not_prepared"}), 0)
        );
        assert_eq!(unprepared(home, None), (failed(), 1));

        for wrong in [home.join("absent.json"), "profiles.json".into(), custom] {
            let (checks, warnings) = storage_checks(home, Some(&wrong));
            assert_eq!(checks, json!({"state":"unavailable"}));
            assert_eq!(warnings.len(), 1);
            assert_eq!(warnings[0].state, PeerLiveness::Degraded);
        }
    }

    #[test]
    fn storage_checks_use_the_active_profiles_of_a_managed_home() {
        let dir = peer_home("muse");
        let home = dir.path();
        let state = home.join(".999k-lifecycle/profiles.json");
        let registration = home.join(crate::mailbox_startup::REGISTRATION);
        private_file::replace_private(&home.join("custom.json"), b"{}").unwrap();
        let managed = |phase: &str| {
            let policy = home.join("custom.json");
            let text = json!({"port":54321,"registration":registration,
                "relay_command":null,"profiles":{"muse":{"phase":phase,"policy":policy,
                "source":{"policy":policy,"route":"/muse/mcp"}}}})
            .to_string();
            private_file::replace_private(&state, text.as_bytes()).unwrap();
        };
        managed("active");
        assert_eq!(unprepared(home, None), (failed(), 1));
        // A managed home does not mount a route for its conventional policy file.
        let conventional = mailbox_catalog::http_by_id("muse").unwrap().policy_file;
        private_file::replace_private(&home.join(conventional), b"{}").unwrap();
        for phase in ["staged", "retired"] {
            managed(phase);
            assert_eq!(
                unprepared(home, None),
                (json!({"state":"not_prepared"}), 0),
                "{phase}"
            );
        }
        std::fs::remove_file(home.join(conventional)).unwrap();
        // One warning for the file, and one for the table that can be necessary.
        private_file::replace_private(&state, b"{").unwrap();
        assert_eq!(unprepared(home, None), (failed(), 2));
    }

    /// Move the registration of `peer_home` to a path that only the hub setup names.
    fn custom_registration(home: &Path) -> std::path::PathBuf {
        let custom = home.join("custom-registry.json");
        std::fs::rename(home.join(crate::mailbox_startup::REGISTRATION), &custom).unwrap();
        custom
    }

    fn unavailable() -> Value {
        json!({"state":"failed","error":"registration_unavailable"})
    }

    #[test]
    fn storage_checks_use_the_registration_of_the_selected_manifest() {
        let dir = peer_home("cue");
        let home = &dir.path().canonicalize().unwrap();
        let write = |name: &str, value: Value| {
            private_file::replace_private(&home.join(name), value.to_string().as_bytes()).unwrap();
            home.join(name)
        };
        send_old(home, "cue");
        rusqlite::Connection::open(home.join(QUEUE))
            .unwrap()
            .execute("UPDATE messages SET body=X'ff00'", [])
            .unwrap();
        let entry = |name: &str, revoked: bool| json!({"mailbox":name,"revoked":revoked});
        let registry = custom_registration(home);
        // Muse reads the path in its own policy, not the path in the manifest.
        let muse = write(
            "muse-registry.json",
            json!({"muse":entry("muse", false),"orca":entry("orca", false)}),
        );
        let muse = write("muse.json", json!({ "registration": muse }));
        let cue = write("cue.json", json!({}));
        let manifest = write(
            "profiles.json",
            json!({"registration":registry,"profiles":[
                {"adapter":"cue","route":"/cue/mcp","policy":cue},
                {"adapter":"muse","route":"/muse/mcp","policy":muse}]}),
        );
        let expected = json!({"state":"checked","by_mailbox":{
            "cue":{"state":"complete","damaged":1},"muse":failed()}});
        let check = || {
            let (checks, warnings) = storage_checks(home, Some(&manifest));
            assert!(!json!(warnings).to_string().contains(home.to_str().unwrap()));
            let mut peers: Vec<_> = warnings.into_iter().map(|w| w.peer).collect();
            peers.sort();
            (checks, peers)
        };
        assert_eq!(
            check(),
            (expected.clone(), vec!["cue".into(), "muse".into()])
        );
        // An old conventional file changes nothing.
        write(
            crate::mailbox_startup::REGISTRATION,
            json!({"cue":entry("cue", false),"muse":entry("muse", true),"orca":entry("orca", true)}),
        );
        assert_eq!(check(), (expected, vec!["cue".into(), "muse".into()]));

        // The file of the shared routes is bad. Muse does not use it.
        write("custom-registry.json", json!(["private-fixture"]));
        assert_eq!(
            check(),
            (
                json!({"state":"checked","by_mailbox":{"cue":unavailable(),"muse":failed()}}),
                vec!["cue".into(), "muse".into()]
            )
        );
    }

    #[test]
    fn storage_checks_use_the_registration_of_a_managed_home() {
        let dir = peer_home("muse");
        let home = dir.path();
        let registry = custom_registration(home);
        let policy = home.join("custom.json");
        let write = |path: &Path, value: Value| {
            private_file::replace_private(path, value.to_string().as_bytes()).unwrap();
        };
        let managed = |registration: &Path| {
            write(
                &home.join(".999k-lifecycle/profiles.json"),
                json!({"port":54321,"registration":registration,"relay_command":null,
                    "profiles":{"muse":{"phase":"active","policy":policy,
                    "source":{"policy":policy,"route":"/muse/mcp"}}}}),
            );
        };
        let absent = home.join("absent-registry.json");
        // The policy has no path of its own, so the managed path applies.
        write(&policy, json!({}));
        managed(&registry);
        assert_eq!(unprepared(home, None), (failed(), 1));
        managed(&absent);
        assert_eq!(unprepared(home, None), (unavailable(), 1));
        // The path in the policy applies before the managed path.
        write(&policy, json!({ "registration": registry }));
        assert_eq!(unprepared(home, None), (failed(), 1));
    }

    #[test]
    fn storage_checks_report_a_registration_that_cannot_be_read() {
        let dir = peer_home("muse");
        let home = dir.path();
        let conventional = home.join(crate::mailbox_startup::REGISTRATION);
        let policy = home.join(mailbox_catalog::http_by_id("muse").unwrap().policy_file);
        let bad = home.join("bad-registry.json");
        private_file::replace_private(&bad, b"{").unwrap();
        let set = |value: Value| {
            private_file::replace_private(&policy, value.to_string().as_bytes()).unwrap();
        };
        // The conventional file is good, but the policy selects a different one.
        for registration in [
            json!(home.join("absent-registry.json")),
            json!(bad),
            json!(crate::mailbox_startup::REGISTRATION),
            json!(1),
        ] {
            set(json!({ "registration": registration }));
            let (checks, warnings) = storage_checks(home, None);
            assert_eq!(
                checks["by_mailbox"]["muse"],
                unavailable(),
                "{registration}"
            );
            assert_eq!(warnings.len(), 1);
            assert_eq!(warnings[0].state, PeerLiveness::Degraded);
            let hint = &warnings[0].hint;
            assert!(!hint.contains(home.to_str().unwrap()) && !hint.contains(".json"));
        }
        // Doctor cannot know which registration a policy selects that it cannot read.
        private_file::replace_private(&policy, b"{").unwrap();
        assert_eq!(unprepared(home, None), (unavailable(), 1));

        set(json!({}));
        assert_eq!(unprepared(home, None), (failed(), 1));
        std::fs::remove_file(&conventional).unwrap();
        assert_eq!(unprepared(home, None), (unavailable(), 1));
        // Without an enabled mailbox, no registration is necessary.
        std::fs::remove_file(&policy).unwrap();
        assert_eq!(
            storage_checks(home, None),
            (json!({"state":"checked","by_mailbox":{}}), vec![])
        );
        private_file::replace_private(&conventional, b"{").unwrap();
        let (checks, warnings) = storage_checks(home, None);
        assert_eq!(checks, json!({"state":"unavailable"}));
        assert_eq!(warnings.len(), 1);
    }

    #[test]
    fn storage_checks_use_the_last_state_of_a_foreground_hub() {
        let dir = peer_home("muse");
        let home = dir.path();
        let key = mailbox_catalog::http_by_id("muse").unwrap().enabled_key;
        for (enabled, expected) in [
            (true, (failed(), 1)),
            (false, (json!({"state":"not_prepared"}), 0)),
        ] {
            // The supervisor saves this value from the ready line of the host.
            let readiness = json!({(key):enabled,"grok_wake_enabled":false});
            let written = crate::cloud_service::delivery_enabled(&readiness);
            assert_eq!(written["grok_wake"], false);
            let state = json!({ "delivery_enabled": written }).to_string();
            let path = home.join(STATE_FILE);
            private_file::replace_private(&path, state.as_bytes()).unwrap();
            assert_eq!(unprepared(home, None), expected);
        }
    }

    #[test]
    fn storage_checks_do_not_ask_the_shared_routes_to_confirm() {
        let dir = peer_home("codex-cloud");
        let home = dir.path();
        rusqlite::Connection::open(home.join(QUEUE))
            .unwrap()
            .execute_batch(
                "INSERT INTO messages(id,conversation_id,sender,recipient,body,created_at_ms)
                 VALUES('q','q','codex-cloud','orca','q',1);
                 INSERT INTO messages(id,conversation_id,sender,recipient,body,correlation_id,in_reply_to,created_at_ms)
                 VALUES('a','q','orca','codex-cloud','a','q','q',1);",
            )
            .unwrap();
        let (checks, warnings) = storage_checks(home, None);
        assert_eq!(
            checks["by_mailbox"],
            json!({"codex-cloud":{"state":"complete","damaged":0}})
        );
        assert!(warnings.is_empty());
    }

    /// Doctor counts a request as damaged only when no wait returns it.
    #[test]
    fn storage_checks_use_the_read_limit_of_the_waits() {
        for peer in ["codex-cloud", "dot", "muse"] {
            let dir = peer_home(peer);
            let db = rusqlite::Connection::open(dir.path().join(QUEUE)).unwrap();
            db.execute_batch(
                "CREATE TABLE muse_mailbox_replies(message_id TEXT,reply_id TEXT);
                 CREATE TABLE dot_event_replies(message_id TEXT,reply_id TEXT);",
            )
            .unwrap();
            for (bytes, damaged) in [(8193, 0), (16384, 0), (16385, 1)] {
                db.execute(
                    "INSERT INTO messages(id,conversation_id,sender,recipient,body,created_at_ms)
                     VALUES('q'||?2,'q','orca',?1,printf('%.*c',?2,'x'),1)",
                    rusqlite::params![peer, bytes],
                )
                .unwrap();
                let (checks, _) = storage_checks(dir.path(), None);
                assert_eq!(
                    checks["by_mailbox"][peer]["damaged"], damaged,
                    "{peer} {bytes}: {checks}"
                );
            }
        }
    }

    #[test]
    fn only_repeated_tool_failures_become_a_warning() {
        let dir = tempfile::tempdir().unwrap();
        let ask = |answer: &'static str| {
            let socket = stdio_mcp::socket_path(dir.path());
            let _ = std::fs::remove_file(&socket);
            let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
            let hub = std::thread::spawn(move || {
                let mut stream = listener.accept().unwrap().0;
                let mut request = [0; 512];
                let read = stream.read(&mut request).unwrap();
                stream.write_all(answer.as_bytes()).unwrap();
                String::from_utf8(request[..read].to_vec()).unwrap()
            });
            let found = tool_failures(dir.path());
            let request = hub.join().unwrap();
            assert!(request.starts_with("POST /status/tool-failures HTTP/1.1\r\n"));
            found
        };
        let (report, warnings) = ask(
            "HTTP/1.1 200 OK\r\n\r\n{\"tool_failures\":{\"cue\":{\"p-999k_read\":{\"failures\":9,\"consecutive\":2},\"p-999k_wait\":{\"failures\":3,\"consecutive\":3}}}}",
        );
        assert_eq!(
            report["by_mailbox"]["cue"]["p-999k_read"],
            json!({"failures":9,"consecutive":2})
        );
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].peer, "cue");
        assert_eq!(warnings[0].state, PeerLiveness::Attention);
        assert!(warnings[0].hint.contains("last 3 calls of p-999k_wait"));

        // An earlier hub has no such path. Doctor also passes on no field that it does not know.
        for answer in [
            "HTTP/1.1 404 Not Found\r\n\r\n{\"error\":\"route_not_found\"}",
            "HTTP/1.1 200 OK\r\n\r\n{\"tool_failures\":{\"cue\":{\"p-999k_read\":{\"failures\":9,\"consecutive\":9,\"body\":\"private-fixture\"}}}}",
        ] {
            assert_eq!(ask(answer), (json!({"state":"unavailable"}), vec![]));
        }
    }

    #[test]
    fn relay_cursor_cannot_prove_provider_acceptance() {
        use p_999k::arrival_notify::{Provider, run_config};
        for outcome in ["rejected", "accepted", "expired", "skipped"] {
            let dir = peer_home("cue");
            let home = dir.path();
            let config = home.join(".999k-lifecycle/relay-profiles.json");
            let state = home.join(".999k-lifecycle/relay-state.json");
            private_file::replace_private(
                &config,
                br#"{"cue":{"recipient":"cue@example.invalid","generation":"cue","after":0}}"#,
            )
            .unwrap();
            let sweep = |url: &str| {
                run_config(
                    &home.join(QUEUE),
                    &home.join(crate::mailbox_startup::REGISTRATION),
                    &state,
                    Provider::Hosted {
                        endpoint: url.parse().unwrap(),
                        proof: "fixture".into(),
                    },
                    &config,
                )
            };
            let unused = "http://127.0.0.1:0/";
            sweep(unused).unwrap();
            send_old(home, "cue");
            match outcome {
                "rejected" => {
                    let url = serve_once("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n");
                    let err = sweep(&url).unwrap_err();
                    assert!(p_999k::arrival_notify::safe_failure(&*err).contains("rejected"));
                }
                "accepted" => {
                    let url = serve_once("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
                    assert_eq!(sweep(&url).unwrap()["delivered"], 1);
                }
                "skipped" => {
                    // The sender was removed before this sweep.
                    private_file::replace_private(
                        &home.join(crate::mailbox_startup::REGISTRATION),
                        br#"{"cue":{"mailbox":"cue","revoked":false}}"#,
                    )
                    .unwrap();
                    assert_eq!(sweep(unused).unwrap()["delivered"], 0);
                }
                _ => {
                    let mut value = read_private_json_value(&state).unwrap().unwrap();
                    value["mailboxes"]["cue"]["reservation"] = json!({"seq":1,"started_at":1});
                    private_file::replace_private(&state, &serde_json::to_vec(&value).unwrap())
                        .unwrap();
                    assert_eq!(sweep(unused).unwrap()["expired"], 1);
                }
            }
            let (peers, _) = evaluate_peers(home);
            let cue = &peers["cue"];
            assert_eq!(cue.state, PeerLiveness::Attention);
            assert_eq!(cue.detail.as_ref().unwrap()["relay_after"], 1);
            assert_eq!(
                cue.detail.as_ref().unwrap()["provider_acceptance"],
                "unknown"
            );
            assert!(
                cue.hint
                    .as_deref()
                    .unwrap()
                    .contains("Email acceptance is unknown")
            );
        }
    }

    #[test]
    fn active_profile_without_recipient_uses_manual_pickup() {
        let dir = peer_home("cue");
        let home = dir.path();
        let policy = home.join("cue.json");
        let registry = json!({
            "port":54843,"registration":home.join(crate::mailbox_startup::REGISTRATION),
            "profiles":{"cue":{"source":{"route":"/cue/mcp","policy":policy},
                               "policy":policy,"phase":"active"}}
        });
        private_file::replace_private(
            &home.join(".999k-lifecycle/profiles.json"),
            &serde_json::to_vec(&registry).unwrap(),
        )
        .unwrap();
        let (peers, warnings) = evaluate_peers(home);
        assert_eq!(peers["cue"].wake_mode, WakeMode::Manual);
        assert_eq!(peers["cue"].state, PeerLiveness::Ready);
        assert!(warnings.is_empty());
        send_old(home, "cue");
        let (peers, _) = evaluate_peers(home);
        assert_eq!(peers["cue"].state, PeerLiveness::Attention);
        assert!(
            peers["cue"]
                .hint
                .as_deref()
                .unwrap()
                .contains("manual pickup")
        );
    }

    #[test]
    fn evaluate_email_peers_cue_and_instinct() {
        for peer in ["cue", "instinct"] {
            let r = evaluate_peer(peer, None, None, None, Relay::Missing, 1000);
            assert_eq!(r.wake_mode, WakeMode::Email);
            assert_eq!(r.state, PeerLiveness::Degraded);
            assert!(r.hint.as_deref().unwrap().contains("not configured"));

            let stale = stale_queue(10);
            let r = evaluate_peer(peer, Some(&stale), None, None, Relay::Email(Some(10)), 1000);
            assert_eq!(r.state, PeerLiveness::Attention);
            assert!(
                r.hint
                    .as_deref()
                    .unwrap()
                    .contains("Email acceptance is unknown")
            );

            let r = evaluate_peer(peer, Some(&stale), None, None, Relay::Email(Some(9)), 1000);
            assert_eq!(r.state, PeerLiveness::Degraded);
            assert!(r.hint.as_deref().unwrap().contains("no recorded progress"));

            let r = evaluate_peer(peer, Some(&stale), None, None, Relay::Email(None), 1000);
            assert_eq!(r.state, PeerLiveness::Degraded);

            let fresh = fresh_queue(10);
            let r = evaluate_peer(peer, Some(&fresh), None, None, Relay::Email(Some(9)), 1000);
            assert_eq!(r.state, PeerLiveness::Ready);
            assert_eq!(r.hint, None);
        }
    }

    #[test]
    fn evaluate_muse_peer_states() {
        let stale = stale_queue(3);
        let r = evaluate_peer("muse", Some(&stale), None, None, Relay::Missing, 1000);
        assert_eq!(r.wake_mode, WakeMode::Poll);
        assert_eq!(r.state, PeerLiveness::Attention);
        assert!(r.hint.as_deref().unwrap().contains("Muse VM poller"));

        let fresh = fresh_queue(3);
        let r = evaluate_peer("muse", Some(&fresh), None, None, Relay::Missing, 1000);
        assert_eq!(r.state, PeerLiveness::Ready);
        assert_eq!(r.hint, None);

        let r = evaluate_peer("muse", None, None, None, Relay::Missing, 1000);
        assert_eq!(r.state, PeerLiveness::Ready);
        assert_eq!(r.hint, None);
    }

    #[test]
    fn parses_strict_stable_semver_and_latest_redirect_locations() {
        assert_eq!(parse_semver("0.3.14"), Some((0, 3, 14)));
        assert_eq!(parse_semver("0.10.0"), Some((0, 10, 0)));
        for rejected in [
            "",
            "0.3",
            "0.3.14.1",
            "0.3.14-rc.1",
            "0.3.14+build.1",
            "v0.3.14",
            "01.2.3",
            "0.02.3",
            "0.2.03",
        ] {
            assert_eq!(parse_semver(rejected), None, "expected None for {rejected}");
        }

        assert_eq!(
            parse_latest_release_location(
                "https://github.com/lazy9sascha/p-999k/releases/tag/v0.3.15"
            ),
            Some(("0.3.15".into(), (0, 3, 15)))
        );
        assert_eq!(
            parse_latest_release_location("/lazy9sascha/p-999k/releases/tag/v0.10.0"),
            Some(("0.10.0".into(), (0, 10, 0)))
        );
        for rejected in [
            "https://evil.example/lazy9sascha/p-999k/releases/tag/v0.3.15",
            "https://github.com/lazy9sascha/p-999k/releases/tag/v0.3.15-rc.1",
            "https://github.com/lazy9sascha/p-999k/releases/tag/v0.3.15/",
            "https://github.com/lazy9sascha/p-999k/releases/tag/v0.3.15?foo=bar",
            "https://github.com/lazy9sascha/p-999k/releases/tag/v0.3.15#top",
        ] {
            assert_eq!(
                parse_latest_release_location(rejected),
                None,
                "expected None for {rejected}"
            );
        }
    }

    #[test]
    fn evaluates_cli_update_without_claiming_up_to_date_on_failure() {
        assert_eq!(
            evaluate_cli_update("0.3.14", false, Some("0.3.15")),
            (
                json!({"version": "0.3.14", "latest_check": "not_checked"}),
                None
            )
        );
        assert_eq!(
            evaluate_cli_update("0.3.14", true, None),
            (
                json!({"version": "0.3.14", "latest_check": "unavailable"}),
                None
            )
        );
        assert_eq!(
            evaluate_cli_update("0.3.14", true, Some("0.3.15-rc.1")),
            (
                json!({"version": "0.3.14", "latest_check": "unavailable"}),
                None
            )
        );

        for newer in ["0.3.15", "0.10.0"] {
            let (info, warning) = evaluate_cli_update("0.3.14", true, Some(newer));
            assert_eq!(
                info,
                json!({
                    "version": "0.3.14",
                    "latest": newer,
                    "latest_check": "update_available"
                })
            );
            let warning = warning.expect("expected update warning");
            assert_eq!(warning.peer, "cli");
            assert_eq!(warning.state, PeerLiveness::Attention);
            assert!(warning.hint.contains("install.sh --upgrade"));
            assert!(warning.hint.contains("hosted-connector"));
            assert!(warning.hint.contains("999k --version"));
            assert!(warning.hint.contains("999k doctor --probe-public"));
        }

        for not_newer in ["0.3.14", "0.3.9"] {
            let (info, warning) = evaluate_cli_update("0.3.14", true, Some(not_newer));
            assert_eq!(
                info,
                json!({
                    "version": "0.3.14",
                    "latest": not_newer,
                    "latest_check": "up_to_date"
                })
            );
            assert_eq!(warning, None);
        }
    }

    fn serve_once(response: &'static str) -> String {
        use std::io::Write;
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
            }
        });
        format!("http://{addr}/releases/latest")
    }

    #[tokio::test]
    async fn fetch_latest_release_reads_redirect_location_safely() {
        let valid_url = serve_once(
            "HTTP/1.1 302 Found\r\nLocation: https://github.com/lazy9sascha/p-999k/releases/tag/v9.9.9\r\nContent-Length: 0\r\n\r\n",
        );
        assert_eq!(
            fetch_latest_release(&valid_url).await.as_deref(),
            Some("9.9.9")
        );

        let prerelease_url = serve_once(
            "HTTP/1.1 302 Found\r\nLocation: https://github.com/lazy9sascha/p-999k/releases/tag/v9.9.9-rc.1\r\nContent-Length: 0\r\n\r\n",
        );
        assert_eq!(fetch_latest_release(&prerelease_url).await, None);

        let error_url =
            serve_once("HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n");
        assert_eq!(fetch_latest_release(&error_url).await, None);
    }
}
