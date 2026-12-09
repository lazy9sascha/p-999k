use super::{QUEUE, report, tunnel_health};
use crate::{cloud_setup, hosted_enrollment, lifecycle, stdio_mcp};
use radio999k::{
    DotEventsSnapshot, PeerActivityReport, PeerQueueSnapshot, Queue, arrival_notify::RelayConfig,
    grok_wake, mailbox_generation, mcp_request, private_file, registration,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

const KNOWN_PEERS: &[&str] = &["dot", "muse", "grok-bot", "cue", "instinct"];
const STALE_UNCLAIMED_SECS: i64 = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum WakeMode {
    Events,
    Webhook,
    Email,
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
    let dir = home.join(".pigeonmq-lifecycle");
    if !present(&dir)? {
        return Ok(None);
    }
    let path = cloud_setup::require_home(&dir)
        .map_err(|_| ())?
        .join("relay-profiles.json");
    if !present(&path)? {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    private_file::open_private_file(&path)
        .map_err(|_| ())?
        .take(private_file::MAX_PRIVATE_CONFIG_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ())?;
    if bytes.len() as u64 > private_file::MAX_PRIVATE_CONFIG_BYTES {
        return Err(());
    }
    let profiles: RelayConfig =
        serde_json::from_value(mcp_request::strict_json(&bytes).map_err(|_| ())?)
            .map_err(|_| ())?;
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

fn read_private_json_value(path: &Path) -> Option<Value> {
    if !present(path).ok()? {
        return None;
    }
    let mut bytes = Vec::new();
    private_file::open_private_file(path)
        .ok()?
        .take(private_file::MAX_PRIVATE_CONFIG_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > private_file::MAX_PRIVATE_CONFIG_BYTES {
        return None;
    }
    mcp_request::strict_json(&bytes).ok()
}

fn load_grok_wake_status(home: &Path) -> Option<GrokWakeStatus> {
    let value = read_private_json_value(&home.join(grok_wake::STATUS_FILE))?;
    let state = value.get("state")?.as_str()?.to_owned();
    let rate_limited_until = value
        .get("detail")
        .and_then(|detail| detail.get("until"))
        .and_then(Value::as_i64);
    Some(GrokWakeStatus {
        state,
        rate_limited_until,
    })
}

fn load_relay_state_after(home: &Path) -> BTreeMap<String, i64> {
    let Ok(dir) = cloud_setup::require_home(&home.join(".pigeonmq-lifecycle")) else {
        return BTreeMap::new();
    };
    let Some(value) = read_private_json_value(&dir.join("relay-state.json")) else {
        return BTreeMap::new();
    };
    let Some(mailboxes) = value.get("mailboxes").and_then(Value::as_object) else {
        return BTreeMap::new();
    };
    mailboxes
        .iter()
        .filter_map(|(peer, entry)| {
            let after = entry.get("after")?.as_i64()?;
            Some((peer.clone(), after))
        })
        .collect()
}

fn has_dot_entry(home: &Path, filename: &str) -> bool {
    read_private_json_value(&home.join(filename))
        .and_then(|value| value.get("dot").filter(|entry| !entry.is_null()).cloned())
        .is_some()
}

fn discover_peers(home: &Path, relay_peers: &BTreeSet<String>) -> BTreeSet<String> {
    let mut peers = BTreeSet::new();
    let reg_path = home.join(crate::mailbox_startup::REGISTRATION);
    if present(&reg_path).unwrap_or(false)
        && let Ok(registry) = registration::load_registrations(&reg_path)
    {
        for (id, entry) in &registry.0 {
            if !entry.revoked && id == &entry.mailbox && KNOWN_PEERS.contains(&id.as_str()) {
                peers.insert(id.clone());
            }
        }
    }
    if has_dot_entry(home, "cloudflare-access.json") || has_dot_entry(home, "orca-ingress.json") {
        peers.insert("dot".to_owned());
    }
    for peer in relay_peers {
        peers.insert(peer.clone());
    }
    peers
}

fn evaluate_peer(
    peer: &str,
    queue: Option<&PeerQueueSnapshot>,
    dot_events: Option<&DotEventsSnapshot>,
    grok_status: Option<&GrokWakeStatus>,
    relay_configured: bool,
    relay_after: Option<i64>,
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
                })
            });
            let (state, hint) = if events.outbox_stopped > 0 {
                (
                    PeerLiveness::Degraded,
                    Some(
                        "Dot event delivery has stopped callbacks. Check ChatGPT Watch status and reconnect Dot OAuth if needed."
                            .to_owned(),
                    ),
                )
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
        _ => {
            let detail = Some(json!({
                "relay_configured": relay_configured,
                "relay_after": relay_after,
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
                            "Arrival email was sent for {peer}, but the message is still unclaimed. Check {peer}'s email trigger and MCP connection."
                        )),
                    )
                } else {
                    (
                        PeerLiveness::Degraded,
                        Some(format!(
                            "Arrival email has not been sent for {peer}'s pending message. Check the pigeonmq.email-relay service."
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
        oldest_unclaimed_age_s,
        last_ack_age_s,
        detail,
        hint,
    }
}

fn evaluate_peers(home: &Path) -> (BTreeMap<String, PeerReport>, Vec<PeerWarning>) {
    let relay_peers: BTreeSet<String> = load_relay_profiles(home)
        .ok()
        .flatten()
        .map(|profiles| profiles.into_keys().collect())
        .unwrap_or_default();
    let configured = discover_peers(home, &relay_peers);
    if configured.is_empty() {
        return (BTreeMap::new(), Vec::new());
    }
    let activity: PeerActivityReport = Queue::inspect_peer_activity(&home.join(QUEUE))
        .ok()
        .unwrap_or_default();
    let grok_status = load_grok_wake_status(home);
    let relay_after = load_relay_state_after(home);
    let now_s = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    let mut by_peer = BTreeMap::new();
    let mut warnings = Vec::new();
    for peer in configured {
        let report = evaluate_peer(
            &peer,
            activity.by_recipient.get(&peer),
            activity.dot_events.as_ref(),
            grok_status.as_ref(),
            relay_peers.contains(&peer),
            relay_after.get(&peer).copied(),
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
    if let Some(warning) = retired_legacy_warning(home) {
        warnings.push(warning);
    }
    (by_peer, warnings)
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
            "Retired pre-cutover files remain in the 999K home: {}. Remove unused legacy files to avoid config drift.",
            found.join(", ")
        ),
    })
}

fn mailboxes(home: &Path) -> Result<Value, ()> {
    let path = home.join(crate::mailbox_startup::REGISTRATION);
    if !present(&path)? {
        return Ok(json!({"state":"absent"}));
    }
    let registry = registration::load_registrations(&path).map_err(|_| ())?;
    let active = registry
        .0
        .iter()
        .filter(|(id, entry)| !entry.revoked && **id == entry.mailbox)
        .count();
    Ok(json!({"state":"configured","active_count":active}))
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

pub(crate) fn doctor(home: &Path, probe_public: bool) -> i32 {
    let mut result = json!({
        "healthy":false, "hub":{"state":"unavailable"}, "socket":{"state":"unknown"},
        "queue":{"state":"unavailable","never_claimed_backlog":null},
        "tunnel":{"state":"unknown","public_reachability":"not_checked"},
        "hosted_registration":{"state":"unknown"}, "peers":{"state":"unknown"},
        "warnings":[]
    });
    if let Ok(home) = cloud_setup::require_home(home)
        && let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    {
        result["peers"] = peer_diagnostics(&home);
        let (by_peer, warnings) = evaluate_peers(&home);
        result["peers"]["by_peer"] = json!(by_peer);
        result["warnings"] = json!(warnings);
        let (health, _) = runtime.block_on(report(&home, probe_public));
        result["queue"] = health["queue"].clone();
        let readable = health["queue"]["state"] == "readable"
            && Queue::check_readable(&home.join(QUEUE)).is_ok();
        if !readable {
            result["queue"]["state"] = json!("unavailable");
        }
        let mut hub = health["hub"]["state"].as_str().unwrap_or("unavailable");
        let mut tunnel = health["tunnel"].clone();
        let mut socket_required = false;
        let mut peers_ready = true;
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
        let socket = runtime.block_on(stdio_mcp::socket_state(&home));
        let mut hosted_ready = true;
        if let Ok(Some((id, descriptor, _))) = hosted_enrollment::staged_unix(&home) {
            let state = match descriptor.origin() {
                Ok(origin) => {
                    runtime.block_on(crate::hosted_origin_local::diagnose_system(&origin, id))
                }
                Err(_) => "custody_invalid",
            };
            tunnel["hosted_origin"] = json!({"state":state});
            hosted_ready = state == "ready";
        }
        #[cfg(target_os = "macos")]
        {
            hosted_ready &=
                connector_health(&mut tunnel, lifecycle::hosted_connector_running(&home));
        }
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
        result["hub"]["state"] = json!(hub);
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
    fn retired_legacy_warning_flags_only_pre_cutover_files() {
        let dir = tempfile::tempdir().unwrap();
        assert!(retired_legacy_warning(dir.path()).is_none());
        std::fs::create_dir(dir.path().join("dot-secure-tunnel")).unwrap();
        std::fs::write(dir.path().join("email-relay-from"), b"old").unwrap();
        let warning = retired_legacy_warning(dir.path()).expect("expected legacy warning");
        assert_eq!(warning.peer, "legacy");
        assert_eq!(warning.state, PeerLiveness::Attention);
        assert!(warning.hint.contains("dot-secure-tunnel, email-relay-from"));
    }

    fn stale_queue(seq: i64) -> PeerQueueSnapshot {
        PeerQueueSnapshot {
            unclaimed_count: 1,
            oldest_unclaimed_age_ms: Some(360_000),
            oldest_unclaimed_seq: Some(seq),
            last_ack_age_ms: Some(600_000),
        }
    }

    fn fresh_queue(seq: i64) -> PeerQueueSnapshot {
        PeerQueueSnapshot {
            unclaimed_count: 1,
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
        };
        let r = evaluate_peer("dot", None, Some(&stopped), None, false, None, 1000);
        assert_eq!(r.wake_mode, WakeMode::Events);
        assert_eq!(r.state, PeerLiveness::Degraded);
        assert!(r.hint.as_deref().unwrap().contains("stopped callbacks"));

        let active = DotEventsSnapshot {
            active_subscriptions: 1,
            inactive_subscriptions: 0,
            outbox_stopped: 0,
            outbox_pending: 0,
        };
        let r = evaluate_peer("dot", None, Some(&active), None, false, None, 1000);
        assert_eq!(r.state, PeerLiveness::Ready);
        assert_eq!(r.hint, None);

        let inactive = DotEventsSnapshot {
            active_subscriptions: 0,
            inactive_subscriptions: 2,
            outbox_stopped: 0,
            outbox_pending: 0,
        };
        let r = evaluate_peer("dot", None, Some(&inactive), None, false, None, 1000);
        assert_eq!(r.state, PeerLiveness::Attention);
        assert!(r.hint.as_deref().unwrap().contains("inactive"));

        let empty = DotEventsSnapshot::default();
        let r = evaluate_peer("dot", None, Some(&empty), None, false, None, 1000);
        assert_eq!(r.state, PeerLiveness::PendingSetup);
        assert!(r.hint.as_deref().unwrap().contains("not subscribed"));

        let r = evaluate_peer("dot", None, None, None, false, None, 1000);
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
            false,
            None,
            1000,
        );
        assert_eq!(r.wake_mode, WakeMode::Webhook);
        assert_eq!(r.state, PeerLiveness::Degraded);
        assert!(r.hint.as_deref().unwrap().contains("401/403"));

        let failed = GrokWakeStatus {
            state: "failed".into(),
            rate_limited_until: None,
        };
        let r = evaluate_peer("grok-bot", None, None, Some(&failed), false, None, 1000);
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
            false,
            None,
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
            false,
            None,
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
            false,
            None,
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
            false,
            None,
            1000,
        );
        assert_eq!(r.state, PeerLiveness::Ready);
        assert_eq!(r.hint, None);
    }

    #[test]
    fn evaluate_email_peers_cue_and_instinct() {
        for peer in ["cue", "instinct"] {
            let r = evaluate_peer(peer, None, None, None, false, None, 1000);
            assert_eq!(r.wake_mode, WakeMode::Email);
            assert_eq!(r.state, PeerLiveness::Degraded);
            assert!(r.hint.as_deref().unwrap().contains("not configured"));

            let stale = stale_queue(10);
            let r = evaluate_peer(peer, Some(&stale), None, None, true, Some(10), 1000);
            assert_eq!(r.state, PeerLiveness::Attention);
            assert!(
                r.hint
                    .as_deref()
                    .unwrap()
                    .contains("Arrival email was sent")
            );

            let r = evaluate_peer(peer, Some(&stale), None, None, true, Some(9), 1000);
            assert_eq!(r.state, PeerLiveness::Degraded);
            assert!(
                r.hint
                    .as_deref()
                    .unwrap()
                    .contains("Arrival email has not been sent")
            );

            let r = evaluate_peer(peer, Some(&stale), None, None, true, None, 1000);
            assert_eq!(r.state, PeerLiveness::Degraded);

            let fresh = fresh_queue(10);
            let r = evaluate_peer(peer, Some(&fresh), None, None, true, Some(9), 1000);
            assert_eq!(r.state, PeerLiveness::Ready);
            assert_eq!(r.hint, None);
        }
    }

    #[test]
    fn evaluate_muse_peer_states() {
        let stale = stale_queue(3);
        let r = evaluate_peer("muse", Some(&stale), None, None, false, None, 1000);
        assert_eq!(r.wake_mode, WakeMode::Poll);
        assert_eq!(r.state, PeerLiveness::Attention);
        assert!(r.hint.as_deref().unwrap().contains("Muse VM poller"));

        let fresh = fresh_queue(3);
        let r = evaluate_peer("muse", Some(&fresh), None, None, false, None, 1000);
        assert_eq!(r.state, PeerLiveness::Ready);
        assert_eq!(r.hint, None);

        let r = evaluate_peer("muse", None, None, None, false, None, 1000);
        assert_eq!(r.state, PeerLiveness::Ready);
        assert_eq!(r.hint, None);
    }
}
