use super::{QUEUE, report, tunnel_health};
use crate::{cloud_setup, hosted_enrollment, lifecycle, stdio_mcp};
use radio999k::{
    Queue, arrival_notify::RelayConfig, grok_wake, mailbox_generation, mcp_request, private_file,
    registration,
};
use serde_json::{Value, json};
use std::{
    io::{self, Read},
    path::Path,
};

fn present(path: &Path) -> Result<bool, ()> {
    match path.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(()),
    }
}

fn relay_profiles(home: &Path) -> Result<Value, ()> {
    let dir = home.join(".pigeonmq-lifecycle");
    if !present(&dir)? {
        return Ok(json!({"state":"absent"}));
    }
    let path = cloud_setup::require_home(&dir)
        .map_err(|_| ())?
        .join("relay-profiles.json");
    if !present(&path)? {
        return Ok(json!({"state":"absent"}));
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
    Ok(json!({"state":"configured","count":profiles.len()}))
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
        "hosted_registration":{"state":"unknown"}, "peers":{"state":"unknown"}
    });
    if let Ok(home) = cloud_setup::require_home(home)
        && let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    {
        result["peers"] = peer_diagnostics(&home);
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
}
