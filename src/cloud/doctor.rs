use super::{QUEUE, report, tunnel_health};
use crate::{cloud_setup, hosted_enrollment, lifecycle, stdio_mcp};
use radio999k::Queue;
use serde_json::{Value, json};
use std::path::Path;

pub(crate) fn doctor(home: &Path, probe_public: bool) -> i32 {
    let mut result = json!({
        "healthy":false, "hub":{"state":"unavailable"}, "socket":{"state":"unknown"},
        "queue":{"state":"unavailable","never_claimed_backlog":null},
        "tunnel":{"state":"unknown","public_reachability":"not_checked"},
        "hosted_registration":{"state":"unknown"}
    });
    if let Ok(home) = cloud_setup::require_home(home)
        && let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    {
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
        if hub == "runner_inactive" {
            match lifecycle::managed_diagnostics(&home) {
                Ok(Some(managed)) => {
                    hub = if managed.hub_ready {
                        "ready"
                    } else {
                        "managed_hub_not_ready"
                    };
                    socket_required = managed.stdio_required;
                    tunnel = runtime.block_on(tunnel_health(
                        &managed.tunnel,
                        true,
                        managed.hub_ready,
                        probe_public,
                    ));
                }
                Ok(None) => {}
                Err(_) => hub = "managed_config_unavailable",
            }
        }
        let socket = runtime.block_on(stdio_mcp::socket_state(&home));
        runtime.shutdown_background();
        let registration = hosted_enrollment::local_registration_state(&home).unwrap_or("invalid");
        let healthy = hub == "ready"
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
