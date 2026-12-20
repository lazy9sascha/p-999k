use super::*;
use crate::hosted_cloudflare::lifecycle::ConnectionHistory;
use crate::hosted_cloudflare::lifecycle::{ProviderLifecycleOutcome, SavedCloudflareInstallation};

fn saved_resources() -> CloudflareResources {
    CloudflareResources {
        tunnel: ResourceState::Known(ID.to_owned()),
        dns_record: ResourceState::Known(DNS_ID.to_owned()),
        selected_routes: None,
        pending_requests: Default::default(),
        withdrawn_pending_routes: Default::default(),
        pending_dot_oauth: None,
        pending_routes: Vec::new(),
        hub_port: None,
        dot_access_app: None,
        verified_dot_oauth: None,
    }
}

fn saved(resources: &CloudflareResources) -> SavedCloudflareInstallation<'_> {
    SavedCloudflareInstallation {
        installation_id: installation(),
        account_id: ACCOUNT,
        zone_id: ZONE,
        hostname: HOST,
        resources,
    }
}

fn tunnel_exact(method: &'static str, status: &str) -> Step {
    tunnel_exact_as(ResourceNames::Current, method, status)
}

fn tunnel_exact_as(names: ResourceNames, method: &'static str, status: &str) -> Step {
    let mut result = tunnel_as(names);
    result["status"] = json!(status);
    Step::result(method, format!("{}/{ID}", tunnels_path()), result)
}

fn dns_exact(method: &'static str) -> Step {
    dns_exact_as(ResourceNames::Current, method)
}

fn dns_exact_as(names: ResourceNames, method: &'static str) -> Step {
    Step::result(
        method,
        format!("{}/{DNS_ID}", dns_path()),
        dns(&marker_as(names)),
    )
}

fn connector_list(method: &'static str, result: serde_json::Value) -> Step {
    Step::result(
        method,
        format!("{}/{ID}/connections", tunnels_path()),
        result,
    )
}

#[tokio::test]
async fn selectable_ingress_requires_complete_known_families() {
    let nonce = "0123456789abcdef0123456789abcdef";
    let unix = crate::hosted_origin::UnixOrigin::parse(nonce).unwrap();
    let snapshot = |paths: &[&str]| {
        let put = configure_unix(nonce, paths);
        Step::result("GET", put.path, put.payload.unwrap())
    };
    let (provider, server) = fixture(vec![
        snapshot(&["/muse/mcp", "/cue/mcp", "/cue/pair"]),
        snapshot(&["/cue/mcp", "/cue/pair", "/cue/mcp"]),
        snapshot(&["/cue/mcp", "/cue/pair", "/grok/mcp", "/grok/pair"]),
        snapshot(&["/dot/mcp"]),
        snapshot(&["/cue/mcp", "/cue/pair"]),
        snapshot(&["/cue/mcp", "/cue/pair", "/grok/mcp", "/grok/pair"]),
    ])
    .await;
    let resources = CloudflareResources {
        selected_routes: Some(vec!["/muse/mcp".into(), "/cue/mcp".into()]),
        ..saved_resources()
    };
    for _ in 0..4 {
        assert!(matches!(
            provider
                .published_routes(&resources, HOST, 54844, Some(&unix), &[])
                .await,
            Err(ProvisionError::Conflict)
        ));
    }
    let (port, paths) = provider
        .published_routes(&resources, HOST, 54844, Some(&unix), &[])
        .await
        .unwrap();
    assert_eq!(port, 54843);
    assert_eq!(paths, ["/cue/mcp"]);
    // Before the PUT journal existed, explicitly retrying the same route could recover it.
    let (_, paths) = provider
        .published_routes(&resources, HOST, 54843, Some(&unix), &["/grok/mcp".into()])
        .await
        .unwrap();
    assert_eq!(paths, ["/cue/mcp", "/grok/mcp"]);
    server.await.unwrap();
}

#[tokio::test]
async fn malformed_access_responses_are_inconclusive_and_disabled_oauth_is_definitive() {
    let mut malformed = dot_access_step("GET");
    malformed.result["oauth_configuration"] = json!({"enabled": "unexpected"});
    let mut disabled = dot_access_step("GET");
    disabled.result["oauth_configuration"] = json!({"enabled": false});
    let (provider, server) = fixture(vec![malformed, disabled]).await;
    assert!(matches!(
        provider.require_dot_access(HOST, DOT_ACCESS_ID).await,
        Err(ProvisionError::Response)
    ));
    assert!(matches!(
        provider.require_dot_access(HOST, DOT_ACCESS_ID).await,
        Err(ProvisionError::Conflict)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn idle_reclaim_requires_ready_exempt_and_preserves_active_recent_and_reconnected_tunnels() {
    use crate::enrollment_store::LifecyclePhase;
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

    let (home, operator) = crate::tests::fixture();
    let day = 24 * 60 * 60;
    // Saving resources checks the real clock, so the 30-day-old approvals must not be expired yet.
    let now = crate::epoch_seconds().unwrap() + 31 * day;
    let proof = URL_SAFE_NO_PAD.encode([7; 32]);
    let issue = |at| {
        let id = operator
            .record(|registry| {
                let id = registry
                    .begin(Uuid::new_v4(), &proof, "A1B2C3D4", at - 3)?
                    .id;
                registry.approve_for_test(id, &proof, at - 1)?;
                Ok(id)
            })
            .unwrap();
        operator.persist_resources(id, &saved_resources()).unwrap();
        operator
            .record(|registry| {
                registry.mark_ready(id, at, false)?;
                registry.retain_connected(id, LifecyclePhase::Ready)
            })
            .unwrap();
        id
    };
    let owner = issue(now - 30 * day);
    let active = issue(now - 30 * day + 1);
    let recent = issue(now - 30 * day + 2);
    let idle = issue(now - 30 * day + 3);
    let reconnecting = issue(now - 30 * day + 4);

    let step_for = |target: Uuid, step: Step| {
        let hostname = operator.hostname(target);
        let replace = |value: &str| {
            value
                .replace(ACCOUNT, &operator.account_id)
                .replace(ZONE, &operator.zone_id)
                .replace(INSTALLATION, &target.to_string())
                .replace(HOST, &hostname)
        };
        Step {
            path: replace(&step.path),
            result: serde_json::from_str(&replace(&step.result.to_string())).unwrap(),
            ..step
        }
    };
    let tunnel_idle = |target: Uuid, inactive_secs_ago: i64| {
        let mut step = tunnel_exact("GET", "down");
        let ts = chrono::DateTime::from_timestamp(now - inactive_secs_ago, 0)
            .unwrap()
            .to_rfc3339();
        step.result["conns_inactive_at"] = json!(ts);
        step_for(target, step)
    };
    let active_get = || {
        let mut active_step = tunnel_exact("GET", "healthy");
        active_step.result["conns_active_at"] = json!("2027-01-15T08:00:00Z");
        step_for(active, active_step)
    };

    let (provider, server) = fixture(vec![
        // Pass 1: active retained, recent (<14d) retained, idle (>=14d) starts expiry and stops on DNS verify 503,
        // reconnecting marks idle then reconnects on re-read without DELETE /connections.
        active_get(),
        tunnel_idle(recent, 13 * day),
        tunnel_idle(idle, 15 * day),
        step_for(idle, dns_exact("GET")),
        tunnel_idle(idle, 15 * day),
        step_for(idle, tunnel_exact("DELETE", "down")),
        step_for(idle, tunnel_exact("GET", "down").status(404)),
        step_for(idle, dns_exact("GET")),
        step_for(idle, dns_exact("DELETE")),
        step_for(idle, dns_exact("GET").status(503)),
        tunnel_idle(reconnecting, 15 * day),
        step_for(reconnecting, dns_exact("GET")),
        step_for(reconnecting, {
            let mut s = tunnel_exact("GET", "healthy");
            s.result["conns_active_at"] = json!("2027-01-15T08:00:00Z");
            s
        }),
        // Pass 2 after restart: resumes `idle` Expiring row to completion, keeps owner/active/recent/reconnecting.
        step_for(idle, dns_exact("GET")),
        step_for(idle, tunnel_exact("GET", "down").status(404)),
        step_for(idle, dns_exact("GET")),
        step_for(idle, dns_exact("DELETE")),
        step_for(idle, dns_exact("GET").status(404)),
        active_get(),
        tunnel_idle(recent, 13 * day - 60),
        tunnel_idle(reconnecting, 13 * day),
    ])
    .await;

    let settings_path = home.path().join("settings.json");
    let raw_settings = crate::read_private(&settings_path).unwrap();
    let mut bad_settings: serde_json::Value = serde_json::from_slice(&raw_settings).unwrap();
    bad_settings["idle_reclaim_days"] = json!(14);
    p_999k::private_file::replace_private(
        &settings_path,
        &serde_json::to_vec(&bad_settings).unwrap(),
    )
    .unwrap();
    assert!(crate::Operator::from_home(home.path()).is_err());

    // Wrong / non-ready exempt installation fails closed before hitting Cloudflare.
    bad_settings["hosted_exempt_installation"] = json!(Uuid::new_v4());
    p_999k::private_file::replace_private(
        &settings_path,
        &serde_json::to_vec(&bad_settings).unwrap(),
    )
    .unwrap();
    let mut wrong_exempt_op = crate::Operator::from_home(home.path()).unwrap();
    wrong_exempt_op.cloudflare.api = provider.api.clone();
    wrong_exempt_op.cleanup_once(now).await;
    drop(wrong_exempt_op);

    let mut valid_settings = bad_settings;
    valid_settings["hosted_exempt_installation"] = json!(owner);
    p_999k::private_file::replace_private(
        &settings_path,
        &serde_json::to_vec(&valid_settings).unwrap(),
    )
    .unwrap();
    p_999k::private_file::replace_private(&home.path().join("cloudflare.key"), API.as_bytes())
        .unwrap();
    let open = || {
        let mut operator = crate::Operator::from_home(home.path()).unwrap();
        operator.cloudflare.api = provider.api.clone();
        operator
    };
    let phase = |operator: &crate::Operator, id| {
        operator
            .record(|registry| registry.lifecycle(id))
            .unwrap()
            .phase
    };
    drop(operator);
    let operator = open();
    operator.cleanup_once(now).await;
    assert_eq!(phase(&operator, owner), LifecyclePhase::Ready);
    assert_eq!(phase(&operator, active), LifecyclePhase::Ready);
    assert_eq!(phase(&operator, recent), LifecyclePhase::Ready);
    assert_eq!(phase(&operator, idle), LifecyclePhase::Expiring);
    assert_eq!(phase(&operator, reconnecting), LifecyclePhase::Ready);

    drop(operator);
    let mut paused = open();
    paused.idle_reclaim_seconds = None;
    paused.cleanup_once(now + 30).await;
    assert_eq!(phase(&paused, idle), LifecyclePhase::Expiring);
    drop(paused);
    let operator = open();
    operator.cleanup_once(now + 60).await;
    assert_eq!(phase(&operator, owner), LifecyclePhase::Ready);
    assert_eq!(phase(&operator, active), LifecyclePhase::Ready);
    assert_eq!(phase(&operator, recent), LifecyclePhase::Ready);
    assert_eq!(phase(&operator, idle), LifecyclePhase::Expired);
    assert_eq!(phase(&operator, reconnecting), LifecyclePhase::Ready);
    server.await.unwrap();
}

#[tokio::test]
async fn tracked_dot_access_removal_resumes_and_rejects_shared_apps() {
    let mut shared = dot_access_step("GET");
    shared.result["destinations"]
        .as_array_mut()
        .unwrap()
        .push(json!({"uri":"another.example.test/dot/mcp"}));
    let (provider, server) = fixture(vec![
        tunnel_exact("GET", "healthy").status(404),
        dns_exact("GET").status(404),
        shared,
        tunnel_exact("GET", "healthy").status(404),
        dns_exact("GET").status(404),
        dot_access_step("GET"),
        dot_access_step("DELETE"),
        dot_access_step("GET"),
        tunnel_exact("GET", "healthy").status(404),
        dns_exact("GET").status(404),
        dot_access_step("GET").status(404),
    ])
    .await;
    let resources = CloudflareResources {
        dot_access_app: Some(DOT_ACCESS_ID.to_owned()),
        ..saved_resources()
    };
    assert!(matches!(
        provider.revoke(&saved(&resources)).await,
        Err(ProvisionError::Conflict)
    ));
    assert_eq!(
        provider.revoke(&saved(&resources)).await.unwrap(),
        ProviderLifecycleOutcome::Pending
    );
    assert_eq!(
        provider.revoke(&saved(&resources)).await.unwrap(),
        ProviderLifecycleOutcome::Complete
    );
    server.await.unwrap();
}

#[tokio::test]
async fn exact_history_preserves_disconnected_tunnels_and_unknown_states() {
    let mut conflicting = tunnel_exact("GET", "inactive");
    conflicting.result["conns_active_at"] = json!("2026-11-21T01:02:03Z");
    let (provider, server) = fixture(vec![
        tunnel_exact("GET", "inactive"),
        tunnel_exact("GET", "down"),
        tunnel_exact("GET", "unexpected"),
        conflicting,
        tunnel_exact("GET", "inactive").status(503),
    ])
    .await;
    let resources = saved_resources();
    for expected in [
        ConnectionHistory::NeverConnected,
        ConnectionHistory::PreviouslyConnected,
        ConnectionHistory::Unknown,
        ConnectionHistory::PreviouslyConnected,
    ] {
        let history = provider
            .tunnel_connection_history(&saved(&resources))
            .await
            .unwrap();
        assert!(history == expected);
    }
    assert!(matches!(
        provider.tunnel_connection_history(&saved(&resources)).await,
        Err(ProvisionError::Http(503))
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn revoke_rechecks_dns_and_resumes_after_delete_read_failure() {
    let (provider, server) = fixture(vec![
        tunnel_exact("GET", "healthy"),
        dns_exact("GET"),
        dns_exact("DELETE"),
        dns_exact("GET"),
        tunnel_exact("GET", "healthy"),
        dns_exact("GET").status(404),
        connector_list("GET", json!([{}])),
        connector_list("DELETE", json!(null)),
        tunnel_exact("DELETE", "down"),
        tunnel_exact("GET", "down").status(503),
        tunnel_exact("GET", "down").status(404),
        dns_exact("GET").status(404),
    ])
    .await;
    let resources = saved_resources();
    assert_eq!(
        provider.revoke(&saved(&resources)).await.unwrap(),
        ProviderLifecycleOutcome::Pending
    );
    assert!(matches!(
        provider.revoke(&saved(&resources)).await,
        Err(ProvisionError::Http(503))
    ));
    assert_eq!(
        provider.revoke(&saved(&resources)).await.unwrap(),
        ProviderLifecycleOutcome::Complete
    );
    server.await.unwrap();
}

#[tokio::test]
async fn lifecycle_refuses_to_delete_reassigned_resources() {
    let mut wrong_tunnel = tunnel_exact("GET", "inactive");
    wrong_tunnel.result["name"] = json!("some-other-installation");
    let mut wrong_dns = dns_exact("GET");
    wrong_dns.result["comment"] = json!("some-other-installation");
    let (provider, server) = fixture(vec![wrong_tunnel, wrong_dns]).await;
    let resources = saved_resources();
    assert!(matches!(
        provider.revoke(&saved(&resources)).await,
        Err(ProvisionError::Conflict)
    ));
    assert!(matches!(
        provider.expire_unopened(&saved(&resources)).await,
        Err(ProvisionError::Conflict)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn expiry_rechecks_history_after_dns_and_never_disconnects() {
    let (provider, server) = fixture(vec![
        tunnel_exact("GET", "inactive"),
        dns_exact("GET"),
        tunnel_exact("GET", "healthy"),
        dns_exact("GET"),
        tunnel_exact("GET", "unknown"),
        dns_exact("GET"),
        tunnel_exact("GET", "inactive").status(503),
        dns_exact("GET"),
        tunnel_exact("GET", "inactive"),
        tunnel_exact("DELETE", "inactive").status(409),
    ])
    .await;
    let resources = saved_resources();
    let registration = saved(&resources);
    assert!(
        provider
            .tunnel_connection_history(&registration)
            .await
            .unwrap()
            == ConnectionHistory::NeverConnected
    );
    assert_eq!(
        provider.expire_unopened(&registration).await.unwrap(),
        ProviderLifecycleOutcome::Retained
    );
    assert!(matches!(
        provider.expire_unopened(&registration).await,
        Err(ProvisionError::Uncertain)
    ));
    assert!(matches!(
        provider.expire_unopened(&registration).await,
        Err(ProvisionError::Http(503))
    ));
    assert!(matches!(
        provider.expire_unopened(&registration).await,
        Err(ProvisionError::Http(409))
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn expiry_resumes_dns_cleanup_after_confirmed_tunnel_deletion() {
    let mut deleted = tunnel_exact("GET", "inactive");
    deleted.result["deleted_at"] = json!("2026-11-21T01:02:03Z");
    let (provider, server) = fixture(vec![
        dns_exact("GET"),
        tunnel_exact("GET", "inactive"),
        tunnel_exact("DELETE", "inactive"),
        deleted,
        dns_exact("GET"),
        dns_exact("DELETE").status(503),
        dns_exact("GET"),
        tunnel_exact("GET", "inactive").status(404),
        dns_exact("GET"),
        dns_exact("DELETE"),
        dns_exact("GET").status(404),
    ])
    .await;
    let resources = saved_resources();
    assert!(matches!(
        provider.expire_unopened(&saved(&resources)).await,
        Err(ProvisionError::Http(503))
    ));
    assert_eq!(
        provider.expire_unopened(&saved(&resources)).await.unwrap(),
        ProviderLifecycleOutcome::Complete
    );
    server.await.unwrap();
}

#[tokio::test]
async fn delete_and_idle_reclaim_work_for_both_name_forms() {
    for names in ResourceNames::BOTH {
        let resources = saved_resources();
        let deleted = || {
            let mut step = tunnel_exact_as(names, "GET", "down");
            step.status = 404;
            step
        };
        let dns_gone = || dns_exact_as(names, "GET").status(404);
        // Revoke: read the tunnel, remove the record, then the tunnel.
        let (provider, server) = fixture(vec![
            tunnel_exact_as(names, "GET", "healthy"),
            dns_exact_as(names, "GET"),
            dns_exact_as(names, "DELETE"),
            dns_gone(),
            connector_list("GET", json!([])),
            tunnel_exact_as(names, "DELETE", "healthy"),
            deleted(),
            // Idle reclaim of the same shape. The tunnel was down for 20 days.
            dns_exact_as(names, "GET"),
            {
                let mut idle = tunnel_exact_as(names, "GET", "down");
                idle.result["conns_inactive_at"] = json!("2027-01-01T00:00:00Z");
                idle
            },
            tunnel_exact_as(names, "DELETE", "down"),
            deleted(),
            dns_exact_as(names, "GET"),
            dns_exact_as(names, "DELETE"),
            dns_gone(),
        ])
        .await;
        assert_eq!(
            provider.revoke(&saved(&resources)).await.unwrap(),
            ProviderLifecycleOutcome::Complete,
            "{names:?}"
        );
        let now = chrono::DateTime::parse_from_rfc3339("2027-01-21T00:00:00Z")
            .unwrap()
            .timestamp();
        assert_eq!(
            provider
                .expire_idle(&saved(&resources), now, 14 * 24 * 60 * 60)
                .await
                .unwrap(),
            ProviderLifecycleOutcome::Complete,
            "{names:?}"
        );
        server.await.unwrap();
    }
}

#[tokio::test]
async fn lifecycle_refuses_a_similar_marker_or_name_without_any_delete() {
    let other = Uuid::new_v4();
    let resources = saved_resources();
    let comments = [
        format!("pigeonmq installation {other}"),
        format!("p-999k installation {other}"),
        format!("pigeonmq installation {INSTALLATION} "),
        format!("pigeonmq installation {INSTALLATION}x"),
        format!("P-999K installation {INSTALLATION}"),
        format!("p-999k-installation {INSTALLATION}"),
    ];
    for comment in comments {
        let mut record = dns_exact("GET");
        record.result["comment"] = json!(comment);
        let (provider, server) = fixture(vec![tunnel_exact("GET", "healthy"), record]).await;
        assert!(
            matches!(
                provider.revoke(&saved(&resources)).await,
                Err(ProvisionError::Conflict)
            ),
            "{comment:?}"
        );
        server.await.unwrap();
    }
    for name in [
        format!("pigeonmq-{other}"),
        format!("p-999k-{other}"),
        format!("p-999k-{INSTALLATION}-2"),
        format!("999k-{INSTALLATION}"),
    ] {
        let mut tunnel = tunnel_exact("GET", "healthy");
        tunnel.result["name"] = json!(name);
        let (provider, server) = fixture(vec![tunnel]).await;
        assert!(
            matches!(
                provider.revoke(&saved(&resources)).await,
                Err(ProvisionError::Conflict)
            ),
            "{name:?}"
        );
        server.await.unwrap();
    }
    // Another tenant or a record for another host is not ours either.
    let mut tenant = tunnel_exact("GET", "healthy");
    tenant.result["account_tag"] = json!("4".repeat(32));
    let (provider, server) = fixture(vec![tenant]).await;
    assert!(matches!(
        provider.revoke(&saved(&resources)).await,
        Err(ProvisionError::Conflict)
    ));
    server.await.unwrap();
    let mut host = dns_exact("GET");
    host.result["name"] = json!("other.example.test");
    let (provider, server) = fixture(vec![tunnel_exact("GET", "healthy"), host]).await;
    assert!(matches!(
        provider.revoke(&saved(&resources)).await,
        Err(ProvisionError::Conflict)
    ));
    server.await.unwrap();
    let mut target = dns_exact("GET");
    target.result["content"] = json!(format!("{}.cfargotunnel.com", Uuid::new_v4()));
    let (provider, server) = fixture(vec![tunnel_exact("GET", "healthy"), target]).await;
    assert!(matches!(
        provider.revoke(&saved(&resources)).await,
        Err(ProvisionError::Conflict)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn a_mixed_exact_pair_is_refused_by_revoke_and_expiry_and_nothing_is_deleted() {
    // Each side is an exact form of this installation, but not the same form. Provisioning
    // refuses this pair, so the lifecycle must too. Only the reads are scripted: any DELETE
    // would be an unexpected request and fail the fixture.
    let resources = saved_resources();
    let now = chrono::DateTime::parse_from_rfc3339("2027-01-21T00:00:00Z")
        .unwrap()
        .timestamp();
    for (tunnel, record) in [
        (ResourceNames::Current, ResourceNames::Legacy),
        (ResourceNames::Legacy, ResourceNames::Current),
    ] {
        let idle_down = || {
            let mut step = tunnel_exact_as(tunnel, "GET", "down");
            step.result["conns_inactive_at"] = json!("2027-01-01T00:00:00Z");
            step
        };
        let (provider, server) = fixture(vec![
            tunnel_exact_as(tunnel, "GET", "healthy"),
            dns_exact_as(record, "GET"),
        ])
        .await;
        let outcome = provider.revoke(&saved(&resources)).await;
        assert!(
            matches!(outcome, Err(ProvisionError::Conflict)),
            "revoke {tunnel:?}/{record:?}: {outcome:?}"
        );
        server.await.unwrap();

        let (provider, server) = fixture(vec![dns_exact_as(record, "GET"), idle_down()]).await;
        let outcome = provider
            .expire_idle(&saved(&resources), now, 14 * 24 * 60 * 60)
            .await;
        assert!(
            matches!(outcome, Err(ProvisionError::Conflict)),
            "idle {tunnel:?}/{record:?}: {outcome:?}"
        );
        server.await.unwrap();

        let (provider, server) = fixture(vec![
            dns_exact_as(record, "GET"),
            tunnel_exact_as(tunnel, "GET", "inactive"),
        ])
        .await;
        let outcome = provider.expire_unopened(&saved(&resources)).await;
        assert!(
            matches!(outcome, Err(ProvisionError::Conflict)),
            "unopened {tunnel:?}/{record:?}: {outcome:?}"
        );
        server.await.unwrap();

        let (provider, server) = fixture(vec![
            tunnel_exact_as(tunnel, "GET", "healthy"),
            dns_exact_as(record, "GET"),
        ])
        .await;
        assert!(matches!(
            provider.inspect_owned(&saved(&resources)).await,
            Err(ProvisionError::Conflict)
        ));
        server.await.unwrap();
    }
}

#[tokio::test]
async fn one_remaining_resource_is_deleted_in_either_form() {
    // An interrupted deletion leaves only one side. It has no partner to compare with.
    let resources = saved_resources();
    let now = chrono::DateTime::parse_from_rfc3339("2027-01-21T00:00:00Z")
        .unwrap()
        .timestamp();
    for names in ResourceNames::BOTH {
        let tunnel_gone = || {
            let mut step = tunnel_exact_as(names, "GET", "down");
            step.status = 404;
            step
        };
        let dns_gone = || dns_exact_as(names, "GET").status(404);
        // Revoke with only the tunnel left, then with only the record left.
        let (provider, server) = fixture(vec![
            tunnel_exact_as(names, "GET", "healthy"),
            dns_gone(),
            connector_list("GET", json!([])),
            tunnel_exact_as(names, "DELETE", "healthy"),
            tunnel_gone(),
        ])
        .await;
        assert_eq!(
            provider.revoke(&saved(&resources)).await.unwrap(),
            ProviderLifecycleOutcome::Complete,
            "tunnel only {names:?}"
        );
        server.await.unwrap();
        let (provider, server) = fixture(vec![
            tunnel_gone(),
            dns_exact_as(names, "GET"),
            dns_exact_as(names, "DELETE"),
            dns_gone(),
        ])
        .await;
        assert_eq!(
            provider.revoke(&saved(&resources)).await.unwrap(),
            ProviderLifecycleOutcome::Complete,
            "record only {names:?}"
        );
        server.await.unwrap();
        // Idle reclaim with only the record left.
        let (provider, server) = fixture(vec![
            dns_exact_as(names, "GET"),
            tunnel_gone(),
            dns_exact_as(names, "GET"),
            dns_exact_as(names, "DELETE"),
            dns_gone(),
        ])
        .await;
        assert_eq!(
            provider
                .expire_idle(&saved(&resources), now, 14 * 24 * 60 * 60)
                .await
                .unwrap(),
            ProviderLifecycleOutcome::Complete,
            "idle, record only {names:?}"
        );
        server.await.unwrap();
    }
}
