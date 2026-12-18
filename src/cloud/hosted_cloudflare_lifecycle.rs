use super::*;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConnectionHistory {
    NeverConnected,
    PreviouslyConnected,
    Unknown,
}

impl ConnectionHistory {
    fn name(self) -> &'static str {
        match self {
            Self::NeverConnected => "never_connected",
            Self::PreviouslyConnected => "previously_connected",
            Self::Unknown => "unknown",
        }
    }
}

pub(crate) struct SavedCloudflareInstallation<'a> {
    pub(crate) installation_id: Uuid,
    pub(crate) account_id: &'a str,
    pub(crate) zone_id: &'a str,
    pub(crate) hostname: &'a str,
    pub(crate) resources: &'a CloudflareResources,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum ProviderLifecycleOutcome {
    Complete,
    Pending,
    Retained,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum IdleStatus {
    Active,
    IdleExpired,
    IdleRecent,
    NeverConnected,
    Unknown,
}

#[derive(Deserialize)]
struct TunnelDetails {
    #[serde(flatten)]
    identity: Tunnel,
    status: Option<String>,
    conns_active_at: Option<String>,
    conns_inactive_at: Option<String>,
    #[serde(default)]
    connections: Vec<serde_json::Value>,
    deleted_at: Option<String>,
}

impl TunnelDetails {
    fn history(&self) -> ConnectionHistory {
        if self.conns_active_at.is_some() {
            return ConnectionHistory::PreviouslyConnected;
        }
        match self.status.as_deref() {
            Some("inactive") => ConnectionHistory::NeverConnected,
            Some("healthy" | "degraded" | "down") => ConnectionHistory::PreviouslyConnected,
            _ => ConnectionHistory::Unknown,
        }
    }

    fn idle_status(&self, now: i64, idle_seconds: i64) -> IdleStatus {
        if self.conns_active_at.is_some()
            || !self.connections.is_empty()
            || matches!(self.status.as_deref(), Some("healthy" | "degraded"))
        {
            return IdleStatus::Active;
        }
        match self.status.as_deref() {
            Some("inactive") => IdleStatus::NeverConnected,
            Some("down") => {
                let Some(raw) = self.conns_inactive_at.as_deref() else {
                    return IdleStatus::Unknown;
                };
                let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) else {
                    return IdleStatus::Unknown;
                };
                if now.saturating_sub(dt.timestamp()) >= idle_seconds {
                    IdleStatus::IdleExpired
                } else {
                    IdleStatus::IdleRecent
                }
            }
            _ => IdleStatus::Unknown,
        }
    }
}

struct ExactTargets<'a> {
    tunnel_id: &'a str,
    dns_id: &'a str,
    tunnel_path: String,
    dns_path: String,
    installation_id: Uuid,
    dns_target: String,
    hostname: &'a str,
}

#[derive(Deserialize)]
struct DotAccess {
    id: String,
    #[serde(rename = "type")]
    kind: String,
    domain: String,
    #[serde(default)]
    self_hosted_domains: Vec<String>,
    #[serde(default)]
    destinations: Vec<AccessDestination>,
    oauth_configuration: Option<ManagedOAuth>,
}

#[derive(Deserialize)]
struct AccessDestination {
    uri: String,
}

#[derive(Deserialize)]
struct ManagedOAuth {
    enabled: bool,
}

impl DotAccess {
    fn oauth_enabled(&self) -> bool {
        self.oauth_configuration
            .as_ref()
            .is_some_and(|oauth| oauth.enabled)
    }
}

impl CloudflareProvisioner {
    fn dot_access_path(&self, app_id: &str) -> Result<String, ProvisionError> {
        if !Uuid::parse_str(app_id).is_ok_and(|id| {
            !id.is_nil() && (app_id == id.to_string() || app_id == id.simple().to_string())
        }) {
            return Err(ProvisionError::Settings);
        }
        Ok(format!("accounts/{}/access/apps/{app_id}", self.account_id))
    }

    async fn read_dot_access(
        &self,
        hostname: &str,
        app_id: &str,
    ) -> Result<Option<DotAccess>, ProvisionError> {
        let path = self.dot_access_path(app_id)?;
        let Some(app) = self.get_exact::<DotAccess>(&path).await? else {
            return Ok(None);
        };
        let domain = format!("{hostname}/dot/mcp");
        if app.id != app_id
            || app.kind != "self_hosted"
            || app.domain != domain
            || app.self_hosted_domains.iter().any(|entry| *entry != domain)
            || app.destinations.iter().any(|entry| entry.uri != domain)
        {
            return Err(ProvisionError::Conflict);
        }
        Ok(Some(app))
    }

    pub(crate) async fn require_dot_access(
        &self,
        hostname: &str,
        app_id: &str,
    ) -> Result<(), ProvisionError> {
        if !self
            .read_dot_access(hostname, app_id)
            .await?
            .is_some_and(|app| app.oauth_enabled())
        {
            return Err(ProvisionError::Conflict);
        }
        Ok(())
    }

    /// Read the currently published rules. Remembered selections can include withdrawn routes.
    pub(crate) async fn published_routes(
        &self,
        resources: &CloudflareResources,
        hostname: &str,
        port: u16,
        unix: Option<&crate::hosted_origin::UnixOrigin>,
        requested_paths: &[String],
    ) -> Result<(u16, Vec<String>), ProvisionError> {
        let ResourceState::Known(id) = &resources.tunnel else {
            return Err(ProvisionError::Uncertain);
        };
        if Uuid::parse_str(id).is_err() {
            return Err(ProvisionError::Conflict);
        }
        let path = format!(
            "accounts/{}/cfd_tunnel/{id}/configurations",
            self.account_id
        );
        let config: Envelope<serde_json::Value> =
            Self::send(self.request(Method::GET, &path)?).await?;
        let config = config
            .result
            .get("config")
            .and_then(|v| v.as_object())
            .ok_or(ProvisionError::Response)?;
        for (key, value) in config {
            match key.as_str() {
                "ingress" => (),
                "originRequest" if value == &json!({}) => (),
                "warp-routing" if value == &json!({"enabled": false}) => (),
                _ => return Err(ProvisionError::Conflict),
            }
        }
        let live = config
            .get("ingress")
            .and_then(|v| v.as_array())
            .ok_or(ProvisionError::Response)?;
        let Some((fallback, rules)) = live.split_last() else {
            return Err(ProvisionError::Conflict);
        };
        let live_port = match rules.first() {
            None => port,
            Some(first) => first
                .pointer("/originRequest/httpHostHeader")
                .and_then(|v| v.as_str())
                .and_then(|header| header.strip_prefix("127.0.0.1:"))
                .and_then(|port| port.parse::<u16>().ok())
                .filter(|port| *port != 0 && resources.hub_port.is_none_or(|saved| saved == *port))
                .ok_or(ProvisionError::Conflict)?,
        };
        let mut selected = resources.selected_routes.clone().unwrap_or_default();
        selected.extend_from_slice(&resources.pending_routes);
        selected.extend(resources.withdrawn_pending_routes.iter().cloned());
        selected.extend_from_slice(requested_paths);
        selected.push("/dot/mcp".into());
        selected.sort();
        selected.dedup();
        if fallback != &json!({"service":"http_status:404"}) {
            return Err(ProvisionError::Conflict);
        }
        let mut published = Vec::new();
        let mut matched = 0;
        for path in selected {
            let mut family = ingress_rules(hostname, live_port, unix, &[&path]);
            family.pop(); // Each per-peer family excludes the tunnel-wide fallback.
            let present = family.iter().filter(|rule| rules.contains(rule)).count();
            if present == 0 {
                continue;
            }
            if present != family.len() {
                return Err(ProvisionError::Conflict);
            }
            matched += present;
            published.push(path);
        }
        if matched != rules.len() {
            return Err(ProvisionError::Conflict);
        }
        Ok((live_port, published))
    }

    async fn remove_dot_access(
        &self,
        saved: &SavedCloudflareInstallation<'_>,
    ) -> Result<ProviderLifecycleOutcome, ProvisionError> {
        use ProviderLifecycleOutcome::*;
        let Some(app_id) = saved.resources.dot_access_app.as_deref() else {
            return Ok(Complete);
        };
        if self
            .read_dot_access(saved.hostname, app_id)
            .await?
            .is_some()
        {
            self.delete_exact(&self.dot_access_path(app_id)?).await?;
            if self
                .read_dot_access(saved.hostname, app_id)
                .await?
                .is_some()
            {
                return Ok(Pending);
            }
        }
        Ok(Complete)
    }

    fn exact_targets<'a>(
        &self,
        saved: &SavedCloudflareInstallation<'a>,
    ) -> Result<ExactTargets<'a>, ProvisionError> {
        let hostname_label = saved
            .hostname
            .strip_suffix(&self.zone_name)
            .and_then(|label| label.strip_suffix('.'));
        if saved.account_id != self.account_id
            || saved.zone_id != self.zone_id
            || saved.installation_id.is_nil()
            || !hostname_label.is_some_and(valid_label)
        {
            return Err(ProvisionError::Conflict);
        }
        let (ResourceState::Known(tunnel_id), ResourceState::Known(dns_id)) =
            (&saved.resources.tunnel, &saved.resources.dns_record)
        else {
            return Err(ProvisionError::Conflict);
        };
        if !valid_provider_id(dns_id)
            || !Uuid::parse_str(tunnel_id)
                .is_ok_and(|id| !id.is_nil() && id.to_string() == *tunnel_id)
        {
            return Err(ProvisionError::Conflict);
        }
        Ok(ExactTargets {
            tunnel_id,
            dns_id,
            tunnel_path: format!("accounts/{}/cfd_tunnel/{tunnel_id}", self.account_id),
            dns_path: format!("zones/{}/dns_records/{dns_id}", self.zone_id),
            installation_id: saved.installation_id,
            dns_target: format!("{tunnel_id}.cfargotunnel.com"),
            hostname: saved.hostname,
        })
    }

    async fn get_exact<T: DeserializeOwned>(
        &self,
        path: &str,
    ) -> Result<Option<T>, ProvisionError> {
        match Self::send(self.request(Method::GET, path)?).await {
            Ok(response) => Ok(Some(response.result)),
            Err(ProvisionError::Http(404)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn read_tunnel(
        &self,
        targets: &ExactTargets<'_>,
    ) -> Result<Option<TunnelDetails>, ProvisionError> {
        let Some(tunnel) = self
            .get_exact::<TunnelDetails>(&targets.tunnel_path)
            .await?
        else {
            return Ok(None);
        };
        // The saved ID, tenant and config source must match, and the name must be exactly
        // one of this installation's two forms. A tunnel keeps the name it was created with.
        if tunnel.identity.id != targets.tunnel_id
            || !ResourceNames::BOTH.into_iter().any(|names| {
                self.owned_tunnel(&tunnel.identity, &names.tunnel(targets.installation_id))
            })
        {
            return Err(ProvisionError::Conflict);
        }
        if let Some(deleted_at) = &tunnel.deleted_at {
            chrono::DateTime::parse_from_rfc3339(deleted_at)
                .map_err(|_| ProvisionError::Response)?;
            return Ok(None);
        }
        Ok(Some(tunnel))
    }

    /// The form of the saved record's marker. The record must match the saved host and target.
    async fn dns_form(
        &self,
        targets: &ExactTargets<'_>,
    ) -> Result<Option<ResourceNames>, ProvisionError> {
        let Some(dns) = self.get_exact::<DnsRecord>(&targets.dns_path).await? else {
            return Ok(None);
        };
        let form = ResourceNames::BOTH.into_iter().find(|names| {
            dns.matches(
                targets.hostname,
                &targets.dns_target,
                &names.marker(targets.installation_id),
            )
        });
        match form {
            Some(form) if dns.id == targets.dns_id => Ok(Some(form)),
            _ => Err(ProvisionError::Conflict),
        }
    }

    async fn dns_exists(&self, targets: &ExactTargets<'_>) -> Result<bool, ProvisionError> {
        Ok(self.dns_form(targets).await?.is_some())
    }

    /// Both resources exist only as a pair of one form, as in provisioning. A pair of two
    /// forms is refused and nothing is deleted. When only one of them is left, as after an
    /// interrupted deletion, either form is accepted.
    fn require_one_form(
        targets: &ExactTargets<'_>,
        tunnel: Option<&TunnelDetails>,
        dns: Option<ResourceNames>,
    ) -> Result<(), ProvisionError> {
        match (tunnel, dns) {
            (Some(tunnel), Some(dns))
                if tunnel.identity.name != dns.tunnel(targets.installation_id) =>
            {
                Err(ProvisionError::Conflict)
            }
            _ => Ok(()),
        }
    }

    async fn delete_exact(&self, path: &str) -> Result<(), ProvisionError> {
        match Self::send::<serde_json::Value>(self.request(Method::DELETE, path)?).await {
            Ok(_) | Err(ProvisionError::Http(404)) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn tunnel_connection_history(
        &self,
        saved: &SavedCloudflareInstallation<'_>,
    ) -> Result<ConnectionHistory, ProvisionError> {
        let targets = self.exact_targets(saved)?;
        Ok(self
            .read_tunnel(&targets)
            .await?
            .map_or(ConnectionHistory::Unknown, |tunnel| tunnel.history()))
    }

    pub(crate) async fn tunnel_idle_status(
        &self,
        saved: &SavedCloudflareInstallation<'_>,
        now: i64,
        idle_seconds: i64,
    ) -> Result<IdleStatus, ProvisionError> {
        let targets = self.exact_targets(saved)?;
        Ok(self
            .read_tunnel(&targets)
            .await?
            .map_or(IdleStatus::Unknown, |tunnel| {
                tunnel.idle_status(now, idle_seconds)
            }))
    }

    pub(crate) async fn inspect_owned(
        &self,
        saved: &SavedCloudflareInstallation<'_>,
    ) -> Result<serde_json::Value, ProvisionError> {
        let targets = self.exact_targets(saved)?;
        let tunnel = self.read_tunnel(&targets).await?;
        let dns = self.dns_form(&targets).await?;
        Self::require_one_form(&targets, tunnel.as_ref(), dns)?;
        let dns_exists = dns.is_some();
        let dot_access = match saved.resources.dot_access_app.as_deref() {
            Some(app_id) => match self.read_dot_access(saved.hostname, app_id).await {
                Ok(Some(app)) if app.oauth_enabled() => "present",
                Ok(Some(_)) => "oauth_disabled",
                Ok(None) => "absent",
                Err(_) => "unverified",
            },
            None => "untracked",
        };
        Ok(json!({
            "tunnel": if tunnel.is_some() { "present" } else { "absent" },
            "dns_record": if dns_exists { "present" } else { "absent" },
            "connection_history": tunnel.map_or(ConnectionHistory::Unknown, |t| t.history()).name(),
            "dot_access": dot_access,
        }))
    }

    /// Hold the installation lock and keep its saved IDs while revocation is pending.
    pub(crate) async fn revoke(
        &self,
        saved: &SavedCloudflareInstallation<'_>,
    ) -> Result<ProviderLifecycleOutcome, ProvisionError> {
        use ProviderLifecycleOutcome::*;
        let targets = self.exact_targets(saved)?;
        let tunnel = self.read_tunnel(&targets).await?;
        let dns = self.dns_form(&targets).await?;
        Self::require_one_form(&targets, tunnel.as_ref(), dns)?;
        if dns.is_some() {
            self.delete_exact(&targets.dns_path).await?;
            if self.dns_exists(&targets).await? {
                return Ok(Pending);
            }
        }
        if tunnel.is_some() {
            let connections = format!("{}/connections", targets.tunnel_path);
            // The tunnel status endpoint's deprecated connections array cannot prove emptiness.
            let connectors: Envelope<Vec<serde::de::IgnoredAny>> =
                Self::send(self.request(Method::GET, &connections)?).await?;
            if !connectors.result.is_empty() {
                self.delete_exact(&connections).await?;
            }
            // A plain DELETE refuses active connectors. The old token stays valid until
            // deletion, so a reconnect can keep this operation pending.
            self.delete_exact(&targets.tunnel_path).await?;
            if self.read_tunnel(&targets).await?.is_some() {
                return Ok(Pending);
            }
        }
        self.remove_dot_access(saved).await
    }

    async fn cleanup_dns_and_access(
        &self,
        saved: &SavedCloudflareInstallation<'_>,
        targets: &ExactTargets<'_>,
    ) -> Result<ProviderLifecycleOutcome, ProvisionError> {
        if self.dns_exists(targets).await? {
            self.delete_exact(&targets.dns_path).await?;
            if self.dns_exists(targets).await? {
                return Ok(ProviderLifecycleOutcome::Pending);
            }
        }
        self.remove_dot_access(saved).await
    }

    async fn expire_guarded(
        &self,
        saved: &SavedCloudflareInstallation<'_>,
        check: impl FnOnce(&TunnelDetails, bool) -> Result<bool, ProvisionError>,
    ) -> Result<ProviderLifecycleOutcome, ProvisionError> {
        use ProviderLifecycleOutcome::*;
        let targets = self.exact_targets(saved)?;
        let dns = self.dns_form(&targets).await?;
        let route_present = dns.is_some();
        // Read the exact tunnel after checking DNS, immediately before plain deletion.
        // Plain DELETE refuses active connectors so live sessions are never severed.
        let tunnel = self.read_tunnel(&targets).await?;
        Self::require_one_form(&targets, tunnel.as_ref(), dns)?;
        if let Some(tunnel) = tunnel {
            if !check(&tunnel, route_present)? {
                return Ok(Retained);
            }
            self.delete_exact(&targets.tunnel_path).await?;
            if self.read_tunnel(&targets).await?.is_some() {
                return Ok(Pending);
            }
        }
        self.cleanup_dns_and_access(saved, &targets).await
    }

    /// Call after the cutoff and sticky-history checks. Save the expiry attempt and
    /// keep the exact IDs so an interrupted delete can finish removing its DNS.
    pub(crate) async fn expire_unopened(
        &self,
        saved: &SavedCloudflareInstallation<'_>,
    ) -> Result<ProviderLifecycleOutcome, ProvisionError> {
        self.expire_guarded(saved, |tunnel, route_present| match tunnel.history() {
            ConnectionHistory::NeverConnected => Ok(true),
            ConnectionHistory::PreviouslyConnected if route_present => Ok(false),
            ConnectionHistory::PreviouslyConnected | ConnectionHistory::Unknown => {
                Err(ProvisionError::Uncertain)
            }
        })
        .await
    }

    /// Call only after confirming the tunnel has remained `down` past the idle window.
    pub(crate) async fn expire_idle(
        &self,
        saved: &SavedCloudflareInstallation<'_>,
        now: i64,
        idle_seconds: i64,
    ) -> Result<ProviderLifecycleOutcome, ProvisionError> {
        self.expire_guarded(saved, |tunnel, route_present| {
            match tunnel.idle_status(now, idle_seconds) {
                IdleStatus::IdleExpired => Ok(true),
                IdleStatus::Active | IdleStatus::IdleRecent if route_present => Ok(false),
                IdleStatus::Active
                | IdleStatus::IdleRecent
                | IdleStatus::NeverConnected
                | IdleStatus::Unknown => Err(ProvisionError::Conflict),
            }
        })
        .await
    }
}
