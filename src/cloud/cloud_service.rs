//! Foreground hub supervisor.
use crate::{
    cloud_credentials::{self, App},
    cloud_transport::{Provider, Transport},
    mailbox_startup::{self, Manifest, QUEUE, file},
};
#[path = "cloud_health.rs"]
mod diagnostics;
#[path = "operator_health.rs"]
mod operator_health;
#[path = "run_companions.rs"]
mod run_companions;
pub(crate) use diagnostics::doctor;
pub(crate) use diagnostics::health;
use p_999k::mailbox_catalog as catalog;
pub(crate) use run_companions::Manifest as CompanionsManifest;
pub(crate) use run_companions::{guard as companion_guard, keep_hub_lease};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Write},
    os::fd::AsRawFd,
    os::unix::{
        fs::{MetadataExt, OpenOptionsExt},
        process::ExitStatusExt,
    },
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    process::{Child, Command},
    time::{Instant, timeout},
};
#[derive(clap::Args)]
pub(crate) struct RunOptions {
    #[arg(long)]
    home: Option<PathBuf>,
    /// Enable generic HTTP and MCP routes with this private policy.
    #[arg(long)]
    auth_policy: Option<PathBuf>,
    #[arg(long, default_value_t = 54843, value_parser = clap::value_parser!(u16).range(1..))]
    port: u16,
    /// Read tunnel settings from an explicit private file instead of the process environment.
    #[arg(long, value_name = "PATH")]
    env_file: Option<PathBuf>,
    /// Mount only the existing adapters listed in a private JSON profile manifest.
    #[arg(long, value_name = "PATH", conflicts_with = "auth_policy")]
    profiles_file: Option<PathBuf>,
    /// Supervise private companions from this owner-private JSON file. macOS only.
    #[arg(long, value_name = "PATH", conflicts_with_all = ["local_only", "env_file"])]
    companions_file: Option<PathBuf>,
    /// For loopback testing only. Ignore tunnel variables and any env file.
    #[arg(long)]
    local_only: bool,
    /// Serve GET /health on 999k-cloud-health.sock in the private hub home.
    ///
    /// Use curl --unix-socket <home>/999k-cloud-health.sock http://localhost/health.
    #[arg(long)]
    operator_health: bool,
}

struct Args {
    home: PathBuf,
    binary: PathBuf,
    auth_policy: Option<PathBuf>,
    port: u16,
    transport: Transport,
    manifest: Option<Manifest>,
    companions: Option<run_companions::Manifest>,
    delivery_enabled: Value,
    health_public_paths: Value,
    watchdog_interval: Duration,
    operator_health: bool,
}

fn queue_identity(a: &Args) -> Result<(u64, u64), &'static str> {
    let queue = p_999k::private_file::check_private_file_without_open(&file(&a.home, QUEUE))
        .map_err(|_| "unsafe_private_path")?;
    Ok((queue.dev, queue.ino))
}

fn private(path: &Path) -> Result<fs::File, &'static str> {
    p_999k::private_file::open_private_file(path).map_err(|_| "unsafe_private_path")
}
fn private_home(home: &Path) -> std::io::Result<fs::File> {
    let directory = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(home)?;
    let metadata = directory.metadata()?;
    // SAFETY: geteuid has no arguments or preconditions.
    if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o077 != 0 {
        return Err(std::io::Error::other("owner-private hub home required"));
    }
    p_999k::old_names::check(home)?;
    Ok(directory)
}
pub(crate) const RUN_LOCK: &str = "999k-cloud-run.lock";
const STATE_FILE: &str = "999k-cloud-state.json";

fn runner_lock(home: &Path) -> std::io::Result<fs::File> {
    private_home(home)?;
    let path = file(home, RUN_LOCK);
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
    {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    // FIXME(yagni): empty run lock reopened with nlink/uid/0600 checks - flock alone is enough; a 0644 lock stops the hub
    let file = private(&path).map_err(std::io::Error::other)?;
    // SAFETY: the live descriptor owns the lock until this File closes, including on process exit.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(file)
}
fn record(home: &Path, mut value: Value) -> Result<(), &'static str> {
    private_home(home).map_err(|_| "state_write_failed")?;
    value["updated_at_utc"] =
        json!(chrono::DateTime::<chrono::Utc>::from(SystemTime::now()).to_rfc3339());
    let p = home.join(format!(".p999k-cloud-state-{}", uuid::Uuid::new_v4()));
    let target = file(home, STATE_FILE);
    let result = (|| {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&p)?;
        file.write_all(serde_json::to_string(&value)?.as_bytes())?;
        file.sync_all()?;
        fs::rename(&p, target)?;
        Ok::<_, std::io::Error>(())
    })();
    let _ = fs::remove_file(&p);
    result.map_err(|_| "state_write_failed")
}
fn policy(a: &Args, profile: &catalog::HttpProfile) -> Option<PathBuf> {
    mailbox_startup::selected_policy(&a.home, a.manifest.as_ref(), profile)
}
fn configured(a: &Args, profile: &catalog::HttpProfile) -> bool {
    policy(a, profile).is_some()
}

fn host_command(a: &Args) -> Command {
    let mut c = Command::new(&a.binary);
    c.arg("serve-hub")
        .arg("--queue")
        .arg(file(&a.home, QUEUE))
        .args(["--port", &a.port.to_string(), "--continuous"]);
    if let Some(manifest) = &a.manifest {
        c.arg("--profiles-file")
            .arg(manifest.source())
            .args(["--profiles-fingerprint", manifest.fingerprint()]);
    } else {
        c.arg("--bundled-profiles");
    }
    if let Some(p) = &a.auth_policy {
        c.arg("--auth-policy").arg(p);
    }
    c
}
fn profile(v: &Value, a: &Args) -> Result<(), &'static str> {
    let bindings = mailbox_startup::bindings(&a.home, a.manifest.as_ref());
    let events = match bindings
        .iter()
        .find(|binding| binding.descriptor == catalog::codex_http())
    {
        Some(binding) => crate::auth::codex_events(
            &binding.policy,
            binding
                .registration
                .as_deref()
                .ok_or("unexpected_host_profile")?,
        )
        .map_err(|_| "unexpected_host_profile")?
        .is_some(),
        None => false,
    };
    if v["transport"] != "hub-local-http"
        || v["profiles_fingerprint"].as_str() != a.manifest.as_ref().map(Manifest::fingerprint)
        || v["generic_enabled"].as_bool() != Some(a.auth_policy.is_some())
        || v["codex_events_enabled"].as_bool() != Some(events)
        || catalog::http_profiles().iter().any(|profile| {
            v[profile.enabled_key].as_bool()
                != Some(bindings.iter().any(|binding| binding.descriptor == profile))
        })
    {
        return Err("unexpected_host_profile");
    }
    Ok(())
}

fn add_public_endpoints(value: &mut Value, paths: &Value, origin: &str) {
    for profile in catalog::http_profiles() {
        if let Some(key) = profile.endpoint_key {
            value[key] = json!(
                paths[profile.id]
                    .as_str()
                    .map(|path| format!("{origin}{path}"))
            );
        }
    }
}

// Process diagnostics never format an I/O error or relay a child's output.
fn process_io_failure(stage: &'static str, error: &io::Error) {
    tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
        stage, outcome = "io_failed", io_kind = ?error.kind(), os_error = error.raw_os_error());
}

fn process_exited(stage: &'static str, status: ExitStatus) {
    tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
        stage, outcome = "exited", exit_code = status.code(), signal = status.signal());
}

fn process_timeout(stage: &'static str) {
    tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
        stage, outcome = "timed_out");
}

fn host_exited(host: &mut Child, stage: &'static str) -> bool {
    match host.try_wait() {
        Ok(None) => return false,
        Ok(Some(status)) => process_exited(stage, status),
        Err(error) => process_io_failure(stage, &error),
    }
    true
}

async fn preflight(a: &Args) -> Result<(), &'static str> {
    let queue = file(&a.home, QUEUE);
    // Not `private`: the operator health scan of this process can hold a lock on the queue.
    p_999k::private_file::check_private_file_without_open(&queue)
        .map_err(|_| "unsafe_private_path")?;
    let bindings = mailbox_startup::bindings(&a.home, a.manifest.as_ref());
    if bindings.is_empty() {
        return Err("cloud_adapter_policy_required");
    }
    for binding in &bindings {
        if let Some(app) = App::for_profile(binding.descriptor) {
            private(&binding.policy)?;
            cloud_credentials::provision(&binding.policy, app).map_err(|error| {
                if error.get_ref().is_some_and(|e| e.is::<crate::auth::RetiredSenders>()) {
                    tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
                        stage = "policy", outcome = "rejected", profile = app.slug(),
                        error_code = crate::auth::RETIRED_SENDERS_CODE, guidance = crate::auth::RETIRED_SENDERS_HELP);
                    return crate::auth::RETIRED_SENDERS_CODE;
                }
                tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
                    stage = "credentials", outcome = "failed", profile = app.slug(),
                    error_code = "cloud_credential_provision_failed");
                "cloud_credential_provision_failed"
            })?;
        }
    }
    let mut muse = None;
    for binding in &bindings {
        let policy = &binding.policy;
        match binding.descriptor.adapter {
            catalog::Adapter::Muse => muse = Some(policy),
            catalog::Adapter::Dot => {
                p_999k::dot_profile::check(&queue, policy, false)
                    .map_err(|_| "dot_policy_or_existing_queue_unavailable")?;
            }
            catalog::Adapter::Grok => {
                if !crate::local_http::check_grok(&queue, policy)
                    .map_err(|_| "grok_policy_or_existing_queue_unavailable")?
                {
                    return Err("grok_policy_or_existing_queue_unavailable");
                }
            }
            catalog::Adapter::SharedMailbox => {
                let profile = binding
                    .mailbox(&queue)
                    .ok_or("codex_policy_or_existing_queue_unavailable")?;
                profile
                    .validate()
                    .map_err(|_| "codex_policy_or_existing_queue_unavailable")?;
                if profile
                    .definition()
                    .is_ok_and(|profile| profile.events == catalog::EventsCapability::Codex)
                    && let Some(events) = crate::codex_events::Runtime::new(&profile)
                        .map_err(|_| "codex_events_configuration_unavailable")?
                {
                    events
                        .check()
                        .map_err(|_| "codex_events_storage_unprepared")?;
                }
            }
            catalog::Adapter::Receiver => {
                private(policy)?;
                crate::auth::validate_private(policy).map_err(|_| "receiver_policy_unavailable")?;
                let registration = binding
                    .registration
                    .as_deref()
                    .ok_or("receiver_registration_unavailable")?;
                p_999k::registration::load_registrations(registration)
                    .map_err(|_| "receiver_registration_unavailable")?;
                p_999k::Queue::open_existing(&queue)
                    .map_err(|_| "receiver_existing_queue_unavailable")?;
            }
        }
    }
    if let Some(policy) = &a.auth_policy {
        if !policy.is_absolute() {
            return Err("generic_policy_absolute_path_required");
        }
        private(policy)?;
    }
    let Some(muse) = muse else { return Ok(()) };
    private(muse)?;
    let mut c = Command::new(&a.binary);
    c.arg("muse-check")
        .arg("--queue")
        .arg(file(&a.home, QUEUE))
        .arg("--auth-policy")
        .arg(muse)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let status = match timeout(Duration::from_secs(15), c.status()).await {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            process_io_failure("muse_preflight", &error);
            return Err("transient_preflight");
        }
        Err(_) => {
            process_timeout("muse_preflight");
            return Err("transient_preflight");
        }
    };
    if !status.success() {
        process_exited("muse_preflight", status);
        return Err("policy_or_existing_queue_unavailable");
    }
    Ok(())
}
/// What the running host serves and delivers, for the state file. Doctor reads it.
pub(crate) fn delivery_enabled(readiness: &Value) -> Value {
    let mut enabled = json!({
        "grok_wake": readiness["grok_wake_enabled"].as_bool(),
        "dot_events": readiness["dot_events_enabled"].as_bool(),
        "codex_events": readiness["codex_events_enabled"].as_bool(),
    });
    for profile in catalog::http_profiles() {
        enabled[profile.enabled_key] = json!(readiness[profile.enabled_key].as_bool());
    }
    enabled
}

fn public_health_paths(a: &Args, readiness: &Value) -> Value {
    let mut paths = serde_json::Map::new();
    for entry in catalog::http_profiles() {
        if entry.adapter == catalog::Adapter::Receiver
            || entry.private_only
            || readiness[entry.enabled_key] != true
        {
            continue;
        }
        let route = match &a.manifest {
            Some(manifest) => manifest.route(entry),
            None => Some(entry.route),
        };
        if let Some(path) = route {
            paths.insert(entry.id.to_owned(), json!(path));
        }
    }
    if readiness["generic_enabled"] == true {
        paths.insert("generic".to_owned(), json!("/mcp"));
    }
    Value::Object(paths)
}

fn status(a: &Args, mut value: Value) {
    value["tunnel_mode"] = json!(a.transport.mode());
    value["delivery_enabled"] = a.delivery_enabled.clone();
    if value["local_hub"] == "running" {
        value["local_port"] = json!(a.port);
        if matches!(a.transport.mode(), "ssh" | "external") {
            value["health_public_paths"] = a.health_public_paths.clone();
        }
    }
    if record(&a.home, value).is_err() {
        tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
            stage = "status_write", outcome = "failed", error_code = "state_write_failed");
    }
}
fn local_state(a: &Args, host: &Child, tunnel: &str, reason: Option<&str>) {
    if let Some(error_code) = reason {
        tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
            stage = "tunnel", outcome = tunnel, error_code);
    } else {
        tracing::info!(target: "p_999k::cloud_service", component = "cloud_service",
            stage = "tunnel", outcome = tunnel);
    }
    status(
        a,
        json!({"state":"degraded","local_hub":"running","tunnel":tunnel,
        "host_pid":host.id(),"tunnel_pid":null,"supervisor_pid":std::process::id(),
        "reason":reason,"public_origin":null}),
    );
}
async fn terminate(child: &mut Child) {
    if let Some(pid) = child.id() {
        // The PID belongs to the child spawned by this process.
        unsafe {
            libc::kill(pid as i32, libc::SIGTERM);
        }
        if timeout(Duration::from_secs(5), child.wait()).await.is_err() {
            let _ = child.kill().await;
        }
    }
}

const TUNNEL_RETRY_MIN: Duration = Duration::from_secs(1);
const TUNNEL_RETRY_MAX: Duration = Duration::from_secs(30);
const TUNNEL_STABLE_FOR: Duration = Duration::from_secs(30);

struct ManagedTunnel {
    public_origin: Option<String>,
    stable_after: Option<Instant>,
    retry_delay: Duration,
}

impl ManagedTunnel {
    fn new() -> Self {
        Self {
            public_origin: None,
            stable_after: None,
            retry_delay: TUNNEL_RETRY_MIN,
        }
    }

    fn clear_connection(&mut self) {
        self.public_origin = None;
        self.stable_after = None;
    }

    fn ready(&mut self, origin: String, now: Instant) {
        self.public_origin = Some(origin);
        self.stable_after = Some(now + TUNNEL_STABLE_FOR);
    }

    fn observe_running(&mut self, now: Instant) {
        // A provider announcement alone does not rule out a crash loop.
        if self.stable_after.is_some_and(|deadline| now >= deadline) {
            self.retry_delay = TUNNEL_RETRY_MIN;
            self.stable_after = None;
        }
    }

    fn next_retry_delay(&mut self) -> Duration {
        let delay = self.retry_delay;
        self.retry_delay = (delay * 2).min(TUNNEL_RETRY_MAX);
        delay
    }
}

// The error boolean controls tunnel retries within this foreground runner.
async fn supervise(
    a: &Args,
    provider: Provider,
    host: &mut Child,
    tunnel: &mut Child,
    managed: &mut ManagedTunnel,
    term: &mut tokio::signal::unix::Signal,
    interrupt: &mut tokio::signal::unix::Signal,
) -> Result<String, (&'static str, bool)> {
    let mut stdout = tunnel
        .stdout
        .take()
        .ok_or(("transient_tunnel_start", true))?;
    let mut stderr = tunnel
        .stderr
        .take()
        .ok_or(("transient_tunnel_start", true))?;
    let mut out = [0; 4096];
    let mut err = [0; 4096];
    let mut lines = Vec::new();
    let mut errors = Vec::new();
    let start = Instant::now();
    let mut stdout_open = true;
    let mut stderr_open = true;
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    loop {
        tokio::select! {
            _ = term.recv() => return Ok("stopped".into()),
            _ = interrupt.recv() => return Ok("stopped".into()),
            _ = tick.tick() => {
                let stage = if managed.public_origin.is_some() { "transient_connected" } else { "transient_tunnel_start" };
                // The outer runner records a host exit when it checks this result.
                if host.try_wait().map_err(|error| {
                    process_io_failure("host_wait", &error);
                    (stage, true)
                })?.is_some() {
                    return Err((stage, true));
                }
                if let Some(status) = tunnel.try_wait().map_err(|error| {
                    process_io_failure("tunnel_wait", &error);
                    (stage, true)
                })? {
                    process_exited("tunnel_wait", status);
                    let mut tail = Vec::new();
                    let _ = timeout(Duration::from_millis(100), (&mut stderr).take(8192).read_to_end(&mut tail)).await;
                    errors.extend_from_slice(&tail);
                    let text = String::from_utf8_lossy(&errors).to_ascii_lowercase();
                    let rejected = ["host key verification failed", "remote host identification has changed", "permission denied"]
                        .iter().any(|value| text.contains(value));
                    return Err(if rejected { ("ssh_auth_or_host_key_rejected", false) } else { (stage, true) });
                }
                managed.observe_running(Instant::now());
                if managed.public_origin.is_none() && start.elapsed() > Duration::from_secs(30) {
                    process_timeout("tunnel_ready");
                    return Err(("transient_tunnel_start", true));
                }
            },
            n = stderr.read(&mut err), if stderr_open => {
                let n = n.map_err(|error| {
                    process_io_failure("tunnel_stderr", &error);
                    ("transient_tunnel_start", true)
                })?;
                if n == 0 {
                    stderr_open = false;
                } else {
                    errors.extend_from_slice(&err[..n]);
                    if errors.len() > 8192 { errors.drain(..errors.len() - 8192); }
                }
            },
            n = stdout.read(&mut out), if stdout_open => {
                let n = n.map_err(|error| {
                    process_io_failure("tunnel_stdout", &error);
                    ("transient_tunnel_start", true)
                })?;
                if n == 0 { stdout_open = false; continue; }
                if managed.public_origin.is_some() { continue; }
                lines.extend_from_slice(&out[..n]);
                if lines.len() > 16384 { return Err(("unexpected_tunnel_output", false)); }
                while let Some(i) = lines.iter().position(|b| *b == b'\n') {
                    let line: Vec<u8> = lines.drain(..=i).collect();
                    if let Ok(value) = serde_json::from_slice(&line)
                        && let Some(url) = provider.stable_origin(&value).map_err(|error| (error, false))? {
                        let mut state = json!({
                            "state": "connected", "local_hub":"running", "tunnel":"connected", "public_origin": url,
                            "tunnel_provider": provider.name,
                            "host_pid": host.id(), "tunnel_pid": tunnel.id(), "supervisor_pid": std::process::id(),
                            "generic_enabled": a.auth_policy.is_some()
                        });
                        add_public_endpoints(&mut state, &a.health_public_paths, &url);
                        status(a, state);
                        tracing::info!(target: "p_999k::cloud_service", component = "cloud_service",
                            stage = "tunnel", outcome = "connected");
                        println!("{}", json!({"state": "connected", "public_origin": url}));
                        managed.ready(url, Instant::now());
                        lines.clear();
                        break;
                    }
                }
            }
        }
    }
}

fn host_read_error(error: io::Error) -> &'static str {
    process_io_failure("host_ready", &error);
    if error.kind() == std::io::ErrorKind::InvalidData {
        "unexpected_host_profile"
    } else {
        "transient_host_start"
    }
}
async fn run(a: Args) -> i32 {
    run_with(
        a,
        |a, provider| provider.ssh_command(&a.home, a.port),
        std::future::pending(),
    )
    .await
}
async fn run_with(
    mut a: Args,
    mut tunnel_command: impl FnMut(&Args, Provider) -> Command,
    shutdown: impl std::future::Future<Output = ()>,
) -> i32 {
    let lock = match runner_lock(&a.home) {
        Ok(file) => file,
        Err(error) => {
            process_io_failure("runner_lock", &error);
            println!(
                "{}",
                json!({"state":"disconnected","reason":"cloud_runner_owned_or_home_unavailable"})
            );
            return 1;
        }
    };
    status(
        &a,
        json!({"state":"starting","local_hub":"stopped","tunnel":"stopped","public_origin":null}),
    );
    let mut roles = match a.companions.as_ref().map(|m| m.roles(&a)).transpose() {
        Ok(roles) => roles.unwrap_or_default(),
        Err(reason) => return finish(&a, reason, None, false),
    };
    // Keep the operator socket in the supervisor, separate from the tunneled child.
    let _operator_health = if a.operator_health {
        match operator_health::Server::start(&a.home).await {
            Ok(server) => Some(server),
            Err(error) => {
                process_io_failure("operator_health_bind", &error);
                return finish(&a, "operator_health_socket_unavailable", None, false);
            }
        }
    } else {
        None
    };
    let tunnel_mode = a.transport.mode();
    tracing::info!(target: "p_999k::cloud_service", component = "cloud_service",
        stage = "run", outcome = "started", tunnel_mode);
    tokio::pin!(shutdown);
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("signal registration");
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .expect("signal registration");
    let mut expected_queue = a
        .companions
        .as_ref()
        .map(run_companions::Manifest::queue_identity);
    let mut backoff = Duration::from_millis(250);
    let mut managed = ManagedTunnel::new();
    let mut watchdog = diagnostics::Watchdog::default();
    loop {
        if let Some(expected) = &expected_queue {
            match queue_identity(&a) {
                Ok(current) if &current == expected => {}
                _ => {
                    return finish(&a, "queue_identity_changed_restart_required", None, false);
                }
            }
        }
        let checked = tokio::select! { result=preflight(&a)=>result, _=term.recv()=>Err("stopped"), _=interrupt.recv()=>Err("stopped"), _=&mut shutdown=>Err("stopped") };
        if let Err(reason) = checked {
            tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
            stage = "preflight", outcome = if reason == "stopped" { "stopped" } else { "failed" },
            error_code = reason);
            return finish(&a, reason, None, reason.starts_with("transient_"));
        }
        tracing::info!(target: "p_999k::cloud_service", component = "cloud_service",
        stage = "preflight", outcome = "completed");
        if expected_queue.is_none() {
            expected_queue = match queue_identity(&a) {
                Ok(identity) => Some(identity),
                Err(reason) => return finish(&a, reason, None, false),
            };
        }
        if a.companions.is_some() && queue_identity(&a).ok() != expected_queue {
            return finish(&a, "queue_identity_changed_restart_required", None, false);
        }
        let mut command = host_command(&a);
        if a.companions.is_some() {
            let fd = lock.as_raw_fd();
            run_companions::inherit_lock(&mut command, fd);
            command
                .arg("--run-lease-lock")
                .arg(fd.to_string())
                .stdin(Stdio::piped());
        } else {
            command.stdin(Stdio::null());
        }
        let mut host = match command
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
        {
            Ok(c) => c,
            Err(error) => {
                process_io_failure("host_spawn", &error);
                status(
                    &a,
                    json!({"state":"recovering","local_hub":"stopped","tunnel":"stopped","public_origin":null,"reason":"transient_host_start"}),
                );
                let stopped = tokio::select! {
                    _=term.recv()=>true, _=interrupt.recv()=>true, _=&mut shutdown=>true,
                    _=tokio::time::sleep(backoff)=>false
                };
                if stopped {
                    return finish(&a, "stopped", None, false);
                }
                backoff = (backoff * 2).min(Duration::from_secs(5));
                continue;
            }
        };
        tracing::info!(target: "p_999k::cloud_service", component = "cloud_service",
        stage = "host", outcome = "spawned");
        let stdout = match host.stdout.take() {
            Some(stdout) => stdout,
            None => {
                tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
                    stage = "host_ready", outcome = "missing_stdout");
                let _ = host.kill().await;
                backoff = (backoff * 2).min(Duration::from_secs(5));
                continue;
            }
        };
        let mut host_output = BufReader::new(stdout);
        let startup = async {
            let mut line = String::new();
            if (&mut host_output)
                .take(4097)
                .read_line(&mut line)
                .await
                .map_err(host_read_error)?
                == 0
            {
                tracing::warn!(target: "p_999k::cloud_service", component = "cloud_service",
                    stage = "host_ready", outcome = "eof");
                return Err("transient_host_start");
            }
            if line.len() > 4096 {
                return Err("unexpected_host_profile");
            }
            let readiness: Value =
                serde_json::from_str(&line).map_err(|_| "unexpected_host_profile")?;
            profile(&readiness, &a)?;
            if a.companions.is_some() {
                diagnostics::probe_owned_loopback(a.port, host.id())
                    .await
                    .map_err(|_| "transient_host_start")?;
            }
            Ok((
                delivery_enabled(&readiness),
                public_health_paths(&a, &readiness),
            ))
        };
        let mut tunnel = None;
        managed.clear_connection();
        let started = tokio::select! { result=timeout(Duration::from_secs(10),startup)=>result, _=term.recv()=>Ok(Err("stopped")), _=interrupt.recv()=>Ok(Err("stopped")), _=&mut shutdown=>Ok(Err("stopped")) };
        let result = match started {
            Err(_) => {
                process_timeout("host_ready");
                Err(("transient_host_start", true))
            }
            Ok(Err(e)) => {
                if e == "transient_host_start" {
                    host_exited(&mut host, "host_start");
                }
                Err((e, e.starts_with("transient_")))
            }
            Ok(Ok((delivery_enabled, health_public_paths))) => {
                a.delivery_enabled = delivery_enabled;
                a.health_public_paths = health_public_paths;
                tracing::info!(target: "p_999k::cloud_service", component = "cloud_service",
                stage = "host", outcome = "ready");
                let supervise_ready_host = async {
                    match a.transport.managed_provider() {
                        None => {
                            let value = json!({"state":"local_ready","local_hub":"running","tunnel":if a.companions.is_some() {"private_companions"} else {"externally_managed"},
                    "public_origin":null,"host_pid":host.id(),"tunnel_pid":null,"supervisor_pid":std::process::id(),
                    "local_origin":format!("http://127.0.0.1:{}",a.port),"runtime_verified":false});
                            // Keep externally configured addresses out of supervisor stdout and logs.
                            let mut private_state = value.clone();
                            if let Some(origin) = a.transport.configured_origin() {
                                private_state["public_origin"] = json!(origin);
                                private_state["public_origin_source"] = json!("configured");
                                private_state["remote_verified"] = json!(false);
                                add_public_endpoints(
                                    &mut private_state,
                                    &a.health_public_paths,
                                    origin,
                                );
                            }
                            if a.companions.is_some() {
                                private_state["companions"] =
                                    run_companions::status_snapshot(&roles);
                            }
                            status(&a, private_state.clone());
                            println!("{value}");
                            loop {
                                if host_exited(&mut host, "host_wait") {
                                    break Err(("transient_host_exit", true));
                                }
                                if a.companions.is_some() {
                                    let stopped = tokio::select! {
                                        biased;
                                        _=term.recv()=>true, _=interrupt.recv()=>true, _=&mut shutdown=>true,
                                        _=std::future::ready(())=>false
                                    };
                                    if stopped {
                                        break Ok("stopped".into());
                                    }
                                    if queue_identity(&a).ok() != expected_queue {
                                        break Err((
                                            "queue_identity_changed_restart_required",
                                            false,
                                        ));
                                    }
                                    let next =
                                        run_companions::tick_and_status(&mut roles, &a, &lock)
                                            .await;
                                    if next != private_state["companions"] {
                                        private_state["companions"] = next;
                                        status(&a, private_state.clone());
                                    }
                                }
                                let stopped = tokio::select! {
                                    _=term.recv()=>true, _=interrupt.recv()=>true, _=&mut shutdown=>true,
                                    _=tokio::time::sleep(Duration::from_millis(100))=>false
                                };
                                if stopped {
                                    break Ok("stopped".into());
                                }
                            }
                        }
                        Some(provider) => {
                            let mut retry = true;
                            loop {
                                if host_exited(&mut host, "host_wait") {
                                    break Err(("transient_host_exit", true));
                                }
                                if !retry {
                                    // A rejected SSH credential must not take down the local API.
                                    let stopped = tokio::select! {
                                        _=term.recv()=>true, _=interrupt.recv()=>true, _=&mut shutdown=>true,
                                        _=tokio::time::sleep(Duration::from_millis(100))=>false
                                    };
                                    if stopped {
                                        break Ok("stopped".into());
                                    }
                                    continue;
                                }
                                if let Err(reason) = provider.check_local_files(&a.home) {
                                    local_state(&a, &host, "failed", Some(reason));
                                    retry = false;
                                    continue;
                                }
                                local_state(&a, &host, "starting", None);
                                managed.clear_connection();
                                let attempt = match tunnel_command(&a, provider)
                                    .stdin(Stdio::null())
                                    .stdout(Stdio::piped())
                                    .stderr(Stdio::piped())
                                    .kill_on_drop(true)
                                    .spawn()
                                {
                                    Err(error) => {
                                        process_io_failure("tunnel_spawn", &error);
                                        Err(("transient_tunnel_start", true))
                                    }
                                    Ok(child) => {
                                        tunnel = Some(child);
                                        if let Some(tunnel) = tunnel.as_mut() {
                                            tokio::select! {
                                                result=supervise(&a, provider, &mut host, tunnel, &mut managed, &mut term, &mut interrupt)=>result,
                                                _=&mut shutdown=>Ok("stopped".into())
                                            }
                                        } else {
                                            Ok("stopped".into())
                                        }
                                    }
                                };
                                if let Some(mut child) = tunnel.take() {
                                    terminate(&mut child).await;
                                }
                                match attempt {
                                    // A requested stop wins even if the host exits during tunnel cleanup.
                                    Ok(result) => break Ok(result),
                                    Err((reason, should_retry)) => {
                                        if host_exited(&mut host, "host_wait") {
                                            break Err(("transient_host_exit", true));
                                        }
                                        retry = should_retry;
                                        local_state(
                                            &a,
                                            &host,
                                            if retry { "retrying" } else { "failed" },
                                            Some(reason),
                                        );
                                    }
                                }
                                if retry {
                                    let delay = managed.next_retry_delay();
                                    let stopped = tokio::select! {
                                        biased;
                                        _=term.recv()=>true, _=interrupt.recv()=>true, _=&mut shutdown=>true,
                                        result=host.wait()=>{
                                            match result {
                                                Ok(status) => process_exited("host_wait", status),
                                                Err(error) => process_io_failure("host_wait", &error),
                                            }
                                            break Err(("transient_host_exit", true));
                                        },
                                        _=tokio::time::sleep(delay)=>false
                                    };
                                    if stopped {
                                        break Ok("stopped".into());
                                    }
                                }
                            }
                        }
                    }
                };
                tokio::select! {
                    biased;
                    result = supervise_ready_host => result,
                    () = watchdog.wait_for_failure(a.port, a.watchdog_interval) => Err(("transient_host_unhealthy", true)),
                }
            }
        };
        if let Some(c) = tunnel.as_mut() {
            terminate(c).await
        }
        if !roles.is_empty() {
            status(
                &a,
                json!({"state":"stopping","local_hub":"stopping","tunnel":"stopped","public_origin":null}),
            );
            for role in &mut roles {
                role.stop().await;
            }
        }
        terminate(&mut host).await;
        if let Err((
            reason @ ("transient_host_start" | "transient_host_exit" | "transient_host_unhealthy"),
            true,
        )) = result
        {
            status(
                &a,
                json!({"state":"recovering","local_hub":"stopped","tunnel":"stopped","public_origin":null,"reason":reason}),
            );
            tracing::warn!(target: "p_999k::cloud_service", component="cloud_service",
            stage="host_recovery", outcome="retrying", error_code=reason);
            let stopped = tokio::select! {
                _=term.recv()=>true, _=interrupt.recv()=>true, _=&mut shutdown=>true,
                _=tokio::time::sleep(backoff)=>false
            };
            if stopped {
                return finish(&a, "stopped", None, false);
            }
            backoff = (backoff * 2).min(Duration::from_secs(5));
            continue;
        }
        let (reason, retryable) = match result {
            Ok(_) => ("stopped", false),
            Err((r, retry)) => (r, retry),
        };
        return finish(&a, reason, managed.public_origin, retryable);
    }
}

fn finish(a: &Args, reason: &str, public_origin: Option<String>, retryable: bool) -> i32 {
    if reason == "stopped" {
        tracing::info!(target: "p_999k::cloud_service", component = "cloud_service",
            stage = "run", outcome = "stopped");
    } else {
        tracing::error!(target: "p_999k::cloud_service", component = "cloud_service",
            stage = "run", outcome = "failed", error_code = reason, retry = retryable);
    }
    status(
        a,
        json!({"state":"disconnected","local_hub":"stopped","tunnel":"stopped","reason":reason,"public_origin":public_origin,
            "host_pid":null,"tunnel_pid":null,"supervisor_pid":std::process::id()}),
    );
    println!("{}", json!({"state":"disconnected","reason":reason}));
    i32::from(reason != "stopped")
}
pub(crate) fn start(options: &RunOptions) -> std::io::Result<()> {
    let home = crate::cloud_setup::resolve_home(options.home.clone());
    let companions = options
        .companions_file
        .as_deref()
        .map(run_companions::Manifest::load)
        .transpose()?;
    let transport = if companions.is_some() {
        if !cfg!(target_os = "macos") || !home.is_absolute() {
            return Err(io::Error::other(
                "private_companions_require_macos_and_absolute_home",
            ));
        }
        Transport::PrivateCompanions
    } else {
        Transport::select(options.local_only, options.env_file.as_deref())
            .map_err(io::Error::other)?
    };
    let manifest = options
        .profiles_file
        .as_deref()
        .map(|path| Manifest::load(path, &home))
        .transpose()?;
    let args = Args {
        home,
        binary: std::env::current_exe()?,
        auth_policy: options.auth_policy.clone(),
        port: options.port,
        transport,
        delivery_enabled: Value::Null,
        health_public_paths: Value::Null,
        watchdog_interval: diagnostics::WATCH_INTERVAL,
        operator_health: options.operator_health,
        companions,
        manifest,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let code = runtime.block_on(run(args));
    if code != 0 {
        std::process::exit(code);
    }
    Ok(())
}

#[cfg(test)]
#[path = "cloud_service/tests.rs"]
mod tests;
