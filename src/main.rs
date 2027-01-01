use p_999k::{mailbox_catalog as catalog, mcp_sdk};
#[path = "cloud/a2a_receiver.rs"]
mod a2a_receiver;
#[path = "cloud/ask.rs"]
mod ask;
#[path = "cloud/async_relay.rs"]
mod async_relay;
mod auth;
#[path = "cloud/cloud_credentials.rs"]
mod cloud_credentials;
#[path = "cloud/cloud_service.rs"]
mod cloud_service;
#[path = "cloud/cloud_setup.rs"]
mod cloud_setup;
#[path = "cloud/cloud_transport.rs"]
mod cloud_transport;
#[cfg(any(target_os = "macos", test))]
#[path = "cloud/cloud_tunnel_management.rs"]
mod cloud_tunnel_management;
#[cfg(any(target_os = "macos", test))]
#[path = "cloud/cloud_tunnel_runtime.rs"]
mod cloud_tunnel_runtime;
#[path = "adapters/codex/events.rs"]
mod codex_events;
#[path = "adapters/codex/mailbox.rs"]
mod codex_mcp;
#[path = "adapters/codex/setup.rs"]
mod codex_setup;
#[path = "cloud/hosted_connector.rs"]
mod hosted_connector;
#[path = "cloud/hosted_enrollment.rs"]
mod hosted_enrollment;
#[path = "cloud/hosted_mailbox_bearer.rs"]
mod hosted_mailbox_bearer;
#[path = "cloud/hosted_origin.rs"]
mod hosted_origin;
#[path = "cloud/hosted_origin_local.rs"]
mod hosted_origin_local;
#[path = "cloud/hosted_registration.rs"]
mod hosted_registration;
#[path = "cloud/lifecycle.rs"]
mod lifecycle;
#[path = "cloud/lifecycle_profile.rs"]
mod lifecycle_profile;
#[path = "cloud/lifecycle_service.rs"]
mod lifecycle_service;
mod local_http;
#[path = "cloud/mailbox_startup.rs"]
mod mailbox_startup;
#[path = "cloud/migrate_names.rs"]
mod migrate_names;
#[path = "cloud/orca_handoff.rs"]
mod orca_handoff;
#[path = "cloud/orca_mail.rs"]
mod orca_mail;
#[path = "cloud/orca_onboard.rs"]
mod orca_onboard;
#[path = "cloud/orca_relay_wait.rs"]
mod orca_relay_wait;
#[path = "cloud/pairing.rs"]
mod pairing;
#[path = "cloud/pairing_cli.rs"]
mod pairing_cli;
#[path = "cloud/registration_origin.rs"]
mod registration_origin;
#[path = "cloud/reply_mailbox_setup.rs"]
mod reply_mailbox_setup;
#[path = "cloud/runtime_profiles.rs"]
mod runtime_profiles;
#[path = "cloud/stdio_mcp.rs"]
mod stdio_mcp;

use clap::{Parser, Subcommand};
use p_999k::{Queue, old_names};
use std::path::PathBuf;
use std::time::Duration;

#[derive(Subcommand)]
enum CodexQueueCommand {
    Claim,
    Complete,
}

#[derive(serde::Deserialize)]
struct CodexFinal {
    receipt: String,
    body: String,
}

#[derive(Parser)]
#[command(name = "999k", version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Args)]
struct ServeHubOptions {
    /// Accept inbound A2A tasks for this mailbox.
    #[arg(long, requires = "a2a_public_url")]
    a2a_inbound_mailbox: Option<String>,
    /// Private policy for inbound A2A. Defaults to the generic policy when supplied.
    #[arg(long, value_name = "PATH", requires = "a2a_inbound_mailbox", conflicts_with_all = ["profiles_file", "mailbox_home"])]
    a2a_auth_policy: Option<PathBuf>,
    /// HTTPS endpoint advertised in the public Agent Card.
    #[arg(long, requires = "a2a_inbound_mailbox")]
    a2a_public_url: Option<String>,
    #[arg(long, required_unless_present = "mailbox_home")]
    queue: Option<PathBuf>,
    /// Mount only the isolated mailbox profiles staged by init <agent>.
    #[arg(long, conflicts_with_all = ["queue", "auth_policy", "bundled_profiles", "continuous"])]
    mailbox_home: Option<PathBuf>,
    /// Load existing adapters and their bindings from an explicit private manifest.
    #[arg(long, conflicts_with_all = ["mailbox_home", "auth_policy", "bundled_profiles"])]
    profiles_file: Option<PathBuf>,
    #[arg(long, hide = true, requires = "profiles_file")]
    profiles_fingerprint: Option<String>,
    /// Internal supervisor mode: select the packaged bindings using the queue directory.
    #[arg(long, hide = true, requires = "queue")]
    bundled_profiles: bool,
    /// Enable generic HTTP and MCP routes with this private policy.
    #[arg(long)]
    auth_policy: Option<PathBuf>,
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..))]
    port: u16,
    #[arg(long, required_unless_present = "continuous", conflicts_with = "continuous",
        value_parser = clap::value_parser!(u64).range(1..=3600))]
    seconds: Option<u64>,
    #[arg(long)]
    continuous: bool,
    /// Also bind an owner-private Unix socket for local MCP clients.
    #[arg(long)]
    stdio_socket: bool,
    #[arg(long, hide = true, requires_all = ["continuous", "queue"])]
    run_lease_lock: Option<std::os::fd::RawFd>,
}

#[derive(Subcommand)]
enum Command {
    /// Try a private local mailbox exchange without setup.
    Demo {
        #[arg(long)]
        json: bool,
    },
    /// Forward queued text to one configured A2A 1.0 agent.
    A2aReceiver(a2a_receiver::Options),
    /// Supervise the hub until stopped.
    ///
    /// A tunnel mode is required. There is no default.
    /// Set P999K_TUNNEL=external and P999K_PUBLIC_URL to record an
    /// externally managed HTTPS origin. This is the recommended option.
    /// Set P999K_TUNNEL=tunnl to start the built-in SSH reverse tunnel for testing.
    /// Pass --env-file to read these settings from a private file instead.
    /// Use --local-only for loopback testing only. It ignores both sources.
    Run(cloud_service::RunOptions),
    #[command(hide = true)]
    CompanionGuard {
        lock: std::os::fd::RawFd,
        #[arg(last = true, required = true)]
        argv: Vec<std::ffi::OsString>,
    },
    /// Report supervised hub, queue, tunnel and delivery health.
    Health {
        #[arg(long)]
        home: Option<PathBuf>,
        /// Check configured public HTTPS routes without credentials.
        #[arg(long)]
        probe_public: bool,
    },
    /// Diagnose the hub, private MCP socket, queue and hosted connection as JSON.
    Doctor {
        #[arg(long)]
        home: Option<PathBuf>,
        /// Take the enabled mailboxes from the manifest that the hub uses. Absolute path.
        #[arg(long, value_name = "PATH")]
        profiles_file: Option<PathBuf>,
        /// Check configured public HTTPS routes without credentials.
        #[arg(long)]
        probe_public: bool,
    },
    /// Show the current lifecycle state of your hosted registration.
    HostedStatus {
        #[arg(long)]
        home: Option<PathBuf>,
    },
    /// Stage a local-only quickstart home and print next steps.
    Quickstart {
        #[arg(long, default_value = ".local-quickstart")]
        home: PathBuf,
    },
    /// Inspect one dead-lettered request in an owner-private queue without writing.
    DlqInspect {
        #[arg(long)]
        queue: PathBuf,
        #[arg(long)]
        id: String,
    },
    /// Send a request to one peer and wait for its linked reply, or resume a wait.
    Ask(ask::Options),
    /// Wait for a linked reply and optionally deliver it to an Orca question.
    RelayWait(orca_relay_wait::Options),
    /// Wake bots for linked answers and check for confirmed replies.
    RelayDrain {
        #[arg(long)]
        home: Option<PathBuf>,
        /// Rearm one uncertain answer for the next sweep after checking Orca.
        #[arg(long)]
        confirm_undelivered: Option<String>,
    },
    /// Check a queued Orca question from its bot chat without posting (legacy).
    RelayAccept {
        #[arg(long)]
        home: Option<PathBuf>,
        /// The Orca question ID reported by p-999k_ask.
        #[arg(long)]
        question_id: String,
    },
    /// Complete one queued Orca question from its bot chat with the linked answer.
    RelayComplete {
        #[arg(long)]
        home: Option<PathBuf>,
        /// The Orca question ID reported by p-999k_ask.
        #[arg(long)]
        question_id: String,
    },
    /// Trace one message ID and its linked replies in an owner-private queue without reading bodies.
    Trace {
        #[arg(long, conflicts_with = "queue")]
        home: Option<PathBuf>,
        #[arg(long)]
        queue: Option<PathBuf>,
        #[arg(long)]
        id: String,
    },
    /// Deliver arrival identifiers through a private command or hosted enrollment.
    NotifyArrivals {
        #[arg(long)]
        queue: PathBuf,
        #[arg(long)]
        registration: PathBuf,
        #[arg(long)]
        state: PathBuf,
        #[arg(
            long,
            required_unless_present = "hosted_enrollment",
            conflicts_with = "hosted_enrollment"
        )]
        command: Option<PathBuf>,
        #[arg(long)]
        hosted_enrollment: Option<PathBuf>,
        #[arg(
            long = "mailbox",
            required_unless_present = "config",
            conflicts_with = "config"
        )]
        mailboxes: Vec<String>,
        /// Reload the owner-private managed recipient map each sweep.
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..=3600))]
        interval_secs: Option<u64>,
    },
    /// Prepare Cloud settings, or stage a named mailbox in a dedicated local-only home.
    Init {
        agent: Option<String>,
        #[arg(long)]
        home: Option<PathBuf>,
        /// Prepare an operational mailbox policy and private bearer for Instinct or Cue.
        #[arg(long, requires = "agent")]
        operational: bool,
        /// Activate a staged replacement or apply a built-in profile.
        #[arg(long, requires = "agent", conflicts_with = "operational")]
        apply: bool,
        /// Use a matching existing private hub profile manifest.
        #[arg(long, requires = "agent", conflicts_with = "operational")]
        profiles_file: Option<PathBuf>,
        /// Select an email destination for Cue or Instinct.
        #[arg(long, requires = "agent", conflicts_with = "operational")]
        email_recipient: Option<String>,
        /// Select the owner-private executable that receives a destination and message ID.
        #[arg(long, requires = "email_recipient", conflicts_with = "operational")]
        relay_command: Option<PathBuf>,
        /// Reserve an address through the operator and approve in your browser.
        #[arg(long, conflicts_with_all = ["agent", "operational", "apply", "profiles_file", "email_recipient", "relay_command", "port"])]
        reserve_address: bool,
        /// Enable the private stdio socket during a managed apply; an already-active home can enable it once.
        #[arg(long, requires = "apply", conflicts_with = "reserve_address")]
        stdio_socket: bool,
        /// Discover authorized Orca peers on the local hub.
        #[arg(long, conflicts_with_all = ["agent", "operational", "apply", "profiles_file", "email_recipient", "relay_command", "port", "reserve_address"])]
        orca: bool,
        /// Authorized sender mailbox for Orca onboarding. Defaults to orca-relay.
        #[arg(long, requires = "orca")]
        orca_sender: Option<String>,
        /// Private bearer file for the Orca sender.
        #[arg(long, requires = "orca")]
        orca_bearer_file: Option<PathBuf>,
        /// Set up one peer in Orca.
        #[arg(long, requires = "orca", value_parser = clap::builder::PossibleValuesParser::new(orca_onboard::PEERS.map(|(id, _)| id)))]
        orca_peer: Option<String>,
        /// Hosted Dot login email. Use an inbox you can open. Defaults to the saved email. A separately configured Dot address ignores this flag.
        #[arg(long, requires = "orca_peer", value_name = "EMAIL")]
        orca_dot_email: Option<String>,
        /// Request owner-approved hosted setup for exactly this peer.
        #[arg(long, requires = "orca_peer", conflicts_with = "retry_orca_offer")]
        orca_reserve_address: bool,
        /// Private peer bearer file for the remote transport check.
        #[arg(long, requires = "orca_peer")]
        orca_remote_bearer_file: Option<PathBuf>,
        /// Check for a matching reply to this original request without sending mail.
        #[arg(long, requires = "orca_peer", conflicts_with_all = ["orca_reserve_address", "orca_email_recipient", "retry_orca_offer"])]
        orca_proof_original: Option<String>,
        /// Arrival email for managed Cue or Instinct setup (required unless saved or using manual wake).
        #[arg(long, requires = "orca_peer", conflicts_with = "retry_orca_offer")]
        orca_email_recipient: Option<String>,
        /// Use manual pull only for Cue or Instinct.
        #[arg(long, requires = "orca_peer", conflicts_with_all = ["orca_email_recipient", "orca_relay_command", "retry_orca_offer"])]
        orca_manual_wake: bool,
        /// Approved owner-private command for email arrival notifications.
        #[arg(long, requires = "orca_email_recipient")]
        orca_relay_command: Option<PathBuf>,
        /// Request a new card for an authorized peer after confirming the previous offer was lost.
        #[arg(long, requires = "orca", value_parser = clap::builder::PossibleValuesParser::new(orca_onboard::PEERS.map(|(id, _)| id)))]
        retry_orca_offer: Option<String>,
        /// Use a private Unix origin for a new hosted enrollment.
        #[arg(long, hide = true, requires = "reserve_address")]
        hosted_unix: bool,
        /// Set the managed hub's loopback port at first staging.
        #[arg(long, requires = "agent", conflicts_with = "operational", value_parser = clap::value_parser!(u16).range(1..))]
        port: Option<u16>,
    },
    /// Retire a dedicated mailbox, or preview removal of a managed profile.
    Remove {
        agent: String,
        #[arg(long)]
        home: PathBuf,
        /// Apply removal of a managed built-in profile.
        #[arg(long)]
        apply: bool,
    },
    /// Move a stopped hub home from the 0.3.18 names to the current names, or back.
    ///
    /// Lists the changes by default. Add --apply to make them.
    MigrateNames(migrate_names::Options),
    #[command(hide = true)]
    ServeManaged {
        #[arg(long)]
        home: PathBuf,
    },
    #[command(hide = true)]
    ServeHostedConnector {
        #[arg(long)]
        home: PathBuf,
    },
    /// Manage a finite Bearer for Cue on the managed hosted Unix origin.
    HostedCueBearer {
        #[arg(long)]
        home: PathBuf,
        #[command(subcommand)]
        action: HostedCueBearerAction,
    },
    /// Prepare a private Muse queue, registration, policy, and Keychain bearer.
    SetupMuse {
        #[arg(long)]
        home: PathBuf,
        #[arg(long)]
        peer: String,
    },
    /// Configure Grok Bot's inbound policy and central registration without Keychain.
    SetupGrok {
        /// Existing owner-private hub home. Edit shared registration only while the hub is stopped.
        #[arg(long)]
        home: PathBuf,
        /// SHA-256 hex digest of the owner-provided Bearer token, not the token itself.
        #[arg(long, value_name = "SHA256")]
        token_sha256: String,
    },
    /// Prepare the Codex Cloud mailbox, Keychain bearer, and optional Events storage.
    SetupCodex(codex_setup::SetupOptions),
    /// Store the Grok webhook pair in macOS Keychain.
    SetupGrokWake {
        #[arg(long, default_value = ".local")]
        home: PathBuf,
        /// Read the two existing mode 600 files instead of prompting. Require this HTTPS host.
        #[arg(long, value_name = "HOST")]
        from_private_files: Option<String>,
        /// Save the Keychain item without changing the wake selection.
        #[arg(long)]
        stage_only: bool,
    },
    /// Report app discovery and create any missing Cloud settings.
    Discover {
        #[arg(long, default_value = ".local")]
        home: PathBuf,
    },
    /// Report the missing authenticated workspace check. Does not prompt or connect.
    // NOTE: canonical Dot/OpenAI tunnel design; not wired yet, do not remove.
    #[command(hide = true)]
    DotTunnelSetup,
    /// Check the isolated Cloud Dot tunnel runtime.
    DotTunnelStatus {
        #[arg(long, default_value = ".local")]
        home: PathBuf,
    },
    /// Inspect local credential custody or explicitly import/export a protected handoff.
    Credentials(cloud_credentials::CredentialOptions),
    /// Offer or redeem a short-lived code for one peer mailbox.
    #[command(subcommand)]
    Pair(pairing_cli::Action),
    /// Copy a connector prompt, or separately copy its bearer from Keychain.
    Handoff {
        #[arg(long, default_value = ".local")]
        home: PathBuf,
        #[arg(long, value_enum)]
        app: cloud_credentials::App,
        #[arg(long)]
        copy_token: bool,
    },
    /// Prepare Dot storage in an existing private queue.
    DotPrepare {
        #[arg(long)]
        queue: PathBuf,
        #[arg(long)]
        auth_policy: PathBuf,
        /// Add Dot to an existing shared manifest without provisioning credentials.
        #[arg(long)]
        profiles_file: Option<PathBuf>,
    },
    GrokPrepare {
        #[arg(long)]
        queue: PathBuf,
        #[arg(long)]
        auth_policy: PathBuf,
    },
    /// Prepare Codex Cloud Events storage in an existing private queue.
    CodexPrepare {
        #[arg(long)]
        queue: PathBuf,
        #[arg(long)]
        auth_policy: PathBuf,
        #[arg(long)]
        registration: PathBuf,
    },
    MuseCheck {
        #[arg(long)]
        queue: PathBuf,
        #[arg(long)]
        auth_policy: PathBuf,
    },
    // FIXME(ponytail): overlaps setup-muse, which already provisions and prepares the same queue and policy.
    MusePrepare {
        #[arg(long)]
        queue: PathBuf,
        #[arg(long)]
        auth_policy: PathBuf,
    },
    ServeHub(Box<ServeHubOptions>),
    #[command(hide = true)]
    CodexPreviewStdio,
    /// Serve one configured local mailbox over MCP standard input and output.
    StdioMcp {
        #[arg(long)]
        home: PathBuf,
        #[arg(long)]
        mailbox: String,
        #[arg(long)]
        bearer_file: PathBuf,
        /// Restrict this bot connector to one recipient and its linked replies.
        #[arg(long)]
        peer: Option<String>,
    },
    /// Local queue handoff for a bound Codex app bridge.
    CodexQueue {
        /// Queue database. The default is the hub queue in the current directory.
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long)]
        id: String,
        #[arg(long)]
        sender: String,
        #[command(subcommand)]
        action: CodexQueueCommand,
    },
    // #FEEDBACK resolved: Use muse-check for readiness instead of a placeholder doctor.
}

#[cfg(target_os = "macos")]
fn disable_daemon_keychain_ui() -> security_framework::base::Result<()> {
    let guard = security_framework::os::macos::keychain::SecKeychain::disable_user_interaction()?;
    // This is process-wide, not a per-read toggle. Keep UI disabled until exit,
    // including detached wake workers after a finite serve-hub run returns.
    std::mem::forget(guard);
    Ok(())
}

#[derive(clap::Subcommand)]
enum HostedCueBearerAction {
    /// Enable scoped Cue authorization and export a new Bearer to a private file.
    Rotate {
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..=2592000))]
        lifetime_secs: u64,
        #[arg(long)]
        export_file: PathBuf,
    },
    /// Check the scoped policy state without showing a Bearer or digest.
    Status,
    /// Revoke the current scoped Bearer. Do not re-enable the old Bearer.
    Revoke,
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    run_cli(Cli::parse())
}

fn run_cli(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    match &cli.command {
        Command::Demo { json } => local_http::demo::run(*json),
        Command::A2aReceiver(options) => a2a_receiver::run(options).map_err(Into::into),
        Command::Pair(action) => pairing_cli::run(action).map_err(Into::into),
        Command::Credentials(options) => {
            cloud_credentials::run_credentials(options).map_err(Into::into)
        }
        Command::Handoff {
            home,
            app,
            copy_token,
        } => cloud_credentials::handoff(home, *app, *copy_token).map_err(Into::into),
        Command::DotTunnelSetup => cloud_setup::dot_tunnel_setup().map_err(Into::into),
        Command::DotTunnelStatus { home } => {
            cloud_setup::dot_tunnel_status(home).map_err(Into::into)
        }
        Command::Init {
            agent,
            home,
            operational,
            apply,
            profiles_file,
            email_recipient,
            relay_command,
            reserve_address,
            stdio_socket,
            hosted_unix,
            port,
            orca,
            orca_sender,
            orca_bearer_file,
            orca_peer,
            orca_dot_email,
            orca_reserve_address,
            orca_remote_bearer_file,
            orca_proof_original,
            orca_email_recipient,
            orca_manual_wake,
            orca_relay_command,
            retry_orca_offer,
        } => {
            let home = cloud_setup::resolve_home(home.clone());
            if *reserve_address {
                return cloud_setup::reserve_address(&home, *hosted_unix);
            }
            if *orca {
                let explicit_peer = orca_peer.as_deref();
                if orca_dot_email.is_some() && explicit_peer != Some("dot") {
                    return Err("--orca-dot-email requires --orca-peer dot".into());
                }
                let retry = retry_orca_offer.as_deref();
                if let (Some(peer), Some(retry_peer)) = (explicit_peer, retry)
                    && peer != retry_peer
                {
                    return Err(
                        "--orca-peer must match --retry-orca-offer when used together".into(),
                    );
                }
                // Check the requested provider before creating the local sender, peer, or enrollment.
                let provider = if *orca_reserve_address {
                    Some(hosted_enrollment::selected_provider(
                        &home,
                        explicit_peer.ok_or("select a hosted peer")?,
                    )?)
                } else {
                    None
                };
                let sender = orca_sender.as_deref().unwrap_or(orca_onboard::RELAY_SENDER);
                let default_managed_sender = cfg!(target_os = "macos")
                    && orca_sender.is_none()
                    && orca_bearer_file.is_none();
                let managed_nonretry =
                    default_managed_sender && retry.is_none() && orca_proof_original.is_none();
                return orca_onboard::onboard(
                    &home,
                    sender,
                    orca_bearer_file.as_deref(),
                    orca_onboard::OnboardOptions {
                        selected: explicit_peer.or(retry),
                        retry: retry.is_some(),
                        may_provision: managed_nonretry,
                        remote: orca_onboard::RemoteOptions {
                            provider,
                            dot_email: orca_dot_email.as_deref(),
                            bearer_file: orca_remote_bearer_file.as_deref(),
                        },
                        proof_original: orca_proof_original.as_deref(),
                        manual_wake: *orca_manual_wake,
                        email_recipient: orca_email_recipient.as_deref(),
                        relay_command: orca_relay_command.as_deref(),
                    },
                );
            }
            if *operational {
                let mailbox = agent.as_deref().ok_or("mailbox name required")?;
                lifecycle::check_manual_stage(&home, mailbox)?;
                println!("{}", reply_mailbox_setup::stage(&home, mailbox)?);
                return Ok(());
            }
            if let Some(name) = agent {
                if *stdio_socket && !lifecycle::supported(name) {
                    return Err("managed stdio requires a supported managed profile".into());
                }
                let result = if lifecycle::supported(name) {
                    lifecycle::init(
                        &home,
                        name,
                        &lifecycle::Options {
                            profiles_file: profiles_file.as_deref(),
                            manual_wake: false,
                            email_recipient: email_recipient.as_deref(),
                            relay_command: relay_command.as_deref(),
                            port: *port,
                            local_stdio: *stdio_socket,
                            apply: *apply,
                        },
                    )?
                } else {
                    if profiles_file.is_some()
                        || email_recipient.is_some()
                        || relay_command.is_some()
                        || port.is_some()
                    {
                        return Err("built-in lifecycle options require a supported profile".into());
                    }
                    runtime_profiles::init(&home, name, *apply)?
                };
                println!("{result}");
                Ok(())
            } else {
                cloud_setup::setup(&home, true)
            }
        }
        Command::Remove { agent, home, apply } => {
            let result = if lifecycle::supported(agent) {
                lifecycle::remove(home, agent, *apply)?
            } else {
                runtime_profiles::remove(home, agent)?
            };
            println!("{result}");
            Ok(())
        }
        Command::MigrateNames(options) => migrate_names::run(options).map_err(Into::into),
        Command::ServeManaged { home } => {
            #[cfg(target_os = "macos")]
            disable_daemon_keychain_ui()?;
            lifecycle::serve(home).map_err(Into::into)
        }
        Command::ServeHostedConnector { home } => {
            lifecycle::serve_hosted_connector(home).map_err(Into::into)
        }
        Command::HostedCueBearer { home, action } => {
            match action {
                HostedCueBearerAction::Rotate {
                    lifetime_secs,
                    export_file,
                } => {
                    lifecycle::hosted_cue_bearer(home, Some((*lifetime_secs, export_file)))?;
                }
                HostedCueBearerAction::Revoke => lifecycle::hosted_cue_bearer(home, None)?,
                HostedCueBearerAction::Status => {
                    println!("{}", lifecycle::hosted_cue_bearer_status(home)?);
                    return Ok(());
                }
            }
            println!("Hosted Cue Bearer state updated.");
            Ok(())
        }
        Command::SetupMuse { home, peer } => cloud_setup::setup_muse(home, peer),
        Command::SetupGrok { home, token_sha256 } => {
            cloud_setup::setup_grok(home, token_sha256).map_err(Into::into)
        }
        Command::SetupCodex(options) => codex_setup::setup(options).map_err(Into::into),
        Command::SetupGrokWake {
            home,
            from_private_files,
            stage_only,
        } => cloud_credentials::setup_grok_wake(home, from_private_files.as_deref(), *stage_only)
            .map_err(Into::into),
        Command::Discover { home } => cloud_setup::setup(home, false),
        Command::Run(options) => cloud_service::start(options).map_err(Into::into),
        Command::CompanionGuard { lock, argv } => {
            cloud_service::companion_guard(*lock, argv).map_err(Into::into)
        }
        Command::Health { home, probe_public } => std::process::exit(cloud_service::health(
            &cloud_setup::resolve_home(home.clone()),
            *probe_public,
        )),
        Command::Doctor {
            home,
            profiles_file,
            probe_public,
        } => std::process::exit(cloud_service::doctor(
            &cloud_setup::resolve_home(home.clone()),
            profiles_file.as_deref(),
            *probe_public,
        )),
        Command::HostedStatus { home } => {
            hosted_enrollment::print_status(&cloud_setup::resolve_home(home.clone()))
                .map_err(Into::into)
        }
        Command::Quickstart { home } => cloud_setup::quickstart(home),
        Command::NotifyArrivals {
            queue,
            registration,
            state,
            command,
            hosted_enrollment,
            mailboxes,
            config,
            interval_secs,
        } => {
            if config.is_none() {
                p_999k::arrival_notify::validate_static_mailboxes(mailboxes)?;
            }
            let sweep = || {
                let provider = match hosted_enrollment {
                    Some(path) => hosted_enrollment::notify_provider(path)?
                        .ok_or("bound hosted enrollment required")?,
                    None => command.as_deref().ok_or("relay command required")?.into(),
                };
                match config {
                    Some(path) => p_999k::arrival_notify::run_config(
                        queue,
                        registration,
                        state,
                        provider,
                        path,
                    ),
                    None => {
                        p_999k::arrival_notify::run(queue, registration, state, provider, mailboxes)
                    }
                }
            };
            let Some(interval) = interval_secs else {
                println!("{}", sweep()?);
                return Ok(());
            };
            loop {
                match sweep() {
                    Ok(status)
                        if status["delivered"] != 0
                            || status["expired"].as_u64().unwrap_or(0) > 0 =>
                    {
                        println!("{status}")
                    }
                    Ok(_) => {}
                    Err(error) if config.is_some() => {
                        eprintln!("{}", p_999k::arrival_notify::safe_failure(error.as_ref()));
                    }
                    Err(_) => eprintln!("arrival notification sweep incomplete"),
                }
                std::thread::sleep(Duration::from_secs(*interval));
            }
        }
        Command::DlqInspect { queue, id } => {
            let result = Queue::inspect_dead_letter(queue, id).map_err(|error| match error {
                p_999k::Error::Database(_) => p_999k::Error::Invalid("queue_read_unavailable"),
                other => other,
            })?;
            println!("{}", serde_json::to_string(&result)?);
            Ok(())
        }
        Command::Ask(options) => std::process::exit(ask::run(options)),
        Command::RelayWait(options) => std::process::exit(orca_relay_wait::run(options)?),
        Command::RelayDrain {
            home,
            confirm_undelivered,
        } => {
            let summary = async_relay::drain(home.clone(), confirm_undelivered.as_deref())?;
            println!("{summary}");
            Ok(())
        }
        Command::RelayAccept { home, question_id } => {
            let summary = async_relay::accept(home.clone(), question_id.as_str())?;
            println!("{summary}");
            Ok(())
        }
        Command::RelayComplete { home, question_id } => {
            let summary = async_relay::complete(home.clone(), question_id.as_str())?;
            println!("{summary}");
            Ok(())
        }
        Command::Trace { home, queue, id } => {
            let queue_path = match queue {
                Some(path) => path.clone(),
                None => old_names::file(cloud_setup::resolve_home(home.clone()), old_names::QUEUE),
            };
            let result = Queue::trace_message(&queue_path, id).map_err(|error| match error {
                p_999k::Error::Database(_) => p_999k::Error::Invalid("queue_read_unavailable"),
                other => other,
            })?;
            match result {
                Some(trace) => {
                    println!("{}", serde_json::to_string(&trace)?);
                    Ok(())
                }
                None => Err(p_999k::Error::NotFound.into()),
            }
        }
        Command::CodexPrepare {
            queue,
            auth_policy,
            registration,
        } => {
            let profile =
                mailbox_startup::explicit(catalog::codex(), queue, auth_policy, registration);
            profile.validate().map_err(|(_, reason)| reason)?;
            let events = codex_events::Runtime::new(&profile)
                .map_err(|(_, reason)| reason)?
                .ok_or("Codex Events disabled")?;
            events.prepare().map_err(|error| error.reason)?;
            println!(
                "{}",
                serde_json::json!({"state":"codex_events_storage_prepared","runtime_verified":false})
            );
            Ok(())
        }
        Command::MuseCheck { queue, auth_policy } => {
            let ready = local_http::check_muse(queue, auth_policy)?;
            println!(
                "{}",
                serde_json::json!({"state": if ready {"ready_local_only"} else {"muse_storage_unprepared"}, "agent":"muse","runtime_verified":false})
            );
            if !ready {
                return Err("Muse storage unprepared".into());
            }
            Ok(())
        }
        Command::MusePrepare { queue, auth_policy } => {
            cloud_credentials::provision(auth_policy, cloud_credentials::App::Muse)?;
            local_http::prepare_muse(queue, auth_policy)?;
            println!(
                "{}",
                serde_json::json!({"state":"muse_storage_prepared","runtime_verified":false})
            );
            Ok(())
        }
        Command::DotPrepare {
            queue,
            auth_policy,
            profiles_file,
        } => {
            if let Some(manifest) = profiles_file {
                let added = mailbox_startup::prepare_dot_binding(queue, auth_policy, manifest)?;
                println!(
                    "{}",
                    serde_json::json!({
                        "state":"dot_storage_prepared","binding_added":added,"runtime_verified":false
                    })
                );
                return Ok(());
            }
            cloud_credentials::provision(auth_policy, cloud_credentials::App::Dot)?;
            p_999k::dot_profile::check(queue, auth_policy, true).map_err(Into::into)
        }
        Command::GrokPrepare { queue, auth_policy } => {
            cloud_credentials::provision(auth_policy, cloud_credentials::App::GrokBot)?;
            local_http::prepare_grok(queue, auth_policy).map_err(Into::into)
        }
        Command::CodexPreviewStdio => lifecycle::codex_preview_stdio().map_err(Into::into),
        Command::StdioMcp {
            home,
            mailbox,
            bearer_file,
            peer,
        } => stdio_mcp::run(home, mailbox, bearer_file, peer.as_deref()).map_err(Into::into),
        Command::ServeHub(options) => {
            let ServeHubOptions {
                a2a_inbound_mailbox,
                a2a_auth_policy,
                a2a_public_url,
                queue,
                mailbox_home,
                profiles_file,
                profiles_fingerprint,
                auth_policy,
                bundled_profiles,
                port,
                seconds,
                continuous,
                stdio_socket,
                run_lease_lock,
            } = options.as_ref();
            if let Some(lock) = run_lease_lock {
                cloud_service::keep_hub_lease(*lock)?;
            }
            // Only the unattended hub command suppresses Keychain prompts.
            // Interactive setup/credentials commands run in separate processes.
            #[cfg(target_os = "macos")]
            disable_daemon_keychain_ui()?;
            let seconds = if *continuous { None } else { *seconds };
            let local = mailbox_home
                .as_deref()
                .map(runtime_profiles::load)
                .transpose()?;
            let (queue, local_profiles) = match local {
                Some(local) => (local.queue, local.profiles),
                None => (
                    queue.clone().ok_or("explicit --queue required")?,
                    Vec::new(),
                ),
            };
            let home = queue.parent().ok_or("queue parent required")?;
            let manifest = profiles_file
                .as_deref()
                .map(|path| mailbox_startup::Manifest::load(path, home))
                .transpose()?;
            if let Some(expected) = profiles_fingerprint
                && !manifest
                    .as_ref()
                    .is_some_and(|file| file.fingerprint() == expected)
            {
                return Err("Hub profile manifest changed before hub startup".into());
            }
            let bindings = if *bundled_profiles || manifest.is_some() {
                mailbox_startup::bindings(home, manifest.as_ref())
            } else {
                Vec::new()
            };
            local_http::serve_hub(
                a2a_inbound_mailbox
                    .clone()
                    .zip(a2a_public_url.clone())
                    .map(|(mailbox, url)| {
                        let policy = a2a_auth_policy
                            .as_ref()
                            .or(auth_policy.as_ref())
                            .ok_or("A2A requires --a2a-auth-policy or --auth-policy")?;
                        Ok::<_, &str>((mailbox, url, policy.clone()))
                    })
                    .transpose()?,
                queue,
                auth_policy.clone(),
                bindings,
                local_profiles,
                manifest
                    .as_ref()
                    .map(mailbox_startup::Manifest::fingerprint),
                *port,
                seconds,
                *stdio_socket,
            )
            .map_err(Into::into)
        }
        Command::CodexQueue {
            db,
            id,
            sender,
            action,
        } => {
            let db = db
                .clone()
                .unwrap_or_else(|| old_names::file(".", old_names::QUEUE));
            let mut queue = Queue::open(std::fs::canonicalize(db)?)?;
            // A request names its own recipient. Read that name, then write once with it.
            let mailbox = [old_names::CODEX_MAILBOX, old_names::OLD_CODEX_MAILBOX]
                .into_iter()
                .find(|mailbox| queue.observe_ordinary(id, mailbox).is_ok())
                .unwrap_or(old_names::CODEX_MAILBOX);
            let result = match action {
                CodexQueueCommand::Claim => serde_json::to_value(queue.receive_first_exact(
                    mailbox,
                    id,
                    sender,
                    Duration::from_secs(600),
                )?)?,
                CodexQueueCommand::Complete => {
                    let input: CodexFinal = serde_json::from_reader(std::io::stdin().lock())?;
                    let message = queue.observe_ordinary(id, mailbox)?;
                    if message.envelope.sender != *sender || message.envelope.in_reply_to.is_some()
                    {
                        return Err("Codex queue binding mismatch".into());
                    }
                    serde_json::to_value(
                        queue.reply_and_ack(
                            mailbox,
                            id,
                            &input.receipt,
                            p_999k::Envelope {
                                sender: mailbox.into(),
                                recipient: sender.clone(),
                                body: input.body,
                                correlation_id: Some(
                                    message
                                        .envelope
                                        .correlation_id
                                        .unwrap_or_else(|| id.clone()),
                                ),
                                in_reply_to: Some(id.clone()),
                                idempotency_key: None,
                            },
                        )?,
                    )?
                }
            };
            println!("{result}");
            Ok(())
        }
    }
}

fn main() {
    // #FEEDBACK resolved: Restore the entry point diagnostics to stderr.
    p_999k::logging::init();
    if let Err(error) = run() {
        eprintln!("{}", error);
        std::process::exit(1);
    }
}

#[cfg(all(test, target_os = "macos"))]
#[test]
fn daemon_keychain_ui_is_process_local() {
    use security_framework::os::macos::keychain::SecKeychain;
    const CHILD: &str = "P999K_TEST_DAEMON_KEYCHAIN_UI";
    if std::env::var_os(CHILD).is_some() {
        disable_daemon_keychain_ui().unwrap();
        assert!(!SecKeychain::user_interaction_allowed().unwrap());
        // The setting must still apply after the helper returns and on workers.
        std::thread::spawn(|| {
            assert!(!SecKeychain::user_interaction_allowed().unwrap());
        })
        .join()
        .unwrap();
        return;
    }
    let original = SecKeychain::user_interaction_allowed().unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "daemon_keychain_ui_is_process_local"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    assert!(child.status.success(), "isolated Keychain UI check failed");
    assert_eq!(SecKeychain::user_interaction_allowed().unwrap(), original);
}

#[cfg(test)]
mod orca_cli_tests {
    use super::*;

    #[test]
    fn orca_peer_flags_only_accept_supported_ids_when_orca_is_enabled() {
        for (peer, _) in orca_onboard::PEERS {
            assert!(Cli::try_parse_from(["999k", "init", "--orca", "--orca-peer", peer]).is_ok());
            assert!(
                Cli::try_parse_from(["999k", "init", "--orca", "--retry-orca-offer", peer]).is_ok()
            );
        }
        for flag in ["--orca-peer", "--retry-orca-offer"] {
            assert!(Cli::try_parse_from(["999k", "init", "--orca", flag, "unknown"]).is_err());
            assert!(Cli::try_parse_from(["999k", "init", flag, "dot"]).is_err());
        }
        assert!(Cli::try_parse_from(["999k", "init", "--orca"]).is_ok());
    }

    #[test]
    fn orca_dot_email_help_keeps_the_hosted_scope() {
        use clap::CommandFactory;
        let mut command = Cli::command();
        let help = command
            .find_subcommand_mut("init")
            .unwrap()
            .render_help()
            .to_string();
        // Wrapping can split sentences, so compare whitespace-normalized text.
        // clap_derive strips one trailing period from an arg's help text.
        let help = help.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(help.contains("Hosted Dot login email. Use an inbox you can open."));
        assert!(help.contains("Defaults to the saved email."));
        assert!(help.contains("A separately configured Dot address ignores this flag"));
    }
}
