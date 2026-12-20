use clap::{Parser, Subcommand};
use std::{env, io, num::NonZeroUsize, process::Command};

#[derive(Parser)]
#[command(name = "cargo xtask", bin_name = "cargo xtask")]
struct Cli {
    #[command(subcommand)]
    task: Task,
}

#[derive(Subcommand)]
enum Task {
    /// Run formatting, lint, build, test and recovery checks.
    Verify,
    /// Repeat isolated recovery checks and stop on the first failure.
    Recovery {
        #[arg(long, default_value = "2")]
        rounds: NonZeroUsize,
    },
    /// Check local onboarding with synthetic fixtures and the Orca plugin.
    Onboarding,
}

const RECOVERY: &[&str] = &[
    "recovery_loop_relay_wait_refuses_an_invalid_linked_reply",
    "recovery_loop_relay_wait_never_picks_among_several_linked_replies",
    "lifecycle::fresh_tests::recovery_loop_manual_wake_survives_interrupted_relay_writes",
    "lifecycle::tests::recovery_loop_connector_rotation_retries_only_the_owned_job",
    "recovery_loop_doctor_preserves_local_work_and_reports_hosted_failures",
    "recovery_loop_mailbox_socket_survives_restart",
    "recovery_loop_changed_binding_skips_reserved_work",
    "recovery_loop_malformed_reservation_fails_closed",
    "cloud_transport::providers::tests::recovery_loop_tunnel_preflight_follows_the_home_spelling",
    "migrate_names::tests::recovery_loop_a_migration_holds_every_lock_or_stops",
    "migrate_names::tests::recovery_loop_a_migration_reads_the_whole_relay_journal",
    "migrate_names::tests::recovery_loop_a_migration_rewrites_only_the_json_files_of_999k",
    "migrate_names::tests::recovery_loop_unfinished_migration_closes_the_added_mailbox_queue",
    "cloud_service::tests::recovery_loop_service_refuses_unsafe_tunnel_files_before_ssh",
    "recovery_loop_filtered_wait_resumes_in_a_new_session_for_deferred_senders",
];

// Unit and integration cases share the `async_relay::` filter.
const RELAY_RECOVERY: &[&str] = &[
    "async_relay::identical_direct_and_relay_requests_stay_separate_and_only_the_relay_is_answered",
    "async_relay::a_journal_entry_without_a_sender_finishes_only_as_codex_cloud",
    "async_relay::a_codex_cloud_connector_cannot_relay_a_new_question",
    "async_relay::a_question_that_codex_cloud_already_sent_is_not_sent_by_the_relay",
    "async_relay::tests::a_new_entry_records_the_relay_sender_and_the_receipt_reports_it",
    "async_relay::tests::a_ready_receipt_takes_the_responder_from_the_reply",
    "async_relay::tests::a_legacy_entry_finishes_as_codex_cloud_and_is_never_resent",
    "async_relay::tests::an_unconfirmed_legacy_intent_is_refused_and_never_sent",
    "async_relay::tests::interrupted_intent_resends_the_same_key_and_recovers_the_original",
    "async_relay::tests::restart_at_each_boundary_never_replays_an_external_effect",
    "async_relay::tests::a_failed_reply_goes_to_review_and_never_replays",
    "async_relay::tests::old_uncertain_entry_needs_owner_rearm_and_closed_chat_stays_pending",
    "async_relay::tests::sweep_sends_duplicate_statuses_to_review",
    "async_relay::tests::a_lock_contended_question_is_skipped_until_its_holder_finishes",
    "async_relay::tests::same_question_id_is_rejected_across_peer_scopes_before_send",
    "async_relay::tests::complete_fails_closed_on_identity_scope_phase_and_missing_work",
    "async_relay::an_arrival_between_reads_cannot_hide_a_duplicate_reply",
    "async_relay::a_large_run_window_confirms_once_after_an_over_limit_read",
    "async_relay::duplicate_exact_statuses_require_review",
    "async_relay::closed_chat_gets_no_wake_and_lost_result_requires_review",
    "async_relay::malformed_wake_receipt_is_not_accepted",
    "async_relay::refused_wake_stops_after_three_attempts_and_rearm_recovers",
    "async_relay::refused_or_slow_reply_goes_to_review_and_rearm_reposts_once",
    "async_relay::completion_is_once_only_even_if_invoked_twice",
    "async_relay::completion_fails_closed_on_wrong_or_missing_identity",
    "async_relay::tool_session_completes_once_from_the_saved_bot_chat",
    "async_relay::tool_session_rejects_conflicts_and_recovers_before_claim",
    "async_relay::pending_and_legacy_accept_never_post_before_the_linked_answer",
    "async_relay::legacy_accept_checks_tool_session_without_posting",
    "async_relay::a_new_linked_answer_can_match_the_old_notice",
    "async_relay::historical_receipt_cannot_prove_an_identical_answer",
    "async_relay::legacy_receipt_phases_still_deliver_distinct_answers_once",
    "async_relay::tests::an_interrupted_or_rearmed_acceptance_is_never_posted_again",
];

const RELAY_VERIFICATION: &[&str] = &[
    "orca_mail::tests::caller_receipt_requires_named_unambiguous_fields",
    "orca_mail::tests::a_shifted_or_incomplete_full_window_confirms_nothing",
    "orca_mail::tests::delivered_narrows_by_preview_fields_and_verifies_exact_full_rows",
    "orca_mail::tests::large_selected_windows_confirm_within_a_row_sized_bound",
];

fn main() -> io::Result<()> {
    env::set_current_dir(env!("CARGO_MANIFEST_DIR"))?;
    match Cli::parse().task {
        Task::Verify => {
            run("cargo", &["fmt", "--all", "--", "--check"])?;
            run(
                "cargo",
                &[
                    "clippy",
                    "--all-targets",
                    "--locked",
                    "--",
                    "-D",
                    "warnings",
                ],
            )?;
            run("cargo", &["build", "--locked", "--release"])?;
            run("cargo", &["test", "--locked", "--", "--test-threads=1"])?;
            run("cargo", &["test", "--locked", "--example", "xtask"])?;
            recovery(2)
        }
        Task::Recovery { rounds } => recovery(rounds.get()),
        Task::Onboarding => onboarding(),
    }
}

fn run(program: &str, args: &[&str]) -> io::Result<()> {
    println!("+ {program} {}", args.join(" "));
    let status = Command::new(program).args(args).status()?;
    if !status.success() {
        return Err(io::Error::other(format!("{program} failed ({status})")));
    }
    Ok(())
}

fn check(program: &str, args: &[&str], required: &[impl AsRef<str>]) -> io::Result<()> {
    println!("+ {program} {}", args.join(" "));
    let output = Command::new(program)
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("PYTHONOPTIMIZE")
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    print!("{stdout}");
    eprint!("{stderr}");
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "{program} failed ({})",
            output.status
        )));
    }
    for expected in required {
        let expected = expected.as_ref();
        if !stdout
            .lines()
            .chain(stderr.lines())
            .any(|line| line == expected)
        {
            return Err(io::Error::other(format!(
                "Missing passing case: {expected}"
            )));
        }
    }
    Ok(())
}

fn rust_tests(targets: &[&str], filter: &str, names: &[&str]) -> io::Result<()> {
    let mut args = vec!["test", "--locked", "--color", "never"];
    args.extend_from_slice(targets);
    args.extend([
        filter,
        "--",
        "--test-threads=1",
        "--format",
        "pretty",
        "--color",
        "never",
    ]);
    if names == [filter] {
        args.push("--exact");
    }
    let lines: Vec<_> = names
        .iter()
        .map(|name| format!("test {name} ... ok"))
        .collect();
    check("cargo", &args, &lines)
}

// unittest still exits successfully when a subtest is skipped.
const CATALOG_PASS: &[&str] = &["Catalog recovery loop passed", "OK"];

fn recovery(rounds: usize) -> io::Result<()> {
    let python = env::var("PYTHON").unwrap_or_else(|_| {
        if Command::new("python3.12").arg("--version").output().is_ok() {
            "python3.12".into()
        } else {
            "python3".into()
        }
    });
    for i in 1..=rounds {
        println!("Recovery round {i}/{rounds}");
        rust_tests(
            &[
                "--bin",
                "999k",
                "--test",
                "doctor_cli",
                "--test",
                "receiver_api",
                "--test",
                "runtime_mailboxes",
                "--test",
                "profile_registry",
                "--test",
                "relay_wait_cli",
            ],
            "recovery_loop_",
            RECOVERY,
        )?;
        rust_tests(
            &["--bin", "999k", "--test", "codex_events_http"],
            "async_relay::",
            RELAY_RECOVERY,
        )?;
        rust_tests(&["--bin", "999k"], "orca_mail::tests::", RELAY_VERIFICATION)?;
        for name in [
            "lifecycle::fresh_tests::orca_fresh_home_separates_project_cli_and_relay_principals",
            "lifecycle::fresh_tests::orca_existing_home_gets_senders_only_by_explicit_init",
            "lifecycle::fresh_tests::orca_resumes_an_unfinished_single_sender_first_install",
            "codex_mcp::tests::client_accounts_wait_only_for_the_committed_answer",
            "ask::tests::legacy_send_survives_mailbox_replacement",
            "ask::tests::legacy_send_without_catalog",
        ] {
            rust_tests(&["--bin", "999k"], name, &[name])?;
        }
        rust_tests(
            &["--test", "codex_events_http"],
            "ask::a_",
            &[
                "ask::a_missing_project_cli_credential_never_borrows_codex_cloud",
                "ask::a_codex_cloud_original_is_not_resumed_or_answered_as_project_cli",
                "ask::a_codex_cloud_request_is_not_sent_again_under_project_cli",
                "ask::a_later_codex_cloud_row_does_not_block_a_project_cli_retry",
            ],
        )?;
        let transport = "sender_mailboxes_answer_on_the_private_socket_only";
        rust_tests(&["--test", "profile_registry"], transport, &[transport])?;
        check(
            &python,
            &[
                "-B",
                ".github/scripts/test_review_gate.py",
                "PublishTest.test_recovery_loop_catalog_checks_pin_tree_and_content",
            ],
            CATALOG_PASS,
        )?;
        check(
            &python,
            &["-B", "tests/release_install.py"],
            &["Installer recovery loop passed"],
        )?;
    }
    Ok(())
}

fn onboarding() -> io::Result<()> {
    for (bin, name) in [
        (
            "999k-registration",
            "hosted_cloudflare::tests::approved_reservation_attaches_peers_to_the_same_owned_tunnel",
        ),
        (
            "999k",
            "hosted_enrollment::tests::selectable_enrollment_reuses_saved_origin_and_rejects_extra_routes",
        ),
        (
            "999k",
            "lifecycle::fresh_tests::orca_bootstraps_after_address_only_reservation",
        ),
        (
            "999k",
            "orca_onboard::remote::tests::probe_requires_anonymous_denial_and_authenticated_selected_tools",
        ),
    ] {
        rust_tests(&["--bin", bin], name, &[name])?;
    }
    run("orca", &["plugin", "test", "plugins/p-999k"])?;
    println!(
        "Local onboarding checks passed. Live provider, peer pairing, and project reply checks are separate."
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn require_success_and_every_expected_line() {
        for script in ["exit 0", "echo ignored", "echo ok; exit 1", "echo okay"] {
            assert!(check("sh", &["-c", script], &["ok"]).is_err());
        }
        assert!(check("sh", &["-c", "echo ok"], &["ok", "second"]).is_err());
        check("sh", &["-c", "echo ok; echo second >&2"], &["ok", "second"]).unwrap();
    }

    #[test]
    fn reject_skipped_catalog_subtests() {
        let script = "echo 'Catalog recovery loop passed'; echo 'OK (skipped=1)' >&2";
        assert!(check("sh", &["-c", script], CATALOG_PASS).is_err());
    }

    #[test]
    fn reject_empty_rounds() {
        assert!(Cli::try_parse_from(["xtask", "recovery", "--rounds", "0"]).is_err());
    }
}
