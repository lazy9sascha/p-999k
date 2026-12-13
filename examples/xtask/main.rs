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
    "lifecycle::fresh_tests::recovery_loop_manual_wake_survives_interrupted_relay_writes",
    "lifecycle::tests::recovery_loop_connector_rotation_retries_only_the_owned_job",
    "recovery_loop_doctor_preserves_local_work_and_reports_hosted_failures",
    "recovery_loop_mailbox_socket_survives_restart",
    "recovery_loop_changed_binding_skips_reserved_work",
    "recovery_loop_malformed_reservation_fails_closed",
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
            ],
            "recovery_loop_",
            RECOVERY,
        )?;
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
