use super::{DIRECTORY, RELAY_CONFIG, RELAY_STATE, Registry, absent, error};
use crate::{
    lifecycle_service::{
        HOSTED_LABEL, HUB_LABEL, LaunchControl, RELAY_LABEL, ensure_plist, verify_plist,
    },
    mailbox_startup::{QUEUE, file},
};
use p_999k::old_names;
use std::{
    io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub(super) struct Jobs<'a> {
    pub(super) service: &'a dyn LaunchControl,
    pub(super) directory: &'a Path,
    pub(super) executable: &'a Path,
    pub(super) installation: Option<&'a InstallPaths>,
}

pub(super) struct Job {
    pub(super) label: &'static str,
    pub(super) args: Vec<String>,
    pub(super) path: PathBuf,
    pub(super) loaded: bool,
    pub(super) exists: bool,
}

impl Job {
    fn inspect(jobs: &Jobs<'_>, label: &'static str, mut args: Vec<String>) -> io::Result<Self> {
        let exe = jobs
            .executable
            .to_str()
            .filter(|_| jobs.executable.is_absolute())
            .ok_or_else(|| error("lifecycle executable must be an absolute path"))?;
        args.insert(0, exe.into());
        let path = jobs.directory.join(format!("{label}.plist"));
        let exists = verify_plist(jobs.directory, label, &args)?.is_some();
        let loaded = jobs.service.loaded(label, &path)?;
        if loaded && !exists {
            return Err(error("launchd label is already occupied"));
        }
        // One login runs one hub. A job under the other spelling belongs to another home.
        if let Some(twin) = old_names::twin_label(label) {
            let other = jobs.directory.join(format!("{twin}.plist"));
            if !absent(&other)? || jobs.service.loaded(twin, &other)? {
                return Err(error(
                    "another 999K home in this login already uses this service",
                ));
            }
        }
        Ok(Self {
            label,
            args,
            path,
            loaded,
            exists,
        })
    }

    pub(super) fn start(&self, jobs: &Jobs<'_>) -> io::Result<()> {
        let (path, _) = ensure_plist(jobs.directory, self.label, &self.args)?;
        jobs.service.bootstrap(&path)
    }
}

fn path_arg(path: &Path) -> io::Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| error("lifecycle path must be UTF-8"))
}

pub(super) fn hosted_job(jobs: &Jobs<'_>, home: &Path) -> io::Result<Job> {
    Job::inspect(
        jobs,
        old_names::label(home, HOSTED_LABEL),
        vec![
            "serve-hosted-connector".into(),
            "--home".into(),
            path_arg(home)?,
        ],
    )
}

pub(super) fn managed_hub_job(jobs: &Jobs<'_>, home: &Path) -> io::Result<Job> {
    Job::inspect(
        jobs,
        old_names::label(home, HUB_LABEL),
        vec!["serve-managed".into(), "--home".into(), path_arg(home)?],
    )
}

pub(super) fn schedule_jobs(
    jobs: &Jobs<'_>,
    home: &Path,
    state: &Registry,
    hosted_relay: bool,
) -> io::Result<(Job, Option<Job>)> {
    let dir = file(home, DIRECTORY);
    let hub = Job::inspect(
        jobs,
        old_names::label(home, HUB_LABEL),
        vec!["serve-managed".into(), "--home".into(), path_arg(home)?],
    )?;
    let relay_label = old_names::label(home, RELAY_LABEL);
    let relay_path = jobs.directory.join(format!("{relay_label}.plist"));
    let enrollment = home.join(crate::hosted_enrollment::FILE);
    let provider = if let Some(command) = &state.relay_command {
        Some(("--command", command))
    } else if hosted_relay || (!absent(&relay_path)? && !absent(&dir.join(RELAY_CONFIG))?) {
        // After the last opt-out, the empty target map can outlive a failed
        // bootout. Job::inspect still requires this home's exact relay arguments.
        Some(("--hosted-enrollment", &enrollment))
    } else {
        None
    };
    let relay = if let Some((flag, command)) = provider {
        Some(Job::inspect(
            jobs,
            relay_label,
            vec![
                "notify-arrivals".into(),
                "--queue".into(),
                path_arg(&file(home, QUEUE))?,
                "--registration".into(),
                path_arg(&state.registration)?,
                "--state".into(),
                path_arg(&dir.join(RELAY_STATE))?,
                flag.into(),
                path_arg(command)?,
                "--config".into(),
                path_arg(&dir.join(RELAY_CONFIG))?,
                "--interval-secs".into(),
                "5".into(),
            ],
        )?)
    } else {
        if !absent(&relay_path)? || jobs.service.loaded(relay_label, &relay_path)? {
            return Err(error(
                "unmanaged relay conflicts with the requested lifecycle",
            ));
        }
        None
    };
    Ok((hub, relay))
}

pub(super) struct InstallPaths {
    pub(super) home: PathBuf,
    pub(super) temporary: Vec<PathBuf>,
}

impl InstallPaths {
    pub(super) fn require_executable(&self, path: &Path) -> io::Result<PathBuf> {
        let invalid = || {
            error(
                "managed launchd requires a durable installed executable outside temporary, build, and Git checkout directories",
            )
        };
        let executable = path.canonicalize()?;
        let locations =
            std::iter::once(executable.as_path()).chain((path != executable).then_some(path));
        let metadata = executable.symlink_metadata()?;
        // SAFETY: geteuid has no arguments or preconditions.
        let uid = unsafe { libc::geteuid() };
        if !metadata.is_file()
            || metadata.mode() & 0o111 == 0
            || metadata.mode() & 0o022 != 0
            || !matches!(metadata.uid(), 0) && metadata.uid() != uid
            || locations
                .clone()
                .any(|location| self.temporary.iter().any(|root| location.starts_with(root)))
        {
            return Err(invalid());
        }

        // A packaged install can sit underneath a package manager's own Git tree.
        // Recognize the install receipt in the physical package prefix only.
        let package = executable
            .parent()
            .filter(|bin| bin.file_name().is_some_and(|name| name == "bin"))
            .and_then(Path::parent)
            .filter(|dir| {
                dir.join("INSTALL_RECEIPT.json")
                    .symlink_metadata()
                    .is_ok_and(|receipt| {
                        receipt.is_file()
                            && receipt.uid() == metadata.uid()
                            && receipt.mode() & 0o022 == 0
                    })
            });
        // Check the configured spelling too. launchd could otherwise retain a
        // temporary alias to an executable that is physically installed.
        for directory in locations.flat_map(|location| location.ancestors().skip(1)) {
            if directory
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    let name = name.to_ascii_lowercase();
                    matches!(name.as_str(), "temp" | "scratch" | "temporaryitems")
                        || (name == "tmp" && directory.starts_with(&self.home))
                        || name.starts_with("scratch-")
                })
                || directory.join(".fingerprint").is_dir()
                || (directory
                    .file_name()
                    .is_some_and(|name| name == "debug" || name == "release")
                    && directory
                        .parent()
                        .and_then(Path::file_name)
                        .is_some_and(|name| name == "target"))
            {
                return Err(invalid());
            }
            if absent(&directory.join(".git"))?
                || package
                    .is_some_and(|prefix| prefix != directory && prefix.starts_with(directory))
            {
                continue;
            }
            if !directory.join("Cargo.toml").is_file()
                && (directory == self.home
                    || directory.canonicalize().ok().as_deref() == Some(self.home.as_path()))
            {
                continue;
            }
            return Err(invalid());
        }
        Ok(executable)
    }
}

pub(super) fn system_jobs() -> io::Result<(PathBuf, PathBuf, InstallPaths)> {
    system_jobs_for(&std::env::current_exe()?)
}

pub(super) fn system_jobs_for(binary: &Path) -> io::Result<(PathBuf, PathBuf, InstallPaths)> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| error("absolute user home is unavailable"))?
        .canonicalize()?;
    let directory = home.join("Library/LaunchAgents");
    let installation = InstallPaths {
        home,
        temporary: ["/tmp", "/var/tmp", "/var/folders", "/dev/shm"]
            .into_iter()
            .map(PathBuf::from)
            .chain([std::env::temp_dir()])
            .flat_map(|root| [root.canonicalize().ok(), Some(root)].into_iter().flatten())
            .filter(|root| root.is_absolute())
            .collect(),
    };
    let executable = installation.require_executable(binary)?;
    Ok((directory, executable, installation))
}
