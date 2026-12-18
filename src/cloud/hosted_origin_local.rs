//! Local custody for a new hosted Unix origin. It never forwards to TCP.
#![allow(dead_code)] // The connector activation path is not exposed yet.
use crate::hosted_origin::UnixOrigin;
use p_999k::{arrival_notify, private_file};
use std::{
    fs::{self, DirBuilder, File},
    io::{self, Read},
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, FileTypeExt, MetadataExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    time::Duration,
};

const CUSTODY: &str = "installation";
const MAC_SOCKET_MAX: usize = 103;

fn failure(message: &'static str) -> io::Error {
    io::Error::other(message)
}

pub(super) fn new_origin() -> io::Result<UnixOrigin> {
    let mut random = [0_u8; 16];
    File::open("/dev/urandom")?.read_exact(&mut random)?;
    use std::fmt::Write;
    let mut value = String::with_capacity(32);
    for byte in random {
        write!(&mut value, "{byte:02x}").map_err(|_| failure("invalid hosted origin"))?;
    }
    UnixOrigin::parse(&value).ok_or_else(|| failure("invalid hosted origin"))
}

/// Keep custody for the full listener lifetime. A second hub cannot unlink its socket.
pub(super) struct OriginListener {
    pub(super) listener: UnixListener,
    dir: PathBuf,
    expected: String,
    _guard: File,
}

pub(super) fn bind_system(
    origin: &UnixOrigin,
    installation: uuid::Uuid,
) -> io::Result<OriginListener> {
    let root = system_root()?;
    let expected = origin.socket_path();
    if root.join(origin.directory_name()).join("hub.sock") != Path::new(&expected) {
        return Err(failure("invalid hosted origin path"));
    }
    bind_in(root, origin, installation)
}

#[cfg(target_os = "macos")]
pub(super) fn attest_system_path(
    origin: &UnixOrigin,
    installation: uuid::Uuid,
) -> io::Result<std::path::PathBuf> {
    use std::path::PathBuf;
    let root = system_root()?;
    let dir = root.join(origin.directory_name());
    verify_custody(&dir, &installation.to_string())?;
    let path = PathBuf::from(origin.socket_path());
    verify_socket(&path)?;
    Ok(path)
}

fn system_root() -> io::Result<&'static Path> {
    let root = Path::new("/private/tmp");
    let state = root.symlink_metadata()?;
    if !state.is_dir()
        || state.uid() != 0
        || state.mode() & 0o1000 == 0
        || root.canonicalize()? != root
    {
        return Err(failure("unsafe system root for hosted origin"));
    }
    Ok(root)
}

pub(crate) async fn diagnose_system(origin: &UnixOrigin, id: uuid::Uuid) -> &'static str {
    match system_root() {
        Ok(root) => diagnose_in(root, origin, id).await,
        Err(err) if err.kind() == io::ErrorKind::NotFound => "custody_missing",
        Err(_) => "custody_invalid",
    }
}

async fn diagnose_in(root: &Path, origin: &UnixOrigin, id: uuid::Uuid) -> &'static str {
    let dir = root.join(origin.directory_name());
    if let Err(err) = verify_custody(&dir, &id.to_string()) {
        return if err.kind() == io::ErrorKind::NotFound {
            "custody_missing"
        } else {
            "custody_invalid"
        };
    }
    let path = dir.join("hub.sock");
    if verify_socket(&path).is_ok()
        && matches!(
            tokio::time::timeout(
                Duration::from_secs(1),
                tokio::net::UnixStream::connect(path)
            )
            .await,
            Ok(Ok(_))
        )
    {
        "ready"
    } else {
        "socket_unavailable"
    }
}

fn verify_directory(dir: &Path) -> io::Result<()> {
    let state = dir.symlink_metadata()?;
    // SAFETY: geteuid has no arguments or preconditions.
    let uid = unsafe { libc::geteuid() };
    if !state.is_dir() || state.uid() != uid || state.mode() & 0o7777 != 0o700 {
        return Err(failure("hosted origin directory is not private"));
    }
    Ok(())
}

fn verify_custody(dir: &Path, expected: &str) -> io::Result<()> {
    verify_directory(dir)?;
    let state = dir.join(CUSTODY).symlink_metadata()?;
    if state.mode() & 0o7777 != 0o600 {
        return Err(failure("invalid hosted custody permissions"));
    }
    let mut existing = String::new();
    private_file::open_private_file(&dir.join(CUSTODY))
        .map_err(|_| failure("hosted origin is not owned by this installation"))?
        .take(37)
        .read_to_string(&mut existing)?;
    if existing != expected {
        return Err(failure("hosted origin is not owned by this installation"));
    }
    Ok(())
}

fn publish_new(from: &Path, to: &Path) -> io::Result<()> {
    use std::ffi::CString;
    let from = CString::new(from.as_os_str().as_bytes())?;
    let to = CString::new(to.as_os_str().as_bytes())?;
    // SAFETY: Paths are NUL-terminated and remain valid for the call.
    #[cfg(target_os = "macos")]
    let result = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
    #[cfg(target_os = "linux")]
    let result = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let result = -1;
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn publish_custody(root: &Path, target: &Path, expected: &str) -> io::Result<()> {
    // Prepare below an independent name. A crash cannot leave an unmarked
    // directory at the reserved socket path, and an existing entry is never replaced.
    let random = new_origin()?;
    let stage = root.join(format!(".p999k-origin-{}", random.nonce()));
    DirBuilder::new().mode(0o700).create(&stage)?;
    let outcome = private_file::replace_private(&stage.join(CUSTODY), expected.as_bytes())
        .and_then(|()| publish_new(&stage, target));
    match outcome {
        // After rename, the old staging pathname is no longer ours.
        Ok(()) => File::open(root)?.sync_all(),
        Err(err) => {
            let _ = fs::remove_file(stage.join(CUSTODY));
            let _ = fs::remove_dir(&stage);
            if err.kind() == io::ErrorKind::AlreadyExists {
                Ok(())
            } else {
                Err(err)
            }
        }
    }
}

pub(crate) fn bind_in(
    root: &Path,
    origin: &UnixOrigin,
    installation: uuid::Uuid,
) -> io::Result<OriginListener> {
    if installation.is_nil() {
        return Err(failure("invalid hosted installation"));
    }
    let dir = root.join(origin.directory_name());
    let path = dir.join("hub.sock");
    if path.as_os_str().as_encoded_bytes().len() > MAC_SOCKET_MAX {
        return Err(failure("hosted origin path exceeds the macOS socket limit"));
    }
    let expected = installation.to_string();
    match dir.symlink_metadata() {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            publish_custody(root, &dir, &expected)?
        }
        Err(err) => return Err(err),
        Ok(_) => {}
    }
    let recover = || -> io::Result<bool> {
        verify_directory(&dir)?;
        match dir.join(CUSTODY).symlink_metadata() {
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                for entry in dir.read_dir()? {
                    if !matches!(
                        entry?.file_name().to_str(),
                        Some("hub.sock" | "socket.lock" | "socket.state")
                    ) {
                        return Err(failure("unexpected entry in hosted origin directory"));
                    }
                }
                verify_stale_socket(&path)?;
                Ok(true)
            }
            Err(err) => Err(err),
            Ok(_) => verify_custody(&dir, &expected).map(|()| false),
        }
    };
    recover()?;
    let guard = arrival_notify::lock_state(&dir.join("socket.state"))
        .map_err(|_| failure("hosted origin is already in use"))?;
    if recover()? {
        private_file::replace_private(&dir.join(CUSTODY), expected.as_bytes())?;
        fs::remove_file(&path)?;
    } else {
        match verify_stale_socket(&path) {
            Ok(()) => fs::remove_file(&path)?,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    let listener = UnixListener::bind(&path)?;
    Ok(OriginListener {
        listener,
        dir,
        expected,
        _guard: guard,
    })
}

fn verify_socket(path: &Path) -> io::Result<()> {
    let state = path.symlink_metadata()?;
    // SAFETY: geteuid has no arguments or preconditions.
    if !state.file_type().is_socket()
        || state.uid() != unsafe { libc::geteuid() }
        || state.nlink() != 1
    {
        return Err(failure("unexpected file at hosted origin"));
    }
    Ok(())
}

fn verify_stale_socket(path: &Path) -> io::Result<()> {
    verify_socket(path)?;
    match UnixStream::connect(path) {
        Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => Ok(()),
        _ => Err(failure("hosted origin socket is already in use")),
    }
}

impl OriginListener {
    pub(crate) fn refresh_custody(&self) -> io::Result<()> {
        verify_directory(&self.dir)?;
        let path = self.dir.join(CUSTODY);
        match path.symlink_metadata() {
            Ok(state) => {
                verify_custody(&self.dir, &self.expected)?;
                if state.modified()?.elapsed().unwrap_or_default() < Duration::from_secs(3600) {
                    return Ok(());
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
        private_file::replace_private(&path, self.expected.as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn fixture() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("po")
            .tempdir_in("/tmp")
            .unwrap()
    }

    #[tokio::test]
    async fn diagnoses_listener_and_marker_independently() {
        let root = fixture();
        let origin = new_origin().unwrap();
        let id = uuid::Uuid::new_v4();
        let holder = bind_in(root.path(), &origin, id).unwrap();
        let marker = holder.dir.join(CUSTODY);
        let diagnose = || diagnose_in(root.path(), &origin, id);
        assert_eq!(diagnose().await, "ready");
        fs::remove_file(&marker).unwrap();
        assert_eq!(diagnose().await, "custody_missing");
        assert!(!marker.exists());
        private_file::replace_private(&marker, uuid::Uuid::new_v4().to_string().as_bytes())
            .unwrap();
        assert_eq!(diagnose().await, "custody_invalid");
        private_file::replace_private(&marker, id.to_string().as_bytes()).unwrap();
        drop(holder);
        assert_eq!(diagnose().await, "socket_unavailable");
    }

    #[test]
    fn recovers_after_tmp_cleanup() {
        let root = fixture();
        let origin = new_origin().unwrap();
        let id = uuid::Uuid::new_v4();
        let holder = bind_in(root.path(), &origin, id).unwrap();
        let dir = holder.dir.clone();
        let marker = dir.join(CUSTODY);
        drop(holder);
        fs::remove_file(&marker).unwrap();
        fs::remove_file(dir.join("socket.lock")).unwrap();
        fs::write(dir.join("unrelated"), []).unwrap();
        assert!(bind_in(root.path(), &origin, id).is_err());
        fs::remove_file(dir.join("unrelated")).unwrap();
        let holder = bind_in(root.path(), &origin, id).unwrap();
        assert_eq!(fs::read_to_string(&marker).unwrap(), id.to_string());
        assert_eq!(marker.metadata().unwrap().mode() & 0o777, 0o600);
        UnixStream::connect(dir.join("hub.sock")).unwrap();
        holder.listener.accept().unwrap();
        fs::remove_file(&marker).unwrap();
        holder.refresh_custody().unwrap();
        verify_custody(&dir, &id.to_string()).unwrap();
        File::open(&marker)
            .unwrap()
            .set_modified(std::time::SystemTime::UNIX_EPOCH)
            .unwrap();
        holder.refresh_custody().unwrap();
        assert!(
            marker
                .metadata()
                .unwrap()
                .modified()
                .unwrap()
                .elapsed()
                .unwrap()
                < Duration::from_secs(3600)
        );
        let other = uuid::Uuid::new_v4().to_string();
        private_file::replace_private(&marker, other.as_bytes()).unwrap();
        assert!(holder.refresh_custody().is_err());
        drop(holder);
        assert!(bind_in(root.path(), &origin, id).is_err());
        assert_eq!(fs::read_to_string(&marker).unwrap(), other);
    }

    #[test]
    fn restart_recreates_only_its_stale_socket_without_tcp_fallback() {
        let root = fixture();
        let origin = new_origin().unwrap();
        assert!(origin != new_origin().unwrap());
        let id = uuid::Uuid::new_v4();
        let dir = root.path().join(origin.directory_name());
        let path = dir.join("hub.sock");
        let holder = bind_in(root.path(), &origin, id).unwrap();
        assert_eq!(dir.symlink_metadata().unwrap().mode() & 0o777, 0o700);
        let peer = UnixStream::connect(&path).unwrap();
        assert!(holder.listener.accept().is_ok());
        drop(peer);
        assert!(bind_in(root.path(), &origin, id).is_err());
        drop(holder);
        assert_eq!(
            UnixStream::connect(&path).err().unwrap().kind(),
            io::ErrorKind::ConnectionRefused
        );
        let holder = bind_in(root.path(), &origin, id).unwrap();
        assert!(UnixStream::connect(&path).is_ok());
        drop(holder);
        assert!(bind_in(root.path(), &origin, uuid::Uuid::new_v4()).is_err());
        fs::remove_dir_all(&dir).unwrap();
        assert!(bind_in(root.path(), &origin, id).is_ok());
    }

    #[test]
    fn refuses_foreign_dirs_and_socket_symlinks_without_removing_them() {
        let root = fixture();
        let origin = new_origin().unwrap();
        let id = uuid::Uuid::new_v4();
        let dir = root.path().join(origin.directory_name());
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(bind_in(root.path(), &origin, id).is_err());
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(bind_in(root.path(), &origin, id).is_err());
        fs::remove_dir(&dir).unwrap();
        let listener = bind_in(root.path(), &origin, id).unwrap();
        drop(listener);
        let path = dir.join("hub.sock");
        fs::remove_file(&path).unwrap();
        let foreign = root.path().join("keep");
        fs::write(&foreign, "unrelated").unwrap();
        symlink(&foreign, &path).unwrap();
        assert!(bind_in(root.path(), &origin, id).is_err());
        assert!(path.symlink_metadata().unwrap().file_type().is_symlink());
        assert_eq!(fs::read(&foreign).unwrap(), b"unrelated");
    }

    #[test]
    fn cut_before_publication_keeps_reserved_name_available() {
        let root = fixture();
        let origin = new_origin().unwrap();
        let id = uuid::Uuid::new_v4();
        let stage = root.path().join(".p999k-origin-mock-crash");
        fs::create_dir(&stage).unwrap(); // Process died before writing the marker.
        let target = root.path().join(origin.directory_name());
        assert!(!target.exists());
        let holder = bind_in(root.path(), &origin, id).unwrap();
        assert!(stage.is_dir());
        assert!(
            holder
                .listener
                .local_addr()
                .unwrap()
                .as_pathname()
                .is_some()
        );
    }

    #[test]
    fn nonce_path_fits_darwin_without_username_or_hub_home() {
        let origin = new_origin().unwrap();
        let path = origin.socket_path();
        assert!(path.starts_with("/private/tmp/p999k-"));
        assert!(path.ends_with("/hub.sock"));
        assert!(path.len() <= MAC_SOCKET_MAX);
        let legacy = origin.legacy().socket_path();
        assert!(legacy.starts_with("/private/tmp/pmq-"));
        assert!(legacy.len() <= MAC_SOCKET_MAX);
        let _api_checked_without_touching_system_path = bind_system;
    }

    #[tokio::test]
    async fn a_saved_unix_v1_descriptor_keeps_the_pmq_directory_and_unix_v2_uses_the_new_one() {
        use crate::hosted_registration::OriginDescriptor;
        let root = fixture();
        let id = uuid::Uuid::new_v4();
        let nonce = new_origin().unwrap().nonce().to_owned();
        let descriptor = |kind: &str| -> OriginDescriptor {
            serde_json::from_value(serde_json::json!({
                "kind": kind, "nonce": nonce, "hub_port": 54843, "mcp_paths": ["/dot/mcp"]
            }))
            .unwrap()
        };
        for (kind, prefix) in [("unix_v1", "pmq-"), ("unix_v2", "p999k-")] {
            let origin = descriptor(kind).origin().unwrap();
            // Remote ingress and local custody name the same path.
            assert_eq!(
                origin.socket_path(),
                format!("/private/tmp/{prefix}{nonce}/hub.sock")
            );
            let holder = bind_in(root.path(), &origin, id).unwrap();
            let socket = root
                .path()
                .join(format!("{prefix}{nonce}"))
                .join("hub.sock");
            assert_eq!(
                holder.listener.local_addr().unwrap().as_pathname(),
                Some(socket.as_path())
            );
            assert_eq!(diagnose_in(root.path(), &origin, id).await, "ready");
            drop(holder);
            fs::remove_dir_all(socket.parent().unwrap()).unwrap();
        }
        // An unknown kind never selects a directory.
        assert!(descriptor("unix_v3").origin().is_err());
    }

    #[test]
    fn a_pmq_directory_is_not_taken_over_by_the_new_layout() {
        let root = fixture();
        let id = uuid::Uuid::new_v4();
        let origin = new_origin().unwrap();
        let legacy = origin.legacy();
        let holder = bind_in(root.path(), &legacy, id).unwrap();
        // The same nonce in the new layout is a different, empty location.
        let other = uuid::Uuid::new_v4();
        let current = bind_in(root.path(), &origin, other).unwrap();
        assert_ne!(
            holder.listener.local_addr().unwrap().as_pathname(),
            current.listener.local_addr().unwrap().as_pathname()
        );
        drop(current);
        drop(holder);
        // Another installation still cannot claim the saved pmq- directory.
        assert!(bind_in(root.path(), &legacy, uuid::Uuid::new_v4()).is_err());
    }
}
