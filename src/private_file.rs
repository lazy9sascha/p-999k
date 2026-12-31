//! Shared owner-private descriptor checks.
use std::{fs::OpenOptions, path::Path};
type Fault = (u16, &'static str);

/// Bound the allocation before parsing private policy, registration, and profile JSON.
pub const MAX_PRIVATE_CONFIG_BYTES: u64 = 16 * 1024;

/// The directory entry that passed [`check_private_file_without_open`].
#[derive(Clone, Copy, Debug)]
pub struct CheckedFile {
    pub dev: u64,
    pub ino: u64,
    pub len: u64,
}

#[cfg(unix)]
const FAULT: Fault = (503, "auth_unavailable");

/// The verified parent directory of a private file, and the name of the file in it.
#[cfg(unix)]
struct PrivateEntry {
    directory: std::fs::File,
    name: std::ffi::CString,
    uid: u32,
}

#[cfg(unix)]
fn private_entry(path: &Path) -> Result<PrivateEntry, Fault> {
    use std::os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
    };
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = path.file_name().ok_or(FAULT)?;
    let name = std::ffi::CString::new(name.as_bytes()).map_err(|_| FAULT)?;
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(parent)
        .map_err(|_| FAULT)?;
    let metadata = directory.metadata().map_err(|_| FAULT)?;
    // SAFETY: geteuid has no pointer arguments or preconditions.
    let uid = unsafe { libc::geteuid() };
    if !metadata.is_dir() || metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err(FAULT);
    }
    Ok(PrivateEntry {
        directory,
        name,
        uid,
    })
}

/// Do not use this for a SQLite file that the process can have open. The close of the returned
/// file releases all SQLite locks of the process on it. Use [`check_private_file_without_open`].
#[cfg(unix)]
pub fn open_private_file(path: &Path) -> Result<std::fs::File, Fault> {
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::fs::MetadataExt;
    let entry = private_entry(path)?;
    // SAFETY: the directory descriptor is live and name is a valid NUL-terminated component.
    let descriptor = unsafe {
        libc::openat(
            entry.directory.as_raw_fd(),
            entry.name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if descriptor < 0 {
        return Err(FAULT);
    }
    // SAFETY: openat returned a new descriptor owned exclusively by this File.
    let file = unsafe { std::fs::File::from_raw_fd(descriptor) };
    let metadata = file.metadata().map_err(|_| FAULT)?;
    if !metadata.is_file()
        || metadata.uid() != entry.uid
        || metadata.nlink() != 1
        || metadata.mode() & 0o077 != 0
    {
        return Err(FAULT);
    }
    Ok(file)
}

/// The conditions and the fault of [`open_private_file`], without a descriptor of the file.
/// Use it for the queue: the close of any descriptor of a file releases all POSIX locks that the
/// process holds on it, and SQLite uses these locks.
#[cfg(unix)]
pub fn check_private_file_without_open(path: &Path) -> Result<CheckedFile, Fault> {
    use std::os::fd::AsRawFd;
    let entry = private_entry(path)?;
    let mut found = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: the directory descriptor is live, name is a valid NUL-terminated component, and
    // found has room for one stat.
    let result = unsafe {
        libc::fstatat(
            entry.directory.as_raw_fd(),
            entry.name.as_ptr(),
            found.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if result != 0 {
        return Err(FAULT);
    }
    // SAFETY: a successful fstatat initialized the whole value.
    let found = unsafe { found.assume_init() };
    if found.st_mode & libc::S_IFMT != libc::S_IFREG
        || found.st_uid != entry.uid
        || found.st_nlink != 1
        || found.st_mode & 0o077 != 0
    {
        return Err(FAULT);
    }
    // The mode does not show each refusal. An ACL can also refuse the read that an open needs.
    // SAFETY: the directory descriptor is live and name is a valid NUL-terminated component.
    let readable = unsafe {
        libc::faccessat(
            entry.directory.as_raw_fd(),
            entry.name.as_ptr(),
            libc::R_OK,
            libc::AT_EACCESS,
        )
    };
    if readable != 0 {
        return Err(FAULT);
    }
    // The integer types differ by platform. The casts are those of `MetadataExt`.
    #[allow(clippy::unnecessary_cast)]
    Ok(CheckedFile {
        dev: found.st_dev as u64,
        ino: found.st_ino as u64,
        len: found.st_size as u64,
    })
}

#[cfg(not(unix))]
pub fn open_private_file(_path: &Path) -> Result<std::fs::File, Fault> {
    // No permissive fallback where owner-private descriptor checks are unavailable.
    Err((503, "auth_unavailable"))
}

#[cfg(not(unix))]
pub fn check_private_file_without_open(_path: &Path) -> Result<CheckedFile, Fault> {
    Err((503, "auth_unavailable"))
}

/// Why [`open_sqlite_header`] gave no header.
pub(crate) enum HeaderFault {
    NotPrivate,
    Open(rusqlite::Error),
    Read,
}

/// The first `N` bytes of a private SQLite file, and the read-only connection that read them.
///
/// A plain descriptor would not do, because its close releases the SQLite locks of the whole
/// process. SQLite keeps its own file open while the process holds such a lock. The connection has
/// run no statement, so it made no journal file. A caller checks the header before its first one.
pub(crate) fn open_sqlite_header<const N: usize>(
    path: &Path,
) -> Result<(rusqlite::Connection, [u8; N]), HeaderFault> {
    use rusqlite::{Connection, OpenFlags, ffi};
    let checked = check_private_file_without_open(path).map_err(|_| HeaderFault::NotPrivate)?;
    // macOS can report /var rather than /private/var in absolute paths. Normalize only the
    // ancestors, so SQLite still refuses a final symlink.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let resolved = parent
        .canonicalize()
        .map_err(|_| HeaderFault::NotPrivate)?
        .join(path.file_name().ok_or(HeaderFault::NotPrivate)?);
    let connection = Connection::open_with_flags(
        resolved,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(HeaderFault::Open)?;
    let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
    // SAFETY: the handle is live, the schema name is NUL-terminated, and this operation writes one
    // sqlite3_file pointer to the argument.
    let result = unsafe {
        ffi::sqlite3_file_control(
            connection.handle(),
            c"main".as_ptr(),
            ffi::SQLITE_FCNTL_FILE_POINTER,
            (&raw mut file).cast(),
        )
    };
    if result != ffi::SQLITE_OK || file.is_null() {
        return Err(HeaderFault::Read);
    }
    // SAFETY: SQLite owns the file object while the connection is open. Its method table is
    // static, or null for a file that is not open.
    let read = unsafe { (*file).pMethods.as_ref() }
        .and_then(|methods| methods.xRead)
        .ok_or(HeaderFault::Read)?;
    let mut header = [0; N];
    // SAFETY: file is the open main database of this connection, which no other thread has, and
    // header has room for N bytes.
    let result = unsafe { read(file, header.as_mut_ptr().cast(), N as libc::c_int, 0) };
    // A file that is shorter than N gives SQLITE_IOERR_SHORT_READ.
    if result != ffi::SQLITE_OK {
        return Err(HeaderFault::Read);
    }
    // SQLite opened the name after the check. Refuse a header of a file that replaced it.
    let current = check_private_file_without_open(path).map_err(|_| HeaderFault::NotPrivate)?;
    if (current.dev, current.ino) != (checked.dev, checked.ino) {
        return Err(HeaderFault::NotPrivate);
    }
    Ok((connection, header))
}

/// Replace through an exclusively created 0600 sibling, then sync the directory.
/// The caller must supply a trusted, stable parent directory.
/// A directory-sync error can occur after replacement; it does not undo the rename.
pub fn replace_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let directory = std::fs::File::open(parent)?;
    let temp = parent.join(format!(".p999k-{}.tmp", uuid::Uuid::new_v4()));
    // Never truncate or follow an existing entry, even if a name collides.
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&temp)?;
    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&temp, path)
    })();
    // Clean only before a successful rename. Afterwards this name is no longer ours.
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result?;
    directory.sync_all()
}

/// Give a finished file its final name, only if that name is free. There is one directory
/// entry at every moment, so a crash cannot leave two links to one file.
pub fn publish_new(staged: &Path, target: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    return rename_with(staged, target, libc::RENAME_EXCL);
    #[cfg(target_os = "linux")]
    return rename_with(staged, target, libc::RENAME_NOREPLACE);
}

/// Swap two directory entries in one file-system operation.
pub fn exchange(left: &Path, right: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    return rename_with(left, right, libc::RENAME_SWAP);
    #[cfg(target_os = "linux")]
    return rename_with(left, right, libc::RENAME_EXCHANGE);
}

fn rename_with(from: &Path, to: &Path, flags: libc::c_uint) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let from = std::ffi::CString::new(from.as_os_str().as_bytes())?;
    let to = std::ffi::CString::new(to.as_os_str().as_bytes())?;
    #[cfg(target_os = "macos")]
    // SAFETY: both strings are NUL-terminated and live for the call.
    let result = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), flags) };
    #[cfg(target_os = "linux")]
    // SAFETY: both strings are NUL-terminated and live for the call.
    let result = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            flags,
        )
    };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// A private file that `replace_private` staged and did not publish before a crash.
pub fn is_unpublished(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(".p999k-"))
        .is_some_and(staged_name)
        && open_private_file(path).is_ok()
}

/// `<uuid>.tmp`, the end of every staged name.
pub(crate) fn staged_name(suffix: &str) -> bool {
    suffix
        .strip_suffix(".tmp")
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id))
}

#[cfg(test)]
mod atomic_tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
    };

    #[test]
    fn replaces_with_private_file_without_following_destination_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim");
        fs::write(&victim, "unchanged").unwrap();
        let path = dir.path().join("state.json");
        symlink(&victim, &path).unwrap();
        replace_private(&path, b"new").unwrap();
        assert_eq!(fs::read(&victim).unwrap(), b"unchanged");
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert!(
            !fs::symlink_metadata(&path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        replace_private(&path, b"again").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"again");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn publication_never_replaces_and_never_adds_a_second_link() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let (staged, target) = (dir.path().join("staged"), dir.path().join("target"));
        fs::write(&staged, "new").unwrap();
        publish_new(&staged, &target).unwrap();
        assert!(!staged.exists());
        assert_eq!(fs::metadata(&target).unwrap().nlink(), 1);
        fs::write(&staged, "second").unwrap();
        let error = publish_new(&staged, &target).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        exchange(&staged, &target).unwrap();
        assert_eq!(fs::read(&staged).unwrap(), b"new");
        assert_eq!(fs::read(&target).unwrap(), b"second");
    }

    #[test]
    fn failed_rename_leaves_no_temporary_file_and_retry_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        fs::create_dir(&path).unwrap();
        assert!(replace_private(&path, b"new").is_err());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        fs::remove_dir(&path).unwrap();
        replace_private(&path, b"retry").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"retry");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
