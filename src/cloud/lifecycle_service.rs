//! Install and inspect only the two owner-selected 999K LaunchAgents.
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

pub(crate) use p_999k::old_names::{HOSTED_LABEL, HUB_LABEL, RELAY_LABEL};
const PLIST_LIMIT: u64 = 32 * 1024;

pub(crate) trait LaunchControl {
    fn loaded(&self, label: &str, expected_plist: &Path) -> io::Result<bool>;
    fn bootstrap(&self, path: &Path) -> io::Result<()>;
    fn bootout(&self, label: &str) -> io::Result<()>;
    #[cfg(not(test))]
    fn hub_ready(
        &self,
        plist: &Path,
        port: u16,
        routes: &[String],
        allow_disabled: bool,
    ) -> io::Result<Vec<String>>;
    #[cfg(test)]
    fn hub_ready(&self, _: &Path, _: u16, _: &[String], _: bool) -> io::Result<Vec<String>> {
        Ok(Vec::new())
    }
    #[cfg(not(test))]
    fn hosted_ready(
        &self,
        plist: &Path,
        socket: &Path,
        port: u16,
        routes: &[String],
        selected_route: Option<&str>,
    ) -> io::Result<()>;
    #[cfg(test)]
    fn hosted_ready(
        &self,
        plist: &Path,
        _: &Path,
        port: u16,
        routes: &[String],
        _: Option<&str>,
    ) -> io::Result<()> {
        self.hub_ready(plist, port, routes, false).map(|_| ())
    }
    #[cfg(not(test))]
    fn stdio_ready(&self, plist: &Path, home: &Path, routes: &[String]) -> io::Result<()>;
    #[cfg(test)]
    fn stdio_ready(&self, _: &Path, _: &Path, _: &[String]) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) struct SystemLaunchctl;

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Job {
    label: String,
    program_arguments: Vec<String>,
    run_at_load: bool,
    keep_alive: bool,
}

fn fail(message: &'static str) -> io::Error {
    io::Error::other(message)
}

fn check_label(label: &str) -> io::Result<()> {
    if p_999k::old_names::valid_label(label) {
        return Ok(());
    }
    Err(fail("invalid 999K service label"))
}

#[cfg(target_os = "macos")]
fn plist_label(path: &Path) -> io::Result<&str> {
    path.file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_suffix(".plist"))
        .filter(|label| p_999k::old_names::valid_label(label))
        .ok_or_else(|| fail("invalid 999K LaunchAgent path"))
}

fn expected_job(directory: &Path, label: &str, args: &[String]) -> io::Result<(PathBuf, Job)> {
    check_label(label)?;
    if !directory.is_absolute()
        || !args.first().is_some_and(|arg| Path::new(arg).is_absolute())
        || args.iter().any(|arg| arg.chars().any(char::is_control))
    {
        return Err(fail("invalid 999K LaunchAgent arguments"));
    }
    Ok((
        directory.join(format!("{label}.plist")),
        Job {
            label: label.to_owned(),
            program_arguments: args.to_vec(),
            run_at_load: true,
            keep_alive: true,
        },
    ))
}

fn euid() -> u32 {
    // SAFETY: geteuid has no arguments or preconditions.
    unsafe { libc::geteuid() }
}

fn check_directory(directory: &Path) -> io::Result<bool> {
    match directory.symlink_metadata() {
        Ok(metadata)
            if metadata.is_dir() && metadata.uid() == euid() && metadata.mode() & 0o022 == 0 =>
        {
            Ok(true)
        }
        Ok(_) => Err(fail("unsafe 999K LaunchAgents directory")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn verify_expected(path: &Path, expected: &Job) -> io::Result<bool> {
    match read_job(path)? {
        None => Ok(false),
        Some(actual) if actual == *expected => Ok(true),
        Some(_) => Err(fail("existing 999K LaunchAgent plist conflicts")),
    }
}

/// The arguments of an installed job, whatever home it belongs to.
pub(crate) fn installed_args(directory: &Path, label: &str) -> io::Result<Option<Vec<String>>> {
    check_label(label)?;
    if !check_directory(directory)? {
        return Ok(None);
    }
    match read_job(&directory.join(format!("{label}.plist")))? {
        Some(job) if job.label != label => Err(fail("existing 999K LaunchAgent plist conflicts")),
        job => Ok(job.map(|job| job.program_arguments)),
    }
}

fn read_job(path: &Path) -> io::Result<Option<Job>> {
    let mut file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != euid()
        || metadata.mode() & 0o022 != 0
        || metadata.nlink() != 1
        || metadata.len() > PLIST_LIMIT
    {
        return Err(fail("unsafe existing 999K LaunchAgent plist"));
    }
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(PLIST_LIMIT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > PLIST_LIMIT {
        return Err(fail("existing 999K LaunchAgent plist is too large"));
    }
    plist::from_bytes(&bytes)
        .map(Some)
        .map_err(|_| fail("invalid existing 999K LaunchAgent plist"))
}

/// Check existing configuration without creating or rewriting anything.
pub(crate) fn verify_plist(
    directory: &Path,
    label: &str,
    args: &[String],
) -> io::Result<Option<PathBuf>> {
    let (path, expected) = expected_job(directory, label, args)?;
    if !check_directory(directory)? || !verify_expected(&path, &expected)? {
        return Ok(None);
    }
    Ok(Some(path))
}

/// Publish a complete new plist without overwriting another process's file.
pub(crate) fn ensure_plist(
    directory: &Path,
    label: &str,
    args: &[String],
) -> io::Result<(PathBuf, bool)> {
    let (path, expected) = expected_job(directory, label, args)?;
    if !check_directory(directory)? {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)?;
        if !check_directory(directory)? {
            return Err(fail("999K LaunchAgents directory unavailable"));
        }
    }
    if verify_expected(&path, &expected)? {
        return Ok((path, false));
    }

    let mut bytes = Vec::new();
    plist::to_writer_xml(&mut bytes, &expected)
        .map_err(|_| fail("could not encode 999K LaunchAgent plist"))?;
    if bytes.len() as u64 > PLIST_LIMIT {
        return Err(fail("999K LaunchAgent plist is too large"));
    }
    let temp = directory.join(format!(".p999k-{}.tmp", uuid::Uuid::new_v4()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&temp)?;
    let install = (|| {
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        publish_new(&temp, &path)
    })();
    if install.is_err() {
        let _ = fs::remove_file(&temp);
    }
    match install {
        Ok(()) => {
            File::open(directory)?.sync_all()?;
            Ok((path, true))
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            if verify_expected(&path, &expected)? {
                Ok((path, false))
            } else {
                Err(error)
            }
        }
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "macos")]
pub(crate) fn publish_new(temporary: &Path, destination: &Path) -> io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let temporary = CString::new(temporary.as_os_str().as_bytes())?;
    let destination = CString::new(destination.as_os_str().as_bytes())?;
    // SAFETY: both path strings are valid NUL-terminated pointers for the call.
    let result =
        unsafe { libc::renamex_np(temporary.as_ptr(), destination.as_ptr(), libc::RENAME_EXCL) };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn publish_new(temporary: &Path, destination: &Path) -> io::Result<()> {
    // The local staging format can be verified without launchd on other Unix targets.
    fs::hard_link(temporary, destination)?;
    fs::remove_file(temporary)
}

#[cfg(any(target_os = "macos", test))]
struct Captured {
    exit_code: Option<i32>,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

#[cfg(any(target_os = "macos", test))]
struct JobInspection {
    pid: Option<u32>,
}

#[cfg(any(target_os = "macos", test))]
fn inspect_from_print(
    output: &Captured,
    expected_plist: &Path,
) -> io::Result<Option<JobInspection>> {
    if output.exit_code != Some(0) {
        let missing = output.exit_code == Some(113)
            && String::from_utf8_lossy(&output.stderr)
                .lines()
                .any(|line| line.starts_with("Could not find service "));
        return if missing {
            Ok(None)
        } else {
            Err(fail("could not inspect 999K LaunchAgent"))
        };
    }
    let printed = std::str::from_utf8(&output.stdout)
        .map_err(|_| fail("invalid 999K LaunchAgent inspection output"))?;
    let mut paths = printed
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix("path = "));
    let path = paths
        .next()
        .map(Path::new)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| fail("loaded 999K LaunchAgent path is unknown"))?;
    if paths.next().is_some()
        || path != expected_plist && expected_plist.canonicalize().ok().as_deref() != Some(path)
    {
        return Err(fail("loaded 999K LaunchAgent uses a different plist"));
    }

    let mut pids = printed
        .lines()
        .filter_map(|line| line.trim().strip_prefix("pid = "));
    let pid = pids
        .next()
        .and_then(|pid| pid.parse().ok())
        .filter(|pid| *pid > 0);
    if pids.next().is_some() {
        return Err(fail("ambiguous 999K LaunchAgent process"));
    }
    Ok(Some(JobInspection { pid }))
}

#[cfg(any(target_os = "macos", test))]
fn loopback_listener(output: &Captured, pid: u32, port: u16) -> bool {
    if output.exit_code != Some(0) {
        return false;
    }
    let pid = format!("p{pid}");
    let endpoint = format!("n127.0.0.1:{port}");
    let printed = String::from_utf8_lossy(&output.stdout);
    let mut lines = printed.lines();
    lines.next() == Some(pid.as_str())
        && lines.clone().any(|line| line == endpoint)
        && lines.all(|line| !line.starts_with('p'))
}

#[cfg(any(target_os = "macos", test))]
fn unauthorized_status(line: &[u8]) -> bool {
    let Some(line) = line.strip_suffix(b"\r\n") else {
        return false;
    };
    let mut fields = line.split(|byte| *byte == b' ');
    matches!(fields.next(), Some(b"HTTP/1.0" | b"HTTP/1.1")) && fields.next() == Some(b"401")
}

#[cfg(target_os = "macos")]
async fn capture(
    program: &str,
    args: &[&std::ffi::OsStr],
    timeout: std::time::Duration,
) -> io::Result<Captured> {
    use std::process::Stdio;
    use tokio::io::AsyncReadExt;
    const MAX_OUTPUT: u64 = 128 * 1024;
    const MAX_ERROR: u64 = 4 * 1024;
    let mut child = tokio::process::Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| fail("could not start 999K service inspection"))?;
    let mut stdout = child
        .stdout
        .take()
        .expect("piped stdout")
        .take(MAX_OUTPUT + 1);
    let mut stderr = child
        .stderr
        .take()
        .expect("piped stderr")
        .take(MAX_ERROR + 1);
    let captured = tokio::time::timeout(timeout, async {
        let mut out = Vec::new();
        let mut err = Vec::new();
        tokio::try_join!(stdout.read_to_end(&mut out), stderr.read_to_end(&mut err))?;
        if out.len() as u64 > MAX_OUTPUT || err.len() as u64 > MAX_ERROR {
            return Err(fail("999K service inspection output limit exceeded"));
        }
        Ok(Captured {
            exit_code: child.wait().await?.code(),
            stdout: out,
            stderr: err,
        })
    })
    .await;
    match captured {
        Ok(Ok(output)) => Ok(output),
        other => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            match other {
                Ok(Err(error)) => Err(error),
                _ => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "999K service inspection timed out",
                )),
            }
        }
    }
}

#[cfg(target_os = "macos")]
fn launchctl(args: &[&std::ffi::OsStr]) -> io::Result<Captured> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(capture(
            "/bin/launchctl",
            args,
            std::time::Duration::from_secs(20),
        ))
}

#[cfg(target_os = "macos")]
#[derive(PartialEq, Eq)]
enum RouteStatus {
    Ready,
    Disabled,
    Unexpected,
}

#[cfg(target_os = "macos")]
async fn route_status(stream: impl tokio::io::AsyncRead + Unpin) -> io::Result<RouteStatus> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
    let mut response = BufReader::new(stream.take(2049));
    let mut status = Vec::new();
    response.read_until(b'\n', &mut status).await?;
    if unauthorized_status(&status) {
        return Ok(RouteStatus::Ready);
    }
    if status.starts_with(b"HTTP/1.1 404 ") {
        let mut rest = Vec::new();
        response.read_to_end(&mut rest).await?;
        if status.len() + rest.len() <= 2048 && disabled_profile_body(&rest) {
            return Ok(RouteStatus::Disabled);
        }
    }
    Ok(RouteStatus::Unexpected)
}

#[cfg(target_os = "macos")]
async fn probe_mcp_route(
    port: u16,
    route: &str,
    timeout: std::time::Duration,
) -> io::Result<RouteStatus> {
    use std::net::Ipv4Addr;
    use tokio::io::AsyncWriteExt;
    const BODY: &str = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#;
    tokio::time::timeout(timeout, async {
        let mut client = tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
        let request = format!(
            "POST {route} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{BODY}",
            BODY.len()
        );
        client.write_all(request.as_bytes()).await?;
        route_status(client).await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "999K hub probe timed out"))?
}

#[cfg(target_os = "macos")]
pub(crate) async fn owns_loopback(
    port: u16,
    pid: u32,
    timeout: std::time::Duration,
) -> io::Result<bool> {
    let selector = format!("-iTCP@127.0.0.1:{port}");
    let process = pid.to_string();
    let args = [
        "-nP",
        "-a",
        "-p",
        &process,
        &selector,
        "-sTCP:LISTEN",
        "-Fpn",
    ]
    .map(std::ffi::OsStr::new);
    let output = capture("/usr/sbin/lsof", &args, timeout).await?;
    Ok(loopback_listener(&output, pid, port))
}

#[cfg(target_os = "macos")]
async fn wait_for_hub(
    plist: &Path,
    port: u16,
    routes: &[String],
    allow_disabled: bool,
) -> io::Result<Vec<String>> {
    use std::time::{Duration, Instant};
    let end = Instant::now() + Duration::from_secs(12);
    let target = format!("gui/{}/{}", euid(), plist_label(plist)?);
    let print = ["print".as_ref(), target.as_ref()];
    let inspection_budget = || {
        end.saturating_duration_since(Instant::now())
            .min(Duration::from_secs(2))
    };
    let request_budget = || {
        end.saturating_duration_since(Instant::now())
            .min(Duration::from_millis(750))
    };
    while Instant::now() < end {
        let status = capture("/bin/launchctl", &print, inspection_budget()).await?;
        if let Some(pid) = inspect_from_print(&status, plist)?.and_then(|job| job.pid)
            && owns_loopback(port, pid, inspection_budget()).await?
        {
            let mut disabled = Vec::new();
            let mut accounted = 0;
            for route in routes {
                match probe_mcp_route(port, route, request_budget()).await {
                    Ok(RouteStatus::Ready) => {}
                    Ok(RouteStatus::Disabled) if allow_disabled => disabled.push(route.clone()),
                    _ => break,
                }
                accounted += 1;
            }
            if accounted == routes.len()
                && Instant::now() < end
                && owns_loopback(port, pid, inspection_budget()).await?
            {
                return Ok(disabled);
            }
        }
        let pause = end
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(100));
        tokio::time::sleep(pause).await;
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "999K hub did not prove loopback route readiness",
    ))
}

#[cfg(target_os = "macos")]
async fn probe_private_socket(
    socket: &Path,
    pid: u32,
    authority: &str,
    route: Option<&str>,
    allow_disabled: bool,
) -> io::Result<bool> {
    use std::{os::fd::AsRawFd, time::Duration};
    use tokio::io::AsyncWriteExt;
    const BODY: &str = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#;
    tokio::time::timeout(Duration::from_millis(900), async {
        let mut client = tokio::net::UnixStream::connect(socket).await?;
        let mut uid = 0;
        let mut gid = 0;
        let mut peer = 0 as libc::pid_t;
        let mut peer_len = std::mem::size_of_val(&peer) as libc::socklen_t;
        // SAFETY: Both system calls write into live stack objects of the expected types.
        let owned = unsafe {
            libc::getpeereid(client.as_raw_fd(), &mut uid, &mut gid) == 0
                && libc::getsockopt(
                    client.as_raw_fd(), libc::SOL_LOCAL, libc::LOCAL_PEERPID,
                    (&mut peer as *mut libc::pid_t).cast(), &mut peer_len,
                ) == 0
        };
        if !owned || uid != euid() || peer <= 0 || peer as u32 != pid
            || peer_len as usize != std::mem::size_of_val(&peer)
        {
            return Ok(false);
        }
        let Some(route) = route else { return Ok(true) };
        let request = format!(
            "POST {route} HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{BODY}",
            BODY.len()
        );
        client.write_all(request.as_bytes()).await?;
        let status = route_status(client).await?;
        Ok(status == RouteStatus::Ready || (allow_disabled && status == RouteStatus::Disabled))
    }).await.map_err(|_| fail("hosted socket probe timed out"))?
}

#[cfg(target_os = "macos")]
fn disabled_profile_body(response: &[u8]) -> bool {
    response
        .windows(4)
        .position(|part| part == b"\r\n\r\n")
        .and_then(|end| serde_json::from_slice::<serde_json::Value>(&response[end + 4..]).ok())
        .is_some_and(|body| body == serde_json::json!({"error":{"code":"profile_disabled"}}))
}

#[cfg(target_os = "macos")]
async fn wait_for_private_socket(
    plist: &Path,
    socket: &Path,
    authority: &str,
    routes: &[String],
    allow_disabled: impl Fn(&str) -> bool,
) -> io::Result<()> {
    use std::time::{Duration, Instant};
    if !plist.is_absolute()
        || !socket.is_absolute()
        || authority.is_empty()
        || routes
            .iter()
            .any(|route| !p_999k::mailbox_catalog::valid_mcp_route(route))
    {
        return Err(fail("invalid hosted socket readiness plan"));
    }
    let end = Instant::now() + Duration::from_secs(12);
    let target = format!("gui/{}/{}", euid(), plist_label(plist)?);
    let print = ["print".as_ref(), target.as_ref()];
    while Instant::now() < end {
        let budget = || {
            end.saturating_duration_since(Instant::now())
                .min(Duration::from_secs(2))
        };
        let status = capture("/bin/launchctl", &print, budget()).await?;
        if let Some(pid) = inspect_from_print(&status, plist)?.and_then(|job| job.pid) {
            let mut ready = !routes.is_empty()
                || probe_private_socket(socket, pid, authority, None, false)
                    .await
                    .unwrap_or(false);
            for route in routes {
                if Instant::now() >= end
                    || !probe_private_socket(
                        socket,
                        pid,
                        authority,
                        Some(route),
                        allow_disabled(route),
                    )
                    .await
                    .unwrap_or(false)
                {
                    ready = false;
                    break;
                }
            }
            if ready {
                let status = capture("/bin/launchctl", &print, budget()).await?;
                if inspect_from_print(&status, plist)?.and_then(|job| job.pid) == Some(pid) {
                    return Ok(());
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(fail("managed hub did not prove private socket identity"))
}

#[cfg(target_os = "macos")]
impl SystemLaunchctl {
    pub(crate) fn owns_running_job(label: &str, plist: &Path, pid: u32) -> io::Result<bool> {
        Ok(Self::running_pid(label, plist)? == Some(pid))
    }

    pub(crate) fn running_pid(label: &str, plist: &Path) -> io::Result<Option<u32>> {
        check_label(label)?;
        let target = format!("gui/{}/{label}", euid());
        let output = launchctl(&["print".as_ref(), target.as_ref()])?;
        Ok(inspect_from_print(&output, plist)?.and_then(|job| job.pid))
    }
}

#[cfg(target_os = "macos")]
impl LaunchControl for SystemLaunchctl {
    fn loaded(&self, label: &str, expected_plist: &Path) -> io::Result<bool> {
        check_label(label)?;
        if !expected_plist.is_absolute() {
            return Err(fail("expected 999K LaunchAgent path must be absolute"));
        }
        let target = format!("gui/{}/{label}", euid());
        let output = launchctl(&["print".as_ref(), target.as_ref()])?;
        Ok(inspect_from_print(&output, expected_plist)?.is_some())
    }

    fn bootstrap(&self, path: &Path) -> io::Result<()> {
        if !path.is_absolute() || plist_label(path).is_err() {
            return Err(fail("invalid 999K LaunchAgent path"));
        }
        let domain = format!("gui/{}", euid());
        let output = launchctl(&["bootstrap".as_ref(), domain.as_ref(), path.as_os_str()])?;
        if output.exit_code != Some(0) {
            return Err(fail("could not bootstrap 999K LaunchAgent"));
        }
        Ok(())
    }

    fn bootout(&self, label: &str) -> io::Result<()> {
        check_label(label)?;
        let target = format!("gui/{}/{label}", euid());
        let output = launchctl(&["bootout".as_ref(), target.as_ref()])?;
        if output.exit_code != Some(0) {
            return Err(fail("could not boot out 999K LaunchAgent"));
        }
        Ok(())
    }

    fn hub_ready(
        &self,
        plist: &Path,
        port: u16,
        routes: &[String],
        allow_disabled: bool,
    ) -> io::Result<Vec<String>> {
        if !plist.is_absolute()
            || port == 0
            || routes
                .iter()
                .any(|route| !p_999k::mailbox_catalog::valid_mcp_route(route))
        {
            return Err(fail("invalid 999K hub readiness plan"));
        }
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(wait_for_hub(plist, port, routes, allow_disabled))
    }
    fn hosted_ready(
        &self,
        plist: &Path,
        socket: &Path,
        port: u16,
        routes: &[String],
        selected_route: Option<&str>,
    ) -> io::Result<()> {
        if routes.is_empty()
            || selected_route.is_some_and(|selected| !routes.iter().any(|route| route == selected))
        {
            return Err(fail("invalid hosted socket readiness plan"));
        }
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(wait_for_private_socket(
                plist,
                socket,
                &format!("127.0.0.1:{port}"),
                routes,
                |route| Some(route) != selected_route,
            ))
    }

    fn stdio_ready(&self, plist: &Path, home: &Path, routes: &[String]) -> io::Result<()> {
        let socket = crate::stdio_mcp::socket_path(home);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(wait_for_private_socket(
                plist,
                &socket,
                crate::stdio_mcp::AUTHORITY,
                routes,
                |_| false,
            ))
    }
}

#[cfg(not(target_os = "macos"))]
impl LaunchControl for SystemLaunchctl {
    fn loaded(&self, _: &str, _: &Path) -> io::Result<bool> {
        Err(fail("999K LaunchAgents require macOS"))
    }

    fn bootstrap(&self, _: &Path) -> io::Result<()> {
        Err(fail("999K LaunchAgents require macOS"))
    }

    fn bootout(&self, _: &str) -> io::Result<()> {
        Err(fail("999K LaunchAgents require macOS"))
    }

    fn hub_ready(&self, _: &Path, _: u16, _: &[String], _: bool) -> io::Result<Vec<String>> {
        Err(fail("999K LaunchAgents require macOS"))
    }
    fn hosted_ready(
        &self,
        _: &Path,
        _: &Path,
        _: u16,
        _: &[String],
        _: Option<&str>,
    ) -> io::Result<()> {
        Err(fail("999K hosted LaunchAgents require macOS"))
    }
    fn stdio_ready(&self, _: &Path, _: &Path, _: &[String]) -> io::Result<()> {
        Err(fail("managed stdio LaunchAgents require macOS"))
    }
}

#[cfg(all(test, target_os = "macos"))]
#[tokio::test]
async fn hosted_probe_checks_kernel_pid_before_using_http() {
    use std::os::unix::net::UnixListener;
    let root = tempfile::Builder::new()
        .prefix("po")
        .tempdir_in("/tmp")
        .unwrap();
    let path = root.path().join("hub.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let worker = std::thread::spawn(move || {
        use std::io::{Read, Write};
        let (mut foreign, _) = listener.accept().unwrap();
        // The negative probe can close before accept returns. Do not change
        // the timeout on its already-closed endpoint on Darwin.
        let mut body = [0; 512];
        // A wrong PID cannot trick the probe into sending HTTP.
        assert_eq!(foreign.read(&mut body).unwrap(), 0);
        let (mut expected, _) = listener.accept().unwrap();
        expected
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        let n = expected.read(&mut body).unwrap();
        let request = std::str::from_utf8(&body[..n]).unwrap();
        assert!(request.starts_with("POST /dot/mcp HTTP/1.1\r\nHost: 127.0.0.1:54843\r\n"));
        expected
            .write_all(b"HTTP/1.1 401 Unauthorized\r\n\r\n")
            .unwrap();
    });
    let own = std::process::id();
    assert!(
        !probe_private_socket(&path, own + 1, "127.0.0.1:54843", Some("/dot/mcp"), false)
            .await
            .unwrap()
    );
    assert!(
        probe_private_socket(&path, own, "127.0.0.1:54843", Some("/dot/mcp"), false)
            .await
            .unwrap()
    );
    worker.join().unwrap();
}

#[cfg(all(test, target_os = "macos"))]
#[tokio::test]
async fn route_probe_distinguishes_disabled_peers_from_missing_routes() {
    for (status, body, expected) in [
        (401, "", RouteStatus::Ready),
        (
            404,
            r#"{"error":{"code":"profile_disabled"}}"#,
            RouteStatus::Disabled,
        ),
        (
            404,
            r#"{"error":{"code":"route_not_found"}}"#,
            RouteStatus::Unexpected,
        ),
    ] {
        let reply =
            format!("HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\n\r\n{body}");
        assert!(route_status(reply.as_bytes()).await.unwrap() == expected);
    }
}

#[cfg(all(test, target_os = "macos"))]
#[tokio::test]
async fn hosted_probe_accepts_only_a_known_disabled_sibling_on_the_owned_socket() {
    use std::os::unix::net::UnixListener;
    let root = tempfile::Builder::new()
        .prefix("po")
        .tempdir_in("/tmp")
        .unwrap();
    let path = root.path().join("hub.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let worker = std::thread::spawn(move || {
        for code in ["profile_disabled", "profile_disabled", "route_not_found"] {
            let (mut stream, _) = listener.accept().unwrap();
            let mut body = [0; 512];
            assert!(stream.read(&mut body).unwrap() > 0);
            write!(stream, "HTTP/1.1 404 Response\r\nContent-Type: application/json\r\n\r\n{{\"error\":{{\"code\":\"{code}\"}}}}").unwrap();
        }
    });
    for (allow_disabled, expected) in [(true, true), (false, false), (true, false)] {
        assert_eq!(
            probe_private_socket(
                &path,
                std::process::id(),
                "127.0.0.1:54843",
                Some("/muse/mcp"),
                allow_disabled
            )
            .await
            .unwrap(),
            expected
        );
    }
    worker.join().unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn args() -> Vec<String> {
        vec!["/tmp/a path & pigeonmq".into(), "serve-hub".into()]
    }

    #[test]
    fn stages_only_a_matching_plist_and_preserves_existing_bytes() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("Library/LaunchAgents");
        assert_eq!(verify_plist(&directory, HUB_LABEL, &args()).unwrap(), None);
        assert!(!directory.exists());

        let (path, created) = ensure_plist(&directory, HUB_LABEL, &args()).unwrap();
        assert!(created);
        assert_eq!(path.metadata().unwrap().mode() & 0o777, 0o600);
        let (_, expected) = expected_job(&directory, HUB_LABEL, &args()).unwrap();
        let mut binary = Vec::new();
        plist::to_writer_binary(&mut binary, &expected).unwrap();
        fs::write(&path, &binary).unwrap();

        assert_eq!(
            ensure_plist(&directory, HUB_LABEL, &args()).unwrap(),
            (path.clone(), false)
        );
        assert_eq!(
            verify_plist(&directory, HUB_LABEL, &args()).unwrap(),
            Some(path.clone())
        );
        assert_eq!(fs::read(path).unwrap(), binary);
    }

    #[test]
    fn refuses_conflicting_unsafe_and_ambiguous_plists_without_replacing_them() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().canonicalize().unwrap();
        let (path, _) = ensure_plist(&directory, HUB_LABEL, &args()).unwrap();
        let bytes = fs::read(&path).unwrap();
        assert!(ensure_plist(&directory, HUB_LABEL, &["/tmp/foreign".into()]).is_err());
        assert_eq!(fs::read(&path).unwrap(), bytes);
        let duplicate = String::from_utf8(bytes).unwrap().replace(
            "<key>RunAtLoad</key>",
            "<key>RunAtLoad</key><false/><key>RunAtLoad</key>",
        );
        fs::write(&path, &duplicate).unwrap();
        assert!(verify_plist(&directory, HUB_LABEL, &args()).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), duplicate);

        fs::remove_file(&path).unwrap();
        let victim = directory.join("unrelated");
        fs::write(&victim, "unchanged").unwrap();
        symlink(&victim, &path).unwrap();
        assert!(ensure_plist(&directory, HUB_LABEL, &args()).is_err());
        assert_eq!(fs::read_to_string(victim).unwrap(), "unchanged");
        let linked_directory = directory.join("linked");
        symlink(&directory, &linked_directory).unwrap();
        assert!(ensure_plist(&linked_directory, RELAY_LABEL, &args()).is_err());
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o777)).unwrap();
        assert!(verify_plist(&directory, RELAY_LABEL, &args()).is_err());
    }

    fn captured(exit_code: i32, stdout: &str, stderr: &str) -> Captured {
        Captured {
            exit_code: Some(exit_code),
            stdout: stdout.as_bytes().to_vec(),
            stderr: stderr.as_bytes().to_vec(),
        }
    }

    #[test]
    fn fake_launchctl_output_never_treats_conflict_or_access_denial_as_absence() {
        let expected = Path::new("/isolated/Launch Agents/p-999k.hub.plist");
        let running = captured(
            0,
            "gui/12/p-999k.hub = {\n\tpath = /isolated/Launch Agents/p-999k.hub.plist\n\tpid = 32\n}\n",
            "",
        );
        assert_eq!(
            inspect_from_print(&running, expected).unwrap().unwrap().pid,
            Some(32)
        );
        assert!(
            inspect_from_print(
                &captured(113, "", "Could not find service \"p-999k.hub\""),
                expected,
            )
            .unwrap()
            .is_none()
        );
        for result in [
            captured(113, "", "Permission denied"),
            captured(0, "state = running", ""),
            captured(0, "path = /somewhere/else.plist", ""),
            captured(
                0,
                "path = /isolated/Launch Agents/p-999k.hub.plist\npath = /second.plist",
                "",
            ),
            captured(
                0,
                "path = /isolated/Launch Agents/p-999k.hub.plist\npid = 32\npid = 33",
                "",
            ),
        ] {
            assert!(inspect_from_print(&result, expected).is_err());
        }
    }

    #[test]
    fn dispatch_readiness_requires_exact_owned_ipv4_listener_and_http_denial() {
        assert!(loopback_listener(
            &captured(0, "p32\nf3\nn127.0.0.1:54843\n", ""),
            32,
            54843
        ));
        for output in [
            "p33\nf3\nn127.0.0.1:54843\n",
            "p32\nf3\nn*:54843\n",
            "p32\nf3\nn127.0.0.1:54844\n",
            "p32\nf3\nn127.0.0.1:54843\np33\n",
        ] {
            assert!(!loopback_listener(&captured(0, output, ""), 32, 54843));
        }
        assert!(unauthorized_status(b"HTTP/1.1 401 Unauthorized\r\n"));
        for status in [
            b"HTTP/1.1 401".as_slice(),
            b"HTTP/1.1 4010 Unauthorized\r\n",
            b"HTTP/1.1 403 Forbidden\r\n",
            b"HTTP/1.1 200 OK\r\n",
            b"HTTP/1.1 302 Found\r\n",
        ] {
            assert!(!unauthorized_status(status));
        }
    }
}
