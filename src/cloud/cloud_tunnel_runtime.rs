//! Foreground OpenAI Secure MCP Tunnel for the isolated Cloud Dot.
use std::{
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    net::{Ipv4Addr, SocketAddrV4, TcpStream},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
    time::Duration,
};

const REQUEST_LIMIT: Duration = Duration::from_millis(500);
const HEALTH_FILE: &str = "health.url";
const LOCK_FILE: &str = "foreground.lock";
fn lock_file(dir: &Path, create: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(create)
        .create(create)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(dir.join(LOCK_FILE))?;
    let metadata = file.metadata()?;
    // SAFETY: geteuid has no preconditions.
    if !metadata.is_file()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o077 != 0
    {
        return Err(io::Error::other("Unsafe Cloud Dot tunnel lock"));
    }
    Ok(file)
}

fn try_lock(file: &File) -> io::Result<bool> {
    // SAFETY: The descriptor is valid for the duration of this call.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if error.kind() == io::ErrorKind::WouldBlock {
        Ok(false)
    } else {
        Err(error)
    }
}

fn health_address(input: &str) -> Option<SocketAddrV4> {
    let address: SocketAddrV4 = input.trim().strip_prefix("http://")?.parse().ok()?;
    (address.ip() == &Ipv4Addr::LOCALHOST && address.port() != 0).then_some(address)
}

fn ready(dir: &Path) -> io::Result<bool> {
    let mut value = String::new();
    match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(dir.join(HEALTH_FILE))
    {
        Ok(file) => {
            if !file.metadata()?.is_file() {
                return Err(io::Error::other("Unsafe tunnel health URL file"));
            }
            file.take(128).read_to_string(&mut value)?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    }
    let Some(addr) = health_address(&value) else {
        return Ok(false);
    };
    let Ok(mut stream) = TcpStream::connect_timeout(&addr.into(), REQUEST_LIMIT) else {
        return Ok(false);
    };
    stream.set_read_timeout(Some(REQUEST_LIMIT))?;
    stream.set_write_timeout(Some(REQUEST_LIMIT))?;
    // FIXME(lib: reqwest): hand-rolled health GET; reqwest is already a direct dependency.
    if write!(
        stream,
        "GET /readyz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )
    .is_err()
    {
        return Ok(false);
    }
    let mut line = String::new();
    if BufReader::new(stream.take(128))
        .read_line(&mut line)
        .is_err()
    {
        return Ok(false);
    }
    let mut fields = line.split_ascii_whitespace();
    Ok(matches!(fields.next(), Some("HTTP/1.0" | "HTTP/1.1")) && fields.next() == Some("200"))
}

pub(crate) fn status(dir: &Path) -> io::Result<&'static str> {
    let file = match lock_file(dir, false) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok("not-running"),
        Err(error) => return Err(error),
    };
    if try_lock(&file)? {
        return Ok("not-running");
    }
    if ready(dir)? {
        Ok("ready")
    } else {
        Ok("not-ready")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, net::TcpListener, thread};

    #[test]
    fn accepts_only_exact_loopback_health_url() {
        assert!(health_address("http://127.0.0.1:5001\n").is_some());
        for bad in [
            "https://127.0.0.1:5001",
            "http://127.0.0.1:5001/path",
            "http://127.0.0.2:5001",
            "http://localhost:5001",
            "http://127.0.0.1:0",
            "http://169.254.169.254:80",
        ] {
            assert!(health_address(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn status_requires_active_supervisor_and_ready_response() {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        fs::write(
            dir.path().join(HEALTH_FILE),
            format!("http://{}", listener.local_addr().unwrap()),
        )
        .unwrap();
        assert_eq!(status(dir.path()).unwrap(), "not-running");
        let file = lock_file(dir.path(), true).unwrap();
        assert!(try_lock(&file).unwrap());
        let server = thread::spawn(move || {
            for status in [503, 200] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut first = String::new();
                let mut reader = BufReader::new(&mut stream);
                reader.read_line(&mut first).unwrap();
                assert_eq!(first, "GET /readyz HTTP/1.1\r\n");
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap() > 0 && line != "\r\n" {
                    line.clear();
                }
                write!(
                    stream,
                    "HTTP/1.1 {status} Fixture\r\nContent-Length: 0\r\n\r\n"
                )
                .unwrap();
            }
        });
        assert_eq!(status(dir.path()).unwrap(), "not-ready");
        assert_eq!(status(dir.path()).unwrap(), "ready");
        server.join().unwrap();
        drop(file);
        assert_eq!(status(dir.path()).unwrap(), "not-running");
    }
}
