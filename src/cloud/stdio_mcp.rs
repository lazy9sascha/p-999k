//! Local MCP client adapter. The hub alone authorizes and accesses the queue.
use p_999k::{
    arrival_notify::lock_state, mailbox_catalog, mcp_request::strict_json, old_names, private_file,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    fs::{self, File, Metadata},
    io::{self, BufRead, Read, Write},
    os::{
        fd::AsRawFd,
        unix::{
            fs::{FileTypeExt, MetadataExt},
            net::{UnixListener, UnixStream},
        },
    },
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[path = "stdio_peer.rs"]
mod peer_scope;

const SOCKET: &str = "mcp.sock";
const OWNER: &str = "stdio-mcp.json";
pub(crate) const AUTHORITY: &str = "127.0.0.1";
const REQUEST_LIMIT: usize = 128 * 1024;
const RESPONSE_LIMIT: usize = 4 * 1024 * 1024;
const PROTOCOL: &str = "2025-03-26";
const TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Owner {
    pid: u32,
    device: u64,
    inode: u64,
    routes: Vec<String>,
}

pub(crate) struct LocalSocket {
    pub(crate) listener: UnixListener,
    _lock: File,
}

fn fail(message: &'static str) -> io::Error {
    io::Error::other(message)
}

fn uid() -> libc::uid_t {
    // SAFETY: geteuid has no arguments or preconditions.
    unsafe { libc::geteuid() }
}

fn metadata(path: &Path) -> io::Result<Metadata> {
    let meta = path.symlink_metadata()?;
    if meta.file_type().is_socket() && meta.uid() == uid() && meta.nlink() == 1 {
        Ok(meta)
    } else {
        Err(fail("unsafe local MCP socket"))
    }
}

pub(crate) fn socket_path(home: &Path) -> std::path::PathBuf {
    home.join(SOCKET)
}

pub(crate) fn is_socket_entry(home: &Path, path: &Path) -> io::Result<bool> {
    let owner = home.join(OWNER);
    if path == socket_path(home) {
        metadata(path)?;
    } else if path == owner || path == owner.with_extension("lock") {
        private_file::open_private_file(path).map_err(|(_, reason)| fail(reason))?;
    } else {
        return Ok(false);
    }
    Ok(true)
}

pub(crate) async fn socket_state(home: &Path) -> &'static str {
    let path = socket_path(home);
    let socket = match metadata(&path) {
        Ok(socket) => socket,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return "absent",
        Err(_) => return "invalid",
    };
    let owner = read_private(&home.join(OWNER))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Owner>(&bytes).ok());
    let Some(owner) = owner.filter(|o| (o.device, o.inode) == (socket.dev(), socket.ino())) else {
        return "invalid";
    };
    let Ok(Ok(stream)) = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::net::UnixStream::connect(&path),
    )
    .await
    else {
        return "unreachable";
    };
    if stream
        .into_std()
        .is_ok_and(|stream| verified_socket_peer(&path, &stream, &owner))
    {
        "ready"
    } else {
        "invalid"
    }
}

pub(crate) fn bind(home: &Path, routes: &[String]) -> io::Result<LocalSocket> {
    let home = crate::cloud_setup::require_home(home)?;
    let socket = socket_path(&home);
    if socket.as_os_str().as_encoded_bytes().len() > 103 {
        return Err(fail(
            "local MCP socket path is too long; use a shorter private hub home",
        ));
    }
    if routes.is_empty() {
        return Err(fail("local MCP socket needs a configured mailbox route"));
    }
    let lock =
        lock_state(&home.join(OWNER)).map_err(|_| fail("local MCP socket is already owned"))?;
    match metadata(&socket) {
        Ok(_) => match UnixStream::connect(&socket) {
            Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => fs::remove_file(&socket)?,
            _ => return Err(fail("local MCP socket is already serving")),
        },
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    let listener = UnixListener::bind(&socket)?;
    let meta = metadata(&socket)?;
    let owner = Owner {
        pid: std::process::id(),
        device: meta.dev(),
        inode: meta.ino(),
        routes: routes.to_vec(),
    };
    let bytes = serde_json::to_vec(&owner)?;
    if bytes.len() as u64 > private_file::MAX_PRIVATE_CONFIG_BYTES {
        return Err(fail("local MCP socket owner record is too large"));
    }
    private_file::replace_private(&home.join(OWNER), &bytes)?;
    Ok(LocalSocket {
        listener,
        _lock: lock,
    })
}

fn read_private(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let cap = private_file::MAX_PRIVATE_CONFIG_BYTES;
    private_file::open_private_file(path)
        .map_err(|_| fail("owner-private MCP file required"))?
        .take(cap + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > cap {
        return Err(fail("local MCP file is too large"));
    }
    Ok(bytes)
}

fn peer_matches(stream: &UnixStream, expected: u32) -> bool {
    #[cfg(target_os = "macos")]
    {
        let mut peer_uid = 0;
        let mut gid = 0;
        let mut pid: libc::pid_t = 0;
        let mut len = std::mem::size_of_val(&pid) as libc::socklen_t;
        // SAFETY: Kernel writes only into the live objects and declared buffer length.
        let ok = unsafe {
            libc::getpeereid(stream.as_raw_fd(), &mut peer_uid, &mut gid) == 0
                && libc::getsockopt(
                    stream.as_raw_fd(),
                    libc::SOL_LOCAL,
                    libc::LOCAL_PEERPID,
                    (&mut pid as *mut libc::pid_t).cast(),
                    &mut len,
                ) == 0
        };
        ok && peer_uid == uid()
            && pid > 0
            && pid as u32 == expected
            && len as usize == std::mem::size_of_val(&pid)
    }
    #[cfg(target_os = "linux")]
    {
        let mut credentials = libc::ucred {
            pid: 0,
            uid: 0,
            gid: 0,
        };
        let mut len = std::mem::size_of_val(&credentials) as libc::socklen_t;
        // SAFETY: Kernel writes into the live ucred buffer with the declared length.
        let ok = unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&mut credentials as *mut libc::ucred).cast(),
                &mut len,
            ) == 0
        };
        ok && credentials.uid == uid()
            && credentials.pid > 0
            && credentials.pid as u32 == expected
            && len as usize == std::mem::size_of_val(&credentials)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (stream, expected);
        false
    }
}

fn verified_socket_peer(path: &Path, stream: &UnixStream, owner: &Owner) -> bool {
    metadata(path).is_ok_and(|meta| (meta.dev(), meta.ino()) == (owner.device, owner.inode))
        && peer_matches(stream, owner.pid)
}

/// The path, device, inode, process, and socket change time of one hub. The
/// path separates two homes and the process a restarted hub. The change time
/// records which socket at one path an answer came from, so a rebound socket
/// with a new change time misses the cache; Linux hands a deleted socket's
/// inode to the next socket at once. The owner file keeps its format.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Hub {
    path: PathBuf,
    device: u64,
    inode: u64,
    pid: u32,
    change: (i64, i64),
}

fn connect(home: &Path, route: &str) -> io::Result<(UnixStream, Hub)> {
    let owner: Owner = serde_json::from_slice(&read_private(&home.join(OWNER))?)
        .map_err(|_| fail("invalid local MCP socket owner"))?;
    if !owner.routes.iter().any(|candidate| candidate == route) {
        return Err(fail(
            "selected mailbox is not mounted on the local MCP socket",
        ));
    }
    let socket = socket_path(home);
    let pinned = (owner.device, owner.inode);
    let checked = metadata(&socket)?;
    if (checked.dev(), checked.ino()) != pinned {
        return Err(fail("local MCP socket identity changed"));
    }
    let stream = UnixStream::connect(&socket)?;
    if !verified_socket_peer(&socket, &stream, &owner) {
        return Err(fail("local MCP socket peer does not match the hub"));
    }
    Ok((
        stream,
        Hub {
            path: socket,
            device: owner.device,
            inode: owner.inode,
            pid: owner.pid,
            change: (checked.ctime(), checked.ctime_nsec() as i64),
        },
    ))
}

pub(crate) fn named_route(route: &str) -> bool {
    mailbox_catalog::valid_mcp_route(route)
        && !matches!(route, "/receiver/mcp" | "/admin/mcp" | "/rpc/mcp")
}

fn route_for(mailbox: &str) -> io::Result<String> {
    let route = mailbox_catalog::http_by_id(mailbox)
        .map_or_else(|| format!("/{mailbox}/mcp"), |profile| profile.route.into());
    if named_route(&route) {
        Ok(route)
    } else {
        Err(fail("invalid local MCP mailbox"))
    }
}

thread_local! {
    /// Whether the hub behind a socket lists the current tool names. A hub
    /// with another identity is read again. The answer is kept per thread, so
    /// one thread's list never answers another thread's call.
    static CURRENT_NAMES: RefCell<Option<(Hub, bool)>> = const { RefCell::new(None) };
}

fn uses_current_names(hub: &Hub) -> Option<bool> {
    CURRENT_NAMES.with(|known| match &*known.borrow() {
        Some((known, current)) if known == hub => Some(*current),
        _ => None,
    })
}

fn exchange(home: &Path, route: &str, token: &str, request: &Value) -> io::Result<Value> {
    use p_999k::mailbox_tools::legacy_tool_name;

    let (stream, hub) = connect(home, route)?;
    if request["method"] != "tools/call" {
        return exchange_on((stream, hub), route, token, request);
    }
    // Choose the spelling from a read-only list before the call. The call itself is sent once.
    let (connection, current) = match uses_current_names(&hub) {
        Some(current) => ((stream, hub), current),
        None => {
            let list = json!({"jsonrpc":"2.0","id":0,"method":"tools/list","params":{}});
            exchange_on((stream, hub.clone()), route, token, &list)?;
            let (stream, repeated) = connect(home, route)?;
            if repeated != hub {
                return Err(fail("local MCP hub restarted; try again"));
            }
            (
                (stream, repeated),
                uses_current_names(&hub).unwrap_or_default(),
            )
        }
    };
    let mut request = request.clone();
    if !current && let Some(name) = request["params"]["name"].as_str() {
        request["params"]["name"] = Value::String(legacy_tool_name(name).into_owned());
    }
    exchange_on(connection, route, token, &request)
}

fn exchange_on(
    (mut stream, hub): (UnixStream, Hub),
    route: &str,
    token: &str,
    request: &Value,
) -> io::Result<Value> {
    use p_999k::mailbox_tools::{CURRENT_NAMES_HEADER, canonical_tool_name, translate_tool_list};

    let body = serde_json::to_vec(request)?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    // Set this before publishing the request. Darwin can reject changing a
    // socket's timeout after the server has already closed its end.
    stream.set_read_timeout(Some(Duration::from_secs(1)))?;
    write!(
        stream,
        "POST {route} HTTP/1.1\r\nHost: {AUTHORITY}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nMcp-Protocol-Version: {PROTOCOL}\r\n{CURRENT_NAMES_HEADER}: 1\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len(),
    )?;
    stream.write_all(&body)?;
    let end = Instant::now() + TIMEOUT;
    let mut response = Vec::new();
    loop {
        if Instant::now() >= end {
            return Err(fail("local MCP hub response timed out"));
        }
        let mut chunk = [0; 4096];
        let n = match stream.read(&mut chunk) {
            Ok(n) => n,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::Interrupted
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::WouldBlock
                ) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        };
        if n == 0 {
            break;
        }
        if response.len() + n > RESPONSE_LIMIT {
            return Err(fail("local MCP response is too large"));
        }
        response.extend_from_slice(&chunk[..n]);
    }
    let mut headers = [httparse::EMPTY_HEADER; 24];
    let mut http = httparse::Response::new(&mut headers);
    let offset = http
        .parse(&response)
        .ok()
        .and_then(|result| match result {
            httparse::Status::Complete(offset) => Some(offset),
            httparse::Status::Partial => None,
        })
        .ok_or_else(|| fail("invalid local MCP response"))?;
    if http.code != Some(200) {
        return Err(io::Error::other(format!(
            "local MCP hub returned HTTP {}",
            http.code.unwrap_or(0)
        )));
    }
    let mut reply =
        strict_json(&response[offset..]).map_err(|_| fail("invalid local MCP response"))?;
    if reply.get("id") != request.get("id")
        || reply["jsonrpc"] != "2.0"
        || (reply.get("result").is_some() == reply.get("error").is_some())
    {
        return Err(fail("invalid local MCP response"));
    }
    if request["method"] == "tools/list" {
        let current = reply["result"]["tools"].as_array().is_some_and(|tools| {
            tools.iter().any(|tool| {
                tool["name"]
                    .as_str()
                    .is_some_and(|name| name.starts_with("p-999k_"))
            })
        });
        CURRENT_NAMES.with(|known| *known.borrow_mut() = Some((hub, current)));
        translate_tool_list(&mut reply, canonical_tool_name);
    }
    Ok(reply)
}

fn error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0", "id":id, "error":{"code":code,"message":message}})
}

#[derive(PartialEq, Eq)]
enum Session {
    AwaitInitialize,
    AwaitInitialized,
    Ready,
}

fn serve(
    home: &Path,
    route: &str,
    token: &str,
    scope: Option<peer_scope::Scope<'_>>,
    mut input: impl BufRead,
    mut output: impl Write,
) -> io::Result<()> {
    let mut line = Vec::new();
    let mut session = Session::AwaitInitialize;
    loop {
        line.clear();
        if input
            .by_ref()
            .take((REQUEST_LIMIT + 1) as u64)
            .read_until(b'\n', &mut line)?
            == 0
        {
            return Ok(());
        }
        if line.len() > REQUEST_LIMIT {
            return Err(fail("local MCP request is too large"));
        }
        if line.last() != Some(&b'\n') {
            return Err(fail("incomplete local MCP request"));
        }
        let reply = match strict_json(&line) {
            Ok(request) if request.is_object() && request["jsonrpc"] == "2.0" => {
                let method = request["method"].as_str();
                let id = request.get("id");
                if id.is_none() && method.is_some_and(|method| method.starts_with("notifications/"))
                {
                    if method == Some("notifications/initialized")
                        && session == Session::AwaitInitialized
                    {
                        session = Session::Ready;
                    }
                    continue;
                }
                if let (Some(id), Some(method)) =
                    (id.filter(|id| id.is_i64() || id.is_string()), method)
                {
                    let id = id.clone();
                    match method {
                        "initialize" if session == Session::AwaitInitialize => {
                            let mut init = request;
                            if let Some(params) =
                                init.get_mut("params").and_then(Value::as_object_mut)
                                && params.get("protocolVersion").is_some_and(Value::is_string)
                            {
                                // Offer the handshake version this stdio adapter implements.
                                params.insert("protocolVersion".into(), json!(PROTOCOL));
                            }
                            match exchange(home, route, token, &init) {
                                Ok(mut result) if result.get("result").is_some() => {
                                    let value = &mut result["result"];
                                    if value["protocolVersion"] != PROTOCOL {
                                        error(id, -32000, "Unsupported local MCP protocol")
                                    } else {
                                        if let Some(scope) = scope {
                                            scope.add_relay_instructions(value);
                                        }
                                        session = Session::AwaitInitialized;
                                        if let Some(capabilities) = value
                                            .get_mut("capabilities")
                                            .and_then(Value::as_object_mut)
                                        {
                                            capabilities.retain(|key, _| key == "tools");
                                        }
                                        result
                                    }
                                }
                                Ok(result) => result,
                                Err(err) => {
                                    eprintln!("Local MCP request failed: {err}");
                                    error(id, -32000, "Local MCP hub unavailable or unauthorized")
                                }
                            }
                        }
                        "ping" => json!({"jsonrpc":"2.0", "id":id, "result":{}}),
                        "tools/list" | "tools/call" if session == Session::Ready => {
                            let exchange = |request: &Value| exchange(home, route, token, request);
                            if let Some(scope) = scope {
                                scope.exchange(method, &request, exchange)
                            } else {
                                exchange(&request)
                            }
                            .unwrap_or_else(|err| {
                                eprintln!("Local MCP request failed: {err}");
                                error(id, -32000, "Local MCP hub unavailable or unauthorized")
                            })
                        }
                        "tools/list" | "tools/call" | "initialize" => {
                            error(id, -32000, "Invalid initialization state")
                        }
                        _ => error(id, -32601, "Method not found"),
                    }
                } else {
                    error(Value::Null, -32600, "Invalid Request")
                }
            }
            Ok(_) => error(Value::Null, -32600, "Invalid Request"),
            Err(_) => error(Value::Null, -32700, "Parse error"),
        };
        // Response serialization stays on the protocol stream; diagnostics do not.
        serde_json::to_writer(&mut output, &reply)?;
        output.write_all(b"\n")?;
        output.flush()?;
    }
}

pub(crate) fn bearer(path: &Path) -> io::Result<String> {
    let bytes = read_private(&old_names::moved(path))?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| fail("invalid MCP bearer file"))?
        .trim();
    let token = text.strip_prefix("Bearer ").unwrap_or(text);
    if token.is_empty() || !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
        return Err(fail("invalid MCP bearer file"));
    }
    Ok(token.to_owned())
}

fn initialize_owner(home: &Path, route: &str, token: &str) -> io::Result<()> {
    let init = exchange(
        home,
        route,
        token,
        &json!({"jsonrpc":"2.0", "id":1, "method":"initialize", "params":{
            "protocolVersion":PROTOCOL, "capabilities":{},
            "clientInfo":{"name":"p-999k-setup", "version":env!("CARGO_PKG_VERSION")}
        }}),
    )?;
    if init["result"]["protocolVersion"] != PROTOCOL {
        return Err(fail("local MCP initialization failed"));
    }
    Ok(())
}

pub(crate) fn verify_pairing_bearer(home: &Path, route: &str, token: &str) -> io::Result<()> {
    initialize_owner(home, route, token)?;
    // Discovery alone may succeed for a policy whose mailbox was revoked in
    // the central registry. Prove the current read scope without fetching an
    // existing message or modifying any queue state.
    let probe = json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
        "name":"p-999k_read","arguments":{"message_id":uuid::Uuid::new_v4().to_string()}
    }});
    let response = exchange(home, route, token, &probe)?;
    let result = &response["result"];
    let reason = result["content"][0]["text"]
        .as_str()
        .and_then(|text| strict_json(text.as_bytes()).ok());
    if result["isError"] == true
        && reason.as_ref().is_some_and(|value| {
            matches!(
                value["error"].as_str(),
                Some("message_not_available" | "not_found")
            )
        })
    {
        Ok(())
    } else {
        Err(fail("active registered mailbox read credential required"))
    }
}

/// A hub error name is at most 64 bytes of lowercase ASCII letters and underscores.
/// A name that starts with `msg_` is an Orca question id, not a hub code.
pub(crate) fn hub_error_code(name: &str) -> Option<&str> {
    let bytes = name.as_bytes();
    if !bytes.is_empty()
        && bytes.len() <= 64
        && !name.starts_with("msg_")
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || *byte == b'_')
    {
        Some(name)
    } else {
        None
    }
}

/// `AlreadyExists` for a changed send with a used key. `ResourceBusy` for a wait that the hub
/// did not complete now, so that the same call can succeed later. A hub through 0.3.19 calls
/// an incomplete check `observation_budget_exhausted` and a busy wait `wait_already_active`.
fn known_failure(tool: &str, reply: &Value) -> Option<io::ErrorKind> {
    let name = tool_error_name(reply)?;
    match (tool, name.as_str()) {
        ("p-999k_send", "conflict") => Some(io::ErrorKind::AlreadyExists),
        (
            "p-999k_wait",
            "wait_busy"
            | "check_incomplete"
            | "observation_budget_exhausted"
            | "wait_already_active",
        ) => Some(io::ErrorKind::ResourceBusy),
        _ => None,
    }
}

fn tool_error_name(reply: &Value) -> Option<String> {
    if reply["result"]["isError"] != true {
        return None;
    }
    let text = reply["result"]["content"][0]["text"].as_str()?;
    let failure = strict_json(text.as_bytes()).ok()?;
    failure["error"].as_str().map(str::to_owned)
}

/// `InvalidData` is a hub tool error. Its text is only the error name.
fn hub_tool_failure(reply: &Value) -> Option<io::Error> {
    let name = tool_error_name(reply)?;
    let code = hub_error_code(&name).unwrap_or("hub_tool_failed");
    Some(io::Error::new(io::ErrorKind::InvalidData, code))
}

/// An error the caller can act on. A busy wait stays `ResourceBusy` and keeps its name, which
/// can become a review code. Any other hub tool error keeps its name and nothing else from the
/// reply.
pub(crate) fn tool_call_error(tool: &str, reply: &Value) -> Option<io::Error> {
    let named = hub_tool_failure(reply);
    match known_failure(tool, reply) {
        Some(io::ErrorKind::ResourceBusy) => {
            named.map(|error| io::Error::new(io::ErrorKind::ResourceBusy, error.to_string()))
        }
        Some(kind) => Some(io::Error::new(kind, "local MCP tool call failed")),
        None => named,
    }
}

pub(crate) fn orca_call(
    home: &Path,
    sender: &str,
    bearer_file: &Path,
    peer: Option<&str>,
    tool: &str,
    arguments: Value,
) -> io::Result<Value> {
    let home = crate::cloud_setup::require_home(home)?;
    let route = route_for(sender)?;
    let token = bearer(bearer_file)?;
    initialize_owner(&home, &route, &token)?;
    let request = json!({"jsonrpc":"2.0", "id":2, "method":"tools/call", "params":{
        "name":tool, "arguments":arguments
    }});
    let forward = |request: &Value| exchange(&home, &route, &token, request);
    let reply = if let Some(peer) = peer {
        peer_scope::Scope::new(&home, sender, peer, bearer_file)?.exchange(
            "tools/call",
            &request,
            forward,
        )?
    } else {
        forward(&request)?
    };
    // Keep the kind of an error that the caller can act on. A hub tool error keeps its name only.
    if let Some(error) = tool_call_error(tool, &reply) {
        return Err(error);
    }
    peer_scope::tool_value(&reply)
}

pub(crate) fn orca_recipients(
    home: &Path,
    sender: &str,
    bearer_file: &Path,
) -> io::Result<Vec<String>> {
    let recipients = orca_call(
        home,
        sender,
        bearer_file,
        None,
        "p-999k_recipients",
        json!({}),
    )?;
    recipients["recipients"]
        .as_array()
        .ok_or_else(|| fail("invalid local MCP recipient list"))?
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .ok_or_else(|| fail("invalid local MCP recipient"))
        })
        .collect()
}

pub(crate) fn orca_linked_reply(
    home: &Path,
    sender: &str,
    bearer_file: &Path,
    peer: &str,
    original: &str,
) -> io::Result<bool> {
    let observed = orca_call(
        home,
        sender,
        bearer_file,
        Some(peer),
        "p-999k_wait",
        json!({"timeout_ms":0, "in_reply_to":original}),
    )?;
    Ok(!observed["message"].is_null())
}

pub(crate) fn run(
    home: &Path,
    mailbox: &str,
    bearer_file: &Path,
    peer: Option<&str>,
) -> io::Result<()> {
    let home = crate::cloud_setup::require_home(home)?;
    let route = route_for(mailbox)?;
    let token = bearer(bearer_file)?;
    let scope = peer
        .map(|peer| peer_scope::Scope::new(&home, mailbox, peer, bearer_file))
        .transpose()?;
    serve(
        &home,
        &route,
        &token,
        scope,
        io::stdin().lock(),
        io::stdout().lock(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn only_a_known_tool_error_has_its_own_kind() {
        let failed = |error: &str| {
            json!({"result":{"isError":true,
                "content":[{"type":"text","text":json!({"error":error}).to_string()}]}})
        };
        let kind = |tool, error| known_failure(tool, &failed(error));
        for error in [
            "wait_busy",
            "check_incomplete",
            "observation_budget_exhausted",
            "wait_already_active",
        ] {
            assert_eq!(
                kind("p-999k_wait", error),
                Some(io::ErrorKind::ResourceBusy)
            );
            assert_eq!(kind("p-999k_send", error), None);
        }
        assert_eq!(
            kind("p-999k_send", "conflict"),
            Some(io::ErrorKind::AlreadyExists)
        );
        assert_eq!(kind("p-999k_wait", "conflict"), None);
        assert_eq!(kind("p-999k_wait", "message_not_available"), None);
        let mut found = failed("wait_busy");
        found["result"]["isError"] = json!(false);
        assert_eq!(known_failure("p-999k_wait", &found), None);
        let malformed = json!({"result":{"isError":true,"content":[{"text":"wait_busy"}]}});
        assert_eq!(known_failure("p-999k_wait", &malformed), None);
    }

    #[test]
    fn a_hub_tool_error_keeps_only_its_name() {
        let failed = |error: Value| {
            json!({"result":{"isError":true,
                "content":[{"type":"text","text":error.to_string()}]}})
        };
        let named = tool_call_error(
            "p-999k_wait",
            &failed(json!({"error":"reconciliation_required","body":"secret","id":"msg_abc"})),
        )
        .unwrap();
        assert_eq!(named.kind(), io::ErrorKind::InvalidData);
        assert_eq!(named.to_string(), "reconciliation_required");
        let hidden = tool_call_error(
            "p-999k_wait",
            &failed(json!({"error":"see body msg_abc bearer-token"})),
        )
        .unwrap();
        assert_eq!(hidden.to_string(), "hub_tool_failed");
        assert!(!hidden.to_string().contains("msg_"));
        assert!(!hidden.to_string().contains("token"));
        assert!(!hidden.to_string().contains("body"));
        let fresh =
            tool_call_error("p-999k_wait", &failed(json!({"error":"future_fault"}))).unwrap();
        assert_eq!(fresh.to_string(), "future_fault");
        let long = "a".repeat(65);
        let too_long = tool_call_error("p-999k_wait", &failed(json!({"error":long}))).unwrap();
        assert_eq!(too_long.to_string(), "hub_tool_failed");
        let upper = tool_call_error("p-999k_wait", &failed(json!({"error":"Forbidden"}))).unwrap();
        assert_eq!(upper.to_string(), "hub_tool_failed");
        for name in ["wait_busy", "check_incomplete", "wait_already_active"] {
            let busy = tool_call_error("p-999k_wait", &failed(json!({"error":name}))).unwrap();
            assert_eq!(busy.kind(), io::ErrorKind::ResourceBusy);
            assert_eq!(busy.to_string(), name);
        }
        let conflict =
            tool_call_error("p-999k_send", &failed(json!({"error":"conflict"}))).unwrap();
        assert_eq!(conflict.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(conflict.to_string(), "local MCP tool call failed");
    }

    #[test]
    fn hub_error_code_refuses_a_question_id() {
        assert_eq!(hub_error_code("msg_abcdefghijkl"), None);
        assert_eq!(hub_error_code("msg_"), None);
        assert_eq!(hub_error_code("forbidden"), Some("forbidden"));
        assert_eq!(
            hub_error_code("message_not_available"),
            Some("message_not_available")
        );
        let failed = |error: &str| {
            json!({"result":{"isError":true,
                "content":[{"type":"text","text":json!({"error":error}).to_string()}]}})
        };
        let echoed = tool_call_error("p-999k_wait", &failed("msg_abcdefghijkl")).unwrap();
        assert_eq!(echoed.to_string(), "hub_tool_failed");
        assert!(!echoed.to_string().contains("msg_"));
    }

    #[test]
    fn canonical_scoped_client_uses_only_legacy_wire_names_with_an_old_hub() {
        let home = tempfile::Builder::new()
            .prefix("p999k-stdio")
            .tempdir_in("/tmp")
            .unwrap();
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let bearer_file = home.path().join("bearer");
        private_file::replace_private(&bearer_file, b"fixture").unwrap();
        let socket = bind(home.path(), &["/codex/mcp".into()]).unwrap();
        let server = std::thread::spawn(move || {
            for method in ["tools/list", "tools/call"] {
                let (mut stream, _) = socket.listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut input = io::BufReader::new(&mut stream);
                let mut bytes = String::new();
                let mut length = 0;
                loop {
                    bytes.clear();
                    assert_ne!(input.read_line(&mut bytes).unwrap(), 0);
                    if bytes == "\r\n" {
                        break;
                    }
                    if let Some(value) = bytes.strip_prefix("Content-Length: ") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                input.read_exact(&mut body).unwrap();
                let request = strict_json(&body).unwrap();
                assert_eq!(request["method"], method);
                let result = if method == "tools/list" {
                    json!({"tools":[
                        {"name":"pigeonmq_send","inputSchema":{"properties":{"recipient":{}}}},
                        {"name":"pigeonmq_read"},
                    ]})
                } else {
                    assert_eq!(request["params"]["name"], "pigeonmq_send");
                    assert_eq!(request["params"]["arguments"]["recipient"], "dot");
                    json!({"isError":false,"content":[{"type":"text","text":"{\"state\":\"accepted\"}"}]})
                };
                let reply = json!({"jsonrpc":"2.0","id":request["id"],"result":result}).to_string();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{reply}",
                    reply.len()
                )
                .unwrap();
            }
        });
        let scope =
            peer_scope::Scope::new(home.path(), "codex-cloud", "dot", &bearer_file).unwrap();
        let exchange = |request: &Value| exchange(home.path(), "/codex/mcp", "fixture", request);
        let listing = scope
            .exchange(
                "tools/list",
                &json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
                exchange,
            )
            .unwrap();
        let tools = listing["result"]["tools"].as_array().unwrap();
        // The scoped listing keeps only the send alias plus the ask relay.
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0]["name"], "p-999k_send");
        assert_eq!(tools[1]["name"], "p-999k_ask");
        let sent = scope
            .exchange(
                "tools/call",
                &json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
                    "name":"p-999k_send","arguments":{"recipient":"dot"}
                }}),
                exchange,
            )
            .unwrap();
        assert_eq!(peer_scope::tool_value(&sent).unwrap()["state"], "accepted");
        server.join().unwrap();
    }

    #[test]
    fn orca_discovery_uses_authenticated_local_mcp_and_rejects_http_denial() {
        let home = tempfile::Builder::new()
            .prefix("p999k-stdio")
            .tempdir_in("/tmp")
            .unwrap();
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let bearer_file = home.path().join("bearer");
        private_file::replace_private(&bearer_file, b"Bearer fixture-stdio-token\n").unwrap();
        let socket = bind(home.path(), &["/codex/mcp".into()]).unwrap();
        let server = std::thread::spawn(move || {
            for (id, method) in [
                (1, "initialize"),
                (0, "tools/list"),
                (2, "tools/call"),
                (1, "initialize"),
            ] {
                let (mut stream, _) = socket.listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut input = io::BufReader::new(&mut stream);
                let mut headers = String::new();
                loop {
                    let mut line = String::new();
                    input.read_line(&mut line).unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    assert!(!line.is_empty());
                    headers.push_str(&line);
                }
                assert!(headers.starts_with("POST /codex/mcp HTTP/1.1\r\n"));
                let size: usize = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("Content-Length: "))
                    .unwrap()
                    .parse()
                    .unwrap();
                let mut body = vec![0; size];
                input.read_exact(&mut body).unwrap();
                let request = strict_json(&body).unwrap();
                assert_eq!(request["id"], id);
                assert_eq!(request["method"], method);
                if headers
                    .lines()
                    .any(|line| line == "Authorization: Bearer fixture-denied")
                {
                    write!(
                        stream,
                        "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n"
                    )
                    .unwrap();
                    continue;
                }
                assert!(
                    headers
                        .lines()
                        .any(|line| line == "Authorization: Bearer fixture-stdio-token")
                );
                let result = if method == "initialize" {
                    assert_eq!(request["params"]["protocolVersion"], PROTOCOL);
                    json!({"protocolVersion": PROTOCOL})
                } else if method == "tools/list" {
                    json!({"tools":[{"name":"pigeonmq_recipients"}]})
                } else {
                    assert_eq!(request["params"]["name"], "pigeonmq_recipients");
                    json!({"isError":false,"content":[{"type":"text","text":"{\"recipients\":[\"dot\",\"cue\"]}"}]})
                };
                let reply = json!({"jsonrpc":"2.0","id":id,"result":result}).to_string();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{reply}",
                    reply.len()
                )
                .unwrap();
            }
        });
        assert_eq!(
            orca_recipients(home.path(), "codex-cloud", &bearer_file).unwrap(),
            ["dot", "cue"]
        );
        private_file::replace_private(&bearer_file, b"fixture-denied\n").unwrap();
        let denied = orca_recipients(home.path(), "codex-cloud", &bearer_file).unwrap_err();
        assert_eq!(denied.to_string(), "local MCP hub returned HTTP 401");
        server.join().unwrap();
    }

    #[test]
    fn a_changed_path_or_change_time_is_not_the_recorded_hub() {
        let recorded = Hub {
            path: PathBuf::from("/tmp/first/mcp.sock"),
            device: 1,
            inode: 2,
            pid: 3,
            change: (4, 5),
        };
        CURRENT_NAMES.with(|known| *known.borrow_mut() = Some((recorded.clone(), false)));
        // The same device, inode, and process serve another home's socket.
        let other_home = Hub {
            path: PathBuf::from("/tmp/second/mcp.sock"),
            ..recorded.clone()
        };
        assert_eq!(uses_current_names(&other_home), None);
        // The same path, device, inode, and process, but a recreated socket.
        let recreated = Hub {
            change: (6, 7),
            ..recorded.clone()
        };
        assert_eq!(uses_current_names(&recreated), None);
        // The recorded hub still gets its own cached answer.
        assert_eq!(uses_current_names(&recorded), Some(false));
        CURRENT_NAMES.with(|known| *known.borrow_mut() = None);
    }

    #[test]
    fn connect_records_the_socket_path_and_change_time() {
        let home = tempfile::Builder::new()
            .prefix("p999k-stdio")
            .tempdir_in("/tmp")
            .unwrap();
        fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let _socket = bind(home.path(), &["/codex/mcp".into()]).unwrap();
        let path = socket_path(home.path());
        let (_, hub) = connect(home.path(), "/codex/mcp").unwrap();
        let meta = metadata(&path).unwrap();
        assert_eq!(hub.path, path);
        assert_eq!(hub.change, (meta.ctime(), meta.ctime_nsec() as i64));
    }
}
