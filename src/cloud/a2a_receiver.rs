use p_999k::{
    Delivery, mcp_request,
    private_file::{MAX_PRIVATE_CONFIG_BYTES, open_private_file},
    receiver_api::{Action, Request},
    receiver_client::{Client as HubClient, Transport},
    runtime_admission::Record,
};
use reqwest::{Url, blocking::Client, redirect::Policy};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::{BufReader, Read},
    net::IpAddr,
    path::{Path, PathBuf},
    thread,
    time::Duration,
};

pub(crate) const MAILBOX: &str = "a2a";
const LEASE_SECONDS: u64 = 30;
const POLL_INTERVAL: Duration = Duration::from_secs(2);
const MAX_RESPONSE_BYTES: u64 = 256 * 1024;
const MAX_REPLY_BYTES: usize = 16_384;

type Result<T> = std::result::Result<T, &'static str>;

#[derive(clap::Args)]
pub(crate) struct Options {
    /// Owner-private JSON with the A2A endpoint and credential file paths.
    #[arg(long)]
    binding: PathBuf,
    /// Process at most one queued message, then exit.
    #[arg(long)]
    once: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mailbox: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    agent_card_url: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    stream: bool,
    hub_port: u16,
    hub_token_file: PathBuf,
    agent_token_file: Option<PathBuf>,
}

fn is_false(value: &bool) -> bool {
    !value
}

impl Binding {
    fn read(path: &Path) -> Result<Self> {
        let mut bytes = Vec::new();
        open_private_file(path)
            .map_err(|_| "a2a_binding_unavailable")?
            .take(MAX_PRIVATE_CONFIG_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "a2a_binding_unavailable")?;
        if bytes.len() as u64 > MAX_PRIVATE_CONFIG_BYTES {
            return Err("invalid_a2a_binding");
        }
        let mut binding: Self = serde_json::from_value(
            mcp_request::strict_json(&bytes).map_err(|_| "invalid_a2a_binding")?,
        )
        .map_err(|_| "invalid_a2a_binding")?;
        if binding.endpoint.is_some() == binding.agent_card_url.is_some() {
            return Err("invalid_a2a_binding");
        }
        let mailbox = binding.mailbox();
        if !p_999k::grok_wake::valid_id(mailbox)
            || !mailbox
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
        {
            return Err("invalid_a2a_binding");
        }
        // An explicit default must resume tasks with the legacy profile digest.
        if mailbox == MAILBOX {
            binding.mailbox = None;
        }
        Ok(binding)
    }

    fn mailbox(&self) -> &str {
        self.mailbox.as_deref().unwrap_or(MAILBOX)
    }
}

struct Agent {
    client: Client,
    endpoint: Url,
    stream: bool,
    token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Submission {
    Message(AgentMessage),
    Task(Task),
    #[serde(skip)]
    Pending(String),
}

#[derive(Deserialize)]
struct AgentMessage {
    role: String,
    parts: Vec<Part>,
}

#[derive(Deserialize)]
struct Part {
    text: Option<String>,
}

#[derive(Deserialize)]
struct Artifact {
    #[serde(rename = "artifactId")]
    id: Option<String>,
    parts: Vec<Part>,
}

#[derive(Deserialize)]
struct Task {
    id: String,
    status: TaskStatus,
    #[serde(default)]
    artifacts: Vec<Artifact>,
}

#[derive(Deserialize)]
struct TaskStatus {
    state: TaskState,
    message: Option<AgentMessage>,
}

#[derive(Deserialize)]
enum TaskState {
    #[serde(rename = "TASK_STATE_SUBMITTED")]
    Submitted,
    #[serde(rename = "TASK_STATE_WORKING")]
    Working,
    #[serde(rename = "TASK_STATE_COMPLETED")]
    Completed,
    #[serde(rename = "TASK_STATE_FAILED")]
    Failed,
    #[serde(rename = "TASK_STATE_CANCELED")]
    Canceled,
    #[serde(rename = "TASK_STATE_REJECTED")]
    Rejected,
    #[serde(rename = "TASK_STATE_INPUT_REQUIRED")]
    InputRequired,
    #[serde(rename = "TASK_STATE_AUTH_REQUIRED")]
    AuthRequired,
}

fn reply_text<'a>(parts: impl Iterator<Item = &'a Part>) -> Result<String> {
    let body = parts
        .filter_map(|part| part.text.as_deref())
        .filter(|text| !text.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if body.is_empty() || body.len() > MAX_REPLY_BYTES {
        return Err("a2a_reply_requires_supported_text");
    }
    Ok(body)
}

impl AgentMessage {
    fn answer(&self) -> Result<String> {
        if self.role != "ROLE_AGENT" {
            return Err("a2a_reply_role_mismatch");
        }
        reply_text(self.parts.iter())
    }
}

impl Task {
    fn answer(&self) -> Result<String> {
        let parts = || self.artifacts.iter().flat_map(|artifact| &artifact.parts);
        if parts().any(|part| part.text.is_some()) {
            return reply_text(parts());
        }
        self.status
            .message
            .as_ref()
            .ok_or("a2a_reply_requires_supported_text")?
            .answer()
    }
}

// Discovery may use a local fixture only when the operator selected its exact
// loopback IP. For DNS names, filter each connection's actual address list.
struct DiscoveryDns;

fn remote_address(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => {
            !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_multicast()
                && !ip.is_broadcast()
                && ip.octets()[0] != 0
                && !(ip.octets()[0] == 100 && (64..=127).contains(&ip.octets()[1]))
        }
        IpAddr::V6(ip) => ip.segments()[0] & 0xe000 == 0x2000,
    }
}

impl reqwest::dns::Resolve for DiscoveryDns {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            let addresses: Vec<_> = tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            if addresses.is_empty() || addresses.iter().any(|addr| !remote_address(addr.ip())) {
                return Err(std::io::Error::other("invalid_a2a_discovery_address").into());
            }
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

fn endpoint_url(raw: &str) -> Result<Url> {
    let endpoint = Url::parse(raw).map_err(|_| "invalid_a2a_endpoint")?;
    let loopback = matches!(endpoint.host_str(), Some("127.0.0.1" | "[::1]"));
    if !matches!(endpoint.scheme(), "http" | "https")
        || (endpoint.scheme() == "http" && !loopback)
        || endpoint.host().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err("invalid_a2a_endpoint_or_credential_path");
    }
    Ok(endpoint)
}

fn request_response(
    mut request: reqwest::blocking::RequestBuilder,
    token: Option<&str>,
) -> Result<reqwest::blocking::Response> {
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request.send().map_err(|_| "a2a_transport_uncertain")?;
    if !response.status().is_success() {
        return Err("a2a_request_rejected");
    }
    Ok(response)
}

fn request_bytes(
    request: reqwest::blocking::RequestBuilder,
    token: Option<&str>,
) -> Result<Vec<u8>> {
    let response = request_response(request, token)?;
    let mut bytes = Vec::new();
    response
        .take(MAX_RESPONSE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "a2a_transport_uncertain")?;
    if bytes.len() as u64 > MAX_RESPONSE_BYTES {
        return Err("a2a_response_too_large");
    }
    Ok(bytes)
}

fn rpc_result<T: DeserializeOwned>(id: u8, bytes: &[u8]) -> Result<T> {
    let reply = mcp_request::strict_json(bytes).map_err(|_| "invalid_a2a_response")?;
    if reply["jsonrpc"] != "2.0" || reply["id"] != id || reply.get("error").is_some() {
        return Err("a2a_request_rejected");
    }
    serde_json::from_value(reply["result"].clone()).map_err(|_| "invalid_a2a_response")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
enum StreamEvent {
    Task(Task),
    Message(AgentMessage),
    StatusUpdate {
        task_id: String,
        status: TaskStatus,
    },
    ArtifactUpdate {
        task_id: String,
        artifact: Artifact,
        #[serde(default)]
        append: bool,
    },
}

fn merge_event(last: Option<Submission>, event: StreamEvent) -> Result<Submission> {
    let previous = match last {
        Some(Submission::Task(task))
            if matches!(task.status.state, TaskState::Submitted | TaskState::Working) =>
        {
            Some(task)
        }
        None => None,
        _ => return Err("invalid_a2a_response"),
    };
    if previous.is_some() && matches!(event, StreamEvent::Message(_)) {
        return Err("invalid_a2a_response");
    }
    let task_for = |id: String| -> Result<Task> {
        match previous {
            Some(task) if task.id != id => Err("a2a_task_id_mismatch"),
            Some(task) => Ok(task),
            None => Ok(Task {
                id,
                status: TaskStatus {
                    state: TaskState::Working,
                    message: None,
                },
                artifacts: vec![],
            }),
        }
    };
    let task = match event {
        StreamEvent::Message(m) => return Ok(Submission::Message(m)),
        StreamEvent::Task(mut task) => {
            let previous = task_for(task.id.clone())?;
            if task.artifacts.is_empty() {
                task.artifacts = previous.artifacts;
            }
            task
        }
        StreamEvent::StatusUpdate { task_id, status } => {
            let mut task = task_for(task_id)?;
            task.status = status;
            task
        }
        StreamEvent::ArtifactUpdate {
            task_id,
            mut artifact,
            append,
        } => {
            let mut task = task_for(task_id)?;
            if artifact.id.as_deref().is_none_or(str::is_empty) {
                return Err("invalid_a2a_response");
            }
            match task.artifacts.iter_mut().find(|a| a.id == artifact.id) {
                Some(existing) if append => {
                    if let Some(tail) = existing.parts.last_mut().and_then(|p| p.text.as_mut())
                        && let Some(head) = artifact.parts.first_mut().and_then(|p| p.text.take())
                    {
                        tail.push_str(&head);
                    }
                    existing
                        .parts
                        .extend(artifact.parts.into_iter().filter(|p| p.text.is_some()));
                }
                Some(existing) => *existing = artifact,
                None => task.artifacts.push(artifact),
            }
            task
        }
    };
    Ok(Submission::Task(task))
}

fn read_stream(reader: impl Read, on_task: impl FnOnce(&str) -> Result<()>) -> Result<Submission> {
    let mut input = BufReader::new(reader.take(MAX_RESPONSE_BYTES + 1))
        .bytes()
        .enumerate();
    let mut on_task = Some(on_task);
    let mut last = None;
    let mut first_line = true;
    let mut after_cr = false;
    let mut frame = String::new();
    let mut bytes = Vec::new();
    loop {
        match input.next() {
            Some((offset, Ok(byte))) => {
                if offset >= MAX_RESPONSE_BYTES as usize {
                    return Err("a2a_response_too_large");
                }
                // CR ends a line immediately. A following LF belongs to the same break.
                let skip = after_cr && byte == b'\n';
                after_cr = byte == b'\r';
                if skip {
                    continue;
                }
                if !matches!(byte, b'\r' | b'\n') {
                    bytes.push(byte);
                    continue;
                }
            }
            // Poll a known task if its stream is interrupted or times out.
            Some((_, Err(_))) if last.is_some() => break,
            Some((_, Err(_))) => return Err("a2a_transport_uncertain"),
            None if bytes.is_empty() && frame.is_empty() => break,
            None => {} // Flush the final line and event on clean EOF.
        }
        let mut line = std::str::from_utf8(&bytes).map_err(|_| "invalid_a2a_response")?;
        if first_line {
            line = line.strip_prefix('\u{feff}').unwrap_or(line);
            first_line = false;
        }
        if line.is_empty() && !frame.is_empty() {
            let event: StreamEvent = rpc_result(1, frame.as_bytes())?;
            let submission = merge_event(last, event)?;
            if let Submission::Task(task) = &submission
                && let Some(save) = on_task.take()
            {
                save(&task.id)?;
            }
            last = Some(submission);
            frame.clear();
        } else if let Some(data) = line.strip_prefix("data:") {
            frame.push_str(data.strip_prefix(' ').unwrap_or(data));
            frame.push('\n');
        }
        bytes.clear();
    }
    match last.ok_or("invalid_a2a_response")? {
        Submission::Task(task)
            if matches!(task.status.state, TaskState::Submitted | TaskState::Working) =>
        {
            Ok(Submission::Pending(task.id))
        }
        terminal => Ok(terminal),
    }
}

impl Agent {
    fn new(binding: &Binding) -> Result<Self> {
        if binding
            .agent_token_file
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
        {
            return Err("invalid_a2a_endpoint_or_credential_path");
        }
        let mut client = Client::builder();
        if let Some(raw) = &binding.agent_card_url {
            let card = endpoint_url(raw)?;
            match card.host() {
                Some(url::Host::Ipv4(ip))
                    if !remote_address(ip.into()) && ip != std::net::Ipv4Addr::LOCALHOST =>
                {
                    return Err("invalid_a2a_discovery_address");
                }
                Some(url::Host::Ipv6(ip))
                    if !remote_address(ip.into()) && ip != std::net::Ipv6Addr::LOCALHOST =>
                {
                    return Err("invalid_a2a_discovery_address");
                }
                _ => {}
            }
            client = client.dns_resolver(std::sync::Arc::new(DiscoveryDns));
        }
        let client = client
            .no_proxy()
            .redirect(Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(8))
            .build()
            .map_err(|_| "a2a_client_unavailable")?;
        let token = binding
            .agent_token_file
            .as_deref()
            .map(crate::stdio_mcp::bearer)
            .transpose()
            .map_err(|_| "a2a_credential_unavailable")?;
        let endpoint = match (&binding.endpoint, &binding.agent_card_url) {
            (Some(endpoint), None) => endpoint_url(endpoint)?,
            (None, Some(card)) => {
                let card = endpoint_url(card)?;
                let bytes = request_bytes(client.get(card.clone()), token.as_deref())?;
                let value =
                    mcp_request::strict_json(&bytes).map_err(|_| "invalid_a2a_agent_card")?;
                let interface = match value.get("supportedInterfaces") {
                    Some(interfaces) => interfaces
                        .as_array()
                        .and_then(|entries| {
                            entries.iter().find(|entry| {
                                entry["protocolBinding"] == "JSONRPC"
                                    && entry["protocolVersion"] == "1.0"
                            })
                        })
                        .ok_or("invalid_a2a_agent_card")?,
                    None => &value,
                };
                let url = endpoint_url(interface["url"].as_str().ok_or("invalid_a2a_agent_card")?)?;
                if url.origin() != card.origin() {
                    return Err("a2a_credential_origin_mismatch");
                }
                url
            }
            _ => return Err("invalid_a2a_binding"),
        };
        Ok(Self {
            client,
            endpoint,
            token,
            stream: binding.stream,
        })
    }

    fn request(&self, id: u8, method: &str, params: Value) -> reqwest::blocking::RequestBuilder {
        self.client
            .post(self.endpoint.clone())
            .header("A2A-Version", "1.0")
            .json(&json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params}))
    }

    fn send(
        &self,
        message_id: &str,
        body: &str,
        on_task: impl FnOnce(&str) -> Result<()>,
    ) -> Result<Submission> {
        let params = json!({
            "message":{"messageId":message_id,"role":"ROLE_USER","parts":[{"text":body}]},
            "configuration":{"returnImmediately":true,"historyLength":0,"acceptedOutputModes":["text/plain"]}
        });
        if self.stream {
            let request = self
                .request(1, "SendStreamingMessage", params)
                .header("Accept", "text/event-stream");
            read_stream(request_response(request, self.token.as_deref())?, on_task)
        } else {
            let request = self.request(1, "SendMessage", params);
            let result = rpc_result(1, &request_bytes(request, self.token.as_deref())?)?;
            if let Submission::Task(task) = &result {
                on_task(&task.id)?;
            }
            Ok(result)
        }
    }

    fn get_task(&self, id: &str) -> Result<Task> {
        let method = "GetTask";
        let request = self.request(2, method, json!({"id":id,"historyLength":0}));
        let task: Task = rpc_result(2, &request_bytes(request, self.token.as_deref())?)?;
        if task.id != id {
            return Err("a2a_task_id_mismatch");
        }
        Ok(task)
    }
}

struct Receiver<'a> {
    hub: &'a dyn Transport,
    mailbox: &'a str,
    profile: String,
}

fn digest(value: &impl Serialize) -> Result<String> {
    let bytes = serde_json::to_vec(value).map_err(|_| "invalid_a2a_payload")?;
    Ok(Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

impl<'a> Receiver<'a> {
    fn new(hub: &'a dyn Transport, binding: &'a Binding) -> Result<Self> {
        Ok(Self {
            hub,
            mailbox: binding.mailbox(),
            profile: digest(binding)?,
        })
    }

    fn call<T: DeserializeOwned>(&self, action: Action) -> Result<T> {
        let value = self.hub.call(Request {
            recipient: self.mailbox.into(),
            session_id: self.mailbox.into(),
            profile_id: self.profile.clone(),
            action,
        })?;
        serde_json::from_value(value).map_err(|_| "invalid_receiver_response")
    }

    fn renew(&self, delivery: &Delivery) -> Result<()> {
        self.call::<i64>(Action::Renew {
            message_id: delivery.message.id.clone(),
            receipt: delivery.receipt.clone(),
            lease_seconds: LEASE_SECONDS,
        })?;
        Ok(())
    }

    fn complete(&self, delivery: &Delivery, body: Option<String>, failure: bool) -> Result<()> {
        if !failure && let Some(body) = &body {
            self.call::<Record>(Action::Reconcile {
                message_id: delivery.message.id.clone(),
                receipt: delivery.receipt.clone(),
                answer_digest: digest(body)?,
            })?;
        }
        self.call::<Value>(Action::Complete {
            message_id: delivery.message.id.clone(),
            receipt: delivery.receipt.clone(),
            body,
            failure,
        })?;
        Ok(())
    }

    fn process(&self, agent: &Agent) -> Result<bool> {
        let Some(delivery) = self.call::<Option<Delivery>>(Action::Claim {
            lease_seconds: LEASE_SECONDS,
        })?
        else {
            return Ok(false);
        };
        let message = &delivery.message;
        if message.envelope.in_reply_to.is_some() {
            self.complete(&delivery, None, true)?;
            return Ok(true);
        }
        let prior = if delivery.attempt == 1 {
            None
        } else {
            Some(
                self.call::<Record>(Action::Load {
                    message_id: message.id.clone(),
                    receipt: delivery.receipt.clone(),
                })
                .map_err(|_| "a2a_submission_requires_reconciliation")?,
            )
        };
        let mut task = if let Some(record) = prior.filter(|r| !r.can_begin(delivery.attempt)) {
            let id = record
                .admission_id
                .ok_or("a2a_submission_requires_reconciliation")?;
            self.renew(&delivery)?;
            agent.get_task(&id)?
        } else {
            let mut record = self.call::<Record>(Action::Begin {
                message_id: message.id.clone(),
                receipt: delivery.receipt.clone(),
                payload_digest: digest(&message.envelope.body)?,
            })?;
            self.renew(&delivery)?;
            let input_id = record.input_id.clone();
            match agent.send(&input_id, &message.envelope.body, |id| {
                record.admission_id = Some(id.into());
                record.stage = "admitted".into();
                self.call::<Record>(Action::Update {
                    receipt: delivery.receipt.clone(),
                    record: Box::new(record),
                })?;
                Ok(())
            })? {
                Submission::Message(reply) => {
                    self.complete(&delivery, Some(reply.answer()?), false)?;
                    return Ok(true);
                }
                Submission::Task(task) => task,
                Submission::Pending(id) => {
                    self.renew(&delivery)?;
                    agent.get_task(&id)?
                }
            }
        };
        loop {
            match task.status.state {
                TaskState::Submitted | TaskState::Working => {
                    thread::sleep(POLL_INTERVAL);
                    self.renew(&delivery)?;
                    task = agent.get_task(&task.id)?;
                }
                TaskState::Completed => {
                    self.complete(&delivery, Some(task.answer()?), false)?;
                    return Ok(true);
                }
                TaskState::InputRequired | TaskState::AuthRequired => {
                    return Err("a2a_task_requires_action_at_the_agent");
                }
                TaskState::Failed | TaskState::Canceled | TaskState::Rejected => {
                    self.complete(
                        &delivery,
                        Some("The A2A agent ended the task without an answer.".into()),
                        true,
                    )?;
                    return Ok(true);
                }
            }
        }
    }
}

pub(crate) fn run(options: &Options) -> Result<()> {
    let binding = Binding::read(&options.binding)?;
    let agent = Agent::new(&binding)?;
    let hub = HubClient::new(binding.hub_port, binding.hub_token_file.clone())?;
    let receiver = Receiver::new(&hub, &binding)?;
    loop {
        let worked = receiver.process(&agent)?;
        if options.once {
            return Ok(());
        }
        if !worked {
            thread::sleep(POLL_INTERVAL);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use p_999k::{Envelope, Queue, private_file::replace_private, receiver_api};

    fn private_home() -> tempfile::TempDir {
        use std::os::unix::fs::PermissionsExt;
        tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    }

    fn binding(mailbox: Option<&str>) -> Result<Binding> {
        let home = private_home();
        let path = home.path().join("binding.json");
        let mut config =
            json!({"endpoint":"http://127.0.0.1", "hub_port":1, "hub_token_file":"/test/token"});
        if let Some(name) = mailbox {
            config["mailbox"] = json!(name);
        }
        replace_private(&path, config.to_string().as_bytes()).unwrap();
        Binding::read(&path)
    }

    #[test]
    fn default_mailbox_preserves_existing_profile() {
        let legacy = br#"{"endpoint":"http://127.0.0.1","hub_port":1,"hub_token_file":"/test/token","agent_token_file":null}"#;
        for name in [None, Some("a2a")] {
            let binding = binding(name).unwrap();
            assert_eq!(binding.mailbox(), "a2a");
            assert_eq!(serde_json::to_vec(&binding).unwrap(), legacy);
        }
    }

    #[test]
    fn rejects_invalid_mailboxes() {
        for name in [
            "",
            "../evil",
            "A2A",
            "bad name",
            "a:b",
            "a.b",
            "é",
            "a\nb",
            &"a".repeat(129),
        ] {
            assert_eq!(binding(Some(name)).err(), Some("invalid_a2a_binding"));
        }
        assert!(binding(Some(&"a".repeat(128))).is_ok());
    }

    struct LocalHub {
        db: PathBuf,
        registry: PathBuf,
    }

    impl Transport for LocalHub {
        fn call(&self, request: Request) -> Result<Value> {
            receiver_api::execute(&self.db, &self.registry, "test-worker", request, || Ok(()))
                .map_err(|_| "receiver_rejected")
        }
    }

    struct MockReply {
        route: &'static str,
        method: Option<&'static str>,
        status: &'static str,
        body: String,
    }

    fn mock_agent(
        replies: impl FnOnce(&str) -> Vec<MockReply>,
        authenticated: bool,
    ) -> (String, thread::JoinHandle<()>) {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let replies = replies(&base);
        let server = thread::spawn(move || {
            for reply in replies {
                let (socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(socket);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert_ne!(reader.read_line(&mut headers).unwrap(), 0);
                }
                assert_eq!(headers.lines().next(), Some(reply.route));
                let headers = headers.to_ascii_lowercase();
                assert_eq!(
                    headers.contains("authorization: bearer synthetic-token\r\n"),
                    authenticated
                );
                if let Some(method) = reply.method {
                    let length = headers
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length: "))
                        .unwrap()
                        .parse()
                        .unwrap();
                    let mut body = vec![0; length];
                    reader.read_exact(&mut body).unwrap();
                    let rpc: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(rpc["method"], method);
                    if method == "SendStreamingMessage" {
                        assert!(headers.contains("accept: text/event-stream\r\n"));
                    } else if method == "GetTask" {
                        assert_eq!(rpc["params"]["id"], "fixture-task");
                    }
                }
                let mime = if reply.method == Some("SendStreamingMessage") {
                    "text/event-stream"
                } else {
                    "application/json"
                };
                write!(reader.get_mut(), "HTTP/1.1 {}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",reply.status,reply.body.len(),reply.body).unwrap();
            }
        });
        (base, server)
    }

    fn rpc_reply(id: u8, result: Value) -> String {
        json!({"jsonrpc":"2.0","id":id,"result":result}).to_string()
    }

    fn card(body: String) -> MockReply {
        MockReply {
            route: "GET /card HTTP/1.1",
            method: None,
            status: "200 OK",
            body,
        }
    }

    fn post(method: &'static str, body: String) -> MockReply {
        MockReply {
            route: "POST /rpc HTTP/1.1",
            method: Some(method),
            status: "200 OK",
            body,
        }
    }

    #[test]
    fn card_discovers_authenticated_agent() {
        let (base, server) = mock_agent(
            |base| {
                vec![
                    card(json!({"url":"https://example.invalid/legacy","supportedInterfaces":[
                        {"url":"https://example.invalid/grpc","protocolBinding":"GRPC","protocolVersion":"1.0"},
                        {"url":format!("{base}/rpc"),"protocolBinding":"JSONRPC","protocolVersion":"1.0"}
                    ]}).to_string()),
                    post(
                        "SendMessage",
                        rpc_reply(
                            1,
                            json!({"message":{"role":"ROLE_AGENT","parts":[{"text":"ok"}]}}),
                        ),
                    ),
                ]
            },
            true,
        );
        let home = private_home();
        let token = home.path().join("agent-token");
        replace_private(&token, b"synthetic-token").unwrap();
        let mut config = binding(None).unwrap();
        config.endpoint = None;
        config.agent_card_url = Some(format!("{base}/card"));
        config.agent_token_file = Some(token);
        let agent = Agent::new(&config).unwrap();
        let Submission::Message(message) = agent.send("fixture", "question", |_| Ok(())).unwrap()
        else {
            panic!("expected message")
        };
        assert_eq!(message.answer(), Ok("ok".into()));
        server.join().unwrap();
    }

    #[test]
    fn card_validates_both_urls() {
        let mut config = binding(None).unwrap();
        config.endpoint = None;
        let invalid = "http://192.0.2.1";
        config.agent_card_url = Some(invalid.into());
        assert_eq!(
            Agent::new(&config).err(),
            Some("invalid_a2a_endpoint_or_credential_path")
        );
        for (body, error) in [
            (
                json!({"url":invalid}),
                "invalid_a2a_endpoint_or_credential_path",
            ),
            (
                json!({"url":"http://127.0.0.1:1/rpc"}),
                "a2a_credential_origin_mismatch",
            ),
            (
                json!({"url":"https://10.0.0.1/rpc"}),
                "a2a_credential_origin_mismatch",
            ),
            (json!({}), "invalid_a2a_agent_card"),
            (
                json!({"supportedInterfaces":[],"url":invalid}),
                "invalid_a2a_agent_card",
            ),
        ] {
            let (base, server) = mock_agent(|_| vec![card(body.to_string())], false);
            config.agent_card_url = Some(format!("{base}/card"));
            assert_eq!(Agent::new(&config).err(), Some(error));
            server.join().unwrap();
        }
    }

    #[test]
    fn discovery_rejects_private_card_addresses() {
        let mut config = binding(None).unwrap();
        config.endpoint = None;
        for addr in ["10.0.0.1", "169.254.1.1", "[fc00::1]", "[::ffff:127.0.0.1]"] {
            config.agent_card_url = Some(format!("https://{addr}/card"));
            assert_eq!(
                Agent::new(&config).err(),
                Some("invalid_a2a_discovery_address")
            );
        }
    }

    #[test]
    fn authenticated_card_keeps_bearer_on_configured_origin() {
        let (base, server) = mock_agent(
            |_| {
                vec![card(
                    json!({"url":"https://example.invalid/rpc"}).to_string(),
                )]
            },
            true,
        );
        let home = private_home();
        let token = home.path().join("agent-token");
        replace_private(&token, b"synthetic-token").unwrap();
        let mut config = binding(None).unwrap();
        config.agent_token_file = Some(token);
        config.endpoint = None;
        config.agent_card_url = Some(format!("{base}/card"));
        assert_eq!(
            Agent::new(&config).err(),
            Some("a2a_credential_origin_mismatch")
        );
        server.join().unwrap();
    }

    #[test]
    fn plaintext_endpoint_requires_exact_loopback_address() {
        for allowed in ["http://127.0.0.1/rpc", "http://[::1]/rpc"] {
            assert!(endpoint_url(allowed).is_ok());
        }
        for rejected in ["http://localhost/rpc", "http://127.0.0.2/rpc"] {
            assert!(endpoint_url(rejected).is_err());
        }
    }

    #[test]
    fn binding_requires_one_endpoint_source() {
        let home = private_home();
        let path = home.path().join("binding");
        let mut config = binding(None).unwrap();
        config.agent_card_url = config.endpoint.clone();
        for both in [true, false] {
            if !both {
                config.agent_card_url = None;
                config.endpoint = None;
            }
            replace_private(&path, &serde_json::to_vec(&config).unwrap()).unwrap();
            assert_eq!(Binding::read(&path).err(), Some("invalid_a2a_binding"));
        }
    }

    #[test]
    fn stream_completes_or_recovers_admitted_task() {
        let task = |state| json!({"id":"fixture-task","contextId":"fixture-context","status":{"state":state}});
        let working = format!(
            ": heartbeat\r\ndata: {}\r\n\r\n",
            rpc_reply(1, json!({"task":task("TASK_STATE_WORKING")}))
        );
        let mut completed = task("TASK_STATE_COMPLETED");
        completed["artifacts"] =
            json!([{"artifactId":"answer","parts":[{"text":"fixture answer"}]}]);
        for recover in [false, true] {
            let (base, server) = mock_agent(
                |_| {
                    if recover {
                        let mut failure = post("GetTask", String::new());
                        failure.status = "503 Unavailable";
                        vec![
                            post("SendStreamingMessage", working.clone()),
                            failure,
                            post("GetTask", rpc_reply(2, completed.clone())),
                        ]
                    } else {
                        let frame =
                            rpc_reply(1, json!({"task":completed})).replacen(',', ",\ndata:", 1);
                        vec![post(
                            "SendStreamingMessage",
                            format!("{working}data: {frame}\n\n"),
                        )]
                    }
                },
                false,
            );
            let home = private_home();
            let hub = LocalHub {
                db: home.path().join("queue"),
                registry: home.path().join("registration"),
            };
            replace_private(&hub.registry,br#"{"peer":{"mailbox":"peer","revoked":false},"a2a":{"mailbox":"a2a","revoked":false}}"#).unwrap();
            replace_private(&hub.db, b"").unwrap();
            let mut queue = Queue::open(&hub.db).unwrap();
            let id = queue
                .send(Envelope {
                    sender: "peer".into(),
                    recipient: "a2a".into(),
                    body: "question".into(),
                    correlation_id: None,
                    in_reply_to: None,
                    idempotency_key: None,
                })
                .unwrap()
                .message
                .id;
            let mut config = binding(None).unwrap();
            config.endpoint = Some(format!("{base}/rpc"));
            config.stream = true;
            let agent = Agent::new(&config).unwrap();
            let receiver = Receiver::new(&hub, &config).unwrap();
            if recover {
                assert_eq!(receiver.process(&agent), Err("a2a_request_rejected"));
                rusqlite::Connection::open(&hub.db)
                    .unwrap()
                    .execute("UPDATE messages SET lease_until_ms=0 WHERE id=?1", [&id])
                    .unwrap();
            }
            assert_eq!(
                Receiver::new(&hub, &config).unwrap().process(&agent),
                Ok(true)
            );
            let trace = Queue::trace_message(&hub.db, &id).unwrap().unwrap();
            assert!(trace.acknowledged_at_ms.is_some());
            assert_eq!(trace.linked_replies.len(), 1);
            let reply = queue
                .receive("peer", Duration::from_secs(1))
                .unwrap()
                .unwrap();
            assert_eq!(reply.message.envelope.in_reply_to.as_ref(), Some(&id));
            assert_eq!(reply.message.envelope.body, "fixture answer");
            server.join().unwrap();
        }
    }

    fn stream_result(bytes: &[u8]) -> Result<Submission> {
        read_stream(bytes, |_| Ok(()))
    }

    #[test]
    fn interrupted_stream_only_polls_a_complete_saved_task() {
        struct Timeout;
        impl Read for Timeout {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::TimedOut.into())
            }
        }

        let event = rpc_reply(
            1,
            json!({"task":{"id":"one","status":{"state":"TASK_STATE_WORKING"}}}),
        );
        for (prefix, ending) in [
            ("", "\n\n"),
            ("\u{feff}", "\r\n\r\n"),
            ("", "\r\r"),
            ("\u{feff}", "\n\r"),
            ("", "\r\n\n"),
        ] {
            let frame = format!("{prefix}data: {event}{ending}");
            let mut saved = false;
            let result = read_stream(frame.as_bytes().chain(Timeout), |id| {
                assert_eq!(id, "one");
                saved = true;
                Ok(())
            });
            assert!(saved);
            assert!(matches!(result, Ok(Submission::Pending(id)) if id == "one"));
        }
        let frame = format!("data: {event}\n\n");
        let partial = frame.trim_end().as_bytes().chain(Timeout);
        assert_eq!(
            read_stream(partial, |_| panic!()).err(),
            Some("a2a_transport_uncertain")
        );
        assert_eq!(
            read_stream(frame.as_bytes(), |_| Err("save_failed")).err(),
            Some("save_failed")
        );
    }

    #[test]
    fn mixed_stream_line_endings_preserve_multiline_data() {
        let event = rpc_reply(
            1,
            json!({"message":{"role":"ROLE_AGENT","parts":[{"text":"answer"}]}}),
        );
        let data = event.replacen(',', ",\r\ndata: ", 1);
        let stream = format!("\u{feff}: heartbeat\rdata: {data}\n\r");
        let Submission::Message(reply) = stream_result(stream.as_bytes()).unwrap() else {
            panic!("expected agent message")
        };
        assert_eq!(reply.answer(), Ok("answer".into()));
    }

    #[test]
    fn stream_assembles_artifact_chunks_before_completion() {
        let frames = [
            json!({"task":{"id":"one","status":{"state":"TASK_STATE_WORKING"}}}),
            json!({"artifactUpdate":{"taskId":"one","artifact":{"artifactId":"answer","parts":[{"text":"hel"}]}}}),
            json!({"artifactUpdate":{"taskId":"one","append":true,"artifact":{"artifactId":"answer","parts":[{"text":"lo"}]}}}),
            json!({"statusUpdate":{"taskId":"one","status":{"state":"TASK_STATE_COMPLETED"}}}),
        ];
        let stream = frames
            .map(|f| format!("data: {}\n\n", rpc_reply(1, f)))
            .concat();
        let Submission::Task(task) = stream_result(stream.as_bytes()).unwrap() else {
            panic!("expected task")
        };
        assert_eq!(task.answer(), Ok("hello".into()));
        assert!(matches!(task.status.state, TaskState::Completed));
        assert_eq!(
            stream_result(
                stream
                    .replace(r#""taskId":"one""#, r#""taskId":"two""#)
                    .as_bytes()
            )
            .err(),
            Some("a2a_task_id_mismatch")
        );
    }

    #[test]
    fn stream_handles_agent_messages_and_rejects_invalid_events() {
        let frame = rpc_reply(
            1,
            json!({"message":{"role":"ROLE_AGENT","parts":[{"text":"answer"}]}}),
        );
        let Submission::Message(reply) =
            stream_result(format!("data: {frame}").as_bytes()).unwrap()
        else {
            panic!("expected agent message")
        };
        assert_eq!(reply.answer(), Ok("answer".into()));
        assert_eq!(
            stream_result(b"data: {").err(),
            Some("invalid_a2a_response")
        );
        let tasks: String = ["one", "two"]
            .map(|id| {
                format!(
                    "data: {}\n\n",
                    rpc_reply(
                        1,
                        json!({"task":{"id":id,"status":{"state":"TASK_STATE_WORKING"}}})
                    )
                )
            })
            .concat();
        assert_eq!(
            stream_result(tasks.as_bytes()).err(),
            Some("a2a_task_id_mismatch")
        );
    }

    #[test]
    fn rejects_oversized_stream_and_error_frames() {
        let (base, server) = mock_agent(
            |_| {
                vec![post(
                    "SendStreamingMessage",
                    ":".repeat(MAX_RESPONSE_BYTES as usize + 1),
                )]
            },
            false,
        );
        let mut config = binding(None).unwrap();
        config.stream = true;
        config.endpoint = Some(format!("{base}/rpc"));
        assert_eq!(
            Agent::new(&config)
                .unwrap()
                .send("fixture", "question", |_| Ok(()))
                .err(),
            Some("a2a_response_too_large")
        );
        server.join().unwrap();
        assert_eq!(
            stream_result(br#"data: {"jsonrpc":"2.0","id":1,"error":{}}"#).err(),
            Some("a2a_request_rejected")
        );
    }

    #[test]
    fn custom_mailboxes_claim_and_load_independent_tasks() {
        let home = private_home();
        let hub = LocalHub {
            db: home.path().join("queue"),
            registry: home.path().join("registration.json"),
        };
        let names = ["a2a-review", "a2a_research"];
        let mut registry = json!({});
        for name in ["peer", names[0], names[1]] {
            registry[name] = json!({"mailbox":name,"revoked":false});
        }
        replace_private(&hub.registry, registry.to_string().as_bytes()).unwrap();
        let mut queue = Queue::open(&hub.db).unwrap();
        let mut loads = Vec::new();
        for name in names {
            queue
                .send(Envelope {
                    sender: "peer".into(),
                    recipient: name.into(),
                    body: "fixture".into(),
                    correlation_id: None,
                    in_reply_to: None,
                    idempotency_key: None,
                })
                .unwrap();
            let config = binding(Some(name)).unwrap();
            let receiver = Receiver::new(&hub, &config).unwrap();
            let delivery: Delivery = receiver
                .call(Action::Claim {
                    lease_seconds: LEASE_SECONDS,
                })
                .unwrap();
            let message_id = delivery.message.id;
            let receipt = delivery.receipt;
            let mut record: Record = receiver
                .call(Action::Begin {
                    message_id: message_id.clone(),
                    receipt: receipt.clone(),
                    payload_digest: digest(&"fixture").unwrap(),
                })
                .unwrap();
            assert_eq!(record.recipient, name);
            assert_eq!(record.session_id, name);
            record.admission_id = Some(format!("task-{name}"));
            record.stage = "admitted".into();
            receiver
                .call::<Record>(Action::Update {
                    receipt: receipt.clone(),
                    record: Box::new(record),
                })
                .unwrap();
            loads.push(Action::Load {
                message_id,
                receipt,
            });
        }
        for (i, name) in names.into_iter().enumerate() {
            let config = binding(Some(name)).unwrap();
            let receiver = Receiver::new(&hub, &config).unwrap();
            let record: Record = receiver.call(loads[i].clone()).unwrap();
            assert_eq!(record.admission_id, Some(format!("task-{name}")));
            assert!(receiver.call::<Record>(loads[1 - i].clone()).is_err());
        }
    }
}
