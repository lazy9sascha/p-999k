//! The wait contract, as one table. Each case runs on every mailbox route of the packaged
//! profile list, so a new profile gets every case without new test code.
use p_999k::{
    Envelope, Queue,
    mailbox_catalog::{Adapter, HttpProfile, http_profiles},
    mailbox_waits::MAX_BLOCKING_WAITS,
};
use rusqlite::{Connection, params_from_iter, types::Value as Sql};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

/// The recorded results of the Muse, GrokBot and Dot routes.
#[path = "mailbox_contract/recorded.rs"]
mod recorded;

const TIMEOUTS: [u64; 3] = [0, 1, 1000];
/// Time for one request on a busy test computer, on top of the wait itself.
const OVERHEAD: Duration = Duration::from_millis(1500);

fn routes() -> impl Iterator<Item = &'static HttpProfile> + Clone {
    http_profiles()
        .iter()
        .filter(|profile| profile.adapter != Adapter::Receiver)
}

/// These routes do not use the creation time or the key of a stored row.
fn has_reply_table(profile: &HttpProfile) -> bool {
    matches!(
        profile.adapter,
        Adapter::Muse | Adapter::Dot | Adapter::Grok
    )
}

/// Replace the file in one step, because a running hub can read it at any moment.
fn private(path: &Path, payload: &Value) {
    let new = path.with_extension("new");
    fs::write(&new, payload.to_string()).unwrap();
    fs::set_permissions(&new, fs::Permissions::from_mode(0o600)).unwrap();
    fs::rename(new, path).unwrap();
}

struct Row(Vec<(&'static str, Sql)>);
impl Row {
    fn new(id: impl Into<String>, sender: &str, recipient: &str) -> Self {
        let id = id.into();
        Self(vec![
            ("id", id.clone().into()),
            ("conversation_id", id.into()),
            ("sender", sender.to_owned().into()),
            ("recipient", recipient.to_owned().into()),
            ("body", "synthetic".to_owned().into()),
            ("created_at_ms", 1_700_000_000_000_i64.into()),
        ])
    }
    fn set(mut self, column: &'static str, value: impl Into<Sql>) -> Self {
        self.0.retain(|(name, _)| *name != column);
        self.0.push((column, value.into()));
        self
    }
    fn handled(self) -> Self {
        self.set("receipt", "done".to_owned())
            .set("attempts", 1_i64)
            .set("acknowledged_at_ms", 1_700_000_000_001_i64)
    }
}

/// Rows that no wait returns. With only these rows a wait is empty. With one good request
/// after them, a wait returns that request.
struct Case {
    name: &'static str,
    counts: &'static [usize],
    row: fn(String, &HttpProfile) -> Row,
}

/// Each side of a page of 100 rows, and more than two pages.
const MANY: &[usize] = &[99, 100, 101, 250];
const ONE: &[usize] = &[1];

fn good(p: &HttpProfile) -> Row {
    Row::new(format!("good-{}", p.id), "peer", p.id)
}

const CASES: &[Case] = &[
    Case {
        name: "rows of another mailbox",
        counts: &[0, 99, 100, 101, 250],
        row: |id, _| Row::new(id, "peer", "other"),
    },
    Case {
        name: "handled requests",
        counts: MANY,
        row: |id, p| Row::new(id, "peer", p.id).handled(),
    },
    Case {
        name: "rows of an unregistered sender",
        counts: MANY,
        row: |id, p| Row::new(id, "stranger", p.id),
    },
    Case {
        name: "rows of a revoked sender",
        counts: &[250],
        row: |id, p| Row::new(id, "revoked", p.id),
    },
    Case {
        name: "answers to nothing",
        counts: MANY,
        row: |id, p| {
            Row::new(id, "peer", p.id)
                .set("in_reply_to", "missing".to_owned())
                .set("correlation_id", "missing".to_owned())
        },
    },
    Case {
        name: "claimed requests",
        counts: ONE,
        row: |id, p| {
            Row::new(id, "peer", p.id)
                .set("receipt", "held".to_owned())
                .set("attempts", 1_i64)
                .set("lease_until_ms", i64::MAX)
        },
    },
    Case {
        name: "dead letters",
        counts: ONE,
        row: |id, p| Row::new(id, "peer", p.id).set("dead_lettered_at_ms", 1_i64),
    },
    Case {
        name: "binary bodies",
        counts: &[1, 99, 100, 101, 250],
        row: |id, p| Row::new(id, "peer", p.id).set("body", vec![0xff_u8, 0]),
    },
    Case {
        name: "binary senders",
        counts: ONE,
        row: |id, p| Row::new(id, "peer", p.id).set("sender", vec![0xff_u8, 0]),
    },
    Case {
        name: "oversize bodies",
        counts: ONE,
        row: |id, p| Row::new(id, "peer", p.id).set("body", "x".repeat(70_000)),
    },
];

fn empty_home() -> (tempfile::TempDir, PathBuf) {
    let home = tempfile::tempdir().unwrap();
    fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let db = home.path().join("999k-cloud-queue.sqlite3");
    drop(Queue::open(&db).unwrap());
    fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
    (home, db)
}

fn digest(token: &str) -> String {
    Sha256::digest(token)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

struct Hub {
    child: Child,
    port: u16,
    home: tempfile::TempDir,
    db: PathBuf,
}
impl Drop for Hub {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Hub {
    /// One hub with every mailbox route. The routes that no HTTP client may use are on
    /// its private socket.
    fn start() -> Self {
        let (home, db) = empty_home();
        let registry = home.path().join("999k-cloud-registration.json");
        let registrations: serde_json::Map<String, Value> = http_profiles()
            .iter()
            .map(|profile| (profile.id, false))
            .chain([("peer", false), ("other", false), ("revoked", true)])
            .map(|(id, revoked)| (id.into(), json!({"mailbox":id,"revoked":revoked})))
            .collect();
        private(&registry, &Value::Object(registrations));
        let operations = json!(["read", "wait", "reply", "send"]);
        let mut entries = Vec::new();
        for profile in routes() {
            let digest = digest(&token(profile));
            let policy = match profile.adapter {
                Adapter::SharedMailbox => json!({"principals":[{"id":profile.id,
                    "token_sha256":digest,"operations":operations,"send_to":[],
                    "mailboxes":[profile.id],"revoked":false}]}),
                Adapter::Dot => json!({"principal":"999k-cloud-dot","mailbox":"dot",
                    "token_sha256":digest,"enabled":true,"registration":registry}),
                _ => json!({"principal":profile.id,"mailbox":profile.id,
                    "token_sha256":digest,"operations":operations,"enabled":true,
                    "expires_at_ms":u64::MAX,"registration":registry}),
            };
            let policy_path = home.path().join(profile.policy_file);
            private(&policy_path, &policy);
            entries.push(json!({"adapter":profile.id,"route":profile.route,
                "policy":profile.policy_file}));
            match profile.adapter {
                Adapter::Muse => p_999k::muse_mailbox::prepare(&db).unwrap(),
                Adapter::Grok => p_999k::grok_mailbox::prepare(&db).unwrap(),
                Adapter::Dot => p_999k::dot_profile::check(&db, &policy_path, true).unwrap(),
                Adapter::SharedMailbox | Adapter::Receiver => {}
            }
        }
        let manifest = home.path().join("profiles.json");
        private(&manifest, &json!({"profiles":entries}));
        let manifest = manifest.to_str().unwrap();
        Self::serve(home, db, &["--profiles-file", manifest, "--stdio-socket"])
    }

    fn serve(home: tempfile::TempDir, db: PathBuf, options: &[&str]) -> Self {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut child = Command::new(env!("CARGO_BIN_EXE_999k"))
            .env_clear()
            .args(["serve-hub", "--queue"])
            .arg(&db)
            .args(["--port", &port.to_string(), "--seconds", "300"])
            .args(options)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        let hub = Self {
            child,
            port,
            home,
            db,
        };
        assert!(!ready.is_empty(), "the synthetic hub did not start");
        hub
    }

    fn insert(&self, rows: Vec<Row>) {
        let mut db = Connection::open(&self.db).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        let tx = db.transaction().unwrap();
        for Row(columns) in rows {
            let names: Vec<_> = columns.iter().map(|(name, _)| *name).collect();
            let marks = vec!["?"; names.len()].join(",");
            tx.execute(
                &format!("INSERT INTO messages({}) VALUES({marks})", names.join(",")),
                params_from_iter(columns.into_iter().map(|(_, value)| value)),
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }

    fn clear(&self) {
        let db = Connection::open(&self.db).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        db.execute_batch(
            "DELETE FROM muse_mailbox_replies; DELETE FROM grok_mailbox_replies;
             DELETE FROM dot_event_replies; DELETE FROM rpc_requests;
             DELETE FROM messages;",
        )
        .unwrap();
    }

    /// Each value that a delivery can change.
    fn delivery_state(&self) -> Vec<String> {
        let db = Connection::open(&self.db).unwrap();
        let mut rows = db
            .prepare(
                "SELECT quote(id)||quote(receipt)||quote(attempts)||quote(lease_until_ms)
                 ||quote(acknowledged_at_ms)||quote(dead_lettered_at_ms) FROM messages ORDER BY seq",
            )
            .unwrap();
        rows.query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn call(&self, profile: &HttpProfile, tool: &str, arguments: &Value) -> Reply {
        // Muse and GrokBot refuse a second request with the ID of one that is in work.
        static ID: AtomicU64 = AtomicU64::new(1);
        let id = ID.fetch_add(1, Ordering::Relaxed);
        let body = json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
            "params":{"name":format!("p-999k_{tool}"),"arguments":arguments}});
        let started = Instant::now();
        let (status, response) = self.post(profile, &token(profile), &body);
        let took = started.elapsed();
        let value = response["result"]["content"][0]["text"]
            .as_str()
            .and_then(|text| serde_json::from_str::<Value>(text).ok());
        let failed = response["result"]["isError"] == true;
        Reply {
            took,
            value: match value {
                Some(value) if status == "200" && !failed => Ok(value),
                _ => Err(format!("HTTP {status} {response}")),
            },
        }
    }

    /// One MCP message, and the HTTP status and body of its response.
    fn post(&self, profile: &HttpProfile, token: &str, body: &Value) -> (String, Value) {
        self.post_text(profile, token, &body.to_string())
    }

    /// Send one request. The end of the stream closes the connection.
    fn open(&self, profile: &HttpProfile, token: &str, body: &str) -> Box<dyn Read> {
        let host = if profile.private_only {
            "127.0.0.1".into()
        } else {
            format!("127.0.0.1:{}", self.port)
        };
        let request = format!(
            "POST {} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\np999k-tool-names: 1\r\nContent-Length: {}\r\n\r\n{body}",
            profile.route,
            body.len()
        );
        let limit = Some(Duration::from_secs(25));
        if profile.private_only {
            let mut stream = UnixStream::connect(self.home.path().join("mcp.sock")).unwrap();
            stream.set_read_timeout(limit).unwrap();
            stream.write_all(request.as_bytes()).unwrap();
            Box::new(stream)
        } else {
            let mut stream = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
            stream.set_read_timeout(limit).unwrap();
            stream.write_all(request.as_bytes()).unwrap();
            Box::new(stream)
        }
    }

    fn post_text(&self, profile: &HttpProfile, token: &str, body: &str) -> (String, Value) {
        let mut text = String::new();
        self.open(profile, token, body)
            .read_to_string(&mut text)
            .unwrap();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        // A busy hub answers with a status and no body.
        let status = head.split(' ').nth(1).unwrap_or("?");
        let response = serde_json::from_str(body).unwrap_or_else(|_| json!(body));
        (status.into(), response)
    }
}

fn token(profile: &HttpProfile) -> String {
    format!("test-{}", profile.id)
}

struct Reply {
    took: Duration,
    value: Result<Value, String>,
}
impl Reply {
    /// The message ID, `empty`, or the failure.
    fn outcome(&self) -> String {
        match &self.value {
            Ok(value) => match value.get("message") {
                Some(Value::Null) => "empty".into(),
                Some(message) => message["id"].as_str().unwrap_or("no id").into(),
                None => format!("no message key: {value}"),
            },
            Err(error) => format!("failed: {error}"),
        }
    }
}

/// Every broken cell of the table, so that one failure does not hide the others.
#[derive(Default)]
struct Failures(Vec<String>);
impl Failures {
    fn expect(&mut self, cell: &str, wanted: &str, reply: &Reply) {
        let got = reply.outcome();
        if got != wanted {
            self.0.push(format!("{cell}: wanted {wanted}, got {got}"));
        }
    }
    fn expect_busy(&mut self, cell: &str, reply: &Reply) {
        let name = "wait_busy";
        if !matches!(&reply.value, Err(error) if refuses(error, name)) {
            let got = reply.outcome();
            self.0.push(format!("{cell}: wanted {name}, got {got}"));
        }
    }
    fn finish(self) {
        assert!(
            self.0.is_empty(),
            "{} broken cells\n{}",
            self.0.len(),
            self.0.join("\n")
        );
    }
}

/// The shortest wait that can block.
fn one_ms() -> Value {
    json!({"timeout_ms":1})
}

/// A question of this mailbox that has no answer.
fn open_question(profile: &HttpProfile) -> Row {
    Row::new(format!("open-{}", profile.id), profile.id, "peer")
}

/// Run `check` for each route at the same time, on one hub. Each route has one call at a
/// time, so a group of routes stays in the limit of the hub for blocking waits.
fn on_every_route(check: impl Fn(&'static HttpProfile, &mut Failures) + Sync) -> Failures {
    let mut all = Failures::default();
    let check = &check;
    for group in routes().collect::<Vec<_>>().chunks(MAX_BLOCKING_WAITS) {
        thread::scope(|scope| {
            let running: Vec<_> = group
                .iter()
                .map(|profile| {
                    scope.spawn(move || {
                        let mut failures = Failures::default();
                        check(profile, &mut failures);
                        failures.0
                    })
                })
                .collect();
            for route in running {
                all.0.extend(route.join().unwrap());
            }
        });
    }
    all
}

/// Check one state of the queue on every route.
fn plain_waits(
    hub: &Hub,
    name: &str,
    timeouts: &[u64],
    wanted: impl Fn(&HttpProfile) -> String + Sync,
) -> Failures {
    let before = hub.delivery_state();
    let mut failures = on_every_route(|profile, failures| {
        let wanted = wanted(profile);
        // The last call repeats the first. No read position stays in memory.
        for timeout in timeouts.iter().copied().chain([0]) {
            let cell = format!("{} / {name} / {timeout} ms", profile.id);
            let reply = hub.call(profile, "wait", &json!({"timeout_ms":timeout}));
            failures.expect(&cell, &wanted, &reply);
            if reply.took > Duration::from_millis(timeout) + OVERHEAD {
                failures.0.push(format!("{cell}: took {:?}", reply.took));
            }
        }
    });
    if hub.delivery_state() != before {
        failures
            .0
            .push(format!("{name}: a wait changed delivery state"));
    }
    failures
}

#[test]
fn a_plain_wait_finds_the_open_request_on_every_route() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for case in CASES {
        for count in case.counts {
            hub.insert(
                routes()
                    .flat_map(|p| {
                        (0..*count).map(|index| (case.row)(format!("row-{}-{index}", p.id), p))
                    })
                    .collect(),
            );
            let name = format!("{count} {}", case.name);
            // An empty wait uses its full time, so only the last count has the long one.
            let last = case.counts.last() == Some(count);
            let timeouts = if last { &TIMEOUTS[..] } else { &TIMEOUTS[..2] };
            failures
                .0
                .extend(plain_waits(&hub, &name, timeouts, |_| "empty".into()).0);
            hub.insert(routes().map(good).collect());
            let name = format!("{name}, then a request");
            failures
                .0
                .extend(plain_waits(&hub, &name, &TIMEOUTS, |p| format!("good-{}", p.id)).0);
            hub.clear();
        }
    }
    failures.finish();
}

#[test]
fn a_plain_wait_gives_the_oldest_request_on_every_route() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for count in MANY {
        hub.insert(
            routes()
                .flat_map(|p| {
                    (0..*count).map(|index| Row::new(format!("row-{}-{index}", p.id), "peer", p.id))
                })
                .collect(),
        );
        let name = format!("{count} open requests");
        failures
            .0
            .extend(plain_waits(&hub, &name, &TIMEOUTS, |p| format!("row-{}-0", p.id)).0);
        hub.clear();
    }
    // Every unconfirmed answer here is older than the request.
    for count in MANY {
        hub.insert(
            routes()
                .flat_map(|p| {
                    (0..*count)
                        .flat_map(|index| question_and_answer(p, &index.to_string()))
                        .chain([good(p)])
                })
                .collect(),
        );
        let name = format!("{count} older answers, then a request");
        failures
            .0
            .extend(plain_waits(&hub, &name, &TIMEOUTS, |p| format!("good-{}", p.id)).0);
        hub.clear();
    }
    failures.finish();
}

/// A question that `profile` sent, handled by the peer, and its answer.
fn question_and_answer(profile: &HttpProfile, name: &str) -> [Row; 2] {
    let original = format!("{name}-question-{}", profile.id);
    [
        Row::new(original.clone(), profile.id, "peer").handled(),
        Row::new(format!("{name}-answer-{}", profile.id), "peer", profile.id)
            .set("conversation_id", original.clone())
            .set("correlation_id", original.clone())
            .set("in_reply_to", original),
    ]
}

#[test]
fn a_filtered_wait_finds_only_its_answer_on_every_route() {
    let hub = Hub::start();
    let mut rows = Vec::new();
    for profile in routes() {
        rows.push(Row::new(
            format!("open-question-{}", profile.id),
            profile.id,
            "peer",
        ));
        // Older mail of each kind stands before the answer.
        rows.extend(
            (0..150)
                .map(|index| Row::new(format!("old-{}-{index}", profile.id), "peer", profile.id)),
        );
        rows.push(
            Row::new(format!("damaged-{}", profile.id), "peer", profile.id)
                .set("body", vec![0xff_u8, 0]),
        );
        rows.extend(question_and_answer(profile, "first"));
        rows.extend(question_and_answer(profile, "second"));
    }
    hub.insert(rows);
    let before = hub.delivery_state();
    let mut failures = on_every_route(|profile, failures| {
        for (question, wanted) in [
            ("second-question", format!("second-answer-{}", profile.id)),
            ("first-question", format!("first-answer-{}", profile.id)),
            ("open-question", "empty".into()),
        ] {
            for timeout in TIMEOUTS {
                let arguments = json!({"timeout_ms":timeout,
                    "in_reply_to":format!("{question}-{}", profile.id)});
                failures.expect(
                    &format!("{} / {question} / {timeout} ms", profile.id),
                    &wanted,
                    &hub.call(profile, "wait", &arguments),
                );
            }
        }
    });
    if hub.delivery_state() != before {
        failures
            .0
            .push("a filtered wait changed delivery state".into());
    }
    failures.finish();
}

/// A drain loop cannot reply to an answer, so a plain wait never gives one. The answer stays
/// there for a wait that names its question.
#[test]
fn a_plain_wait_gives_no_answer_on_every_route() {
    let hub = Hub::start();
    hub.insert(
        routes()
            .flat_map(|profile| {
                question_and_answer(profile, "first")
                    .into_iter()
                    .chain(question_and_answer(profile, "second"))
                    .chain([good(profile)])
            })
            .collect(),
    );
    on_every_route(|profile, failures| {
        let cell = |step: &str| format!("{} / {step}", profile.id);
        let id = |name: &str| format!("{name}-{}", profile.id);
        let wait = || hub.call(profile, "wait", &json!({"timeout_ms":0}));
        failures.expect(&cell("request"), &id("good"), &wait());
        let replied = hub.call(
            profile,
            "reply",
            &json!({"message_id":id("good"),"body":"done"}),
        );
        if let Err(error) = replied.value {
            failures.0.push(format!("{}: {error}", cell("reply")));
        }
        for name in ["first", "second"] {
            let answer = id(&format!("{name}-answer"));
            let question = id(&format!("{name}-question"));
            let filtered = json!({"timeout_ms":0,"in_reply_to":question});
            failures.expect(&cell(name), "empty", &wait());
            for step in ["by its question", "by its question, again"] {
                let found = hub.call(profile, "wait", &filtered);
                failures.expect(&cell(&format!("{name} {step}")), &answer, &found);
            }
            let confirmed = hub.call(profile, "confirm_terminal", &json!({"message_id":answer}));
            if let Err(error) = confirmed.value {
                failures.0.push(format!("{}: {error}", cell("confirm")));
            }
            let found = hub.call(profile, "wait", &filtered);
            failures.expect(&cell(&format!("{name} confirmed")), "empty", &found);
        }
        failures.expect(&cell("drained"), "empty", &wait());
    })
    .finish();
}

#[test]
fn a_wait_sees_new_mail_and_keeps_its_time_on_every_route() {
    let hub = Hub::start();
    thread::scope(|scope| {
        scope.spawn(|| {
            thread::sleep(Duration::from_millis(700));
            hub.insert(routes().map(good).collect());
        });
        on_every_route(|profile, failures| {
            let reply = hub.call(profile, "wait", &json!({"timeout_ms":8000}));
            let cell = format!("{} / new mail", profile.id);
            failures.expect(&cell, &format!("good-{}", profile.id), &reply);
            if reply.took > Duration::from_secs(4) {
                failures.0.push(format!("{cell}: took {:?}", reply.took));
            }
            // The limit of each route stays the same.
            let long = hub.call(profile, "wait", &json!({"timeout_ms":10001}));
            if long.value.is_ok() {
                failures
                    .0
                    .push(format!("{} / 10001 ms: accepted", profile.id));
            }
        })
        .finish();
    });
}

#[test]
fn no_mailbox_is_its_own_recipient() {
    let hub = Hub::start();
    on_every_route(|profile, failures| {
        let reply = hub.call(profile, "recipients", &json!({}));
        let listed = reply
            .value
            .as_ref()
            .map(|value| value["recipients"].clone());
        match listed {
            Ok(Value::Array(listed)) => {
                if listed.contains(&json!(profile.id)) || !listed.contains(&json!("peer")) {
                    failures.0.push(format!("{}: {listed:?}", profile.id));
                }
            }
            other => failures.0.push(format!("{}: {other:?}", profile.id)),
        }
    })
    .finish();
}

#[test]
fn no_mailbox_can_send_to_itself() {
    let hub = Hub::start();
    on_every_route(|profile, failures| {
        let sent = json!({"recipient":profile.id,"body":"hello","idempotency_key":"self"});
        let reply = hub.call(profile, "send", &sent).value;
        if !reply
            .as_ref()
            .is_err_and(|error| refuses(error, "forbidden"))
        {
            failures.0.push(format!("{}: {reply:?}", profile.id));
        }
    })
    .finish();
    assert!(hub.delivery_state().is_empty());
}

/// A linked row without the ACK of its request is not an answer. The request is not open work,
/// so the request after it stays reachable.
#[test]
fn an_unacknowledged_link_does_not_block_the_next_request_on_every_route() {
    let hub = Hub::start();
    let id = |name: &str, profile: &HttpProfile| format!("{name}-{}", profile.id);
    hub.insert(
        routes()
            .flat_map(|p| {
                [
                    Row::new(id("blocked", p), "peer", p.id),
                    Row::new(id("link", p), p.id, "peer")
                        .set("in_reply_to", id("blocked", p))
                        .set("correlation_id", id("blocked", p)),
                    good(p),
                ]
            })
            .collect(),
    );
    on_every_route(|profile, failures| {
        let cell = |step: &str| format!("{} / {step}", profile.id);
        let wait = || hub.call(profile, "wait", &json!({"timeout_ms":0}));
        let reply = |name: &str| {
            let arguments = json!({"message_id":id(name, profile),"body":"done"});
            hub.call(profile, "reply", &arguments).value
        };
        failures.expect(&cell("first wait"), &id("good", profile), &wait());
        if let Err(error) = reply("good") {
            failures.0.push(format!("{}: {error}", cell("reply")));
        }
        failures.expect(&cell("drained"), "empty", &wait());
        let refused = reply("blocked");
        if !refused
            .as_ref()
            .is_err_and(|error| refuses(error, "reconciliation_required"))
        {
            failures
                .0
                .push(format!("{}: {refused:?}", cell("blocked reply")));
        }
    })
    .finish();
}

#[test]
fn read_inbox_and_confirm_require_a_completed_answer_on_every_route() {
    let hub = Hub::start();
    for case in ["no-ack", "different", "valid", "confirmed"] {
        hub.insert(
            routes()
                .flat_map(|p| question_and_answer(p, case))
                .collect(),
        );
        for p in routes() {
            let question = format!("{case}-question-{}", p.id);
            match case {
                "no-ack" | "confirmed" => hub.damage(&question, "acknowledged_at_ms", "NULL"),
                "different" => hub.damage(&question, "conversation_id", "'other'"),
                _ => {}
            }
            if case == "confirmed" {
                hub.damage(
                    &format!("{case}-answer-{}", p.id),
                    "acknowledged_at_ms",
                    "2",
                );
            }
        }
        let before = hub.delivery_state();
        let accepted = matches!(case, "valid" | "confirmed");
        on_every_route(|p, failures| {
            let id = format!("{case}-answer-{}", p.id);
            let args = json!({"message_id":id});
            let state = if accepted {
                "reply_received"
            } else {
                "reconciliation_required"
            };
            let read = hub.call(p, "read", &args).value.unwrap();
            let page = hub
                .call(p, "inbox", &json!({"scope":"inbox"}))
                .value
                .unwrap();
            for (tool, row) in [("read", &read), ("inbox", &page["messages"][0])] {
                if row["id"] != id || row["state"] != state {
                    failures
                        .0
                        .push(format!("{id} / {tool}: wanted {state}, got {row}"));
                }
            }
            for repeat in [false, true] {
                let result = hub.call(p, "confirm_terminal", &args).value;
                let correct = if accepted {
                    result
                        .as_ref()
                        .is_ok_and(|v| v["duplicate"] == (repeat || case == "confirmed"))
                } else {
                    result
                        .as_ref()
                        .is_err_and(|e| refuses(e, "reconciliation_required"))
                };
                if !correct {
                    failures.0.push(format!("{id} / confirm: {result:?}"));
                }
            }
        })
        .finish();
        if case != "valid" {
            assert_eq!(before, hub.delivery_state(), "{case}");
        }
        hub.clear();
    }
}

/// The hub does not start with a queue file that others can read, and no tool uses it later.
#[test]
fn a_queue_file_that_others_can_read_stops_every_route() {
    let hub = Hub::start();
    hub.insert(routes().map(good).collect());
    let before = hub.delivery_state();
    let mode = |mode| fs::set_permissions(&hub.db, fs::Permissions::from_mode(mode)).unwrap();
    mode(0o640);
    on_every_route(|profile, failures| {
        let id = format!("good-{}", profile.id);
        for (tool, arguments) in [
            ("inbox", json!({})),
            ("recipients", json!({})),
            ("wait", json!({"timeout_ms":0})),
            ("read", json!({"message_id":id})),
            ("read_thread", json!({"conversation_id":id})),
            ("confirm_terminal", json!({"message_id":id})),
            ("reply", json!({"message_id":id,"body":"done"})),
            (
                "send",
                json!({"recipient":"peer","body":"hello","idempotency_key":"key"}),
            ),
        ] {
            let reply = hub.call(profile, tool, &arguments).value;
            if !reply.as_ref().is_err_and(|error| {
                error.starts_with("HTTP 503 ") && error.contains("auth_unavailable")
            }) {
                failures
                    .0
                    .push(format!("{} / {tool}: {reply:?}", profile.id));
            }
        }
    })
    .finish();
    let start = Command::new(env!("CARGO_BIN_EXE_999k"))
        .env_clear()
        .args(["serve-hub", "--queue"])
        .arg(&hub.db)
        .args(["--port", "1", "--seconds", "1", "--profiles-file"])
        .arg(hub.home.path().join("profiles.json"))
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&start.stderr);
    assert!(
        !start.status.success() && error.contains("private database required"),
        "{error}"
    );
    mode(0o600);
    assert_eq!(hub.delivery_state(), before);
    on_every_route(|profile, failures| {
        let arguments = json!({"message_id":format!("good-{}", profile.id)});
        if let Err(error) = hub.call(profile, "read", &arguments).value {
            failures.0.push(format!("{}: {error}", profile.id));
        }
    })
    .finish();
}

/// The file opens to others while a wait runs. The wait then fails as a new call does. It
/// gives no message that arrives after that, and no `timeout`.
#[test]
fn a_queue_file_that_others_can_read_stops_a_running_wait_on_every_route() {
    let hub = Hub::start();
    let mode = |mode| fs::set_permissions(&hub.db, fs::Permissions::from_mode(mode)).unwrap();
    let refused = |reply: &Reply| {
        matches!(&reply.value, Err(error)
            if error.starts_with("HTTP 503 ") && error.contains("auth_unavailable"))
    };
    let mut failures = Failures::default();
    for arrives in [false, true] {
        for group in routes().collect::<Vec<_>>().chunks(MAX_BLOCKING_WAITS) {
            thread::scope(|scope| {
                let hub = &hub;
                let waits: Vec<_> = group
                    .iter()
                    .map(|&profile| {
                        let arguments = json!({"timeout_ms":2000});
                        scope.spawn(move || (profile, hub.call(profile, "wait", &arguments)))
                    })
                    .collect();
                thread::sleep(Duration::from_millis(500));
                mode(0o640);
                if arrives {
                    hub.insert(group.iter().map(|profile| good(profile)).collect());
                }
                for wait in waits {
                    let (profile, running) = wait.join().unwrap();
                    let new = hub.call(profile, "wait", &json!({"timeout_ms":0}));
                    for (call, reply) in [("running", running), ("new", new)] {
                        if !refused(&reply) {
                            let got = reply.outcome();
                            failures.0.push(format!(
                                "{} / {call} wait, mail {arrives}: {got}",
                                profile.id
                            ));
                        }
                    }
                }
            });
            mode(0o600);
        }
        hub.clear();
    }
    failures.finish();
}

/// One stored value that is wrong, as the SQL that writes it. `open` is false when the
/// value itself says that the row is handled or dead.
struct Damage {
    column: &'static str,
    value: &'static str,
    open: bool,
}

const fn damage(column: &'static str, value: &'static str) -> Damage {
    Damage {
        column,
        value,
        open: true,
    }
}

const fn closed(column: &'static str, value: &'static str) -> Damage {
    Damage {
        column,
        value,
        open: false,
    }
}

/// Each column that a wait or a read uses, with wrong types and values over a limit.
const DAMAGES: &[Damage] = &[
    damage("body", "X'ff00'"),
    damage("body", "CAST(X'ff' AS TEXT)"),
    damage("body", "''"),
    damage("body", "printf('%.*c',16385,'x')"),
    damage("sender", "X'ff00'"),
    damage("correlation_id", "X'ff00'"),
    damage("correlation_id", "printf('%.*c',130,'c')"),
    damage("in_reply_to", "X'ff00'"),
    damage("idempotency_key", "X'ff00'"),
    damage("idempotency_key", "CAST(X'ff' AS TEXT)"),
    damage("idempotency_key", "printf('%.*c',130,'k')"),
    damage("created_at_ms", "'damaged'"),
    damage("created_at_ms", "X'ff00'"),
    damage("conversation_id", "X'ff00'"),
    damage("receipt", "X'ff00'"),
    damage("lease_until_ms", "0.5"),
    damage("lease_until_ms", "'damaged'"),
    damage("lease_until_ms", "X'ff00'"),
    damage("attempts", "0.5"),
    damage("attempts", "'damaged'"),
    damage("attempts", "X'ff00'"),
    closed("acknowledged_at_ms", "'damaged'"),
    closed("dead_lettered_at_ms", "'damaged'"),
];

impl Hub {
    fn damage(&self, id: &str, column: &str, value: &str) {
        let db = Connection::open(&self.db).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        let changed = db
            .execute(
                &format!("UPDATE messages SET {column}={value} WHERE id=?1"),
                [id],
            )
            .unwrap();
        assert_eq!(changed, 1, "{column}={value}: {id}");
    }
}

/// `read` accepted the message, and on the private routes it is not replied or claimed.
fn read_as_open(reply: &Reply) -> bool {
    reply.value.as_ref().is_ok_and(|value| {
        value
            .get("state")
            .is_none_or(|state| state == "pending" || state == "reply_received")
    })
}

#[test]
fn wait_and_read_agree_on_each_damaged_request() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for Damage {
        column,
        value,
        open,
    } in DAMAGES
    {
        hub.insert(routes().map(good).collect());
        for profile in routes() {
            hub.damage(&format!("good-{}", profile.id), column, value);
        }
        let broken = on_every_route(|profile, failures| {
            let id = format!("good-{}", profile.id);
            let cell = format!("{} / {column}={value}", profile.id);
            let found = hub
                .call(profile, "wait", &json!({"timeout_ms":0}))
                .outcome();
            let read = hub.call(profile, "read", &json!({"message_id":id}));
            if found != "empty" && found != id {
                failures.0.push(format!("{cell}: wait {found}"));
            }
            if found == id {
                if !read_as_open(&read) {
                    failures
                        .0
                        .push(format!("{cell}: wait gives it, read {:?}", read.value));
                }
                let replied = hub.call(profile, "reply", &json!({"message_id":id,"body":"done"}));
                if let Err(error) = replied.value {
                    failures
                        .0
                        .push(format!("{cell}: wait gives it, reply {error}"));
                }
            } else if *open && read_as_open(&read) {
                failures
                    .0
                    .push(format!("{cell}: read accepts it, wait {found}"));
            }
        });
        failures.0.extend(broken.0);
        hub.clear();
    }
    failures.finish();
}

#[test]
fn wait_and_read_agree_on_each_damaged_answer() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for Damage {
        column,
        value,
        open,
    } in DAMAGES
    {
        // A damaged link makes the row no longer this answer.
        hub.insert(
            routes()
                .flat_map(|p| question_and_answer(p, "one"))
                .collect(),
        );
        for profile in routes() {
            hub.damage(&format!("one-answer-{}", profile.id), column, value);
        }
        let broken = on_every_route(|profile, failures| {
            let id = format!("one-answer-{}", profile.id);
            let cell = format!("{} / answer {column}={value}", profile.id);
            let filtered =
                json!({"timeout_ms":0,"in_reply_to":format!("one-question-{}", profile.id)});
            let found = hub.call(profile, "wait", &filtered).outcome();
            // Only the wait for this one answer reports its damaged value. A damaged link makes
            // the row a request without a readable link, and no wait gives that.
            failures.expect(
                &format!("{cell} / plain wait"),
                "empty",
                &hub.call(profile, "wait", &json!({"timeout_ms":0})),
            );
            let read = hub.call(profile, "read", &json!({"message_id":id}));
            if found == id {
                if let Err(error) = &read.value {
                    failures
                        .0
                        .push(format!("{cell}: wait gives it, read {error}"));
                }
                let confirmed = hub.call(profile, "confirm_terminal", &json!({"message_id":id}));
                if let Err(error) = confirmed.value {
                    failures
                        .0
                        .push(format!("{cell}: wait gives it, confirm {error}"));
                }
            } else if *open && read_as_open(&read) {
                failures
                    .0
                    .push(format!("{cell}: read accepts it, wait {found}"));
            } else if found != "empty" && !found.contains("storage_unavailable") {
                failures.0.push(format!("{cell}: {found}"));
            }
        });
        failures.0.extend(broken.0);
        hub.clear();
    }
    failures.finish();
}

/// No tool accepts an ID over 128 bytes, so a wait must not give one.
#[test]
fn a_wait_gives_no_id_that_the_tools_refuse() {
    let hub = Hub::start();
    hub.insert(
        routes()
            .map(|p| Row::new(format!("{:x<129}", p.id), "peer", p.id))
            .collect(),
    );
    on_every_route(|profile, failures| {
        failures.expect(
            &format!("{} / 129 bytes", profile.id),
            "empty",
            &hub.call(profile, "wait", &json!({"timeout_ms":0})),
        );
    })
    .finish();
}

/// The damaged fields that neither `read` nor `reply` uses on Muse, GrokBot and Dot.
#[test]
fn an_unused_field_does_not_hide_a_row() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for (column, value) in [
        ("created_at_ms", "'damaged'"),
        ("idempotency_key", "X'ff00'"),
    ] {
        hub.insert(
            routes()
                .flat_map(|p| question_and_answer(p, "one").into_iter().chain([good(p)]))
                .collect(),
        );
        for profile in routes() {
            hub.damage(&format!("good-{}", profile.id), column, value);
            hub.damage(&format!("one-question-{}", profile.id), column, value);
        }
        let broken = on_every_route(|profile, failures| {
            // A shared route returns the whole message, so its `read` uses both fields.
            if !has_reply_table(profile) {
                failures.expect(
                    &format!("{} / {column}={value}", profile.id),
                    "empty",
                    &hub.call(profile, "wait", &json!({"timeout_ms":0})),
                );
                return;
            }
            let cell = |step: &str| format!("{} / {column}={value} / {step}", profile.id);
            let filtered =
                json!({"timeout_ms":0,"in_reply_to":format!("one-question-{}", profile.id)});
            failures.expect(
                &cell("request"),
                &format!("good-{}", profile.id),
                &hub.call(profile, "wait", &json!({"timeout_ms":0})),
            );
            failures.expect(
                &cell("answer to a damaged original"),
                &format!("one-answer-{}", profile.id),
                &hub.call(profile, "wait", &filtered),
            );
        });
        failures.0.extend(broken.0);
        hub.clear();
    }
    failures.finish();
}

/// `read` uses the recipient to limit the original. A shared route reads it in full.
#[test]
fn a_filtered_wait_limits_the_original_as_read_does() {
    let hub = Hub::start();
    let cases = [
        // Name, SQL for one column of the original, and what a shared route gives.
        ("large", "body", "printf('%.*c',9000,'x')", "answer"),
        ("too large", "body", "printf('%.*c',17000,'x')", "storage"),
        ("empty body", "body", "''", "storage"),
        (
            "long key",
            "idempotency_key",
            "printf('%.*c',130,'k')",
            "empty",
        ),
        ("binary body", "body", "X'ff00'", "storage"),
        // The rows below have the blank ID and the link to it.
        (
            "blank ID of the",
            "correlation_id",
            "correlation_id",
            "invalid_fields",
        ),
    ];
    // An ID is unique in the queue, so each route has its own number of spaces.
    let original = |name: &str, profile: &HttpProfile| {
        if name.starts_with("blank ID") {
            " ".repeat(1 + routes().position(|p| p.id == profile.id).unwrap())
        } else {
            format!("one-question-{}", profile.id)
        }
    };
    let mut failures = Failures::default();
    for (name, column, value, wanted) in cases {
        hub.insert(
            routes()
                .flat_map(|p| {
                    let [question, answer] = question_and_answer(p, "one");
                    // The limit of the original is the limit of its recipient. Muse and
                    // GrokBot have the same limit.
                    let peer = if p.id == "muse" { "grok-bot" } else { "muse" };
                    let id = original(name, p);
                    let question = question
                        .set("recipient", peer.to_owned())
                        .set("id", id.clone())
                        .set("correlation_id", format!("one-question-{}", p.id));
                    let answer = answer.set("sender", peer.to_owned()).set("in_reply_to", id);
                    [question, answer]
                })
                .collect(),
        );
        for profile in routes() {
            hub.damage(&original(name, profile), column, value);
        }
        let broken = on_every_route(|profile, failures| {
            let id = format!("one-answer-{}", profile.id);
            let cell = format!("{} / {name} original", profile.id);
            let filtered = json!({"timeout_ms":0,"in_reply_to":original(name, profile)});
            let found = hub.call(profile, "wait", &filtered).outcome();
            let read = hub.call(profile, "read", &json!({"message_id":id}));
            if found == id && read.value.is_err() {
                failures
                    .0
                    .push(format!("{cell}: wait gives it, read {:?}", read.value));
            }
            if profile.adapter == Adapter::SharedMailbox {
                let good = match wanted {
                    "answer" => found == id,
                    "storage" => found.contains("storage_unavailable"),
                    "invalid_fields" => found.contains("invalid_fields"),
                    _ => found == "empty",
                };
                if !good {
                    failures
                        .0
                        .push(format!("{cell}: wanted {wanted}, got {found}"));
                }
            } else if wanted == "storage" && !found.contains("storage_unavailable")
                || wanted == "invalid_fields" && !found.contains(wanted)
            {
                failures
                    .0
                    .push(format!("{cell}: wanted {wanted}, got {found}"));
            }
        });
        failures.0.extend(broken.0);
        hub.clear();
    }
    failures.finish();
}

/// The rows of each case are one question, its intact answer and the change of the case, as SQL.
/// `{q}` is the question, `{a}` its answer, `{b}` a second ID and `{me}` the mailbox.
const SECOND: &str = "INSERT INTO messages(id,sender,recipient,body,created_at_ms,correlation_id,
    in_reply_to,conversation_id) VALUES('{b}','peer','{me}','second',1,'{q}','{q}','{q}');";
const ANSWER_CASES: &[(&str, &str, &str)] = &[
    ("intact", "", "{a}"),
    (
        "no ACK on the question",
        "UPDATE messages SET acknowledged_at_ms=NULL WHERE id='{q}'",
        "empty",
    ),
    (
        "another sender",
        "UPDATE messages SET sender='other' WHERE id='{a}'",
        "empty",
    ),
    (
        "another recipient",
        "UPDATE messages SET recipient='other' WHERE id='{a}'",
        "empty",
    ),
    (
        "another correlation",
        "UPDATE messages SET correlation_id='wrong' WHERE id='{a}'",
        "empty",
    ),
    (
        "no correlation",
        "UPDATE messages SET correlation_id=NULL WHERE id='{a}'",
        "empty",
    ),
    (
        "another conversation",
        "UPDATE messages SET conversation_id='wrong' WHERE id='{a}'",
        "empty",
    ),
    (
        "an RPC answer",
        "INSERT INTO rpc_requests(message_id) VALUES('{a}')",
        "empty",
    ),
    (
        "a blank body",
        "UPDATE messages SET body='' WHERE id='{a}'",
        "empty",
    ),
    (
        "a body over the limit",
        "UPDATE messages SET body=printf('%.*c',16385,'x') WHERE id='{a}'",
        "empty",
    ),
    (
        "an answer before its question",
        "UPDATE messages SET seq=seq+100000 WHERE id='{q}'",
        "{a}",
    ),
    ("two answers", "{second}", "reconciliation_required"),
    (
        "two answers, the first is confirmed",
        "{second} UPDATE messages SET acknowledged_at_ms=1 WHERE id='{a}'",
        "reconciliation_required",
    ),
    (
        "two answers, the second is confirmed",
        "{second} UPDATE messages SET acknowledged_at_ms=1 WHERE id='{b}'",
        "reconciliation_required",
    ),
    (
        "two answers, the second is a dead letter",
        "{second} UPDATE messages SET dead_lettered_at_ms=1 WHERE id='{b}'",
        "reconciliation_required",
    ),
    (
        "two answers, the second is damaged",
        "{second} UPDATE messages SET body=X'ff00' WHERE id='{b}'",
        "reconciliation_required",
    ),
    (
        "two answers, the second has another conversation",
        "{second} UPDATE messages SET conversation_id='{b}' WHERE id='{b}'",
        "reconciliation_required",
    ),
    (
        "two answers, no ACK on the question",
        "{second} UPDATE messages SET acknowledged_at_ms=NULL WHERE id='{q}'",
        "empty",
    ),
    (
        "a second message of another sender",
        "{second} UPDATE messages SET sender='other' WHERE id='{b}'",
        "{a}",
    ),
    (
        "a second message that is RPC",
        "{second} INSERT INTO rpc_requests(message_id) VALUES('{b}')",
        "{a}",
    ),
];

#[test]
fn only_one_complete_answer_counts_on_every_route() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for (name, sql, wanted) in ANSWER_CASES {
        hub.insert(
            routes()
                .flat_map(|p| question_and_answer(p, "one"))
                .collect(),
        );
        let fill = |text: &str, profile: &HttpProfile| {
            text.replace("{second}", SECOND)
                .replace("{q}", &format!("one-question-{}", profile.id))
                .replace("{a}", &format!("one-answer-{}", profile.id))
                .replace("{b}", &format!("two-answer-{}", profile.id))
                .replace("{me}", profile.id)
        };
        let db = Connection::open(&hub.db).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        for profile in routes() {
            db.execute_batch(&fill(sql, profile)).unwrap();
        }
        let before = hub.delivery_state();
        let broken = on_every_route(|profile, failures| {
            let wanted = fill(wanted, profile);
            let question = format!("one-question-{}", profile.id);
            for timeout in [0, 1] {
                let arguments = json!({"timeout_ms":timeout,"in_reply_to":question});
                let reply = hub.call(profile, "wait", &arguments);
                let good = match &reply.value {
                    Err(error) => refuses(error, &wanted),
                    Ok(_) => reply.outcome() == wanted,
                };
                if !good {
                    failures.0.push(format!(
                        "{} / {name} / {timeout} ms: wanted {wanted}, got {}",
                        profile.id,
                        reply.outcome()
                    ));
                }
            }
        });
        failures.0.extend(broken.0);
        assert_eq!(hub.delivery_state(), before, "{name}");
        hub.clear();
    }
    failures.finish();
}

/// A plain wait has no answer to skip, but it still checks the cursor.
#[test]
fn the_dot_cursor_has_an_effect_only_for_one_question() {
    let hub = Hub::start();
    let dot = routes().find(|p| p.adapter == Adapter::Dot).unwrap();
    hub.insert(
        ["first", "second"]
            .into_iter()
            .flat_map(|name| question_and_answer(dot, name))
            .collect(),
    );
    let mut failures = Failures::default();
    let mut expect = |arguments: Value, wanted: &str| {
        let reply = hub.call(dot, "wait", &arguments);
        let good = match &reply.value {
            Err(error) => refuses(error, wanted),
            Ok(_) => reply.outcome() == wanted,
        };
        if !good {
            let got = reply.outcome();
            failures
                .0
                .push(format!("dot / {arguments}: wanted {wanted}, got {got}"));
        }
    };
    let (first, second) = ("first-answer-dot", "second-answer-dot");
    for (question, cursor, wanted) in [
        ("first-question-dot", None, first),
        ("first-question-dot", Some(first), "empty"),
        ("second-question-dot", Some(first), second),
        ("first-question-dot", Some(second), "empty"),
        ("first-question-dot", None, first),
    ] {
        let arguments = json!({"timeout_ms":0,"in_reply_to":question,"cursor":cursor});
        expect(arguments, wanted);
    }
    let plain = |cursor: &str| json!({"timeout_ms":0,"cursor":cursor});
    expect(plain(first), "empty");
    hub.insert(vec![good(dot)]);
    for cursor in [first, second] {
        expect(plain(cursor), "good-dot");
    }
    expect(plain("unknown"), "message_not_available");
    expect(plain("good-dot"), "cursor_requires_terminal_answer");
    failures.finish();
}

/// `1.0` is a permitted value of a JSON Schema integer.
#[test]
fn every_route_accepts_a_whole_number_of_milliseconds() {
    let hub = Hub::start();
    on_every_route(|profile, failures| {
        for timeout in [json!(0.0), json!(1.0), json!(100.0)] {
            failures.expect(
                &format!("{} / {timeout} ms", profile.id),
                "empty",
                &hub.call(profile, "wait", &json!({"timeout_ms":timeout})),
            );
        }
        for timeout in [json!(1.5), json!(-1), json!(10001.0), json!("1")] {
            if hub
                .call(profile, "wait", &json!({"timeout_ms":timeout}))
                .value
                .is_ok()
            {
                failures
                    .0
                    .push(format!("{} / {timeout} ms: accepted", profile.id));
            }
        }
    })
    .finish();
}

/// One mailbox has room for one blocking wait without `in_reply_to`. A check with no wait, a
/// wait for one answer and the wait of a second mailbox do not meet it. The end of the wait
/// gives the room back.
#[test]
fn one_mailbox_has_one_blocking_wait_on_every_route() {
    let hub = Hub::start();
    hub.insert(routes().map(open_question).collect());
    let check = |profile: &'static HttpProfile, other: &'static HttpProfile| {
        let mut failures = Failures::default();
        let answer = json!({"timeout_ms":1,"in_reply_to":format!("open-{}", profile.id)});
        thread::scope(|scope| {
            let blocking = scope.spawn(|| hub.call(profile, "wait", &json!({"timeout_ms":2000})));
            thread::sleep(Duration::from_millis(500));
            for (route, arguments) in [
                (profile, json!({"timeout_ms":0})),
                (profile, json!({"timeout_ms":0.0})),
                (profile, answer),
                (other, json!({"timeout_ms":1})),
            ] {
                let cell = format!("{} / during the wait / {arguments}", route.id);
                failures.expect(&cell, "empty", &hub.call(route, "wait", &arguments));
            }
            let cell = format!("{} / a second wait", profile.id);
            failures.expect_busy(&cell, &hub.call(profile, "wait", &one_ms()));
            let cell = format!("{} / blocking wait", profile.id);
            failures.expect(&cell, "empty", &blocking.join().unwrap());
        });
        let cell = format!("{} / after the wait", profile.id);
        failures.expect(&cell, "empty", &hub.call(profile, "wait", &one_ms()));
        failures.0
    };
    let mut failures = Failures::default();
    let routes: Vec<_> = routes().collect();
    // Each pair has two blocking waits at most, so four pairs stay in the limit of the hub.
    for pairs in routes.chunks(MAX_BLOCKING_WAITS) {
        thread::scope(|scope| {
            let running: Vec<_> = pairs
                .chunks(2)
                .map(|pair| {
                    let (first, last) = (pair[0], pair[pair.len() - 1]);
                    scope.spawn(move || [check(first, last), check(last, first)].concat())
                })
                .collect();
            for pair in running {
                failures.0.extend(pair.join().unwrap());
            }
        });
    }
    failures.finish();
}

/// All blocking waits together use half of the HTTP workers. Then each other blocking wait is
/// refused immediately, and each other call operates.
#[test]
fn a_zero_check_and_other_calls_work_during_the_most_blocking_waits() {
    let hub = Hub::start();
    hub.insert(routes().map(open_question).collect());
    let mut failures = Failures::default();
    thread::scope(|scope| {
        // These waits have an original, so one mailbox can have more than one of them.
        let blocking: Vec<_> = routes()
            .cycle()
            .take(MAX_BLOCKING_WAITS)
            .map(|profile| {
                let arguments =
                    json!({"timeout_ms":4000,"in_reply_to":format!("open-{}", profile.id)});
                let hub = &hub;
                scope.spawn(move || (profile, hub.call(profile, "wait", &arguments)))
            })
            .collect();
        thread::sleep(Duration::from_millis(700));
        for profile in routes() {
            let question = format!("open-{}", profile.id);
            for arguments in [
                json!({"timeout_ms":0}),
                json!({"timeout_ms":0.0}),
                json!({"timeout_ms":0,"in_reply_to":question}),
            ] {
                let cell = format!("{} / {arguments}", profile.id);
                failures.expect(&cell, "empty", &hub.call(profile, "wait", &arguments));
            }
            for arguments in [
                json!({"timeout_ms":3000}),
                json!({"timeout_ms":3000,"in_reply_to":question}),
            ] {
                let cell = format!("{} / {arguments}", profile.id);
                let reply = hub.call(profile, "wait", &arguments);
                failures.expect_busy(&cell, &reply);
                if reply.took > OVERHEAD {
                    failures.0.push(format!("{cell}: took {:?}", reply.took));
                }
            }
            if let Err(error) = hub.call(profile, "recipients", &json!({})).value {
                failures
                    .0
                    .push(format!("{} / recipients: {error}", profile.id));
            }
        }
        for wait in blocking {
            let (profile, reply) = wait.join().unwrap();
            let cell = format!("{} / blocking wait", profile.id);
            failures.expect(&cell, "empty", &reply);
        }
    });
    for profile in routes() {
        let cell = format!("{} / after the waits", profile.id);
        failures.expect(&cell, "empty", &hub.call(profile, "wait", &one_ms()));
    }
    failures.finish();
}

/// A client can cancel with a notification, and it can close its connection.
#[test]
fn a_cancelled_wait_gives_its_room_to_the_next_one_on_every_route() {
    let hub = Hub::start();
    on_every_route(|profile, failures| {
        let wait = json!({"jsonrpc":"2.0","id":"cancelled","method":"tools/call",
            "params":{"name":"p-999k_wait","arguments":{"timeout_ms":10000}}});
        let connection = hub.open(profile, &token(profile), &wait.to_string());
        thread::sleep(Duration::from_millis(500));
        let cell = format!("{} / before the cancellation", profile.id);
        failures.expect_busy(&cell, &hub.call(profile, "wait", &one_ms()));
        drop(connection);
        let cancel = json!({"jsonrpc":"2.0","method":"notifications/cancelled",
            "params":{"requestId":"cancelled"}});
        hub.post(profile, &token(profile), &cancel);
        // The wait has more than 9 seconds left.
        let until = Instant::now() + Duration::from_secs(4);
        loop {
            let reply = hub.call(profile, "wait", &one_ms());
            if reply.outcome() == "empty" {
                break;
            }
            if Instant::now() > until {
                let cell = format!("{} / after the cancellation", profile.id);
                failures.expect(&cell, "empty", &reply);
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
    })
    .finish();
}

/// A closed connection is the only signal of this client. It sends no notification.
#[test]
fn a_closed_connection_ends_its_wait_on_every_route() {
    let hub = Hub::start();
    on_every_route(|profile, failures| {
        let wait = json!({"jsonrpc":"2.0","id":format!("closed-{}", profile.id),
            "method":"tools/call",
            "params":{"name":"p-999k_wait","arguments":{"timeout_ms":10000}}});
        let connection = hub.open(profile, &token(profile), &wait.to_string());
        thread::sleep(Duration::from_millis(500));
        let cell = format!("{} / before the close", profile.id);
        failures.expect_busy(&cell, &hub.call(profile, "wait", &one_ms()));
        drop(connection);
        let until = Instant::now() + Duration::from_secs(1);
        loop {
            let reply = hub.call(profile, "wait", &one_ms());
            if reply.outcome() == "empty" {
                break;
            }
            if Instant::now() > until {
                let cell = format!("{} / after the close", profile.id);
                failures.expect(&cell, "empty", &reply);
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
    })
    .finish();
}

/// The closed waits of two mailboxes leave all the shared rooms to the others.
#[test]
fn closed_connections_leave_the_wait_rooms_to_other_mailboxes() {
    let hub = Hub::start();
    hub.insert(routes().map(open_question).collect());
    let route = |id: &str| routes().find(|profile| profile.id == id).unwrap();
    let connections: Vec<_> = ["muse", "grok-bot"]
        .into_iter()
        .cycle()
        .take(MAX_BLOCKING_WAITS)
        .enumerate()
        .map(|(number, id)| {
            let profile = route(id);
            let wait = json!({"jsonrpc":"2.0","id":format!("closed-{number}"),
                "method":"tools/call","params":{"name":"p-999k_wait","arguments":
                    {"timeout_ms":10000,"in_reply_to":format!("open-{id}")}}});
            hub.open(profile, &token(profile), &wait.to_string())
        })
        .collect();
    thread::sleep(Duration::from_millis(700));
    let mut failures = Failures::default();
    let others = ["dot", "codex-cloud", "cue"].map(route);
    for profile in others {
        let cell = format!("{} / before the close", profile.id);
        failures.expect_busy(&cell, &hub.call(profile, "wait", &one_ms()));
    }
    drop(connections);
    thread::sleep(Duration::from_secs(1));
    for profile in others {
        let cell = format!("{} / after the close", profile.id);
        failures.expect(&cell, "empty", &hub.call(profile, "wait", &one_ms()));
    }
    failures.finish();
}

/// The reply waits for the write lock of another process. Its client closes the connection in
/// that time, so the reply must not commit.
#[test]
fn a_reply_of_a_closed_connection_does_not_commit_on_any_route() {
    let hub = Hub::start();
    hub.insert(routes().map(good).collect());
    let before = hub.delivery_state();
    let writer = Connection::open(&hub.db).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    let connections: Vec<_> = routes()
        .map(|profile| {
            let reply = json!({"jsonrpc":"2.0","id":format!("closed-{}", profile.id),
                "method":"tools/call","params":{"name":"p-999k_reply","arguments":
                    {"message_id":format!("good-{}", profile.id),"body":"done"}}});
            hub.open(profile, &token(profile), &reply.to_string())
        })
        .collect();
    thread::sleep(Duration::from_millis(400));
    drop(connections);
    thread::sleep(Duration::from_millis(200));
    writer.execute_batch("ROLLBACK").unwrap();
    thread::sleep(Duration::from_secs(1));
    assert_eq!(hub.delivery_state(), before, "a reply or an ACK was stored");

    let mut failures = Failures::default();
    for profile in routes() {
        let arguments = json!({"message_id":format!("good-{}", profile.id),"body":"done"});
        match hub.call(profile, "reply", &arguments).value {
            Ok(value) if value["duplicate"] == false => {}
            other => failures.0.push(format!("{}: {other:?}", profile.id)),
        }
        let replies: i64 = writer
            .query_row(
                "SELECT count(*) FROM messages WHERE in_reply_to=?1",
                [format!("good-{}", profile.id)],
                |row| row.get(0),
            )
            .unwrap();
        if replies != 1 {
            failures
                .0
                .push(format!("{}: {replies} replies", profile.id));
        }
    }
    failures.finish();
}

/// The type of each field in a message of the contract.
fn message_fault(message: &Value) -> Option<String> {
    let text = |name: &str| message[name].is_string();
    let optional = |name: &str| {
        message
            .get(name)
            .is_some_and(|v| v.is_string() || v.is_null())
    };
    for name in [
        "id",
        "message_id",
        "conversation_id",
        "sender",
        "recipient",
        "body",
        "state",
    ] {
        if !text(name) {
            return Some(format!("{name} is not text"));
        }
    }
    for name in ["correlation_id", "in_reply_to", "reply_id"] {
        if !optional(name) {
            return Some(format!("{name} is not text or null"));
        }
    }
    if !message["created_at_ms"].is_i64() {
        return Some("created_at_ms is not a number".into());
    }
    let states = [
        "pending",
        "claimed",
        "acknowledged",
        "replied",
        "reply_received",
        "reconciliation_required",
    ];
    if !states.contains(&message["state"].as_str().unwrap_or_default()) {
        return Some(format!("state is {}", message["state"]));
    }
    (message["id"] != message["message_id"]).then(|| "two IDs".into())
}

/// The value without its message, and the message.
fn split(mut value: Value) -> (Value, Value) {
    let message = value["message"].take();
    (value, message)
}

/// The result shapes of the contract, as one sequence of calls on every route.
#[test]
fn every_route_gives_the_same_result_shapes() {
    let hub = Hub::start();
    hub.insert(
        routes()
            .flat_map(|p| {
                question_and_answer(p, "one")
                    .into_iter()
                    .chain([good(p), open_question(p)])
            })
            .collect(),
    );
    on_every_route(|profile, failures| {
        let id = |name: &str| format!("{name}-{}", profile.id);
        let mut call = |step: &str, tool: &str, arguments: Value| {
            let value = hub.call(profile, tool, &arguments).value;
            value.unwrap_or_else(|error| {
                failures
                    .0
                    .push(format!("{} / {step}: {error}", profile.id));
                json!({})
            })
        };
        let (good, answer) = (id("good"), id("one-answer"));
        let question = id("one-question");
        let empty = json!({"state":"timeout","message":null});
        let request =
            json!({"recipient":"peer","body":"hello","idempotency_key":"shape","correlation_id":"topic"});
        // Dot has no `correlation_id` in its send.
        let request = if profile.adapter == Adapter::Dot {
            json!({"recipient":"peer","body":"hello","idempotency_key":"shape"})
        } else {
            request
        };
        let (found, waited) = split(call("wait", "wait", json!({"timeout_ms":0})));
        let null = json!({"timeout_ms":0,"in_reply_to":null});
        let with_null = call("wait with null", "wait", null);
        let read = call("read", "read", json!({"message_id":good}));
        let filtered = json!({"timeout_ms":0,"in_reply_to":question});
        let (_, answered) = split(call("wait for an answer", "wait", filtered.clone()));
        let read_answer = call("read an answer", "read", json!({"message_id":answer}));
        let reply = json!({"message_id":good,"body":"done"});
        let replied = call("reply", "reply", reply.clone());
        let again = call("reply again", "reply", reply);
        let after = call("read after", "read", json!({"message_id":good}));
        let confirm = json!({"message_id":answer});
        let confirmed = call("confirm", "confirm_terminal", confirm.clone());
        let confirmed_again = call("confirm again", "confirm_terminal", confirm);
        let nothing = call("wait for nothing", "wait", filtered);
        let nothing_open = call("no open mail", "wait", json!({"timeout_ms":0}));
        let (sent, first) = split(call("send", "send", request.clone()));
        let (sent_again, second) = split(call("send again", "send", request));

        let mut same = |step: &str, got: &Value, wanted: Value| {
            if *got != wanted {
                failures.0.push(format!(
                    "{} / {step}: wanted {wanted}, got {got}",
                    profile.id
                ));
            }
        };
        same("wait", &found, json!({"state":"message","message":null}));
        same("wait with null", &with_null["message"], waited.clone());
        same("read and wait agree", &read, waited.clone());
        same("answer", &read_answer, answered.clone());
        same("empty", &nothing, empty.clone());
        same("drained", &nothing_open, empty);
        let reply_id = replied["reply_id"].clone();
        for (step, value, duplicate) in [("reply", &replied, false), ("again", &again, true)] {
            let wanted = json!({"state":"replied","reply_id":reply_id,"duplicate":duplicate});
            same(step, value, wanted);
        }
        same("the reply ID", &after["reply_id"], reply_id);
        for (value, duplicate) in [(&confirmed, false), (&confirmed_again, true)] {
            let wanted = json!({"state":"acknowledged","message_id":answer,"duplicate":duplicate});
            same("confirm", value, wanted);
        }
        for (value, duplicate) in [(&sent, false), (&sent_again, true)] {
            let wanted = json!({"state":"queued","message_id":first["id"],
                "conversation_id":first["id"],"duplicate":duplicate,"message":null});
            same("send", value, wanted);
        }
        same("send again", &second, first.clone());
        for (step, message, state, sender, recipient, body, original) in [
            ("wait", &waited, "pending", "peer", profile.id, "synthetic", None),
            ("after", &after, "replied", "peer", profile.id, "synthetic", None),
            ("send", &first, "pending", profile.id, "peer", "hello", None),
            (
                "answer",
                &answered,
                "reply_received",
                "peer",
                profile.id,
                "synthetic",
                Some(&question),
            ),
        ] {
            same(step, &json!(message_fault(message)), Value::Null);
            same(
                step,
                &json!([
                    message["state"],
                    message["sender"],
                    message["recipient"],
                    message["body"],
                    message["in_reply_to"]
                ]),
                json!([state, sender, recipient, body, original]),
            );
            // The clients of 0.3.19 read these values of the shared routes.
            if profile.adapter == Adapter::SharedMailbox {
                let nested = &message["envelope"];
                for field in ["sender", "recipient", "body", "correlation_id", "in_reply_to"] {
                    same(step, &nested[field], message[field].clone());
                }
                same(step, &json!(nested.is_object()), json!(true));
            }
        }
    })
    .finish();
}

/// `pending` has one meaning: a wait returns the request and `reply` accepts it.
#[test]
fn a_pending_request_can_have_a_reply_on_every_route() {
    type Set = fn(Row) -> Row;
    // The name of the case, its values, and its state on the shared routes, on Dot, and on
    // Muse and GrokBot.
    let refused = "reconciliation_required";
    let cases: [(&str, Set, [&str; 3]); 12] = [
        ("open", |row| row, ["pending"; 3]),
        (
            "an ended lease",
            |row| row.set("lease_until_ms", 1_i64),
            ["pending"; 3],
        ),
        (
            "a live claim",
            |row| {
                row.set("receipt", "held".to_owned())
                    .set("attempts", 1_i64)
                    .set("lease_until_ms", i64::MAX)
            },
            ["claimed", "claimed", refused],
        ),
        (
            "an ended claim",
            |row| {
                row.set("receipt", "held".to_owned())
                    .set("attempts", 1_i64)
                    .set("lease_until_ms", 1_i64)
            },
            [refused, "claimed", refused],
        ),
        (
            "only a receipt",
            |row| row.set("receipt", "held".to_owned()),
            [refused, "claimed", refused],
        ),
        (
            "only an attempt",
            |row| row.set("attempts", 1_i64),
            [refused, "claimed", refused],
        ),
        (
            "only a live lease",
            |row| row.set("lease_until_ms", i64::MAX),
            ["claimed", "claimed", refused],
        ),
        (
            "only an ACK",
            |row| row.set("acknowledged_at_ms", 1_i64),
            ["acknowledged", "acknowledged", refused],
        ),
        (
            "handled",
            Row::handled,
            ["acknowledged", "acknowledged", refused],
        ),
        ("an answer without the ACK", |row| row, [refused; 3]),
        ("only the key of an answer", |row| row, [refused; 3]),
        // Muse and GrokBot can still answer the peer that asked.
        (
            "an answer to a different peer",
            |row| row,
            [refused, refused, "pending"],
        ),
    ];
    let hub = Hub::start();
    let mut failures = Failures::default();
    for (name, set, states) in cases {
        let id = |profile: &HttpProfile| format!("good-{}", profile.id);
        hub.insert(routes().map(|profile| set(good(profile))).collect());
        // A message of this mailbox that `reply` did not store.
        let linked = |profile: &HttpProfile| {
            let to = |peer| Row::new(format!("answer-{}", profile.id), profile.id, peer);
            let link = |row: Row| {
                row.set("in_reply_to", id(profile))
                    .set("correlation_id", id(profile))
            };
            match name {
                "an answer without the ACK" => Some(link(to("peer"))),
                "only the key of an answer" => {
                    Some(to("peer").set("idempotency_key", format!("gw-reply-{}", id(profile))))
                }
                "an answer to a different peer" => Some(link(to("other"))),
                _ => None,
            }
        };
        hub.insert(routes().filter_map(linked).collect());
        let broken = on_every_route(|profile, failures| {
            let id = id(profile);
            let wanted = match profile.adapter {
                Adapter::Dot => states[1],
                Adapter::Muse | Adapter::Grok => states[2],
                Adapter::SharedMailbox | Adapter::Receiver => states[0],
            };
            let call = |tool, arguments| hub.call(profile, tool, &arguments).value;
            let read = call("read", json!({"message_id":id})).unwrap_or_default();
            let page = call("inbox", json!({})).unwrap_or_default();
            let wait = call("wait", json!({"timeout_ms":0})).unwrap_or_default();
            let reply = call("reply", json!({"message_id":id,"body":"done"}));
            let mut check = |what: &str, fits: bool| {
                if !fits {
                    failures.0.push(format!(
                        "{} / {name}: {what}: read {read}, inbox {page}, wait {wait}, reply {reply:?}",
                        profile.id
                    ));
                }
            };
            check("state", read["state"] == wanted);
            check("inbox", page["messages"][0]["state"] == wanted);
            let found = &wait["message"];
            check("wait", found.is_null() || found["state"] == wanted);
            check(
                "found",
                (wanted == "pending") == (found["id"] == id.as_str()),
            );
            check("reply", reply.is_ok() == (wanted == "pending"));
        });
        failures.0.extend(broken.0);
        hub.clear();
    }
    failures.finish();
}

/// True when `error` is the refusal `name`, with HTTP status 200. Only `invalid_fields` has the
/// JSON-RPC form.
fn refuses(error: &str, name: &str) -> bool {
    error.starts_with("HTTP 200 ")
        && if name == "invalid_fields" {
            error.contains(r#""error":{"code":-32602,"message":"invalid_fields"}"#)
        } else {
            error.contains(r#""isError":true"#)
                && error.contains(&format!(r#""text":"{{\"error\":\"{name}\"}}""#))
        }
}

/// The error names of the contract, as one table for every route. No row changes.
#[test]
fn every_route_gives_the_same_error_names() {
    let hub = Hub::start();
    hub.insert(
        routes()
            .flat_map(|p| {
                let id = |name: &str| format!("{name}-{}", p.id);
                let claimed = |row: Row| {
                    row.set("receipt", "held".to_owned())
                        .set("attempts", 1_i64)
                        .set("lease_until_ms", i64::MAX)
                };
                let [question, answer] = question_and_answer(p, "one");
                let [other_question, held] = question_and_answer(p, "held");
                let [buried_question, buried] = question_and_answer(p, "buried");
                let linked = |name: &str| {
                    Row::new(id(name), p.id, "peer")
                        .set("in_reply_to", id("linked"))
                        .set("correlation_id", id("linked"))
                };
                [
                    good(p),
                    question,
                    answer,
                    other_question,
                    claimed(held),
                    buried_question,
                    buried.set("dead_lettered_at_ms", 1_i64),
                    Row::new(id("done"), "peer", p.id),
                    claimed(Row::new(id("claimed"), "peer", p.id)),
                    Row::new(id("handled"), "peer", p.id).handled(),
                    Row::new(id("linked"), "peer", p.id).handled(),
                    linked("first-answer"),
                    linked("second-answer"),
                    Row::new(id("foreign"), "peer", "other"),
                    Row::new(id("revoked"), "revoked", p.id),
                    Row::new(id("stranger"), "stranger", p.id),
                    Row::new(id("dead"), "peer", p.id).set("dead_lettered_at_ms", 1_i64),
                ]
            })
            .collect(),
    );
    for profile in routes() {
        let done = json!({"message_id":format!("done-{}", profile.id),"body":"done"});
        hub.call(profile, "reply", &done).value.unwrap();
        let sent = json!({"recipient":"peer","body":"hello","idempotency_key":"used"});
        hub.call(profile, "send", &sent).value.unwrap();
    }
    let before = hub.delivery_state();
    on_every_route(|profile, failures| {
        let id = |name: &str| json!(format!("{name}-{}", profile.id));
        let reply = |name: &str| json!({"message_id":id(name),"body":"changed"});
        let mut cases = vec![
            ("reply", reply("done"), "reply_conflict"),
            ("reply", reply("claimed"), "reconciliation_required"),
            ("reply", reply("handled"), "reconciliation_required"),
            ("reply", reply("linked"), "reconciliation_required"),
            ("reply", reply("one-answer"), "reply_is_terminal"),
            ("reply", reply("buried-answer"), "message_not_available"),
            (
                "confirm_terminal",
                json!({"message_id":id("held-answer")}),
                "reconciliation_required",
            ),
            (
                "confirm_terminal",
                json!({"message_id":id("good")}),
                "terminal_answer_required",
            ),
            (
                "send",
                json!({"recipient":"peer","body":"changed","idempotency_key":"used"}),
                "conflict",
            ),
        ];
        // One name for each message that this mailbox cannot see.
        for name in ["unknown", "foreign", "revoked", "stranger", "dead"] {
            let next = json!({"recipient":"peer","body":"next","idempotency_key":name,
                "continue_from_message_id":id(name)});
            for (tool, arguments) in [
                ("read", json!({"message_id":id(name)})),
                ("confirm_terminal", json!({"message_id":id(name)})),
                ("reply", reply(name)),
                ("send", next),
            ] {
                // A dead letter keeps its conversation.
                if (tool, name) != ("send", "dead") {
                    cases.push((tool, arguments, "message_not_available"));
                }
            }
        }
        for timeout in [
            json!(-1),
            json!(10_001),
            json!(1.5),
            json!("5"),
            Value::Null,
        ] {
            cases.push(("wait", json!({"timeout_ms":timeout}), "invalid_timeout"));
        }
        let send = |field: &str, value: Value| {
            let mut arguments = json!({"recipient":"peer","body":"new","idempotency_key":"new"});
            arguments[field] = value;
            arguments
        };
        for id in [
            json!(""),
            json!(" \u{1c}"),
            json!("a\nb"),
            json!("x".repeat(129)),
            json!(5),
        ] {
            cases.extend(
                [
                    ("read", json!({"message_id":id})),
                    ("confirm_terminal", json!({"message_id":id})),
                    ("reply", json!({"message_id":id,"body":"done"})),
                    ("wait", json!({"timeout_ms":0,"in_reply_to":id})),
                    ("send", send("idempotency_key", id.clone())),
                    ("send", send("recipient", id.clone())),
                    ("send", send("continue_from_message_id", id)),
                ]
                .map(|(tool, arguments)| (tool, arguments, "invalid_fields")),
            );
        }
        for body in ["", " \u{1c}", &"x".repeat(16_385)] {
            let answer = json!({"message_id":id("good"),"body":body});
            cases.push(("reply", answer, "invalid_body"));
            cases.push(("send", send("body", json!(body)), "invalid_body"));
        }
        for recipient in ["revoked", "stranger"] {
            cases.push(("send", send("recipient", json!(recipient)), "forbidden"));
        }
        for tool in [
            "wait",
            "read",
            "reply",
            "send",
            "confirm_terminal",
            "recipients",
        ] {
            let unknown = json!({"timeout_ms":0,"message_id":id("good"),"other":1});
            cases.push((tool, unknown, "invalid_fields"));
        }
        for (tool, arguments, name) in cases {
            let result = hub.call(profile, tool, &arguments).value;
            if !result.as_ref().is_err_and(|error| refuses(error, name)) {
                failures.0.push(format!(
                    "{} / {tool} {arguments}: {result:?}, not {name}",
                    profile.id
                ));
            }
        }
    })
    .finish();
    assert_eq!(hub.delivery_state(), before);
}

/// A repeat of a reply reads the stored answer. A damaged value there is a storage fault, not
/// a state that the operator has to reconcile.
#[test]
fn a_damaged_stored_reply_is_a_storage_fault_on_the_shared_routes() {
    let hub = Hub::start();
    let shared = || routes().filter(|p| p.adapter == Adapter::SharedMailbox);
    for column in ["idempotency_key", "correlation_id"] {
        hub.insert(shared().map(good).collect());
        for profile in shared() {
            let id = format!("good-{}", profile.id);
            let arguments = json!({"message_id":id,"body":"done"});
            let stored = hub.call(profile, "reply", &arguments).value.unwrap();
            hub.damage(stored["reply_id"].as_str().unwrap(), column, "X'ff00'");
            let repeat = hub.call(profile, "reply", &arguments).value;
            assert!(
                repeat
                    .as_ref()
                    .is_err_and(|error| refuses(error, "storage_unavailable")),
                "{} / {column}: {repeat:?}",
                profile.id
            );
        }
        hub.clear();
    }
}

/// A request ID that `profile` cannot use gives one error, for each reason that it cannot.
#[test]
fn a_route_does_not_show_which_original_exists() {
    let hub = Hub::start();
    hub.insert(
        routes()
            .flat_map(|p| {
                let id = |name: &str| format!("{name}-{}", p.id);
                [
                    Row::new(id("foreign"), "peer", "other"),
                    Row::new(id("from-revoked"), "revoked", p.id),
                    Row::new(id("from-stranger"), "stranger", p.id),
                    Row::new(id("damaged-revoked"), "revoked", p.id)
                        .set("created_at_ms", "damaged".to_owned()),
                    Row::new(id("damaged-stranger"), "stranger", p.id)
                        .set("created_at_ms", "damaged".to_owned()),
                    Row::new(id("to-revoked"), p.id, "revoked"),
                    Row::new(id("to-stranger"), p.id, "stranger"),
                    Row::new(id("my-answer"), p.id, "peer")
                        .set("in_reply_to", id("from-peer"))
                        .set("correlation_id", id("from-peer")),
                    Row::new(id("from-peer"), "peer", p.id),
                ]
            })
            .collect(),
    );
    on_every_route(|profile, failures| {
        let received = &[
            "unknown",
            "foreign",
            "from-revoked",
            "from-stranger",
            "damaged-revoked",
            "damaged-stranger",
        ][..];
        for (tool, names) in [
            ("read", received),
            ("confirm_terminal", received),
            (
                "wait",
                &[
                    "unknown",
                    "foreign",
                    "from-peer",
                    "my-answer",
                    "to-revoked",
                    "to-stranger",
                ][..],
            ),
        ] {
            for name in names {
                let id = format!("{name}-{}", profile.id);
                let arguments = if tool == "wait" {
                    json!({"timeout_ms":0,"in_reply_to":id})
                } else {
                    json!({"message_id":id})
                };
                let reply = hub.call(profile, tool, &arguments);
                let hidden = "message_not_available";
                let uniform = reply
                    .value
                    .as_ref()
                    .is_err_and(|error| refuses(error, hidden));
                if !uniform {
                    failures
                        .0
                        .push(format!("{} / {tool} {name}: {:?}", profile.id, reply.value));
                }
            }
        }
    })
    .finish();
}

/// A hub with the generic routes. `sender` can send to each mailbox.
fn generic_hub() -> Hub {
    let (home, db) = empty_home();
    let policy = home.path().join("generic.json");
    let recipients: Vec<_> = routes().map(|profile| profile.id).collect();
    private(
        &policy,
        &json!({"principals":[{"id":"sender","token_sha256":digest("test-generic"),
            "operations":["send"],"send_to":recipients,"mailboxes":[],"revoked":false}]}),
    );
    Hub::serve(home, db, &["--auth-policy", policy.to_str().unwrap()])
}

fn generic_send(hub: &Hub, envelope: &Envelope) -> (u16, Value) {
    p_999k::hub_http::post(
        hub.port,
        "/messages/send",
        "test-generic",
        &serde_json::to_value(envelope).unwrap(),
    )
    .unwrap()
}

/// The generic send stores a new message only when the peer routes can store one like it.
#[test]
fn the_generic_send_obeys_the_limits_of_the_peer_routes() {
    let hub = generic_hub();
    let stored = || -> i64 {
        Connection::open(&hub.db)
            .unwrap()
            .query_row("SELECT count(*) FROM messages", [], |row| row.get(0))
            .unwrap()
    };
    let mut failures = Failures::default();
    for profile in routes() {
        let strict = matches!(profile.adapter, Adapter::Muse | Adapter::Grok);
        // The body, the correlation, the link, and whether the queue stores the message.
        for (name, body, correlation, linked, accepted) in [
            ("a blank body", " \n".to_owned(), None, false, false),
            ("the largest body", "x".repeat(8192), None, false, true),
            (
                "two bytes for a letter",
                "é".repeat(4097),
                None,
                false,
                strict,
            ),
            ("one byte more", "x".repeat(8193), None, false, strict),
            ("a larger answer", "x".repeat(8193), None, true, true),
            ("a blank answer", " ".to_owned(), None, true, false),
            (
                "a correlation",
                "x".into(),
                Some("c".repeat(128)),
                false,
                true,
            ),
            (
                "a long correlation",
                "x".into(),
                Some("c".repeat(129)),
                false,
                false,
            ),
            (
                "a blank correlation",
                "x".into(),
                Some(" ".into()),
                false,
                false,
            ),
            (
                "a space in it",
                "x".into(),
                Some("a b".into()),
                false,
                !strict,
            ),
            (
                "a line break in it",
                "x".into(),
                Some("alpha\nbeta".into()),
                false,
                false,
            ),
        ] {
            for key in [None, Some(format!("{name}-{}", profile.id))] {
                let before = stored();
                let (status, reply) = generic_send(
                    &hub,
                    &Envelope {
                        sender: "sender".into(),
                        recipient: profile.id.into(),
                        body: body.clone(),
                        correlation_id: correlation.clone(),
                        in_reply_to: linked.then(|| "a-question".into()),
                        idempotency_key: key,
                    },
                );
                let as_wanted = if accepted {
                    status == 200 && stored() == before + 1
                } else {
                    (status, &reply["error"]["code"]) == (400, &json!("invalid_input"))
                        && stored() == before
                };
                if !as_wanted {
                    failures
                        .0
                        .push(format!("{} / {name}: HTTP {status}", profile.id));
                }
            }
        }
    }
    failures.finish();
}

/// An older hub accepted larger messages. Their repeats have no limit, and a changed one is
/// a conflict.
#[test]
fn a_repeat_of_an_accepted_generic_message_continues_to_operate() {
    let hub = generic_hub();
    for profile in routes() {
        let stored = Envelope {
            sender: "sender".into(),
            recipient: profile.id.into(),
            body: "x".repeat(9000),
            correlation_id: Some("c".repeat(200)),
            in_reply_to: None,
            idempotency_key: Some("one-key".into()),
        };
        let id = Queue::open_existing(&hub.db)
            .unwrap()
            .send(stored.clone())
            .unwrap()
            .message
            .id;
        let (status, repeated) = generic_send(&hub, &stored);
        assert_eq!(status, 200, "{}: {repeated}", profile.id);
        assert_eq!(repeated["duplicate"], true);
        assert_eq!(repeated["message"]["id"], id);
        for body in ["changed".to_owned(), "y".repeat(9000)] {
            let changed = Envelope {
                body,
                ..stored.clone()
            };
            let (status, conflict) = generic_send(&hub, &changed);
            let code = &conflict["error"]["code"];
            assert_eq!((status, code), (409, &json!("conflict")), "{}", profile.id);
        }
        let other_key = Envelope {
            idempotency_key: Some("other-key".into()),
            ..stored
        };
        let (status, refused) = generic_send(&hub, &other_key);
        let code = &refused["error"]["code"];
        assert_eq!(
            (status, code),
            (400, &json!("invalid_input")),
            "{}",
            profile.id
        );
    }
}

/// A new generic message obeys the key rule of the mailbox tools. A stored one can repeat.
#[test]
fn the_generic_send_obeys_the_key_rule_of_the_mailbox_tools() {
    let hub = generic_hub();
    let message = |recipient: &str, key: &str| Envelope {
        sender: "sender".into(),
        recipient: recipient.into(),
        body: "x".into(),
        correlation_id: None,
        in_reply_to: None,
        idempotency_key: Some(key.into()),
    };
    let mut failures = Failures::default();
    for profile in routes() {
        let long = "k".repeat(129);
        for (name, key, accepted) in [
            ("the longest key", "k".repeat(128), true),
            ("a long key", long.clone(), false),
            ("a control character", "a\tb".to_owned(), false),
        ] {
            let (status, reply) = generic_send(&hub, &message(profile.id, &key));
            let as_wanted = if accepted {
                status == 200
            } else {
                (status, &reply["error"]["code"]) == (400, &json!("invalid_input"))
            };
            if !as_wanted {
                failures
                    .0
                    .push(format!("{} / {name}: HTTP {status}", profile.id));
            }
        }
        for (name, key) in [("a long key", long + "k"), ("a tab", "c\td".to_owned())] {
            let stored = message(profile.id, &key);
            let sent = Queue::open_existing(&hub.db).unwrap().send(stored.clone());
            let id = sent.unwrap().message.id;
            let (status, repeated) = generic_send(&hub, &stored);
            if (status, &repeated["message"]["id"]) != (200, &json!(id)) {
                failures
                    .0
                    .push(format!("{} / repeat of {name}: HTTP {status}", profile.id));
            }
        }
    }
    failures.finish();
}

/// 0.3.19 stored keys, and on the shared routes correlations, with a tab. An exact repeat of
/// such a send still gets its receipt. A new message with one is refused.
#[test]
fn an_exact_repeat_of_an_older_send_returns_its_receipt() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for profile in routes() {
        let shared = profile.adapter == Adapter::SharedMailbox;
        for (name, key, correlation) in [
            ("a tab in the key", "old\tkey", None),
            ("a tab in the correlation", "plain-key", Some("old\tthread")),
        ] {
            if correlation.is_some() && !shared {
                continue;
            }
            let id = Queue::open_existing(&hub.db)
                .unwrap()
                .send(Envelope {
                    sender: profile.id.into(),
                    recipient: "peer".into(),
                    body: "x".into(),
                    correlation_id: correlation.map(str::to_owned),
                    in_reply_to: None,
                    idempotency_key: Some(key.into()),
                })
                .unwrap()
                .message
                .id;
            let mut arguments = json!({"recipient":"peer","body":"x","idempotency_key":key});
            if let Some(correlation) = correlation {
                arguments["correlation_id"] = json!(correlation);
            }
            let repeated = hub.call(profile, "send", &arguments).value;
            if !repeated
                .as_ref()
                .is_ok_and(|value| value["message_id"] == json!(id) && value["duplicate"] == true)
            {
                failures
                    .0
                    .push(format!("{} / {name}: {repeated:?}", profile.id));
            }
            let mut changed = arguments.clone();
            changed["body"] = json!("y");
            let mut new = arguments.clone();
            new["idempotency_key"] = json!("new\tkey");
            for (step, arguments, wanted) in [
                ("changed text", changed, "conflict"),
                ("new key", new, "invalid_fields"),
            ] {
                let reply = hub.call(profile, "send", &arguments).value;
                if !reply.as_ref().is_err_and(|error| refuses(error, wanted)) {
                    failures
                        .0
                        .push(format!("{} / {name} / {step}: {reply:?}", profile.id));
                }
            }
        }
    }
    failures.finish();
}

/// A caller without permission does not learn whether the queue has the key of an older send.
#[test]
fn a_refused_send_does_not_show_which_key_exists() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    let mut check = |profile: &HttpProfile, case: &str, recipient: &str| {
        Queue::open_existing(&hub.db)
            .unwrap()
            .send(Envelope {
                sender: profile.id.into(),
                recipient: recipient.into(),
                body: "x".into(),
                correlation_id: None,
                in_reply_to: None,
                idempotency_key: Some("old\tkey".into()),
            })
            .unwrap();
        for key in ["old\tkey", "absent\tkey"] {
            let arguments = json!({"recipient":recipient,"body":"x","idempotency_key":key});
            let reply = hub.call(profile, "send", &arguments).value;
            if !reply
                .as_ref()
                .is_err_and(|error| refuses(error, "forbidden"))
            {
                failures
                    .0
                    .push(format!("{} / {case} / {key:?}: {reply:?}", profile.id));
            }
        }
    };
    for profile in routes() {
        check(profile, "a revoked recipient", "revoked");
        // Dot has no separate grants.
        if profile.adapter == Adapter::Dot {
            continue;
        }
        let path = hub.home.path().join(profile.policy_file);
        let mut policy: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let grants = match profile.adapter {
            Adapter::SharedMailbox => &mut policy["principals"][0]["operations"],
            _ => &mut policy["operations"],
        };
        *grants = json!(["read", "wait", "reply"]);
        private(&path, &policy);
        check(profile, "no send grant", "peer");
    }
    failures.finish();
}

/// A JSON encoder can write each byte of a permitted reply as six bytes. Each route reads it.
#[test]
fn every_route_reads_a_reply_with_escaped_text() {
    let hub = Hub::start();
    hub.insert(routes().map(good).collect());
    let mut failures = Failures::default();
    for profile in routes() {
        let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
            "name":"p-999k_reply",
            "arguments":{"message_id":format!("good-{}", profile.id),"body":"TEXT"}}})
        .to_string()
        .replace("TEXT", &"\\u003c".repeat(6000));
        let (status, response) = hub.post_text(profile, &token(profile), &body);
        if status != "200" || response["result"]["isError"] == true {
            failures
                .0
                .push(format!("{}: HTTP {status} {response}", profile.id));
        }
    }
    failures.finish();
}

/// The size of a stored request, and whether each reader shows it.
const SIZES: [(usize, bool); 4] = [(8192, true), (8193, true), (16384, true), (16385, false)];

/// The IDs that a page of the inbox or of a conversation shows.
fn page_ids(reply: &Reply, key: &str) -> Result<Vec<String>, String> {
    reply.value.clone().map(|page| {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message[key].as_str().unwrap().to_owned())
            .collect()
    })
}

/// No route has its own read limit. A write can still have a smaller one.
#[test]
fn every_reader_shows_a_request_up_to_the_largest_body() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for (bytes, visible) in SIZES {
        hub.insert(
            routes()
                .flat_map(|p| {
                    let body = "x".repeat(bytes);
                    let [question, answer] = question_and_answer(p, "one");
                    [
                        good(p).set("body", body.clone()),
                        question.set("body", body),
                        answer,
                    ]
                })
                .collect(),
        );
        let broken = on_every_route(|profile, failures| {
            let id = format!("good-{}", profile.id);
            let answer = format!("one-answer-{}", profile.id);
            let mut check = |step: &str, shown: Result<bool, String>| {
                if shown != Ok(visible) {
                    failures.0.push(format!(
                        "{} / {bytes} bytes / {step}: {shown:?}",
                        profile.id
                    ));
                }
            };
            let waited = hub.call(profile, "wait", &json!({"timeout_ms":0}));
            check(
                "wait",
                waited
                    .value
                    .as_ref()
                    .map_err(Clone::clone)
                    .map(|_| waited.outcome() == id),
            );
            let read = hub.call(profile, "read", &json!({"message_id":id}));
            check("read", Ok(read.value.is_ok()));
            let listed = hub.call(profile, "inbox", &json!({}));
            check(
                "inbox",
                page_ids(&listed, "id").map(|ids| ids.contains(&id)),
            );
            let thread = hub.call(profile, "read_thread", &json!({"conversation_id":id}));
            check(
                "read_thread",
                page_ids(&thread, "message_id").map(|ids| ids == [id.clone()]),
            );
            let continued = json!({"recipient":"peer","body":"next","idempotency_key":"next",
                "continue_from_message_id":id});
            let continued = hub.call(profile, "send", &continued);
            check("continue", Ok(continued.value.is_ok()));
            // A shared route reads the original in full before it shows the answer.
            if profile.adapter == Adapter::SharedMailbox {
                let filtered = json!({"timeout_ms":0,
                    "in_reply_to":format!("one-question-{}", profile.id)});
                let found = hub.call(profile, "wait", &filtered).outcome();
                check("wait for the answer", Ok(found == answer));
                let read = hub.call(profile, "read", &json!({"message_id":answer}));
                check("read the answer", Ok(read.value.is_ok()));
            }
            let replied = hub.call(profile, "reply", &json!({"message_id":id,"body":"done"}));
            check("reply", Ok(replied.value.is_ok()));
        });
        failures.0.extend(broken.0);
        hub.clear();
    }
    failures.finish();
}

/// A sender sees each request that it sent, up to the same limit as a request that it got.
#[test]
fn the_inbox_shows_sent_mail_up_to_the_largest_body() {
    let hub = Hub::start();
    hub.insert(
        routes()
            .flat_map(|p| {
                SIZES.map(|(bytes, _)| {
                    Row::new(format!("sent-{bytes}-{}", p.id), p.id, "peer")
                        .set("body", "x".repeat(bytes))
                })
            })
            .collect(),
    );
    on_every_route(|profile, failures| {
        let wanted: Vec<_> = SIZES
            .into_iter()
            .filter(|(_, visible)| *visible)
            .map(|(bytes, _)| format!("sent-{bytes}-{}", profile.id))
            .collect();
        let arguments = json!({"scope":"all","order":"oldest"});
        let listed = page_ids(&hub.call(profile, "inbox", &arguments), "id");
        if listed.as_ref() != Ok(&wanted) {
            failures
                .0
                .push(format!("{}: wanted {wanted:?}, got {listed:?}", profile.id));
        }
    })
    .finish();
    // The largest request that a route accepts for this peer did not change. These writes come
    // after all the reads, so that each page has only the rows above.
    on_every_route(|profile, failures| {
        for (bytes, accepted) in [(8192, true), (8193, false)] {
            let send = json!({"recipient":"peer","body":"x".repeat(bytes),
                "idempotency_key":format!("size-{bytes}")});
            let sent = hub.call(profile, "send", &send).value;
            if sent.is_ok() != accepted {
                failures
                    .0
                    .push(format!("{} / send {bytes}: {sent:?}", profile.id));
            }
        }
    })
    .finish();
}

/// No tool shows a dead letter.
#[test]
fn a_route_does_not_read_a_dead_letter() {
    let hub = Hub::start();
    hub.insert(
        routes()
            .flat_map(|p| {
                let request = |name: &str| Row::new(format!("{name}-{}", p.id), "peer", p.id);
                [
                    request("open"),
                    request("dead").set("dead_lettered_at_ms", 1_i64),
                ]
            })
            .collect(),
    );
    let before = hub.delivery_state();
    on_every_route(|profile, failures| {
        let read = |name: &str| {
            let arguments = json!({"message_id":format!("{name}-{}", profile.id)});
            hub.call(profile, "read", &arguments).value
        };
        let open = read("open");
        let dead = read("dead");
        if open.is_err()
            || !dead
                .as_ref()
                .is_err_and(|error| refuses(error, "message_not_available"))
        {
            failures
                .0
                .push(format!("{}: open {open:?}, dead {dead:?}", profile.id));
        }
    })
    .finish();
    assert_eq!(hub.delivery_state(), before);
}

/// One damaged received row must not hide the others.
#[test]
fn a_damaged_received_row_does_not_hide_the_others() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for (column, value) in [
        ("body", "X'ff00'"),
        ("attempts", "'damaged'"),
        ("receipt", "X'ff00'"),
        ("conversation_id", "X'ff00'"),
    ] {
        for kind in ["request", "answer"] {
            hub.insert(
                routes()
                    .flat_map(|p| {
                        let id = |name: &str| format!("{name}-{}", p.id);
                        let [question, answer] = question_and_answer(p, "bad");
                        let request = Row::new(id("bad-request"), "peer", p.id);
                        [
                            Row::new(id("first"), "peer", p.id),
                            question,
                            answer,
                            request,
                            Row::new(id("last"), "peer", p.id),
                        ]
                    })
                    .collect(),
            );
            for profile in routes() {
                hub.damage(&format!("bad-{kind}-{}", profile.id), column, value);
            }
            let before = hub.delivery_state();
            let broken = on_every_route(|profile, failures| {
                for scope in ["inbox", "all"] {
                    let good = if kind == "request" {
                        "answer"
                    } else {
                        "request"
                    };
                    let mut wanted = vec![
                        format!("first-{}", profile.id),
                        format!("bad-{good}-{}", profile.id),
                        format!("last-{}", profile.id),
                    ];
                    if scope == "all" {
                        wanted.insert(1, format!("bad-question-{}", profile.id));
                    }
                    // The damaged row keeps its position, so two pages lose no row.
                    let mut arguments = json!({"scope":scope,"order":"oldest","limit":2});
                    let mut listed = Vec::new();
                    loop {
                        let page = hub.call(profile, "inbox", &arguments);
                        match page_ids(&page, "id") {
                            Ok(ids) => listed.extend(ids),
                            Err(error) => {
                                listed.push(error);
                                break;
                            }
                        }
                        let next = &page.value.as_ref().unwrap()["next_continuation"];
                        if next.is_null() {
                            break;
                        }
                        arguments["continuation"] = next.clone();
                    }
                    if listed != wanted {
                        failures.0.push(format!(
                            "{} / {kind} {column}={value} / {scope}: {listed:?}",
                            profile.id
                        ));
                    }
                }
            });
            failures.0.extend(broken.0);
            assert_eq!(hub.delivery_state(), before);
            hub.clear();
        }
    }
    failures.finish();
}

/// The page skips the message with a damaged `reply_id` in the reply table. Without the table,
/// Muse and GrokBot have no page, and Dot has one only when no message needs the table.
#[test]
fn a_damaged_reply_id_does_not_hide_the_others() {
    let hub = Hub::start();
    let table = |profile: &HttpProfile| match profile.adapter {
        Adapter::Muse => "muse_mailbox_replies",
        Adapter::Grok => "grok_mailbox_replies",
        Adapter::Dot => "dot_event_replies",
        _ => panic!("{} has no reply table", profile.id),
    };
    hub.insert(
        routes()
            .flat_map(|p| {
                ["first", "bad", "last"]
                    .map(|name| Row::new(format!("{name}-{}", p.id), "peer", p.id))
            })
            .collect(),
    );
    let db = Connection::open(&hub.db).unwrap();
    db.busy_timeout(Duration::from_secs(10)).unwrap();
    for profile in routes().filter(|profile| has_reply_table(profile)) {
        db.execute(
            &format!("INSERT INTO {} VALUES(?1,X'ff00')", table(profile)),
            [format!("bad-{}", profile.id)],
        )
        .unwrap();
    }
    let page = |profile: &HttpProfile, scope: &str| {
        let arguments = json!({"scope":scope,"order":"oldest"});
        hub.call(profile, "inbox", &arguments)
    };
    let mut failures = Failures::default();
    for profile in routes() {
        let names: &[&str] = if has_reply_table(profile) {
            &["first", "last"]
        } else {
            &["first", "bad", "last"]
        };
        let wanted: Vec<_> = names
            .iter()
            .map(|name| format!("{name}-{}", profile.id))
            .collect();
        for scope in ["inbox", "all"] {
            let listed = page_ids(&page(profile, scope), "id");
            if listed.as_ref() != Ok(&wanted) {
                failures
                    .0
                    .push(format!("{} / {scope}: {listed:?}", profile.id));
            }
        }
    }
    for profile in routes().filter(|profile| has_reply_table(profile)) {
        db.execute_batch(&format!("DROP TABLE {}", table(profile)))
            .unwrap();
        if let Ok(listed) = page(profile, "inbox").value {
            failures
                .0
                .push(format!("{} / no table: {listed}", profile.id));
        }
    }
    failures.finish();
}

/// A sender without access gives one error, so that the damage of its row does not show.
#[test]
fn a_damaged_row_of_a_sender_without_access_does_not_show() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for (column, value) in [
        ("body", "X'ff00'"),
        ("body", "''"),
        ("attempts", "'damaged'"),
        ("receipt", "X'ff00'"),
        ("conversation_id", "X'ff00'"),
    ] {
        hub.insert(
            routes()
                .flat_map(|p| {
                    ["revoked", "stranger"].into_iter().flat_map(|sender| {
                        ["intact", "damaged"].map(|state| {
                            Row::new(format!("{state}-{sender}-{}", p.id), sender, p.id)
                        })
                    })
                })
                .collect(),
        );
        for profile in routes() {
            for sender in ["revoked", "stranger"] {
                hub.damage(&format!("damaged-{sender}-{}", profile.id), column, value);
            }
        }
        let before = hub.delivery_state();
        let broken = on_every_route(|profile, failures| {
            for sender in ["revoked", "stranger"] {
                for tool in ["read", "reply", "confirm_terminal"] {
                    let result = |state: &str| {
                        let mut arguments =
                            json!({"message_id":format!("{state}-{sender}-{}", profile.id)});
                        if tool == "reply" {
                            arguments["body"] = json!("done");
                        }
                        let error = hub.call(profile, tool, &arguments).value.unwrap_err();
                        // The ID of the JSON-RPC request is different in each call.
                        error
                            .split_once("\"result\":")
                            .map(|(_, result)| result.to_owned())
                    };
                    let (intact, damaged) = (result("intact"), result("damaged"));
                    let hidden = "message_not_available";
                    if damaged != intact || !damaged.as_ref().is_some_and(|e| e.contains(hidden)) {
                        failures.0.push(format!(
                            "{} / {tool} {column}={value} of {sender}: {damaged:?}, not {intact:?}",
                            profile.id
                        ));
                    }
                }
            }
        });
        failures.0.extend(broken.0);
        assert_eq!(hub.delivery_state(), before);
        hub.clear();
    }
    failures.finish();
}

/// Dot reads the context of a conversation copy. A context with a wrong type, or one that is
/// not UTF-8, is damage of one message. A fault of its table is not.
#[test]
fn a_damaged_context_does_not_hide_the_other_messages() {
    let hub = Hub::start();
    hub.insert(
        routes()
            .flat_map(|p| {
                ["blob", "text", "good"]
                    .map(|name| Row::new(format!("{name}-{}", p.id), "peer", p.id))
            })
            .collect(),
    );
    let db = Connection::open(&hub.db).unwrap();
    db.busy_timeout(Duration::from_secs(10)).unwrap();
    db.execute_batch(
        "CREATE TABLE message_participation(message_id TEXT PRIMARY KEY,context_json TEXT NOT NULL)",
    )
    .unwrap();
    for (name, value) in [("blob", "X'ff'"), ("text", "CAST(X'ff' AS TEXT)")] {
        db.execute(
            &format!("INSERT INTO message_participation VALUES(?1,{value})"),
            [format!("{name}-dot")],
        )
        .unwrap();
    }
    let page = |profile: &HttpProfile| hub.call(profile, "inbox", &json!({"order":"oldest"}));
    let mut failures = Failures::default();
    for profile in routes() {
        let names: &[&str] = if profile.adapter == Adapter::Dot {
            &["good"]
        } else {
            &["blob", "text", "good"]
        };
        let wanted: Vec<_> = names
            .iter()
            .map(|name| format!("{name}-{}", profile.id))
            .collect();
        let listed = page_ids(&page(profile), "id");
        if listed.as_ref() != Ok(&wanted) {
            failures.0.push(format!("{}: {listed:?}", profile.id));
        }
    }
    let dot = routes().find(|p| p.adapter == Adapter::Dot).unwrap();
    for name in ["blob", "text"] {
        let arguments = json!({"message_id":format!("{name}-dot")});
        let read = hub.call(dot, "read", &arguments).value;
        if !read
            .as_ref()
            .is_err_and(|error| refuses(error, "storage_unavailable"))
        {
            failures
                .0
                .push(format!("read of the {name} context: {read:?}"));
        }
    }
    db.execute_batch(
        "DROP TABLE message_participation; CREATE TABLE message_participation(message_id TEXT)",
    )
    .unwrap();
    let listed = page(dot).value;
    if !listed
        .as_ref()
        .is_err_and(|error| refuses(error, "storage_unavailable"))
    {
        failures.0.push(format!("a damaged table: {listed:?}"));
    }
    failures.finish();
}

/// The IDs on each page of a conversation, from the newest page. A failure ends the list.
fn thread_pages(hub: &Hub, profile: &HttpProfile, thread: &str) -> Vec<Vec<String>> {
    let mut arguments = json!({"conversation_id":thread});
    let mut pages = Vec::new();
    loop {
        let reply = hub.call(profile, "read_thread", &arguments);
        match page_ids(&reply, "message_id") {
            Ok(ids) => pages.push(ids),
            Err(error) => {
                pages.push(vec![error]);
                return pages;
            }
        }
        let next = &reply.value.as_ref().unwrap()["next_cursor"];
        if next.is_null() {
            return pages;
        }
        arguments["cursor"] = next.clone();
    }
}

/// A row with a wrong stored value takes no place on a page of a conversation, so each page
/// is full and its cursor names a message that the client has.
#[test]
fn a_damaged_row_does_not_hide_its_conversation() {
    // Newest first, the pages of 20 readable rows end at rows 32 and 9. Damaged rows are just
    // past each of those limits and at both ends of the conversation.
    const DAMAGED_BODIES: [usize; 6] = [55, 35, 33, 13, 11, 1];
    const DAMAGED_IDS: [usize; 2] = [34, 12];
    let hub = Hub::start();
    let id = |profile: &HttpProfile, row: usize| format!("row-{row}-{}", profile.id);
    let thread = |profile: &HttpProfile| format!("thread-{}", profile.id);
    hub.insert(
        routes()
            .flat_map(|p| {
                (1..=55).map(move |row| {
                    Row::new(id(p, row), "peer", p.id).set("conversation_id", thread(p))
                })
            })
            .collect(),
    );
    for profile in routes() {
        for row in DAMAGED_BODIES {
            hub.damage(&id(profile, row), "body", "CAST(X'ff' AS TEXT)");
        }
        for row in DAMAGED_IDS {
            hub.damage(&id(profile, row), "id", "CAST(id AS BLOB)");
        }
    }
    on_every_route(|profile, failures| {
        let good: Vec<_> = (1..=55)
            .filter(|row| !DAMAGED_BODIES.contains(row) && !DAMAGED_IDS.contains(row))
            .map(|row| id(profile, row))
            .collect();
        // 47 readable rows. Each page is in queue order and the newest page comes first.
        let wanted: Vec<_> = [27..47, 7..27, 0..7]
            .into_iter()
            .map(|range| good[range].to_vec())
            .collect();
        let pages = thread_pages(&hub, profile, &thread(profile));
        if pages != wanted {
            failures.0.push(format!("{}: {pages:?}", profile.id));
        }
    })
    .finish();
}

/// The original of a filtered wait obeys the body rule of each route: not blank, and not over
/// the largest body. A wait gives neither an answer nor a timeout for a different one.
#[test]
fn a_filtered_wait_refuses_an_original_with_a_wrong_body() {
    let hub = Hub::start();
    let cases = [
        ("no bytes", "''", false),
        ("spaces", "'  '", false),
        ("separators", "char(9,10,28,31)", false),
        ("one byte over the limit", "printf('%.*c',16385,'x')", false),
        ("one byte", "'x'", true),
        ("the largest body", "printf('%.*c',16384,'x')", true),
    ];
    let mut failures = Failures::default();
    for (name, value, good) in cases {
        for answered in [true, false] {
            hub.insert(
                routes()
                    .flat_map(|p| {
                        let [question, answer] = question_and_answer(p, "one");
                        std::iter::once(question).chain(answered.then_some(answer))
                    })
                    .collect(),
            );
            for profile in routes() {
                hub.damage(&format!("one-question-{}", profile.id), "body", value);
            }
            let before = hub.delivery_state();
            let broken = on_every_route(|profile, failures| {
                let arguments =
                    json!({"timeout_ms":0,"in_reply_to":format!("one-question-{}", profile.id)});
                let reply = hub.call(profile, "wait", &arguments);
                let found = reply.outcome();
                let kept = match (good, answered) {
                    (true, true) => found == format!("one-answer-{}", profile.id),
                    (true, false) => found == "empty",
                    (false, _) => reply
                        .value
                        .is_err_and(|error| refuses(&error, "storage_unavailable")),
                };
                if !kept {
                    failures.0.push(format!(
                        "{} / {name} / answered {answered}: {found}",
                        profile.id
                    ));
                }
            });
            failures.0.extend(broken.0);
            assert_eq!(hub.delivery_state(), before);
            hub.clear();
        }
    }
    failures.finish();
}

/// No route reads a message with a blank body, as a request or as an answer, and no route
/// accepts a reply to it.
#[test]
fn a_blank_body_is_not_readable_on_any_route() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for body in ["''", "'   '", "char(9,10)", "char(28,31)"] {
        hub.insert(
            routes()
                .flat_map(|p| {
                    let blank = Row::new(format!("blank-{}", p.id), "peer", p.id);
                    let [question, answer] = question_and_answer(p, "one");
                    [blank, question, answer, good(p)]
                })
                .collect(),
        );
        for profile in routes() {
            for name in ["blank", "one-answer"] {
                hub.damage(&format!("{name}-{}", profile.id), "body", body);
            }
        }
        let before = hub.delivery_state();
        let broken = on_every_route(|profile, failures| {
            let cell = |step: &str| format!("{} / {body} / {step}", profile.id);
            let good = format!("good-{}", profile.id);
            let wait = |arguments: Value| hub.call(profile, "wait", &arguments);
            failures.expect(&cell("wait"), &good, &wait(json!({"timeout_ms":0})));
            let original = format!("one-question-{}", profile.id);
            let filtered = json!({"timeout_ms":0,"in_reply_to":original});
            failures.expect(&cell("wait for the answer"), "empty", &wait(filtered));
            for name in ["blank", "one-answer"] {
                let arguments = json!({"message_id":format!("{name}-{}", profile.id)});
                let read = hub.call(profile, "read", &arguments).value;
                if !read
                    .as_ref()
                    .is_err_and(|error| refuses(error, "message_not_available"))
                {
                    failures
                        .0
                        .push(format!("{}: {read:?}", cell(&format!("read {name}"))));
                }
            }
            let listed = page_ids(&hub.call(profile, "inbox", &json!({})), "id");
            if listed.as_ref() != Ok(&vec![good]) {
                failures.0.push(format!("{}: {listed:?}", cell("inbox")));
            }
            for name in ["blank", "one-answer"] {
                let arguments =
                    json!({"message_id":format!("{name}-{}", profile.id),"body":"done"});
                let replied = hub.call(profile, "reply", &arguments).value;
                if !replied
                    .as_ref()
                    .is_err_and(|error| refuses(error, "message_not_available"))
                {
                    failures.0.push(format!(
                        "{}: {replied:?}",
                        cell(&format!("reply to {name}"))
                    ));
                }
            }
        });
        failures.0.extend(broken.0);
        if hub.delivery_state() != before {
            failures.0.push(format!("{body}: delivery state changed"));
        }
        hub.clear();
    }
    failures.finish();
}

/// A shared route stored replies to a blank request before it refused one. A client that lost
/// the result can still repeat its reply. No route with a reply table stored such a reply.
#[test]
fn a_stored_reply_to_a_blank_request_can_be_repeated() {
    let hub = Hub::start();
    hub.insert(routes().map(good).collect());
    let reply = |profile: &HttpProfile, body: &str| {
        let arguments = json!({"message_id":format!("good-{}", profile.id),"body":body});
        hub.call(profile, "reply", &arguments).value
    };
    for profile in routes() {
        reply(profile, "done").unwrap();
    }
    for profile in routes() {
        hub.damage(&format!("good-{}", profile.id), "body", "'  '");
    }
    let before = hub.delivery_state();
    on_every_route(|profile, failures| {
        let same = reply(profile, "done");
        let other = reply(profile, "other");
        let refused = |result: &Result<Value, String>, name: &str| {
            result.as_ref().is_err_and(|error| refuses(error, name))
        };
        let kept = if has_reply_table(profile) {
            refused(&same, "message_not_available") && refused(&other, "message_not_available")
        } else {
            same.as_ref().is_ok_and(|value| value["duplicate"] == true)
                && refused(&other, "reply_conflict")
        };
        if !kept {
            failures
                .0
                .push(format!("{}: same {same:?}, other {other:?}", profile.id));
        }
    })
    .finish();
    assert_eq!(hub.delivery_state(), before);
}

/// An ID that the cursor check refuses takes no place on a page, so each cursor is one that the
/// next call accepts, and a client reaches each older message.
#[test]
fn an_unusable_id_does_not_stop_the_pages_of_a_conversation_on_any_route() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for (name, value) in [
        ("one space", "' '"),
        ("a control character", "'a'||char(1)"),
        ("one byte over the limit", "printf('%.*c',129,'x')"),
    ] {
        for profile in routes() {
            let id = |row: usize| format!("row-{row}-{}", profile.id);
            hub.insert(
                (1..=25)
                    .map(|row| {
                        Row::new(id(row), "peer", profile.id)
                            .set("conversation_id", "thread".to_owned())
                    })
                    .collect(),
            );
            // The sixth oldest row is where the first cursor is.
            hub.damage(&id(6), "id", value);
            let good: Vec<_> = (1..=25).filter(|row| *row != 6).map(id).collect();
            let wanted: Vec<_> = good.rchunks(20).map(<[String]>::to_vec).collect();
            let pages = thread_pages(&hub, profile, "thread");
            if pages != wanted {
                failures
                    .0
                    .push(format!("{} / {name}: {pages:?}", profile.id));
            }
            hub.clear();
        }
    }
    failures.finish();
}

/// `read` refuses a blank body, so no route confirms an answer with one. An answer that has its
/// ACK keeps the result of its route: a shared route repeats it, but not for a body of no bytes.
#[test]
fn no_route_confirms_an_answer_with_a_blank_body() {
    let hub = Hub::start();
    let mut failures = Failures::default();
    for body in ["''", "'   '", "char(9,10)", "char(28,31)"] {
        hub.insert(
            routes()
                .flat_map(|p| {
                    ["open", "done"]
                        .into_iter()
                        .flat_map(|name| question_and_answer(p, name))
                })
                .collect(),
        );
        for profile in routes() {
            for name in ["open", "done"] {
                hub.damage(&format!("{name}-answer-{}", profile.id), "body", body);
            }
            hub.damage(
                &format!("done-answer-{}", profile.id),
                "acknowledged_at_ms",
                "1700000000002",
            );
        }
        let before = hub.delivery_state();
        let broken = on_every_route(|profile, failures| {
            for name in ["open", "done"] {
                let id = format!("{name}-answer-{}", profile.id);
                let result = hub
                    .call(profile, "confirm_terminal", &json!({"message_id":id}))
                    .value;
                let kept = if name == "done" && !has_reply_table(profile) && body != "''" {
                    let wanted = json!({"state":"acknowledged","message_id":id,"duplicate":true});
                    result.as_ref() == Ok(&wanted)
                } else {
                    result
                        .as_ref()
                        .is_err_and(|error| refuses(error, "message_not_available"))
                };
                if !kept {
                    failures
                        .0
                        .push(format!("{} / {body} / {name}: {result:?}", profile.id));
                }
            }
        });
        failures.0.extend(broken.0);
        if hub.delivery_state() != before {
            failures.0.push(format!("{body}: delivery state changed"));
        }
        hub.clear();
    }
    failures.finish();
}

/// `read` refuses a blank body, so such a message takes no place on a page of a conversation
/// and no new message continues it. An accepted send can still be repeated.
#[test]
fn a_blank_body_takes_no_part_in_a_conversation_on_any_route() {
    // Newest first, blank rows are just past the limit of each page and at both ends.
    const BLANK: [(usize, &str); 6] = [
        (55, "'   '"),
        (35, "char(9,10)"),
        (33, "char(28,31)"),
        (13, "'  '"),
        (11, "char(160,12288)"),
        (1, "' '"),
    ];
    let hub = Hub::start();
    let id = |profile: &HttpProfile, row: usize| format!("row-{row}-{}", profile.id);
    let thread = |profile: &HttpProfile| format!("thread-{}", profile.id);
    hub.insert(
        routes()
            .flat_map(|p| {
                (1..=55).map(move |row| {
                    Row::new(id(p, row), "peer", p.id).set("conversation_id", thread(p))
                })
            })
            .collect(),
    );
    let next = |profile: &HttpProfile, row: usize, key: &str| {
        let arguments = json!({"recipient":"peer","body":"next","idempotency_key":key,
            "continue_from_message_id":id(profile, row)});
        hub.call(profile, "send", &arguments).value
    };
    // Each route continues one message while its body is good.
    for profile in routes() {
        next(profile, 2, "accepted").unwrap();
    }
    for profile in routes() {
        for (row, value) in BLANK {
            hub.damage(&id(profile, row), "body", value);
        }
        hub.damage(&id(profile, 2), "body", "'  '");
        hub.damage(&id(profile, 3), "body", "CAST(X'ff' AS TEXT)");
    }
    let before = hub.delivery_state();
    on_every_route(|profile, failures| {
        let hidden = |row: &usize| [2, 3].contains(row) || BLANK.iter().any(|b| b.0 == *row);
        // The accepted send is the newest message of the conversation.
        let pages = thread_pages(&hub, profile, &thread(profile));
        let mut good: Vec<_> = (1..=55)
            .filter(|row| !hidden(row))
            .map(|row| id(profile, row))
            .collect();
        good.extend(pages.first().and_then(|page| page.last()).cloned());
        let wanted: Vec<_> = good.rchunks(20).map(<[String]>::to_vec).collect();
        if pages != wanted {
            failures.0.push(format!("{}: {pages:?}", profile.id));
        }
        for row in BLANK.map(|blank| blank.0).into_iter().chain([3]) {
            let result = next(profile, row, &format!("refused-{row}"));
            if !result
                .as_ref()
                .is_err_and(|error| refuses(error, "message_not_available"))
            {
                failures
                    .0
                    .push(format!("{} / continue {row}: {result:?}", profile.id));
            }
        }
        let again = next(profile, 2, "accepted");
        if !again.as_ref().is_ok_and(|value| value["duplicate"] == true) {
            failures
                .0
                .push(format!("{} / repeat: {again:?}", profile.id));
        }
    })
    .finish();
    assert_eq!(hub.delivery_state(), before);
}
