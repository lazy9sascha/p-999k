//! What the clients of Muse, GrokBot and Dot get now, as tables of queue state, tool, arguments
//! and result. Each table was written on the commit before its route moved to the mailbox
//! engine. A line that changes is a change that a client can see.
use super::*;
use std::{cell::RefCell, fmt::Write as _};

const RECORDED: &str = include_str!("recorded.txt");
const RECORDED_DOT: &str = include_str!("recorded_dot.txt");
const OPERATIONS: [&str; 4] = ["read", "wait", "reply", "send"];

struct Recorder<'a> {
    hub: &'a Hub,
    profile: &'static HttpProfile,
    /// The other mailbox that accepts requests of 16384 bytes.
    other: &'static str,
    /// The IDs that the hub made, in the order of this scenario.
    ids: RefCell<Vec<String>>,
    lines: RefCell<Vec<String>>,
}

impl Recorder<'_> {
    fn me(&self) -> &'static str {
        self.profile.id
    }

    fn is_dot(&self) -> bool {
        self.profile.adapter == Adapter::Dot
    }

    fn table(&self) -> &'static str {
        match self.profile.adapter {
            Adapter::Muse => "muse_mailbox_replies",
            Adapter::Grok => "grok_mailbox_replies",
            _ => "dot_event_replies",
        }
    }

    /// Start with an empty queue, all grants and the usual peers.
    fn scenario(&self, name: &str) {
        self.sql("DROP TABLE IF EXISTS message_participation");
        self.hub.clear();
        self.policy(|_| {});
        self.registry(|_| {});
        self.ids.borrow_mut().clear();
        self.lines.borrow_mut().push(format!("== {name}"));
    }

    fn policy(&self, change: impl FnOnce(&mut Value)) {
        let mut policy = json!({"principal":self.me(),"mailbox":self.me(),
            "token_sha256":digest(&token(self.profile)),
            "enabled":true,"registration":self.registration()});
        // Dot has no separate grants and no end time.
        if !self.is_dot() {
            policy["operations"] = json!(OPERATIONS);
            policy["expires_at_ms"] = json!(u64::MAX);
        }
        change(&mut policy);
        private(
            &self.hub.home.path().join(self.profile.policy_file),
            &policy,
        );
    }

    fn without(&self, operation: &str) {
        self.policy(|policy| {
            let kept: Vec<_> = OPERATIONS.iter().filter(|o| **o != operation).collect();
            policy["operations"] = json!(kept);
        });
    }

    fn registration(&self) -> PathBuf {
        self.hub.home.path().join("999k-cloud-registration.json")
    }

    fn registry(&self, change: impl FnOnce(&mut Value)) {
        let mut registry = json!({});
        for name in [self.me(), self.other, "other", "peer", "project-cli"] {
            registry[name] = json!({"mailbox":name,"revoked":false});
        }
        registry["revoked"] = json!({"mailbox":"revoked","revoked":true});
        change(&mut registry);
        private(&self.registration(), &registry);
    }

    fn sql(&self, sql: &str) {
        let db = Connection::open(&self.hub.db).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        db.execute_batch(&sql.replace("{table}", self.table()))
            .unwrap();
    }

    /// The two names, the made IDs and the clock are the only values that a line replaces.
    fn plain(&self, value: &Value) -> Value {
        match value {
            Value::String(text) => json!(self.text(text)),
            Value::Array(items) => items.iter().map(|item| self.plain(item)).collect(),
            Value::Object(fields) => fields
                .iter()
                .map(|(key, value)| {
                    let clock = key == "created_at_ms" && *value != json!(1_700_000_000_000_i64);
                    let value = if clock {
                        json!("<now>")
                    } else {
                        self.plain(value)
                    };
                    (key.clone(), value)
                })
                .collect::<serde_json::Map<_, _>>()
                .into(),
            other => other.clone(),
        }
    }

    fn text(&self, text: &str) -> String {
        if text == self.me() {
            return "{me}".into();
        }
        if text == self.other {
            return "{16k peer}".into();
        }
        if text.len() == 36 && text.matches('-').count() == 4 {
            let mut ids = self.ids.borrow_mut();
            let index = ids.iter().position(|id| id == text).unwrap_or_else(|| {
                ids.push(text.into());
                ids.len() - 1
            });
            return format!("<id {}>", index + 1);
        }
        if let Some((scope, position)) = text
            .strip_prefix("v1:")
            .and_then(|rest| rest.split_once(':'))
            && scope.len() == 64
        {
            return format!("v1:<scope>:{position}");
        }
        if text.len() > 100 {
            return format!("<{} bytes>", text.len());
        }
        text.into()
    }

    fn result(&self, (status, response): (String, Value)) -> String {
        let text = response["result"]["content"][0]["text"].as_str();
        match (status.as_str(), text) {
            ("200", Some(text)) => {
                let value: Value = serde_json::from_str(text).unwrap();
                if response["result"]["isError"] == true {
                    format!("error {value}")
                } else {
                    format!("ok {}", self.plain(&value))
                }
            }
            ("200", None) if response["error"].is_object() => format!("rpc {}", response["error"]),
            _ => format!("HTTP {status} {response}"),
        }
    }

    fn request(&self, tool: &str, arguments: &Value) -> (String, Value) {
        let body = json!({"jsonrpc":"2.0","id":"recorded","method":"tools/call",
            "params":{"name":format!("p-999k_{tool}"),"arguments":arguments}});
        self.hub.post(self.profile, &token(self.profile), &body)
    }

    fn line(&self, tool: &str, arguments: &Value, response: (String, Value)) {
        let arguments = self.plain(arguments);
        let result = self.result(response);
        self.lines
            .borrow_mut()
            .push(format!("{tool} {arguments} -> {result}"));
    }

    fn call(&self, tool: &str, arguments: Value) {
        self.line(tool, &arguments, self.request(tool, &arguments));
    }

    fn note(&self, text: &str) {
        self.lines.borrow_mut().push(format!("-- {text}"));
    }

    /// The delivery state of each row, and the reply table of this mailbox.
    fn queue(&self) {
        let db = Connection::open(&self.hub.db).unwrap();
        let mut statement = db
            .prepare(&format!(
                "SELECT quote(id),quote(sender),quote(recipient),quote(in_reply_to),
                 quote(correlation_id),quote(attempts),
                 CASE WHEN receipt IS NULL THEN 'no receipt' ELSE 'receipt' END,
                 CASE WHEN lease_until_ms IS NULL THEN 'no lease'
                     WHEN typeof(acknowledged_at_ms)='integer'
                         AND lease_until_ms=acknowledged_at_ms+1000 THEN 'lease ack+1000'
                     ELSE 'lease' END,
                 CASE WHEN acknowledged_at_ms IS NULL THEN 'open' ELSE 'ack' END,
                 COALESCE((SELECT 'bound to '||quote(reply_id) FROM {} b
                     WHERE b.message_id=m.id),'not bound')
                 FROM messages m ORDER BY seq",
                self.table()
            ))
            .unwrap();
        let columns = statement.column_count();
        let mut rows = statement.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let mut line = "   row".to_owned();
            for column in 0..columns {
                let value: String = row.get(column).unwrap();
                let (prefix, quoted) = match value.strip_prefix("bound to ") {
                    Some(id) => ("bound to ", id),
                    None => ("", value.as_str()),
                };
                write!(line, " {prefix}{}", self.text(quoted.trim_matches('\''))).unwrap();
            }
            self.lines.borrow_mut().push(line);
        }
    }

    /// Give a stored message the context `value`, as SQL.
    fn join(&self, id: &str, value: &str) {
        self.sql(&format!(
            "CREATE TABLE IF NOT EXISTS message_participation(message_id TEXT PRIMARY KEY
                 REFERENCES messages(id), context_json TEXT NOT NULL);
             INSERT INTO message_participation VALUES('{id}',{value})"
        ));
    }

    /// Each stored context, in the order of the messages.
    fn contexts(&self) {
        let db = Connection::open(&self.hub.db).unwrap();
        let mut statement = db
            .prepare(
                "SELECT p.message_id,p.context_json FROM message_participation p
                 JOIN messages m ON m.id=p.message_id ORDER BY m.seq",
            )
            .unwrap();
        let mut rows = statement.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let (id, context): (String, String) = (row.get(0).unwrap(), row.get(1).unwrap());
            let line = format!("   context {} {context}", self.text(&id));
            self.lines.borrow_mut().push(line);
        }
    }

    fn request_row(&self, id: &str) -> Row {
        Row::new(id, "peer", self.me())
    }

    /// A question of this mailbox that `peer` answered, and the answer.
    fn answered(&self, name: &str, peer: &str) -> [Row; 2] {
        let question = format!("{name}-question");
        [
            Row::new(question.clone(), self.me(), peer).handled(),
            Row::new(format!("{name}-answer"), peer, self.me())
                .set("conversation_id", question.clone())
                .set("correlation_id", question.clone())
                .set("in_reply_to", question),
        ]
    }

    /// Each tool that names one stored message.
    fn on_message(&self, id: &str) {
        self.call("read", json!({"message_id":id}));
        self.call("confirm_terminal", json!({"message_id":id}));
        self.call("reply", json!({"message_id":id,"body":"done"}));
    }

    fn drain(&self) {
        self.call("wait", json!({"timeout_ms":0}));
        self.call("inbox", json!({}));
        self.call("inbox", json!({"scope":"all","order":"oldest"}));
    }

    /// One good call of each tool, on the rows of [`Self::usual`].
    fn each_tool(&self) {
        self.call("recipients", json!({}));
        self.call("inbox", json!({}));
        self.call("read_thread", json!({"conversation_id":"request"}));
        self.call("wait", json!({"timeout_ms":0}));
        self.call("wait", json!({"timeout_ms":0,"in_reply_to":"one-question"}));
        self.call("read", json!({"message_id":"request"}));
        self.call(
            "send",
            json!({"recipient":"peer","body":"hello","idempotency_key":"each"}),
        );
        self.call(
            "send",
            json!({"recipient":"peer","body":"hello","idempotency_key":"each-next",
                "continue_from_message_id":"request"}),
        );
        self.call(
            "send",
            json!({"recipient":"peer,other","body":"hello","idempotency_key":"each-two"}),
        );
        self.call("confirm_terminal", json!({"message_id":"one-answer"}));
        self.call("reply", json!({"message_id":"request","body":"done"}));
    }

    fn usual(&self) {
        let mut rows = vec![self.request_row("request")];
        rows.extend(self.answered("one", "peer"));
        self.hub.insert(rows);
    }
}

/// Arguments that each tool refuses, and some that only name nothing.
fn arguments(operation: &str) -> Vec<(&'static str, Value)> {
    let ids = || {
        [
            json!("unknown"),
            json!(""),
            json!(" "),
            json!("\u{1c}"),
            json!("bad id"),
            json!("x".repeat(128)),
            json!("x".repeat(129)),
            json!(7),
            json!(null),
        ]
    };
    let send = |changes: Value| {
        let mut arguments = json!({"recipient":"peer","body":"hello","idempotency_key":"key"});
        for (key, value) in changes.as_object().unwrap() {
            arguments[key] = value.clone();
        }
        ("send", arguments)
    };
    let mut table = Vec::new();
    match operation {
        "read" => {
            for value in [
                json!({}),
                json!({"x":1}),
                json!({"_meta":{}}),
                json!({"scope":"other"}),
                json!({"scope":1}),
                json!({"order":"up"}),
                json!({"limit":0}),
                json!({"limit":51}),
                json!({"limit":null}),
                json!({"query":""}),
                json!({"query":"x".repeat(257)}),
                json!({"continuation":"next"}),
                json!({"continuation":7}),
            ] {
                table.push(("inbox", value));
            }
            table.push(("read", json!({})));
            table.push(("read", json!({"message_id":"unknown","x":1})));
            table.push(("read", json!({"message_id":"unknown","_meta":{}})));
            for id in ids() {
                table.push(("read", json!({"message_id":id})));
            }
            table.push(("read_thread", json!({})));
            for id in ids() {
                table.push(("read_thread", json!({"conversation_id":id})));
            }
            table.push((
                "read_thread",
                json!({"conversation_id":"unknown","cursor":"unknown"}),
            ));
            table.push((
                "read_thread",
                json!({"conversation_id":"unknown","cursor":7}),
            ));
        }
        "wait" => {
            for timeout in [
                json!(0),
                json!(0.0),
                json!(1.5),
                json!(-1),
                json!(10001),
                json!("1"),
                json!(null),
            ] {
                table.push(("wait", json!({"timeout_ms":timeout})));
            }
            table.push(("wait", json!({})));
            table.push(("wait", json!({"in_reply_to":"unknown"})));
            table.push(("wait", json!({"timeout_ms":0,"x":1})));
            table.push(("wait", json!({"timeout_ms":0,"cursor":"unknown"})));
            table.push(("wait", json!({"timeout_ms":-1,"in_reply_to":""})));
            for id in ids() {
                table.push(("wait", json!({"timeout_ms":0,"in_reply_to":id})));
            }
        }
        "reply" => {
            table.push(("confirm_terminal", json!({})));
            table.push(("confirm_terminal", json!({"message_id":"unknown","x":1})));
            table.push(("reply", json!({"message_id":"unknown"})));
            table.push(("reply", json!({"body":"done"})));
            table.push(("reply", json!({"message_id":"unknown","body":"done","x":1})));
            for id in ids() {
                table.push(("confirm_terminal", json!({"message_id":id})));
                table.push(("reply", json!({"message_id":id,"body":"done"})));
            }
            for body in [
                json!(""),
                json!(" "),
                json!("\u{1c}"),
                json!("x".repeat(16384)),
                json!("x".repeat(16385)),
                json!(7),
                json!(null),
            ] {
                table.push(("reply", json!({"message_id":"unknown","body":body})));
            }
            table.push(("reply", json!({"message_id":"bad id","body":""})));
        }
        "send" => {
            table.push(("recipients", json!({})));
            table.push(("recipients", json!({"x":1})));
            table.push(("send", json!({})));
            table.push(("send", json!({"recipient":"peer","body":"hello"})));
            table.push(send(json!({"x":1})));
            for recipient in [
                json!(""),
                json!(" "),
                json!("stranger"),
                json!("revoked"),
                json!("project-cli"),
                json!("x".repeat(129)),
                json!("bad name"),
                json!(7),
                json!(null),
                json!("peer,stranger"),
                json!("peer,revoked"),
                json!("peer,project-cli"),
                json!("peer,,other"),
                json!(","),
            ] {
                table.push(send(json!({"recipient":recipient})));
            }
            for body in [
                json!(""),
                json!(" "),
                json!("\u{1c}"),
                json!("x".repeat(8193)),
                json!(7),
                json!(null),
            ] {
                table.push(send(json!({"body":body})));
            }
            table.push(send(
                json!({"recipient":"peer,other","body":"x".repeat(8193)}),
            ));
            for key in [
                json!(""),
                json!(" "),
                json!("\u{1c}"),
                json!("a\u{1}"),
                json!("x".repeat(129)),
                json!(7),
                json!(null),
            ] {
                table.push(send(json!({"idempotency_key":key})));
            }
            table.push(send(
                json!({"recipient":"peer,other","idempotency_key":"a\u{1}"}),
            ));
            for id in ids()
                .into_iter()
                .skip(1)
                .filter(|id| *id != "x".repeat(128))
            {
                table.push(send(json!({"correlation_id":id})));
            }
            for id in ids() {
                table.push(send(json!({"continue_from_message_id":id})));
            }
            table.push(send(json!({"recipient":"peer,other",
                "continue_from_message_id":"unknown"})));
            // The order of the checks.
            table.push(send(json!({"body":"","idempotency_key":""})));
            table.push(send(
                json!({"idempotency_key":"","correlation_id":"bad id"}),
            ));
            table.push(send(
                json!({"recipient":"stranger","correlation_id":"bad id"}),
            ));
            table.push(send(
                json!({"recipient":"stranger","continue_from_message_id":"unknown"}),
            ));
        }
        _ => unreachable!(),
    }
    table
}

fn record(r: &Recorder<'_>) {
    r.scenario("arguments, all grants, empty queue");
    for operation in OPERATIONS {
        for (tool, arguments) in arguments(operation) {
            r.call(tool, arguments);
        }
    }
    r.queue();
    let grants = if r.is_dot() { &[][..] } else { &OPERATIONS };
    for operation in grants {
        r.scenario(&format!("arguments, no {operation} grant, empty queue"));
        r.without(operation);
        for (tool, arguments) in arguments(operation) {
            r.call(tool, arguments);
        }
        r.queue();
    }
    for operation in grants {
        r.scenario(&format!("good calls, no {operation} grant"));
        r.usual();
        r.without(operation);
        r.each_tool();
        r.queue();
    }

    r.scenario("one open request");
    r.usual();
    r.each_tool();
    r.queue();
    r.drain();

    r.scenario("a reply, its repeat and a changed reply");
    r.hub.insert(vec![
        r.request_row("request").set("body", "Größe 🕊".to_owned()),
        r.request_row("with-correlation")
            .set("correlation_id", "topic".to_owned())
            .set("idempotency_key", "topic-key".to_owned()),
    ]);
    r.drain();
    r.call("wait", json!({"timeout_ms":1}));
    r.call("read", json!({"message_id":"request"}));
    for id in ["request", "with-correlation"] {
        for body in ["answer 🕊", "answer 🕊", "changed", "answer 🕊"] {
            r.call("reply", json!({"message_id":id,"body":body}));
        }
        r.on_message(id);
        r.call("read_thread", json!({"conversation_id":id}));
        r.drain();
    }
    r.queue();
    r.note("the peer is revoked");
    r.registry(|registry| registry["peer"]["revoked"] = json!(true));
    r.call("reply", json!({"message_id":"request","body":"answer 🕊"}));
    r.on_message("request");
    r.drain();
    r.queue();

    r.scenario("unconfirmed answers");
    r.hub.insert(r.answered("one", "peer").into());
    r.hub.insert(r.answered("two", "peer").into());
    r.drain();
    r.call("wait", json!({"timeout_ms":0,"in_reply_to":"two-question"}));
    r.call("wait", json!({"timeout_ms":0,"in_reply_to":"two-answer"}));
    r.call("wait", json!({"timeout_ms":1,"in_reply_to":"unknown"}));
    for _ in 0..2 {
        r.on_message("one-answer");
        r.call("wait", json!({"timeout_ms":0}));
        r.call("wait", json!({"timeout_ms":0,"in_reply_to":"one-question"}));
    }
    r.call(
        "send",
        json!({"recipient":"peer","body":"more","idempotency_key":"more",
            "continue_from_message_id":"one-answer"}),
    );
    r.queue();
    r.note("a request arrives");
    r.hub.insert(vec![r.request_row("request")]);
    r.call("wait", json!({"timeout_ms":0}));
    r.call("wait", json!({"timeout_ms":0,"in_reply_to":"two-question"}));

    r.scenario("claimed and closed requests");
    let row = |id: &str| r.request_row(id);
    r.hub.insert(vec![
        row("live-claim")
            .set("receipt", "held".to_owned())
            .set("attempts", 1_i64)
            .set("lease_until_ms", i64::MAX),
        row("old-claim")
            .set("receipt", "held".to_owned())
            .set("attempts", 1_i64)
            .set("lease_until_ms", 1_i64),
        row("only-receipt").set("receipt", "held".to_owned()),
        row("only-lease").set("lease_until_ms", i64::MAX),
        row("old-lease").set("lease_until_ms", 1_i64),
        row("only-ack").set("acknowledged_at_ms", 1_i64),
        row("handled").handled(),
        row("dead").set("dead_lettered_at_ms", 1_i64),
    ]);
    r.hub.insert(
        r.answered("claimed", "peer")
            .map(|row| row.set("attempts", 1_i64))
            .into(),
    );
    r.drain();
    for id in [
        "live-claim",
        "old-claim",
        "only-receipt",
        "only-lease",
        "old-lease",
        "only-ack",
        "handled",
        "dead",
        "claimed-answer",
    ] {
        r.on_message(id);
    }
    r.queue();

    r.scenario("replies that need reconciliation");
    let reply = |id: &str, to: &str| {
        Row::new(id, r.me(), "peer")
            .set("conversation_id", to.to_owned())
            .set("correlation_id", to.to_owned())
            .set("in_reply_to", to.to_owned())
            .set("body", "done".to_owned())
    };
    r.hub.insert(vec![
        row("no-key"),
        reply("no-key-reply", "no-key"),
        row("not-bound").handled(),
        reply("not-bound-reply", "not-bound")
            .set("idempotency_key", "gw-reply-not-bound".to_owned()),
        row("bound-elsewhere").handled(),
        reply("bound-elsewhere-reply", "bound-elsewhere")
            .set("idempotency_key", "gw-reply-bound-elsewhere".to_owned()),
        row("bound-no-ack"),
        reply("bound-no-ack-reply", "bound-no-ack")
            .set("idempotency_key", "gw-reply-bound-no-ack".to_owned()),
        row("bound-to-nothing"),
        row("other-correlation").handled(),
        reply("other-correlation-reply", "other-correlation")
            .set("correlation_id", "wrong".to_owned())
            .set("idempotency_key", "gw-reply-other-correlation".to_owned()),
        row("damaged-binding"),
    ]);
    r.sql(
        "INSERT INTO {table} VALUES('bound-elsewhere','missing');
         INSERT INTO {table} VALUES('bound-no-ack','bound-no-ack-reply');
         INSERT INTO {table} VALUES('bound-to-nothing','nothing');
         INSERT INTO {table} VALUES('other-correlation','other-correlation-reply');",
    );
    r.drain();
    for id in [
        "no-key",
        "not-bound",
        "bound-elsewhere",
        "bound-no-ack",
        "bound-to-nothing",
        "other-correlation",
    ] {
        r.on_message(id);
    }
    r.note("the reply table has a value that is not text");
    r.sql("INSERT INTO {table} VALUES('damaged-binding',X'ff00')");
    r.on_message("damaged-binding");
    r.drain();
    r.queue();

    r.scenario("mail that this mailbox cannot use");
    let mut rows = vec![
        Row::new("from-revoked", "revoked", r.me()),
        Row::new("from-stranger", "stranger", r.me()),
        Row::new("from-me", r.me(), r.me()),
        Row::new("from-project-cli", "project-cli", r.me()),
        Row::new("foreign", "peer", "other"),
        Row::new("sent", r.me(), "peer"),
        Row::new("sent-to-revoked", r.me(), "revoked"),
        row("rpc"),
        row("to-nothing")
            .set("in_reply_to", "missing".to_owned())
            .set("correlation_id", "missing".to_owned()),
        row("too-large").set("body", "x".repeat(16385)),
        row("largest").set("body", "x".repeat(16384)),
        row("blank").set("body", " ".to_owned()),
        row("bad-correlation").set("correlation_id", "bad id".to_owned()),
        row("bad id"),
        row("long-key").set("idempotency_key", "k".repeat(200)),
    ];
    rows.extend(r.answered("revoked", "revoked"));
    rows.extend(r.answered("stranger", "stranger"));
    rows.extend(
        r.answered("large", "peer")
            .map(|row| row.set("body", "x".repeat(16385))),
    );
    let [mut open, answer] = r.answered("no-ack", "peer");
    open.0.retain(|(name, _)| *name != "acknowledged_at_ms");
    rows.extend([open, answer]);
    let [question, early] = r.answered("early", "peer");
    rows.extend([early, question]);
    r.hub.insert(rows);
    r.sql("INSERT INTO rpc_requests(message_id) VALUES('rpc')");
    r.drain();
    for id in [
        "from-revoked",
        "from-stranger",
        "from-me",
        "from-project-cli",
        "foreign",
        "sent",
        "rpc",
        "to-nothing",
        "too-large",
        "largest",
        "blank",
        "bad-correlation",
        "bad id",
        "long-key",
        "revoked-answer",
        "stranger-answer",
        "large-answer",
        "no-ack-answer",
        "early-answer",
    ] {
        r.on_message(id);
        r.call(
            "send",
            json!({"recipient":"peer","body":"next","idempotency_key":format!("next {id}"),
                "continue_from_message_id":id}),
        );
    }
    for id in [
        "foreign",
        "sent",
        "sent-to-revoked",
        "revoked-question",
        "stranger-question",
        "large-question",
        "no-ack-question",
        "early-question",
    ] {
        r.call("wait", json!({"timeout_ms":0,"in_reply_to":id}));
    }
    r.queue();

    // For Muse and GrokBot, an inbox page over such a row is not here, because the engine
    // changes it.
    for Damage { column, value, .. } in DAMAGES {
        r.scenario(&format!("a request with {column}={value}"));
        r.hub.insert(vec![r.request_row("request")]);
        r.hub.damage("request", column, value);
        r.call("wait", json!({"timeout_ms":0}));
        // A damaged sender is not a permitted one. The engine checks it before the row.
        if *column != "sender" || r.is_dot() {
            r.on_message("request");
        }
        if r.is_dot() {
            r.hub.insert(vec![r.request_row("good")]);
            r.call("inbox", json!({}));
        }
        for target in ["one-answer", "one-question"] {
            r.scenario(&format!("{target} with {column}={value}"));
            r.hub.insert(r.answered("one", "peer").into());
            r.hub.damage(target, column, value);
            r.call("wait", json!({"timeout_ms":0}));
            r.call("wait", json!({"timeout_ms":0,"in_reply_to":"one-question"}));
            r.on_message("one-answer");
            if r.is_dot() {
                r.call("inbox", json!({}));
                r.call("wait", json!({"timeout_ms":0,"cursor":"one-answer"}));
            }
        }
    }

    r.scenario("requests that this mailbox sends");
    r.usual();
    let send = |recipient: &str, bytes: usize, key: &str| {
        r.call(
            "send",
            json!({"recipient":recipient,"body":"x".repeat(bytes),"idempotency_key":key}),
        );
    };
    send("peer", 8192, "largest");
    send("peer", 8192, "largest");
    send("peer", 8191, "largest");
    send(r.other, 16384, "largest");
    send(r.other, 16385, "too large");
    send(r.me(), 16384, "to me");
    let continued = json!({"recipient":"peer","body":"next","idempotency_key":"next",
        "correlation_id":"topic","continue_from_message_id":"one-answer"});
    r.call("send", continued.clone());
    r.call("send", continued.clone());
    let mut moved = continued;
    moved["continue_from_message_id"] = json!("request");
    r.call("send", moved);
    r.call(
        "send",
        json!({"recipient":"peer, other,peer","body":"two","idempotency_key":"two"}),
    );
    r.call(
        "send",
        json!({"recipient":"peer,other","body":"changed","idempotency_key":"two"}),
    );
    r.call("inbox", json!({"scope":"all","limit":2}));
    r.call("inbox", json!({"scope":"all","query":"HELLO"}));
    r.queue();

    type Change = fn(&Recorder<'_>);
    let states: [(&str, Change); 13] = [
        ("a disabled policy", |r| {
            r.policy(|policy| policy["enabled"] = json!(false));
        }),
        ("an expired policy", |r| {
            r.policy(|policy| policy["expires_at_ms"] = json!(1));
        }),
        ("a different token", |r| {
            r.policy(|policy| policy["token_sha256"] = json!(digest("different")));
        }),
        ("a policy with an unknown field", |r| {
            r.policy(|policy| policy["other"] = json!(1));
        }),
        ("a policy without a registration", |r| {
            r.policy(|policy| {
                policy.as_object_mut().unwrap().remove("registration");
            });
        }),
        ("a relative registration path", |r| {
            r.policy(|policy| policy["registration"] = json!("registration.json"));
        }),
        ("a damaged registry", |r| {
            fs::write(r.registration(), "{").unwrap();
        }),
        ("no registry", |r| {
            fs::remove_file(r.registration()).unwrap()
        }),
        ("a revoked mailbox", |r| {
            r.registry(|registry| registry[r.me()]["revoked"] = json!(true));
        }),
        ("a revoked peer", |r| {
            r.registry(|registry| registry["peer"]["revoked"] = json!(true));
        }),
        ("an unregistered peer", |r| {
            r.registry(|registry| {
                registry.as_object_mut().unwrap().remove("peer");
            });
        }),
        ("no reply table", |r| r.sql("DROP TABLE {table}")),
        ("a queue file that others can read", |r| {
            fs::set_permissions(&r.hub.db, fs::Permissions::from_mode(0o644)).unwrap();
        }),
    ];
    for (name, change) in states {
        if name == "an expired policy" && r.is_dot() {
            continue;
        }
        r.scenario(name);
        r.usual();
        change(r);
        r.each_tool();
        if name == "no reply table" {
            r.call("wait", json!({"timeout_ms":1}));
            r.on_message("unknown");
            r.on_message("bad id");
            r.sql(
                "CREATE TABLE {table}(message_id TEXT PRIMARY KEY,reply_id TEXT NOT NULL UNIQUE)",
            );
        }
        fs::set_permissions(&r.hub.db, fs::Permissions::from_mode(0o600)).unwrap();
    }

    r.scenario("a reply table with other columns");
    r.usual();
    r.sql("DROP TABLE {table}; CREATE TABLE {table}(wrong TEXT)");
    r.each_tool();
    r.sql(
        "DROP TABLE {table};
         CREATE TABLE {table}(message_id TEXT PRIMARY KEY,reply_id TEXT NOT NULL UNIQUE)",
    );

    r.scenario("a queue of a different version");
    r.usual();
    let version: i64 = Connection::open(&r.hub.db)
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    r.sql("PRAGMA user_version=99");
    r.each_tool();
    r.sql(&format!("PRAGMA user_version={version}"));

    r.scenario("calls during a blocking wait");
    let (hub, profile) = (r.hub, r.profile);
    let blocking = json!({"jsonrpc":"2.0","id":"blocking","method":"tools/call",
        "params":{"name":"p-999k_wait","arguments":{"timeout_ms":10000}}});
    thread::scope(|scope| {
        let blocked = scope.spawn(|| hub.post(profile, &token(profile), &blocking));
        thread::sleep(Duration::from_millis(500));
        r.call("wait", json!({"timeout_ms":0}));
        r.call("wait", json!({"timeout_ms":1}));
        r.call("wait", json!({"timeout_ms":1,"in_reply_to":"unknown"}));
        r.call("wait", json!({"timeout_ms":1,"in_reply_to":"bad id"}));
        r.call("wait", json!({"timeout_ms":-1}));
        r.call("recipients", json!({}));
        r.note("the ID of the wait again");
        r.line(
            "wait",
            &json!({"timeout_ms":10000}),
            hub.post(profile, &token(profile), &blocking),
        );
        r.note("a cancellation");
        let cancel = |id: &str| json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":id}});
        for id in ["different", "blocking"] {
            let (status, body) = hub.post(profile, &token(profile), &cancel(id));
            r.note(&format!("{id}: HTTP {status} {body}"));
        }
        r.line(
            "wait",
            &json!({"timeout_ms":10000}),
            blocked.join().unwrap(),
        );
    });
    r.call("wait", json!({"timeout_ms":1}));
    for (name, change) in [
        ("the grant is revoked", (|r| r.without("wait")) as Change),
        ("the mailbox is revoked", |r| {
            r.registry(|registry| registry[r.me()]["revoked"] = json!(true));
        }),
        ("the policy is disabled", |r| {
            r.policy(|policy| policy["enabled"] = json!(false));
        }),
    ] {
        if name == "the grant is revoked" && r.is_dot() {
            continue;
        }
        r.scenario(&format!("during a blocking wait, {name}"));
        thread::scope(|scope| {
            let blocked = scope.spawn(|| hub.post(profile, &token(profile), &blocking));
            thread::sleep(Duration::from_millis(500));
            change(r);
            r.line(
                "wait",
                &json!({"timeout_ms":10000}),
                blocked.join().unwrap(),
            );
        });
    }
}

/// One table for both routes. A line with a name is only for that route.
fn merged(muse: &[String], grok: &[String]) -> String {
    let (mut m, mut g) = (0, 0);
    let mut table = String::new();
    while m < muse.len() || g < grok.len() {
        if muse.get(m) == grok.get(g) {
            writeln!(table, "{}", muse[m]).unwrap();
            (m, g) = (m + 1, g + 1);
            continue;
        }
        // A row that only one route stores does not move the lines after it.
        let next = |lines: &[String], from: usize, line: Option<&String>| {
            line.is_some_and(|line| lines.iter().skip(from + 1).take(3).any(|l| l == line))
        };
        if g < grok.len() && !next(muse, m, grok.get(g)) {
            writeln!(table, "[grok-bot] {}", grok[g]).unwrap();
            g += 1;
        }
        if m < muse.len() && !next(grok, g.saturating_sub(1), muse.get(m)) {
            writeln!(table, "[muse] {}", muse[m]).unwrap();
            m += 1;
        }
    }
    table
}

/// A context that this mailbox can give to a request, or that a peer gave to one.
fn context(id: &str, participants: &[&str]) -> Value {
    let participants: Vec<_> = participants
        .iter()
        .map(|name| json!({"mailbox":name,"role":"to"}))
        .collect();
    json!({"conversation_id":id,"participants":participants})
}

/// The cases that only Dot has: the cursor, the conversation context, the smaller reply, the
/// strict JSON and the looser names.
fn record_dot(r: &Recorder<'_>) {
    let row = |id: &str| r.request_row(id);
    r.scenario("the cursor of a wait");
    r.hub.insert(r.answered("one", "peer").into());
    r.hub.insert(r.answered("two", "other").into());
    r.hub.insert(r.answered("revoked", "revoked").into());
    r.hub
        .insert(r.answered("damaged-revoked", "revoked").into());
    r.hub.insert(r.answered("damaged", "peer").into());
    r.hub.damage("damaged-answer", "body", "X'ff00'");
    r.hub.damage("damaged-revoked-answer", "body", "X'ff00'");
    let cursors = || {
        for cursor in [
            json!(null),
            json!("one-answer"),
            json!("two-answer"),
            json!("one-question"),
            json!("request"),
            json!("unknown"),
            json!("revoked-answer"),
            json!("damaged-answer"),
            json!("damaged-revoked-answer"),
            json!("bad id"),
            json!(""),
            json!("x".repeat(129)),
            json!(7),
        ] {
            r.call("wait", json!({"timeout_ms":0,"cursor":cursor}));
        }
    };
    cursors();
    for (original, cursor) in [
        ("two-question", "one-answer"),
        ("two-question", "two-answer"),
        ("one-question", "two-answer"),
        ("one-question", "unknown"),
    ] {
        r.call(
            "wait",
            json!({"timeout_ms":1,"in_reply_to":original,"cursor":cursor}),
        );
    }
    r.call(
        "wait",
        json!({"timeout_ms":0,"in_reply_to":null,"cursor":null}),
    );
    r.note("a request arrives");
    r.hub.insert(vec![row("request")]);
    cursors();
    r.queue();

    r.scenario("the size of a reply");
    for bytes in [8192, 8193] {
        let id = format!("request-{bytes}");
        r.hub.insert(vec![row(&id)]);
        let reply = json!({"message_id":id,"body":"x".repeat(bytes)});
        r.call("reply", reply.clone());
        r.call("reply", reply);
    }
    // The limit is in bytes.
    r.hub.insert(vec![row("request-wide")]);
    for characters in [4096, 4097] {
        r.call(
            "reply",
            json!({"message_id":"request-wide","body":"ö".repeat(characters)}),
        );
    }
    r.queue();

    r.scenario("a request with a conversation");
    let send = |recipient: &str, key: &str, conversation: Value| {
        r.call(
            "send",
            json!({"recipient":recipient,"body":"hello","idempotency_key":key,
                "conversation":conversation}),
        );
    };
    for _ in 0..2 {
        send("peer", "one", context("topic", &["peer", "other"]));
    }
    send("peer", "one", context("changed", &["peer", "other"]));
    send("peer,other", "two", context("topic", &["peer", "other"]));
    send("peer, muse", "odd", context("odd topic", &["peer", "muse"]));
    send("muse", "odd-muse", context("odd topic", &["muse"]));
    send("peer", "odd-peer", context("odd topic", &["peer", "muse"]));
    for (key, participants) in [
        ("absent", &["other"][..]),
        ("none", &[]),
        ("repeated", &["peer", "peer"]),
        ("stranger", &["peer", "stranger"]),
        ("revoked", &["peer", "revoked"]),
        ("private", &["peer", "project-cli"]),
        ("blank", &["peer", " "]),
        ("me", &["peer", "dot"]),
    ] {
        send("peer", key, context("topic", participants));
    }
    send("stranger", "to-stranger", context("topic", &["stranger"]));
    send("peer", "blank-id", context(" ", &["peer"]));
    send("peer", "long-id", context(&"c".repeat(129), &["peer"]));
    send("peer", "null", json!(null));
    send("peer", "text", json!("topic"));
    send(
        "peer",
        "unknown-field",
        json!({"conversation_id":"topic","participants":[],"x":1}),
    );
    r.call(
        "send",
        json!({"recipient":"peer","body":"hello","idempotency_key":"both",
            "conversation":context("topic", &["peer"]),"continue_from_message_id":"unknown"}),
    );
    for tool in ["read", "wait"] {
        r.call(
            tool,
            json!({"message_id":"unknown","timeout_ms":0,"conversation":context("topic", &["peer"])}),
        );
    }
    r.queue();
    r.contexts();

    r.scenario("received conversation copies");
    let copy = |id: &str, context: &Value| {
        r.hub
            .insert(vec![row(id).set("idempotency_key", format!("key-{id}"))]);
        r.join(id, &format!("'{context}'"));
    };
    let good = context("topic", &["dot", "other"]);
    copy("good", &good);
    copy("without-me", &context("topic", &["other"]));
    copy("wrong-shape", &json!({"x":1}));
    copy("binary-context", &good);
    r.sql(
        "UPDATE message_participation SET context_json=X'ff00' WHERE message_id='binary-context'",
    );
    copy("no-key", &good);
    r.hub.damage("no-key", "idempotency_key", "NULL");
    copy("binary-key", &good);
    r.hub.damage("binary-key", "idempotency_key", "X'ff00'");
    r.hub.insert(r.answered("one", "peer").into());
    r.join("one-answer", &format!("'{good}'"));
    r.hub.insert(r.answered("two", "peer").into());
    r.join("two-question", &format!("'{good}'"));
    for original in ["one-question", "two-question"] {
        r.call("wait", json!({"timeout_ms":0,"in_reply_to":original}));
    }
    r.call("wait", json!({"timeout_ms":0,"cursor":"one-answer"}));
    r.call("inbox", json!({}));
    r.note("no binary context");
    r.sql("UPDATE message_participation SET context_json='{}' WHERE message_id='binary-context'");
    r.call("inbox", json!({}));
    r.sql(
        "UPDATE message_participation SET context_json=X'ff00' WHERE message_id='binary-context'",
    );
    for id in [
        "good",
        "without-me",
        "wrong-shape",
        "binary-context",
        "no-key",
        "binary-key",
        "one-answer",
        "two-answer",
    ] {
        r.call("wait", json!({"timeout_ms":0}));
        r.on_message(id);
        r.call("read", json!({"message_id":id}));
    }
    r.queue();

    r.scenario("inconsistent rows");
    let reply = |id: &str, to: &str, recipient: &str| {
        Row::new(id, r.me(), recipient)
            .set("conversation_id", to.to_owned())
            .set("correlation_id", to.to_owned())
            .set("in_reply_to", to.to_owned())
            .set("body", "done".to_owned())
    };
    r.hub.insert(vec![
        row("answered-to-other"),
        reply("answered-to-other-reply", "answered-to-other", "other"),
        row("two-replies").handled(),
        reply("two-replies-one", "two-replies", "peer")
            .set("idempotency_key", "gw-reply-two-replies".to_owned()),
        reply("two-replies-two", "two-replies", "other")
            .set("idempotency_key", "gw-reply-two-replies".to_owned()),
        row("odd-reply").handled(),
        reply("odd reply id", "odd-reply", "peer")
            .set("idempotency_key", "gw-reply-odd-reply".to_owned()),
        row("no-ack"),
        reply("no-ack-reply", "no-ack", "peer")
            .set("idempotency_key", "gw-reply-no-ack".to_owned()),
        row("binary-receipt"),
        row("wide-correlation").set("correlation_id", "c".repeat(1024)),
        row("wider-correlation").set("correlation_id", "c".repeat(1025)),
        row("control\u{1}"),
        row("binary-large"),
        row("text-large"),
    ]);
    r.hub
        .damage("binary-receipt", "receipt", "CAST(X'ff' AS TEXT)");
    r.hub.damage("binary-large", "body", "zeroblob(20000)");
    r.hub.damage(
        "text-large",
        "body",
        "CAST(CAST(printf('%.*c',20000,'x') AS BLOB)||X'ff' AS TEXT)",
    );
    r.sql(
        "INSERT INTO {table} VALUES('two-replies','two-replies-one');
         INSERT INTO {table} VALUES('odd-reply','odd reply id');
         INSERT INTO {table} VALUES('no-ack','no-ack-reply');",
    );
    for id in [
        "answered-to-other",
        "two-replies",
        "odd-reply",
        "no-ack",
        "binary-receipt",
        "wide-correlation",
        "wider-correlation",
        "control\u{1}",
        "binary-large",
        "text-large",
    ] {
        r.call("reply", json!({"message_id":id,"body":"changed"}));
        r.on_message(id);
    }
    r.sql("DELETE FROM messages WHERE id LIKE 'control%'");
    r.queue();

    r.scenario("damaged rows of senders without access");
    for sender in ["revoked", "stranger"] {
        for (column, value) in [
            ("body", "X'ff00'"),
            ("body", "''"),
            ("attempts", "'damaged'"),
            ("receipt", "X'ff00'"),
        ] {
            let id = format!("{sender}-{column}-{}", value.len());
            r.hub.insert(vec![Row::new(id.clone(), sender, r.me())]);
            r.hub.damage(&id, column, value);
            r.on_message(&id);
        }
    }
    r.drain();

    r.scenario("a control character after the first 32");
    for (field, value) in [
        ("continue_from_message_id", "\u{7f}"),
        ("recipient", "peer\u{7f}"),
        ("idempotency_key", "key\u{7f}"),
    ] {
        let mut arguments = json!({"recipient":"peer","body":"hello","idempotency_key":"key"});
        arguments[field] = json!(value);
        let response = r.request("send", &arguments);
        let result = r.result(response);
        r.note(&format!("send with U+007F in {field} -> {result}"));
    }

    r.scenario("an empty queue without a reply table");
    r.sql("DROP TABLE {table}");
    r.drain();
    r.sql("CREATE TABLE {table}(message_id TEXT PRIMARY KEY,reply_id TEXT NOT NULL UNIQUE)");

    r.scenario("requests in a wrong form");
    r.usual();
    let call = |params: &str| {
        format!(r#"{{"jsonrpc":"2.0","id":"recorded","method":"tools/call","params":{params}}}"#)
    };
    for text in [
        call(
            r#"{"name":"p-999k_read","arguments":{"message_id":"request","message_id":"request"}}"#,
        ),
        call(r#"{"name":"p-999k_read","name":"p-999k_read","arguments":{"message_id":"request"}}"#),
        call(r#"{"name":"p-999k_read"}"#),
        call(r#"{"name":"p-999k_read","arguments":null}"#),
        call(r#"{"name":"p-999k_read","arguments":[]}"#),
        call(r#"{"name":"p-999k_read","arguments":{"message_id":"request"},"x":1}"#),
        call(r#"{"name":"p-999k_read","arguments":{"message_id":"request"},"_meta":7}"#),
        call(r#"{"name":"p-999k_read","arguments":{"message_id":"request"},"_meta":{}}"#),
        call(r#"{"name":"p-999k_other","arguments":{}}"#),
        call(r#"{"name":"pigeonmq_read","arguments":{"message_id":"request"}}"#),
        call(r#"{"name":"p-999k_wait","arguments":{"timeout_ms":0,"timeout_ms":0}}"#),
        call(
            r#"{"name":"p-999k_send","arguments":{"recipient":"peer","body":"x","idempotency_key":"k","conversation":{"conversation_id":"a","conversation_id":"b","participants":[]}}}"#,
        ),
        r#"{"jsonrpc":"2.0","id":1,"id":2,"method":"tools/call","params":{}}"#.into(),
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{},"x":1}"#.into(),
        format!(
            r#"{{"jsonrpc":"2.0","id":"{}","method":"tools/call","params":{{}}}}"#,
            "i".repeat(129)
        ),
        "{".into(),
    ] {
        let response = r.hub.post_text(r.profile, &token(r.profile), &text);
        let result = r.result(response);
        let text = text.replace(&"i".repeat(129), "<129 bytes>");
        r.note(&format!("{text} -> {result}"));
    }
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"p-999k_recipients","arguments":{}}});
    let (status, body) = r.hub.post(r.profile, "wrong", &body);
    r.note(&format!("a wrong token -> HTTP {status} {body}"));
}

fn recorder(hub: &Hub, id: &str, other: &'static str) -> Vec<String> {
    let recorder = Recorder {
        hub,
        profile: routes().find(|profile| profile.id == id).unwrap(),
        other,
        ids: RefCell::default(),
        lines: RefCell::default(),
    };
    record(&recorder);
    if recorder.is_dot() {
        record_dot(&recorder);
    }
    // The other route needs its usual credentials again.
    recorder.scenario("end");
    recorder.lines.into_inner()
}

fn unchanged(found: &str, recorded: &str, file: &str) {
    if found != recorded {
        let path = std::env::temp_dir().join(file);
        fs::write(&path, found).unwrap();
        let changed: Vec<_> = found
            .lines()
            .zip(recorded.lines())
            .filter(|(found, recorded)| found != recorded)
            .take(20)
            .map(|(found, recorded)| format!("recorded {recorded}\n   found {found}"))
            .collect();
        panic!(
            "the results changed, see {}\n{}",
            path.display(),
            changed.join("\n")
        );
    }
}

#[test]
fn the_results_of_muse_and_grok_bot_stay_as_recorded() {
    let hub = Hub::start();
    let muse = recorder(&hub, "muse", "grok-bot");
    let grok = recorder(&hub, "grok-bot", "muse");
    unchanged(&merged(&muse, &grok), RECORDED, "999k-recorded-actual.txt");
}

/// Each error is the full JSON-RPC error, with its HTTP status when that is not 200.
#[test]
fn the_results_of_dot_stay_as_recorded() {
    let hub = Hub::start();
    let mut found = recorder(&hub, "dot", "muse").join("\n");
    found.push('\n');
    unchanged(&found, RECORDED_DOT, "999k-recorded-dot-actual.txt");
}
