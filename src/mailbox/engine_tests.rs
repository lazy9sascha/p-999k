//! The engine contract, with an adapter that records each check.
use super::*;
use std::{cell::RefCell, os::unix::fs::PermissionsExt, path::PathBuf};

const ME: &str = "project";
const PEER: &str = "helper";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Check {
    Open,
    Authorize,
}

struct Fake {
    me: &'static str,
    /// Each check, in order, with the operations of an authorization.
    seen: RefCell<Vec<(Check, Vec<Operation>)>>,
    /// The check with this number and all later ones refuse.
    fails: Option<(usize, Check, Fault)>,
    revoked: bool,
    /// The peer is revoked from the authorization with this number on.
    revoked_from: Option<usize>,
    waits: WaitRooms,
}
impl Fake {
    fn new() -> Self {
        Self::of(ME)
    }
    fn of(me: &'static str) -> Self {
        Self {
            me,
            seen: RefCell::default(),
            fails: None,
            revoked: false,
            revoked_from: None,
            waits: WaitRooms::default(),
        }
    }
    fn failing(number: usize, check: Check, fault: Fault) -> Self {
        Self {
            fails: Some((number, check, fault)),
            ..Self::new()
        }
    }
    fn see(&self, check: Check, operations: &[Operation]) -> Result<(), Fault> {
        let mut seen = self.seen.borrow_mut();
        seen.push((check, operations.to_vec()));
        let number = seen.iter().filter(|(kind, _)| *kind == check).count();
        match self.fails {
            Some((first, kind, fault)) if kind == check && number >= first => Err(fault),
            _ => Ok(()),
        }
    }
    fn count(&self, check: Check) -> usize {
        self.seen
            .borrow()
            .iter()
            .filter(|(kind, _)| *kind == check)
            .count()
    }
}
impl Adapter for Fake {
    fn authorize(&self, operations: &[Operation]) -> Result<Authority, Fault> {
        self.see(Check::Authorize, operations)?;
        // The registered mailboxes are not peers of themselves.
        let mut active: Vec<String> = Vec::new();
        if self.me == ME {
            active.push(ME.into());
        }
        let number = self.count(Check::Authorize);
        if !self.revoked && self.revoked_from.is_none_or(|first| number < first) {
            active.push(PEER.into());
        }
        Ok(Authority {
            mailbox: self.me.into(),
            read_peers: active.clone(),
            send_peers: active,
        })
    }
    fn check_open(&self) -> Result<(), Fault> {
        self.see(Check::Open, &[])
    }
    fn waits(&self) -> &WaitRooms {
        &self.waits
    }
}

fn profile() -> Profile {
    Profile {
        tools: TOOLS.to_vec(),
        reply_table: None,
        request_write_limit: |_| 8192,
        reply_limit: MAX_REPLY_BYTES,
        wait_cursor: false,
        conversation: false,
        compatibility: Compatibility {
            envelope: true,
            sent_envelope: true,
        },
    }
}

/// Each mailbox with a profile of its own.
fn routes() -> Vec<(&'static str, Profile)> {
    vec![
        (ME, profile()),
        ("muse", crate::muse_mailbox::profile()),
        ("grok-bot", crate::grok_mailbox::profile()),
        ("dot", crate::dot_mailbox::profile()),
    ]
}

/// The name of an error. The status of a reply error is not a part of the present contract.
fn name(result: Result<Value, Fault>) -> Result<Value, &'static str> {
    result.map_err(|(_, name)| name)
}

fn queue() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::tempdir().unwrap();
    let private = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    private(directory.path(), 0o700);
    let db = directory.path().join("queue.db");
    Queue::open(&db).unwrap();
    private(&db, 0o600);
    crate::muse_mailbox::prepare(&db).unwrap();
    crate::grok_mailbox::prepare(&db).unwrap();
    Mailbox::new(ReplyTable::Dot).prepare(&db).unwrap();
    (directory, db)
}

fn envelope(sender: &str, recipient: &str) -> Envelope {
    Envelope {
        sender: sender.into(),
        recipient: recipient.into(),
        body: "synthetic".into(),
        correlation_id: None,
        in_reply_to: None,
        idempotency_key: None,
    }
}

fn store(db: &Path, envelope: Envelope) -> String {
    let mut queue = Queue::open_existing(db).unwrap();
    queue.send(envelope).unwrap().message.id
}

/// Give a stored link what a reply also stores: the ACK of the question and its conversation.
fn complete(db: &Path, question: &str, answer: &str) {
    let db = Connection::open(db).unwrap();
    db.execute(
        "UPDATE messages SET acknowledged_at_ms=1 WHERE id=?1",
        [question],
    )
    .unwrap();
    db.execute(
        "UPDATE messages SET conversation_id=?1 WHERE id=?2",
        [question, answer],
    )
    .unwrap();
}

fn run(
    adapter: &impl Adapter,
    profile: &Profile,
    db: &Path,
    tool: &str,
    arguments: Value,
) -> Result<Value, Fault> {
    let deadline = Instant::now() + Duration::from_secs(5);
    call(adapter, profile, db, deadline, tool, arguments)
}

fn rows(db: &Path) -> i64 {
    Connection::open(db)
        .unwrap()
        .query_row("SELECT count(*) FROM messages", [], |row| row.get(0))
        .unwrap()
}

#[test]
fn a_profile_permits_only_its_tools() {
    let (_directory, db) = queue();
    let narrow = Profile {
        tools: vec!["p-999k_wait"],
        ..profile()
    };
    for tool in TOOLS.into_iter().chain(["p-999k_other"]) {
        let result = run(&Fake::new(), &narrow, &db, tool, json!({}));
        if tool == "p-999k_wait" {
            assert_eq!(result, Ok(json!({"state":"timeout","message":null})));
        } else {
            assert_eq!(result, Err((404, "tool_not_found")), "{tool}");
        }
    }
}

#[test]
fn a_closed_request_and_a_refused_credential_come_before_every_other_error() {
    let (_directory, db) = queue();
    for (check, fault) in [
        (Check::Open, (499, "request_cancelled")),
        (Check::Authorize, (401, "unauthorized")),
    ] {
        for tool in TOOLS.into_iter().chain(["p-999k_other"]) {
            let adapter = Fake::failing(1, check, fault);
            let result = run(&adapter, &profile(), &db, tool, json!({"unknown":1}));
            assert_eq!(result, Err(fault), "{tool}");
        }
    }
}

/// Every tool asks for the operations that it uses. Refuse each later check in turn: the tool
/// gives that fault, and no message or answer.
#[test]
fn each_tool_stops_at_each_refused_check() {
    for (me, profile) in routes() {
        stops_at_each_refused_check(me, profile);
    }
}

fn stops_at_each_refused_check(me: &'static str, profile: Profile) {
    let (_directory, db) = queue();
    let request = store(&db, envelope(PEER, me));
    let thread = Queue::open_existing(&db)
        .unwrap()
        .ordinary_metadata(&request, me)
        .unwrap()["conversation_id"]
        .clone();
    let mine = store(&db, envelope(me, PEER));
    let mut answer = envelope(PEER, me);
    answer.in_reply_to = Some(mine.clone());
    answer.correlation_id = Some(mine.clone());
    let answer = store(&db, answer);
    complete(&db, &mine, &answer);
    let send = json!({"recipient":PEER,"body":"new","idempotency_key":"new"});
    let mut continued = send.clone();
    continued["continue_from_message_id"] = json!(request);
    use Operation::*;
    let cases: [(&str, Value, &[Operation]); 11] = [
        ("p-999k_inbox", json!({}), &[Read]),
        ("p-999k_recipients", json!({}), &[Send]),
        ("p-999k_wait", json!({"timeout_ms":0}), &[Wait]),
        ("p-999k_wait", json!({"timeout_ms":1}), &[Wait]),
        (
            "p-999k_wait",
            json!({"timeout_ms":0,"in_reply_to":mine}),
            &[Wait],
        ),
        ("p-999k_read", json!({"message_id":request}), &[Read]),
        (READ_THREAD, json!({"conversation_id":thread}), &[Read]),
        ("p-999k_send", send, &[Send]),
        ("p-999k_send", continued, &[Send, Read]),
        (
            "p-999k_confirm_terminal",
            json!({"message_id":answer}),
            &[Reply, Read],
        ),
        (
            "p-999k_reply",
            json!({"message_id":request,"body":"done"}),
            &[Reply],
        ),
    ];
    for (tool, arguments, operations) in cases {
        // Learn the number of checks on a copy, so that each refusal starts from the same rows.
        let copy = db.with_file_name("copy.db");
        let fresh = || {
            std::fs::copy(&db, &copy).unwrap();
        };
        fresh();
        let open = Fake::of(me);
        let accepted = run(&open, &profile, &copy, tool, arguments.clone());
        assert!(accepted.is_ok(), "{tool} {arguments} {accepted:?}");
        if tool == "p-999k_wait" {
            assert!(accepted.unwrap()["message"].is_object(), "{arguments}");
        }
        for (check, seen) in &open.seen.borrow()[2..] {
            assert!(*check == Check::Open || seen == operations, "{tool}");
        }
        for (check, fault) in [
            (Check::Authorize, (403, "revoked_for_test")),
            (Check::Open, (499, "request_cancelled")),
        ] {
            for number in 1..=open.count(check) {
                fresh();
                let before = rows(&copy);
                let adapter = Fake {
                    me,
                    ..Fake::failing(number, check, fault)
                };
                assert_eq!(
                    name(run(&adapter, &profile, &copy, tool, arguments.clone())),
                    Err(fault.1),
                    "{me} {tool} {check:?} {number}"
                );
                assert_eq!(rows(&copy), before, "{me} {tool} {check:?} {number}");
                let acknowledged: i64 = Connection::open(&copy)
                    .unwrap()
                    .query_row(
                        "SELECT count(*) FROM messages
                         WHERE acknowledged_at_ms IS NOT NULL AND id<>?1",
                        [&mine],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(acknowledged, 0, "{me} {tool} {check:?} {number}");
            }
        }
    }
}

#[test]
fn a_revoked_peer_gives_the_names_of_an_unknown_one() {
    let (_directory, db) = queue();
    let request = store(&db, envelope(PEER, ME));
    let mine = store(&db, envelope(ME, PEER));
    let revoked = Fake {
        revoked: true,
        ..Fake::new()
    };
    let send = |recipient: &str| json!({"recipient":recipient,"body":"x","idempotency_key":"k"});
    for (tool, arguments, fault) in [
        (
            "p-999k_reply",
            json!({"message_id":request,"body":"x"}),
            (404, "message_not_available"),
        ),
        ("p-999k_send", send(PEER), (403, "forbidden")),
        ("p-999k_send", send("stranger"), (403, "forbidden")),
        (
            "p-999k_read",
            json!({"message_id":request}),
            (404, "message_not_available"),
        ),
        (
            "p-999k_wait",
            json!({"in_reply_to":mine}),
            (404, "message_not_available"),
        ),
    ] {
        let result = run(&revoked, &profile(), &db, tool, arguments);
        assert_eq!(result, Err(fault), "{tool}");
    }
    assert_eq!(rows(&db), 2);
}

#[test]
fn the_request_limit_of_the_profile_applies_to_a_send() {
    let (_directory, db) = queue();
    let small = Profile {
        request_write_limit: |_| 16,
        ..profile()
    };
    let send =
        |bytes: usize| json!({"recipient":PEER,"body":"x".repeat(bytes),"idempotency_key":"k"});
    let result = run(&Fake::new(), &small, &db, "p-999k_send", send(17));
    assert_eq!(result, Err((400, "invalid_body")));
    assert_eq!(rows(&db), 0);
    run(&Fake::new(), &small, &db, "p-999k_send", send(16)).unwrap();
    assert_eq!(rows(&db), 1);
}

#[test]
fn the_reply_limit_of_the_profile_applies_to_a_reply() {
    for (me, profile) in routes() {
        let (_directory, db) = queue();
        let request = store(&db, envelope(PEER, me));
        let limit = profile.reply_limit;
        assert_eq!(limit, if me == "dot" { 8192 } else { 16384 }, "{me}");
        let reply = |bytes: usize| {
            let arguments = json!({"message_id":request,"body":"x".repeat(bytes)});
            name(run(&Fake::of(me), &profile, &db, "p-999k_reply", arguments))
        };
        assert_eq!(reply(limit + 1), Err("invalid_body"), "{me}");
        assert_eq!(rows(&db), 1, "{me}");
        assert_eq!(reply(limit).unwrap()["state"], "replied", "{me}");
    }
}

/// The value does not matter: without the profile, the name of the field is unknown.
#[test]
fn only_a_profile_that_permits_them_has_a_cursor_and_a_conversation() {
    let context = json!({"conversation_id":"thread",
        "participants":[{"mailbox":PEER,"role":"to"}]});
    let without = |change: fn(&mut Profile)| {
        let mut profile = crate::dot_mailbox::profile();
        change(&mut profile);
        ("dot", profile)
    };
    let mut others = routes();
    others.retain(|(me, _)| *me != "dot");
    others.push(without(|profile| {
        profile.wait_cursor = false;
        profile.conversation = false;
    }));
    for (me, profile) in others {
        let (_directory, db) = queue();
        let mine = store(&db, envelope(me, PEER));
        let answer = store(&db, answer_between(me, PEER, &mine));
        for cursor in [json!(answer), Value::Null] {
            let arguments = json!({"timeout_ms":0,"cursor":cursor});
            let result = run(&Fake::of(me), &profile, &db, "p-999k_wait", arguments);
            assert_eq!(result, Err(INVALID_FIELDS), "{me} {cursor}");
        }
        for conversation in [context.clone(), Value::Null] {
            let arguments = json!({"recipient":PEER,"body":"new","idempotency_key":"new",
                "conversation":conversation});
            let result = run(&Fake::of(me), &profile, &db, "p-999k_send", arguments);
            assert_eq!(result, Err(INVALID_FIELDS), "{me} {conversation}");
        }
        assert_eq!(rows(&db), 2, "{me}");
    }

    let (me, profile) = ("dot", crate::dot_mailbox::profile());
    let (_directory, db) = queue();
    let mine = store(&db, envelope(me, PEER));
    let answer = store(&db, answer_between(me, PEER, &mine));
    let arguments = json!({"timeout_ms":0,"cursor":answer});
    let result = run(&Fake::of(me), &profile, &db, "p-999k_wait", arguments);
    assert_eq!(result, Ok(json!({"state":"timeout","message":null})));
    // Each participant must be a permitted recipient.
    let send = |second: &str| {
        let mut context = context.clone();
        let participants = context["participants"].as_array_mut().unwrap();
        participants.push(json!({"mailbox":second,"role":"cc"}));
        let arguments = json!({"recipient":PEER,"body":"new","idempotency_key":"new",
            "conversation":context});
        run(&Fake::of(me), &profile, &db, "p-999k_send", arguments)
    };
    let refused = Err((403, "forbidden"));
    assert_eq!(send("stranger"), refused);
    assert_eq!(rows(&db), 2);
    let mut context = context.clone();
    context["participants"][0]["role"] = json!("cc");
    let arguments = json!({"recipient":PEER,"body":"new","idempotency_key":"new",
        "conversation":context});
    let sent = run(&Fake::of(me), &profile, &db, "p-999k_send", arguments).unwrap();
    assert_eq!((&sent["state"], rows(&db)), (&json!("queued"), 3));
}

/// A route with its own reply table must not get a reply without its row.
#[test]
fn a_profile_whose_reply_table_is_absent_changes_nothing() {
    for (me, profile) in routes() {
        let Some(table) = profile.reply_table else {
            continue;
        };
        let (_directory, db) = queue();
        let request = store(&db, envelope(PEER, me));
        let mine = store(&db, envelope(me, PEER));
        let answer = store(&db, answer_between(me, PEER, &mine));
        Connection::open(&db)
            .unwrap()
            .execute_batch(&format!("DROP TABLE {}", table.name()))
            .unwrap();
        for (tool, arguments) in [
            ("p-999k_inbox", json!({})),
            ("p-999k_wait", json!({"timeout_ms":0})),
            ("p-999k_read", json!({"message_id":request})),
            ("p-999k_reply", json!({"message_id":request,"body":"done"})),
            ("p-999k_confirm_terminal", json!({"message_id":answer})),
        ] {
            assert_eq!(
                run(&Fake::of(me), &profile, &db, tool, arguments),
                Err((503, "storage_unavailable")),
                "{me} {tool}"
            );
        }
        let changed: i64 = Connection::open(&db)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM messages WHERE acknowledged_at_ms IS NOT NULL OR attempts>0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!((rows(&db), changed), (3, 0), "{me}");
    }
}

/// A different process holds the queue for longer than the request.
#[test]
fn a_locked_queue_is_a_storage_fault_on_every_route() {
    let routes = routes();
    std::thread::scope(|scope| {
        for (me, profile) in &routes {
            scope.spawn(move || {
                let (_directory, db) = queue();
                let id = store(&db, envelope(PEER, me));
                let lock = Connection::open(&db).unwrap();
                lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
                for (tool, arguments) in [
                    ("p-999k_read", json!({"message_id":id})),
                    ("p-999k_reply", json!({"message_id":id,"body":"done"})),
                    ("p-999k_confirm_terminal", json!({"message_id":id})),
                    (
                        "p-999k_send",
                        json!({"recipient":PEER,"body":"new","idempotency_key":"new"}),
                    ),
                    ("p-999k_read_thread", json!({"conversation_id":id})),
                ] {
                    let deadline = Instant::now() + Duration::from_millis(100);
                    let result = call(&Fake::of(me), profile, &db, deadline, tool, arguments);
                    assert_eq!(result, Err(STORAGE), "{me} {tool}");
                }
            });
        }
    });
}

#[test]
fn the_envelope_flag_selects_the_shape_of_a_message() {
    let (_directory, db) = queue();
    let request = store(&db, envelope(PEER, ME));
    let read = |envelope| {
        let profile = Profile {
            compatibility: Compatibility {
                envelope,
                sent_envelope: envelope,
            },
            ..profile()
        };
        let arguments = json!({"message_id":request});
        run(&Fake::new(), &profile, &db, "p-999k_read", arguments).unwrap()
    };
    let nested = read(true);
    assert_eq!(nested["message_id"], request);
    assert_eq!(nested["envelope"]["body"], "synthetic");
    let flat = read(false);
    assert_eq!(flat["message_id"], request);
    assert_eq!(flat["body"], "synthetic");
    assert_eq!(flat["sender"], PEER);
    assert!(flat.get("envelope").is_none());
}

/// Store a value that the reader of the column cannot decode.
fn damage(db: &Path, id: &str) {
    let changed = Connection::open(db)
        .unwrap()
        .execute(
            "UPDATE messages SET created_at_ms='damaged' WHERE id=?1",
            [id],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

fn answer_to(original: &str) -> Envelope {
    answer_between(ME, PEER, original)
}

/// The answer of `peer` to a request of `me`.
fn answer_between(me: &str, peer: &str, original: &str) -> Envelope {
    Envelope {
        in_reply_to: Some(original.into()),
        correlation_id: Some(original.into()),
        ..envelope(peer, me)
    }
}

#[test]
fn a_read_reports_a_damaged_original_only_for_a_permitted_sender() {
    let (_directory, db) = queue();
    let mine = store(&db, envelope(ME, PEER));
    let answer = store(&db, answer_to(&mine));
    let orphan = store(&db, answer_to("missing"));
    damage(&db, &mine);
    let revoked = Fake {
        revoked: true,
        ..Fake::new()
    };
    for (name, adapter, id, fault) in [
        (
            "damaged original",
            &Fake::new(),
            &answer,
            (503, "storage_unavailable"),
        ),
        ("revoked sender", &revoked, &answer, NOT_AVAILABLE),
        ("no original", &Fake::new(), &orphan, NOT_AVAILABLE),
    ] {
        let arguments = json!({"message_id":id});
        let result = run(adapter, &profile(), &db, "p-999k_read", arguments);
        assert_eq!(result, Err(fault), "{name}");
    }
}

/// An answer can name a request that a different mailbox sent. The read shows neither that
/// message nor its damage.
#[test]
fn a_damaged_original_of_another_mailbox_is_not_available() {
    for (me, profile) in routes() {
        for change in ["body=X'ff00'", "created_at_ms='damaged'"] {
            let (_directory, db) = queue();
            let foreign = store(&db, envelope("other", PEER));
            let answer = store(&db, answer_between(me, PEER, &foreign));
            let sql = format!("UPDATE messages SET {change} WHERE id=?1");
            Connection::open(&db)
                .unwrap()
                .execute(&sql, [&foreign])
                .unwrap();
            let arguments = json!({"message_id":answer});
            let result = run(&Fake::of(me), &profile, &db, "p-999k_read", arguments);
            assert_eq!(result, Err(NOT_AVAILABLE), "{me} {change}");
        }
    }
}

/// Muse and GrokBot give this fault when their registration file cannot be read. A check
/// inside the reply transaction keeps its status.
#[test]
fn a_registration_fault_keeps_its_status_at_each_check_of_a_reply() {
    let fault = (503, "registration_unavailable");
    for (me, profile) in routes() {
        let (_directory, db) = queue();
        let request = store(&db, envelope(PEER, me));
        let arguments = json!({"message_id":request,"body":"done"});
        let copy = db.with_file_name("copy.db");
        std::fs::copy(&db, &copy).unwrap();
        let open = Fake::of(me);
        run(&open, &profile, &copy, "p-999k_reply", arguments.clone()).unwrap();
        for number in 1..=open.count(Check::Authorize) {
            let adapter = Fake {
                me,
                ..Fake::failing(number, Check::Authorize, fault)
            };
            let result = run(&adapter, &profile, &db, "p-999k_reply", arguments.clone());
            assert_eq!(result, Err(fault), "{me} authorization {number}");
            assert_eq!(rows(&db), 1, "{me} authorization {number}");
        }
    }
}

/// The IDs on one page of the inbox, and its continuation.
fn page(db: &Path, arguments: Value) -> Result<(Vec<String>, Value), Fault> {
    let page = run(&Fake::new(), &profile(), db, "p-999k_inbox", arguments)?;
    let messages = page["messages"].as_array().unwrap();
    let ids = messages
        .iter()
        .map(|message| message["id"].as_str().unwrap().into())
        .collect();
    Ok((ids, page["next_continuation"].clone()))
}

fn inbox(db: &Path, scope: &str) -> Result<Vec<String>, Fault> {
    page(db, json!({"scope":scope})).map(|(ids, _)| ids)
}

fn damage_id(db: &Path, id: &str) {
    let changed = Connection::open(db)
        .unwrap()
        .execute("UPDATE messages SET id=X'ff00' WHERE id=?1", [id])
        .unwrap();
    assert_eq!(changed, 1);
}

#[test]
fn an_answer_to_a_damaged_original_does_not_stop_the_inbox() {
    let (_directory, db) = queue();
    let good = store(&db, envelope(PEER, ME));
    let mine = store(&db, envelope(ME, PEER));
    store(&db, answer_to(&mine));
    damage(&db, &mine);
    assert_eq!(inbox(&db, "inbox"), Ok(vec![good]));
}

#[test]
fn a_damaged_request_does_not_stop_the_inbox() {
    let (_directory, db) = queue();
    let good = store(&db, envelope(PEER, ME));
    damage(&db, &store(&db, envelope(PEER, ME)));
    assert_eq!(inbox(&db, "inbox"), Ok(vec![good]));
}

#[test]
fn a_damaged_sent_request_does_not_stop_the_inbox() {
    let (_directory, db) = queue();
    let good = store(&db, envelope(PEER, ME));
    damage(&db, &store(&db, envelope(ME, PEER)));
    assert_eq!(inbox(&db, "all"), Ok(vec![good]));
}

#[test]
fn a_row_without_a_text_id_does_not_stop_the_inbox() {
    let (_directory, db) = queue();
    let good = store(&db, envelope(PEER, ME));
    damage_id(&db, &store(&db, envelope(PEER, ME)));
    for scope in ["inbox", "all"] {
        assert_eq!(inbox(&db, scope), Ok(vec![good.clone()]), "{scope}");
    }
}

/// A skipped row keeps its position, so the next page neither repeats nor loses a row.
#[test]
fn two_pages_across_a_damaged_row_give_each_good_row_one_time() {
    type Damage = fn(&Path, &str);
    let damages: [(&str, Damage, Envelope); 3] = [
        ("received ID", damage_id, envelope(PEER, ME)),
        ("sent ID", damage_id, envelope(ME, PEER)),
        ("sent time", damage, envelope(ME, PEER)),
    ];
    for (name, damage, bad) in damages {
        for order in ["newest", "oldest"] {
            let (_directory, db) = queue();
            let mut wanted = vec![store(&db, envelope(PEER, ME))];
            damage(&db, &store(&db, bad.clone()));
            wanted.push(store(&db, envelope(PEER, ME)));
            if order == "newest" {
                wanted.reverse();
            }
            let mut arguments = json!({"scope":"all","order":order,"limit":1});
            let (first, next) = page(&db, arguments.clone()).unwrap();
            assert_eq!(first, wanted[..1], "{name} {order}");
            // The damaged row and the last row are still in front of the reader.
            assert!(next.as_str().unwrap().ends_with(":1:3"), "{name} {order}");
            arguments["continuation"] = next;
            let (second, next) = page(&db, arguments).unwrap();
            assert_eq!(second, wanted[1..], "{name} {order}");
            assert_eq!(next, Value::Null, "{name} {order}");
        }
    }
}

/// Muse, GrokBot and Dot use this page with their own read of a received row.
#[test]
fn a_page_of_the_other_routes_skips_the_same_rows() {
    let (_directory, db) = queue();
    let good = store(&db, envelope("muse", PEER));
    damage(&db, &store(&db, envelope("muse", PEER)));
    damage_id(&db, &store(&db, envelope("muse", PEER)));
    let page = inbox_page::list_with(
        &db,
        "muse",
        &json!({"scope":"all"}),
        Instant::now() + Duration::from_secs(5),
        || Ok(vec![PEER.into()]),
        || Ok(()),
        |_, _| Ok(None),
    )
    .unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 1);
    assert_eq!(page["messages"][0]["id"], good);
}

#[test]
fn only_a_wrong_stored_value_is_a_row_fault() {
    use rusqlite::{Error as Sql, ffi, types::Type};
    assert!(is_row_fault(&Sql::InvalidColumnType(
        7,
        "created_at_ms".into(),
        Type::Text
    )));
    assert!(is_row_fault(&Sql::IntegralValueOutOfRange(7, 0)));
    for code in [
        ffi::SQLITE_ERROR,
        ffi::SQLITE_IOERR,
        ffi::SQLITE_PERM,
        ffi::SQLITE_BUSY,
        ffi::SQLITE_INTERRUPT,
        ffi::SQLITE_CORRUPT,
    ] {
        let fault = Sql::SqliteFailure(ffi::Error::new(code), None);
        assert!(!is_row_fault(&fault), "{code}");
    }
}

const DAMAGED: Fault = (503, "storage_unavailable");

/// A request, an answer, a dead letter and a damaged row from `sender` to `me`, by name.
fn row_kinds(db: &Path, me: &str, sender: &str) -> [(&'static str, String); 5] {
    let request = store(db, envelope(sender, me));
    let mine = store(db, envelope(me, sender));
    let answer = answer_between(me, sender, &mine);
    let terminal = store(db, answer.clone());
    let dead = store(db, envelope(sender, me));
    let damaged = store(db, envelope(sender, me));
    let damaged_answer = store(db, answer);
    complete(db, &mine, &terminal);
    complete(db, &mine, &damaged_answer);
    let connection = Connection::open(db).unwrap();
    let set = |change: &str, id: &str| {
        let sql = format!("UPDATE messages SET {change} WHERE id=?1");
        assert_eq!(connection.execute(&sql, [id]).unwrap(), 1);
    };
    set("dead_lettered_at_ms=1", &dead);
    // Every reader uses the body.
    set("body=X'ff00'", &damaged);
    set("body=X'ff00'", &damaged_answer);
    [
        ("request", request),
        ("answer", terminal),
        ("dead letter", dead),
        ("damaged request", damaged),
        ("damaged answer", damaged_answer),
    ]
}

const BY_ID: [&str; 3] = ["p-999k_reply", "p-999k_read", "p-999k_confirm_terminal"];

/// One call of a tool that names a stored message.
fn by_id(
    adapter: &Fake,
    profile: &Profile,
    db: &Path,
    tool: &str,
    id: &str,
) -> Result<Value, &'static str> {
    let mut arguments = json!({"message_id":id});
    if tool == "p-999k_reply" {
        arguments["body"] = json!("done");
    }
    name(run(adapter, profile, db, tool, arguments))
}

/// The kind of a row and its damage do not show for a sender without access.
#[test]
fn the_sender_comes_before_the_row() {
    for (me, profile) in routes() {
        for (sender, revoked) in [(PEER, true), ("stranger", false), ("stranger", true)] {
            let (_directory, db) = queue();
            for (kind, id) in row_kinds(&db, me, sender) {
                for tool in BY_ID {
                    let fault = "message_not_available";
                    let adapter = Fake {
                        revoked,
                        ..Fake::of(me)
                    };
                    let before = rows(&db);
                    let result = by_id(&adapter, &profile, &db, tool, &id);
                    assert_eq!(result, Err(fault), "{me} {tool} {kind} of {sender}");
                    assert_eq!(rows(&db), before, "{me} {tool} {kind} of {sender}");
                }
            }
        }
    }
}

#[test]
fn a_damaged_row_of_a_permitted_sender_stays_a_storage_fault() {
    for (me, profile) in routes() {
        let (_directory, db) = queue();
        for (kind, id) in row_kinds(&db, me, PEER) {
            for tool in BY_ID {
                let fault = match (kind, tool) {
                    ("damaged request" | "damaged answer", _) => Some("storage_unavailable"),
                    ("dead letter", _) => Some("message_not_available"),
                    ("answer", "p-999k_reply") => Some("reply_is_terminal"),
                    ("request", "p-999k_confirm_terminal") => Some("terminal_answer_required"),
                    _ => None,
                };
                let result = by_id(&Fake::of(me), &profile, &db, tool, &id);
                assert_eq!(result.err(), fault, "{me} {tool} {kind}");
            }
        }
    }
}

/// A dead letter is not available, so no tool reports what is wrong with its row.
#[test]
fn a_damaged_dead_letter_is_not_available() {
    for (me, profile) in routes() {
        for change in ["body=X'ff00'", "created_at_ms='damaged'"] {
            let (_directory, db) = queue();
            let id = store(&db, envelope(PEER, me));
            let sql = format!("UPDATE messages SET dead_lettered_at_ms=1,{change} WHERE id=?1");
            Connection::open(&db).unwrap().execute(&sql, [&id]).unwrap();
            for tool in ["p-999k_reply", "p-999k_read"] {
                let result = by_id(&Fake::of(me), &profile, &db, tool, &id);
                assert_eq!(result, Err("message_not_available"), "{me} {tool} {change}");
            }
            assert_eq!(rows(&db), 1, "{me} {change}");
        }
    }
}

/// Nobody sent such a row, so no tool shows that it exists.
#[test]
fn a_sender_that_is_not_text_makes_the_row_unavailable() {
    for (me, profile) in routes() {
        for value in ["X'ff00'", "CAST(X'ff' AS TEXT)", "X'68656c706572'"] {
            let (_directory, db) = queue();
            let id = store(&db, envelope(PEER, me));
            Connection::open(&db)
                .unwrap()
                .execute(
                    &format!("UPDATE messages SET sender={value} WHERE id=?1"),
                    [&id],
                )
                .unwrap();
            for tool in BY_ID {
                let fault = "message_not_available";
                let result = by_id(&Fake::of(me), &profile, &db, tool, &id);
                assert_eq!(result, Err(fault), "{me} {tool} {value}");
            }
        }
    }
}

/// Another writer that holds the queue for a short time, from one check of the adapter on.
struct Writer {
    inner: Fake,
    db: PathBuf,
    /// The number of the authorization that finds the lock, and the length of the lock.
    at: usize,
    held: Duration,
    release: RefCell<Option<std::thread::JoinHandle<()>>>,
}
impl Writer {
    fn new(me: &'static str, db: &Path, at: usize, held: Duration) -> Self {
        Self {
            inner: Fake::of(me),
            db: db.into(),
            at,
            held,
            release: RefCell::default(),
        }
    }
    fn finish(&self) {
        let release = self.release.take().expect("the writer took no lock");
        release.join().unwrap();
    }
}
impl Adapter for Writer {
    fn authorize(&self, operations: &[Operation]) -> Result<Authority, Fault> {
        let authority = self.inner.authorize(operations)?;
        if self.inner.count(Check::Authorize) == self.at {
            let writer = Connection::open(&self.db).unwrap();
            writer.busy_timeout(Duration::from_secs(5)).unwrap();
            writer.execute_batch("BEGIN EXCLUSIVE").unwrap();
            let held = self.held;
            let release = std::thread::spawn(move || {
                std::thread::sleep(held);
                writer.execute_batch("ROLLBACK").unwrap();
            });
            self.release.replace(Some(release));
        }
        Ok(authority)
    }
    fn check_open(&self) -> Result<(), Fault> {
        self.inner.check_open()
    }
    fn waits(&self) -> &WaitRooms {
        self.inner.waits()
    }
}

/// The write can start before each step of the page, also between two rows.
#[test]
fn an_inbox_page_waits_for_a_short_write() {
    for (me, profile) in routes() {
        let (_directory, db) = queue();
        let wanted = [
            store(&db, envelope(me, PEER)),
            store(&db, envelope(PEER, me)),
        ];
        let arguments = json!({"scope":"all","order":"oldest"});
        let quiet = Fake::of(me);
        let page = run(&quiet, &profile, &db, "p-999k_inbox", arguments.clone()).unwrap();
        for (message, id) in page["messages"].as_array().unwrap().iter().zip(&wanted) {
            assert_eq!(message["id"], *id, "{me}");
        }
        for at in 1..=quiet.count(Check::Authorize) {
            let adapter = Writer::new(me, &db, at, Duration::from_millis(60));
            let deadline = Instant::now() + Duration::from_secs(5);
            let found = call(
                &adapter,
                &profile,
                &db,
                deadline,
                "p-999k_inbox",
                arguments.clone(),
            );
            adapter.finish();
            assert_eq!(found.as_ref(), Ok(&page), "{me} authorization {at}");
        }
    }
}

/// A write that does not end in time gives the storage fault, and the wait for it ends with
/// the request.
#[test]
fn an_inbox_page_does_not_wait_longer_than_the_request() {
    for (me, profile) in routes() {
        let (_directory, db) = queue();
        store(&db, envelope(me, PEER));
        store(&db, envelope(PEER, me));
        let quiet = Fake::of(me);
        let arguments = json!({"scope":"all"});
        run(&quiet, &profile, &db, "p-999k_inbox", arguments.clone()).unwrap();
        // After the last authorization, the page reads no more rows.
        for at in 1..quiet.count(Check::Authorize) {
            let adapter = Writer::new(me, &db, at, Duration::from_millis(600));
            let started = Instant::now();
            let found = call(
                &adapter,
                &profile,
                &db,
                started + Duration::from_millis(150),
                "p-999k_inbox",
                arguments.clone(),
            );
            let took = started.elapsed().as_millis();
            adapter.finish();
            assert_eq!(found, Err(DAMAGED), "{me} authorization {at}");
            assert!(
                (150..450).contains(&took),
                "{me} authorization {at}: {took} ms"
            );
        }
    }
}

/// A write that does not end in time gives the same storage fault as an inbox page, and the
/// wait for it ends with the request. The call does not return the thread.
#[test]
fn a_thread_read_does_not_wait_longer_than_the_request() {
    for (me, profile) in routes() {
        let (_directory, db) = queue();
        let id = store(&db, envelope(PEER, me));
        let arguments = json!({"conversation_id": id});
        let quiet = Fake::of(me);
        let page = run(
            &quiet,
            &profile,
            &db,
            "p-999k_read_thread",
            arguments.clone(),
        )
        .unwrap();
        assert!(!page["messages"].as_array().unwrap().is_empty(), "{me}");
        // After the last authorization, the read has finished its SQL.
        for at in 1..quiet.count(Check::Authorize) {
            let adapter = Writer::new(me, &db, at, Duration::from_millis(600));
            let started = Instant::now();
            let found = call(
                &adapter,
                &profile,
                &db,
                started + Duration::from_millis(150),
                "p-999k_read_thread",
                arguments.clone(),
            );
            let took = started.elapsed().as_millis();
            adapter.finish();
            assert_eq!(found, Err(DAMAGED), "{me} authorization {at}");
            assert!(
                (150..450).contains(&took),
                "{me} authorization {at}: {took} ms"
            );
        }
    }
}

/// A long scan has no lock. It stops with `request_cancelled` and does not return a page.
#[test]
fn a_long_thread_scan_stops_at_the_deadline() {
    let (_directory, db) = queue();
    let conversation = "long-thread";
    let connection = Connection::open(&db).unwrap();
    connection.execute_batch("BEGIN").unwrap();
    let mut insert = connection
        .prepare(
            "INSERT INTO main.messages(id,conversation_id,sender,recipient,body,created_at_ms)
             VALUES (?1,?2,'stranger','other','x',1)",
        )
        .unwrap();
    for id in 0..40_000 {
        insert
            .execute(params![format!("row-{id}"), conversation])
            .unwrap();
    }
    drop(insert);
    connection.execute_batch("COMMIT").unwrap();
    drop(connection);

    let started = Instant::now();
    let found = call(
        &Fake::of(ME),
        &profile(),
        &db,
        started + Duration::from_millis(5),
        "p-999k_read_thread",
        json!({"conversation_id": conversation}),
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(found, Err((499, "request_cancelled")));
}

/// The lock wait of a page and of a wait has the time of the request, not a shorter limit.
#[test]
fn a_page_and_a_wait_can_wait_for_a_write_of_two_seconds() {
    std::thread::scope(|scope| {
        for (me, _) in routes() {
            for tool in ["p-999k_inbox", "p-999k_wait"] {
                scope.spawn(move || {
                    let (_, profile) = routes().into_iter().find(|(id, _)| *id == me).unwrap();
                    let (_directory, db) = queue();
                    let request = store(&db, envelope(PEER, me));
                    let arguments = if tool == "p-999k_wait" {
                        json!({"timeout_ms":0})
                    } else {
                        json!({})
                    };
                    let adapter = Writer::new(me, &db, 2, Duration::from_millis(2300));
                    let deadline = Instant::now() + Duration::from_secs(9);
                    let found = call(&adapter, &profile, &db, deadline, tool, arguments);
                    adapter.finish();
                    let found = found.unwrap_or_else(|fault| panic!("{me} {tool} {fault:?}"));
                    assert!(found.to_string().contains(&request), "{me} {tool} {found}");
                });
            }
        }
    });
}

/// After the check found a message, the wait needs no lock. A second open of the queue would
/// wait for this writer.
#[test]
fn a_found_message_does_not_wait_for_a_later_write() {
    for (me, profile) in routes() {
        let (_directory, db) = queue();
        let request = store(&db, envelope(PEER, me));
        let arguments = json!({"timeout_ms":0});
        let quiet = Fake::of(me);
        run(&quiet, &profile, &db, "p-999k_wait", arguments.clone()).unwrap();
        let last = quiet.count(Check::Authorize);
        let adapter = Writer::new(me, &db, last, Duration::from_millis(600));
        let started = Instant::now();
        let deadline = started + Duration::from_secs(5);
        let found = call(&adapter, &profile, &db, deadline, "p-999k_wait", arguments);
        let took = started.elapsed();
        adapter.finish();
        assert_eq!(found.unwrap()["message"]["id"], request, "{me}");
        assert!(took < Duration::from_millis(400), "{me} {took:?}");
    }
}

/// A shared `read` needs several queries, and each one can wait for a lock. Its last access
/// check comes after them, so a writer that starts at that check does not delay the result.
#[test]
fn a_shared_read_checks_access_after_its_last_query() {
    let (_directory, db) = queue();
    let mine = store(&db, envelope(ME, PEER));
    let answer = store(&db, answer_to(&mine));
    complete(&db, &mine, &answer);
    let arguments = json!({"message_id":answer});
    let quiet = Fake::new();
    run(&quiet, &profile(), &db, "p-999k_read", arguments.clone()).unwrap();
    let last = quiet.count(Check::Authorize);

    for first in 2..=last {
        let adapter = Fake {
            revoked_from: Some(first),
            ..Fake::new()
        };
        let result = run(&adapter, &profile(), &db, "p-999k_read", arguments.clone());
        assert_eq!(result, Err(NOT_AVAILABLE), "revoked from {first}");
    }

    let adapter = Writer::new(ME, &db, last, Duration::from_millis(600));
    let started = Instant::now();
    let deadline = started + Duration::from_secs(5);
    let found = call(
        &adapter,
        &profile(),
        &db,
        deadline,
        "p-999k_read",
        arguments,
    );
    let took = started.elapsed();
    adapter.finish();
    assert_eq!(found.unwrap()["id"], answer);
    assert!(took < Duration::from_millis(400), "{took:?}");
}

/// Changes its answer at the first authorization that comes after a write of the queue.
struct AfterWrite {
    inner: Fake,
    db: PathBuf,
    wrote: Cell<bool>,
    /// The peer that then leaves the authority, or the refusal.
    then: Result<&'static str, Fault>,
}
impl Adapter for AfterWrite {
    fn authorize(&self, operations: &[Operation]) -> Result<Authority, Fault> {
        let mut authority = self.inner.authorize(operations)?;
        let probe = Connection::open(&self.db).unwrap();
        probe.busy_timeout(Duration::ZERO).unwrap();
        if probe.execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_err() {
            self.wrote.set(true);
        } else if self.wrote.get() {
            let gone = self.then?;
            authority.read_peers.retain(|peer| peer != gone);
            authority.send_peers.retain(|peer| peer != gone);
        }
        Ok(authority)
    }
    fn check_open(&self) -> Result<(), Fault> {
        self.inner.check_open()
    }
    fn waits(&self) -> &WaitRooms {
        self.inner.waits()
    }
}

/// A repeat returns the state of the stored message, which the recipient can have changed. It
/// reads that state after the commit, so it checks the recipient again before it returns it.
#[test]
fn a_repeated_send_checks_the_recipient_after_it_reads_the_state() {
    for (me, profile) in routes() {
        let (_directory, db) = queue();
        let request = store(&db, envelope(PEER, me));
        let send = json!({"recipient":PEER,"body":"new","idempotency_key":"new"});
        let mut continued = send.clone();
        continued["idempotency_key"] = json!("continued");
        continued["continue_from_message_id"] = json!(request);
        let mut cases = vec![
            (&send, Ok(PEER), FORBIDDEN),
            (
                &send,
                Err((401, "credential_expired")),
                (401, "credential_expired"),
            ),
            (&continued, Ok(PEER), FORBIDDEN),
        ];
        // A read peer that is not the recipient changes only the scope of the thread.
        if me == ME {
            cases.push((&continued, Ok(ME), (403, "thread_scope_changed")));
        }
        for (arguments, then, fault) in cases {
            let repeat = || {
                run(
                    &Fake::of(me),
                    &profile,
                    &db,
                    "p-999k_send",
                    arguments.clone(),
                )
            };
            repeat().unwrap();
            let before = rows(&db);
            let adapter = AfterWrite {
                inner: Fake::of(me),
                db: db.clone(),
                wrote: Cell::new(false),
                then,
            };
            let result = run(&adapter, &profile, &db, "p-999k_send", arguments.clone());
            assert_eq!(result, Err(fault), "{me} {arguments}");
            assert_eq!(rows(&db), before, "{me} {arguments}");
            assert_eq!(repeat().unwrap()["duplicate"], true, "{me}");
        }
    }
}

/// Panics at one of the authorizations.
struct Panics {
    inner: Fake,
    at: usize,
    /// The rooms in use at that moment.
    held: Cell<usize>,
}
impl Adapter for Panics {
    fn authorize(&self, operations: &[Operation]) -> Result<Authority, Fault> {
        let authority = self.inner.authorize(operations);
        if self.inner.count(Check::Authorize) == self.at {
            self.held.set(self.waits().active());
            panic!("a fault in the adapter");
        }
        authority
    }
    fn check_open(&self) -> Result<(), Fault> {
        self.inner.check_open()
    }
    fn waits(&self) -> &WaitRooms {
        self.inner.waits()
    }
}

/// The end of a call gives the room back, for each way that a call can end.
#[test]
fn an_ended_wait_leaves_no_room_in_use() {
    let wait = json!({"timeout_ms":20});
    for (me, profile) in routes() {
        let (_directory, db) = queue();
        let quiet = Fake::of(me);
        run(&quiet, &profile, &db, "p-999k_wait", wait.clone()).unwrap();
        assert_eq!(quiet.waits.active(), 0, "{me}");

        for (check, fault) in [
            (Check::Open, (499, "request_cancelled")),
            (Check::Authorize, (403, "forbidden")),
        ] {
            for number in 1..=3 {
                let mut adapter = Fake::of(me);
                adapter.fails = Some((number, check, fault));
                let result = run(&adapter, &profile, &db, "p-999k_wait", wait.clone());
                assert_eq!(result, Err(fault), "{me}: {check:?} {number}");
                assert_eq!(adapter.waits.active(), 0, "{me}: {check:?} {number}");
            }
        }

        let mut held = 0;
        for at in 1..=3 {
            let adapter = Panics {
                inner: Fake::of(me),
                at,
                held: Cell::new(0),
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                call(
                    &adapter,
                    &profile,
                    &db,
                    deadline,
                    "p-999k_wait",
                    wait.clone(),
                )
            }));
            assert!(stopped.is_err(), "{me}: no panic at {at}");
            held += adapter.held.get();
            assert_eq!(adapter.waits().active(), 0, "{me}: a panic at {at}");
            assert!(adapter.waits().enter(Some(me)).is_ok(), "{me}: after {at}");
        }
        assert!(held > 0, "{me}: no panic during the wait");
    }
}
