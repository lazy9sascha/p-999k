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
    /// Each check, in order, with the operations of an authorization.
    seen: RefCell<Vec<(Check, Vec<Operation>)>>,
    /// The check with this number and all later ones refuse.
    fails: Option<(usize, Check, Fault)>,
    revoked: bool,
}
impl Fake {
    fn new() -> Self {
        Self {
            seen: RefCell::default(),
            fails: None,
            revoked: false,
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
        let (active, revoked) = if self.revoked {
            (vec![ME.into()], vec![PEER.into()])
        } else {
            (vec![ME.into(), PEER.into()], vec![])
        };
        Ok(Authority {
            mailbox: ME.into(),
            read_peers: active.clone(),
            send_peers: active,
            revoked_peers: revoked,
        })
    }
    fn check_open(&self) -> Result<(), Fault> {
        self.see(Check::Open, &[])
    }
}

fn profile() -> Profile {
    Profile {
        tools: TOOLS.to_vec(),
        reply_table: None,
        request_write_bytes: 8192,
        compatibility: Compatibility { envelope: true },
    }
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

fn run(
    adapter: &Fake,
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
            assert_eq!(result, Ok(json!({"message":null})));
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
    let (_directory, db) = queue();
    let request = store(&db, envelope(PEER, ME));
    let thread = Queue::open_existing(&db)
        .unwrap()
        .ordinary_metadata(&request, ME)
        .unwrap()["conversation_id"]
        .clone();
    let mine = store(&db, envelope(ME, PEER));
    let mut answer = envelope(PEER, ME);
    answer.in_reply_to = Some(mine.clone());
    answer.correlation_id = Some(mine.clone());
    let answer = store(&db, answer);
    let send = json!({"recipient":PEER,"body":"new","idempotency_key":"new"});
    let mut continued = send.clone();
    continued["continue_from_message_id"] = json!(request);
    use Operation::*;
    let cases: [(&str, Value, &[Operation]); 10] = [
        ("p-999k_inbox", json!({}), &[Read]),
        ("p-999k_recipients", json!({}), &[Send]),
        ("p-999k_wait", json!({}), &[Wait]),
        ("p-999k_wait", json!({"in_reply_to":mine}), &[Wait]),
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
        let open = Fake::new();
        let accepted = run(&open, &profile(), &copy, tool, arguments.clone());
        assert!(accepted.is_ok(), "{tool} {arguments} {accepted:?}");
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
                let adapter = Fake::failing(number, check, fault);
                assert_eq!(
                    run(&adapter, &profile(), &copy, tool, arguments.clone()),
                    Err(fault),
                    "{tool} {check:?} {number}"
                );
                assert_eq!(rows(&copy), before, "{tool} {check:?} {number}");
                let acknowledged: i64 = Connection::open(&copy)
                    .unwrap()
                    .query_row(
                        "SELECT count(*) FROM messages WHERE acknowledged_at_ms IS NOT NULL",
                        [],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(acknowledged, 0, "{tool} {check:?} {number}");
            }
        }
    }
}

#[test]
fn a_revoked_peer_keeps_the_error_names() {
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
            (403, "sender_revoked_or_mailbox_mismatch"),
        ),
        (
            "p-999k_send",
            send(PEER),
            (403, "recipient_revoked_or_mailbox_mismatch"),
        ),
        (
            "p-999k_send",
            send("stranger"),
            (403, "recipient_not_registered"),
        ),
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
        request_write_bytes: 16,
        ..profile()
    };
    let send =
        |bytes: usize| json!({"recipient":PEER,"body":"x".repeat(bytes),"idempotency_key":"k"});
    let result = run(&Fake::new(), &small, &db, "p-999k_send", send(17));
    assert_eq!(result, Err((400, "invalid_fields")));
    assert_eq!(rows(&db), 0);
    run(&Fake::new(), &small, &db, "p-999k_send", send(16)).unwrap();
    assert_eq!(rows(&db), 1);
}

/// A route with its own reply table must not get a reply without its row.
#[test]
fn a_profile_with_a_reply_table_stores_no_reply_yet() {
    let (_directory, db) = queue();
    let request = store(&db, envelope(PEER, ME));
    let bound = Profile {
        reply_table: Some(ReplyTable::Muse),
        ..profile()
    };
    let arguments = json!({"message_id":request,"body":"done"});
    assert_eq!(
        run(&Fake::new(), &bound, &db, "p-999k_reply", arguments),
        Err((503, "mailbox_not_prepared"))
    );
    assert_eq!(rows(&db), 1);
}

#[test]
fn the_envelope_flag_selects_the_shape_of_a_message() {
    let (_directory, db) = queue();
    let request = store(&db, envelope(PEER, ME));
    let read = |envelope| {
        let profile = Profile {
            compatibility: Compatibility { envelope },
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
    Envelope {
        in_reply_to: Some(original.into()),
        correlation_id: Some(original.into()),
        ..envelope(PEER, ME)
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
const REVOKED: Fault = (403, "sender_revoked_or_mailbox_mismatch");
const UNREGISTERED: Fault = (403, "sender_not_registered");

/// A request, an answer, a dead letter and a damaged row from `sender`, by name.
fn row_kinds(db: &Path, sender: &str) -> [(&'static str, String); 5] {
    let request = store(db, envelope(sender, ME));
    let mine = store(db, envelope(ME, sender));
    let answer = Envelope {
        sender: sender.into(),
        ..answer_to(&mine)
    };
    let terminal = store(db, answer.clone());
    let dead = store(db, envelope(sender, ME));
    Connection::open(db)
        .unwrap()
        .execute(
            "UPDATE messages SET dead_lettered_at_ms=1 WHERE id=?1",
            [&dead],
        )
        .unwrap();
    let damaged = store(db, envelope(sender, ME));
    damage(db, &damaged);
    let damaged_answer = store(db, answer);
    damage(db, &damaged_answer);
    [
        ("request", request),
        ("answer", terminal),
        ("dead letter", dead),
        ("damaged request", damaged),
        ("damaged answer", damaged_answer),
    ]
}

/// The kind of a row and its damage do not show for a sender without access.
#[test]
fn the_sender_comes_before_the_row() {
    for (sender, revoked, refused) in [
        (PEER, true, REVOKED),
        ("stranger", false, UNREGISTERED),
        ("stranger", true, UNREGISTERED),
    ] {
        let (_directory, db) = queue();
        for (kind, id) in row_kinds(&db, sender) {
            for (tool, fault) in [
                ("p-999k_reply", refused),
                ("p-999k_read", NOT_AVAILABLE),
                ("p-999k_confirm_terminal", NOT_AVAILABLE),
            ] {
                let mut arguments = json!({"message_id":id});
                if tool == "p-999k_reply" {
                    arguments["body"] = json!("done");
                }
                let adapter = Fake {
                    revoked,
                    ..Fake::new()
                };
                let before = rows(&db);
                let result = run(&adapter, &profile(), &db, tool, arguments);
                assert_eq!(result, Err(fault), "{tool} {kind} of {sender}");
                assert_eq!(rows(&db), before, "{tool} {kind} of {sender}");
            }
        }
    }
}

#[test]
fn a_damaged_row_of_a_permitted_sender_stays_a_storage_fault() {
    let (_directory, db) = queue();
    for (kind, id) in row_kinds(&db, PEER) {
        for tool in ["p-999k_reply", "p-999k_read", "p-999k_confirm_terminal"] {
            let mut arguments = json!({"message_id":id});
            if tool == "p-999k_reply" {
                arguments["body"] = json!("done");
            }
            let result = run(&Fake::new(), &profile(), &db, tool, arguments);
            let fault = match (kind, tool) {
                ("damaged request" | "damaged answer", _) => Some(DAMAGED),
                ("dead letter", _) => Some(NOT_AVAILABLE),
                ("answer", "p-999k_reply") => Some((409, "reply_is_terminal")),
                ("request", "p-999k_confirm_terminal") => Some((400, "terminal_answer_required")),
                _ => None,
            };
            assert_eq!(result.err(), fault, "{tool} {kind}");
        }
    }
}

/// Nobody sent such a row, so no tool shows that it exists.
#[test]
fn a_sender_that_is_not_text_makes_the_row_unavailable() {
    for value in ["X'ff00'", "CAST(X'ff' AS TEXT)", "X'68656c706572'"] {
        let (_directory, db) = queue();
        let id = store(&db, envelope(PEER, ME));
        Connection::open(&db)
            .unwrap()
            .execute(
                &format!("UPDATE messages SET sender={value} WHERE id=?1"),
                [&id],
            )
            .unwrap();
        for tool in ["p-999k_reply", "p-999k_read", "p-999k_confirm_terminal"] {
            let mut arguments = json!({"message_id":id});
            if tool == "p-999k_reply" {
                arguments["body"] = json!("done");
            }
            let result = run(&Fake::new(), &profile(), &db, tool, arguments);
            assert_eq!(result, Err(NOT_AVAILABLE), "{tool} {value}");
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
    fn new(db: &Path, at: usize, held: Duration) -> Self {
        Self {
            inner: Fake::new(),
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
}

/// The write can start before each step of the page, also between two rows.
#[test]
fn an_inbox_page_waits_for_a_short_write() {
    let (_directory, db) = queue();
    let wanted = [
        store(&db, envelope(ME, PEER)),
        store(&db, envelope(PEER, ME)),
    ];
    let arguments = json!({"scope":"all","order":"oldest"});
    let quiet = Fake::new();
    let page = run(&quiet, &profile(), &db, "p-999k_inbox", arguments.clone()).unwrap();
    for at in 1..=quiet.count(Check::Authorize) {
        let adapter = Writer::new(&db, at, Duration::from_millis(60));
        let deadline = Instant::now() + Duration::from_secs(5);
        let found = call(
            &adapter,
            &profile(),
            &db,
            deadline,
            "p-999k_inbox",
            arguments.clone(),
        );
        adapter.finish();
        assert_eq!(found.as_ref(), Ok(&page), "authorization {at}");
        for (message, id) in page["messages"].as_array().unwrap().iter().zip(&wanted) {
            assert_eq!(message["id"], *id);
        }
    }
}

/// A write that does not end in time gives the storage fault, and the wait for it ends with
/// the request.
#[test]
fn an_inbox_page_does_not_wait_longer_than_the_request() {
    let (_directory, db) = queue();
    store(&db, envelope(ME, PEER));
    store(&db, envelope(PEER, ME));
    let quiet = Fake::new();
    let arguments = json!({"scope":"all"});
    run(&quiet, &profile(), &db, "p-999k_inbox", arguments.clone()).unwrap();
    // After the last authorization, the page reads no more rows.
    for at in 1..quiet.count(Check::Authorize) {
        let adapter = Writer::new(&db, at, Duration::from_millis(600));
        let started = Instant::now();
        let found = call(
            &adapter,
            &profile(),
            &db,
            started + Duration::from_millis(150),
            "p-999k_inbox",
            arguments.clone(),
        );
        let took = started.elapsed().as_millis();
        adapter.finish();
        assert_eq!(found, Err(DAMAGED), "authorization {at}");
        assert!((150..450).contains(&took), "authorization {at}: {took} ms");
    }
}

/// After the check found a message, the wait needs no lock. A second open of the queue would
/// wait for this writer.
#[test]
fn a_found_message_does_not_wait_for_a_later_write() {
    let (_directory, db) = queue();
    let request = store(&db, envelope(PEER, ME));
    let quiet = Fake::new();
    run(&quiet, &profile(), &db, "p-999k_wait", json!({})).unwrap();
    let last = quiet.count(Check::Authorize);
    let adapter = Writer::new(&db, last, Duration::from_millis(600));
    let started = Instant::now();
    let deadline = started + Duration::from_secs(5);
    let found = call(
        &adapter,
        &profile(),
        &db,
        deadline,
        "p-999k_wait",
        json!({}),
    );
    let took = started.elapsed();
    adapter.finish();
    assert_eq!(found.unwrap()["message"]["id"], request);
    assert!(took < Duration::from_millis(400), "{took:?}");
}
