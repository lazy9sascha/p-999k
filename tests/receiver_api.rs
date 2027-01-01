use p_999k::{
    Delivery, Envelope, Error, Message, Queue,
    receiver_api::{self, Action, Request},
    runtime_admission::Record,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{cell::Cell, os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};

struct Fixture {
    _dir: tempfile::TempDir,
    db: PathBuf,
    registry: PathBuf,
    principal: &'static str,
    session: &'static str,
    profile: &'static str,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let db = dir.path().join("queue.db");
        Queue::open(&db).unwrap();
        let registry = dir.path().join("registration.json");
        std::fs::write(
            &registry,
            serde_json::to_vec(&json!({
                "worker":{"mailbox":"worker","revoked":false},
                "dot":{"mailbox":"dot","revoked":false},
                "other":{"mailbox":"other","revoked":false}
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::set_permissions(&registry, std::fs::Permissions::from_mode(0o600)).unwrap();
        Self {
            _dir: dir,
            db,
            registry,
            principal: "worker",
            session: "selected-session",
            profile: "fixture-native",
        }
    }
    fn request(&self, action: Action) -> Request {
        Request {
            recipient: "worker".into(),
            session_id: self.session.into(),
            profile_id: self.profile.into(),
            action,
        }
    }
    fn run(&self, action: Action) -> p_999k::Result<Value> {
        receiver_api::execute(
            &self.db,
            &self.registry,
            self.principal,
            self.request(action),
            || Ok(()),
        )
    }
    fn send(&self, rpc: bool) -> Message {
        let envelope = Envelope {
            sender: "dot".into(),
            recipient: "worker".into(),
            body: "synthetic request".into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        };
        let mut q = Queue::open_existing(&self.db).unwrap();
        if rpc {
            q.request(envelope).unwrap().message
        } else {
            q.send(envelope).unwrap().message
        }
    }
    fn claim(&self) -> Delivery {
        serde_json::from_value(self.run(Action::Claim { lease_seconds: 60 }).unwrap()).unwrap()
    }
    fn begin(&self, d: &Delivery) -> Record {
        serde_json::from_value(
            self.run(Action::Begin {
                message_id: d.message.id.clone(),
                receipt: d.receipt.clone(),
                payload_digest: "a".repeat(64),
            })
            .unwrap(),
        )
        .unwrap()
    }
    fn update(&self, d: &Delivery, record: Record) -> Record {
        serde_json::from_value(
            self.run(Action::Update {
                receipt: d.receipt.clone(),
                record: record.into(),
            })
            .unwrap(),
        )
        .unwrap()
    }
    fn completed(&self, d: &Delivery, body: &str) {
        let mut record = self.begin(d);
        record.admission_id = Some("native-admission".into());
        record.stage = "admitted".into();
        let mut record = self.update(d, record);
        record.stage = "model_completed".into();
        record.answer_digest = Some(digest(body));
        self.update(d, record);
    }
    fn state(&self, d: &Delivery) -> Value {
        self.run(Action::State {
            message_id: d.message.id.clone(),
            receipt: d.receipt.clone(),
        })
        .unwrap()
    }
    fn complete(&self, d: &Delivery, body: Option<&str>, failure: bool) -> p_999k::Result<Value> {
        self.run(Action::Complete {
            message_id: d.message.id.clone(),
            receipt: d.receipt.clone(),
            body: body.map(str::to_owned),
            failure,
        })
    }
}
fn digest(s: &str) -> String {
    Sha256::digest(serde_json::to_vec(s).unwrap())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[test]
fn ordinary_lifecycle_keeps_owner_cas_reply_and_ack_atomic_and_replayable() {
    let f = Fixture::new();
    let original = f.send(false);
    let d = f.claim();
    assert_eq!(d.message.id, original.id);
    assert_eq!(d.attempt, 1);
    let mut record = f.begin(&d);
    assert_eq!(record.principal_id, "worker");
    assert_eq!(record.session_id, "selected-session");
    assert!(
        f.run(Action::Begin {
            message_id: original.id.clone(),
            receipt: d.receipt.clone(),
            payload_digest: "a".repeat(64)
        })
        .is_err()
    );
    let loaded: Record = serde_json::from_value(
        f.run(Action::Load {
            message_id: original.id.clone(),
            receipt: d.receipt.clone(),
        })
        .unwrap(),
    )
    .unwrap();
    assert_eq!(loaded, record);
    record.admission_id = Some("admission".into());
    record.stage = "admitted".into();
    let stale = record.clone();
    let mut record = f.update(&d, record);
    assert!(
        f.run(Action::Update {
            receipt: d.receipt.clone(),
            record: stale.into()
        })
        .is_err()
    );
    record.stage = "model_completed".into();
    record.answer_digest = Some(digest("answer"));
    f.update(&d, record);
    let renewed = f
        .run(Action::Renew {
            message_id: original.id.clone(),
            receipt: d.receipt.clone(),
            lease_seconds: 120,
        })
        .unwrap();
    assert!(renewed.as_i64().unwrap() > d.lease_until_ms);
    assert_eq!(f.state(&d), json!({"acknowledged":false}));
    assert!(f.complete(&d, Some("wrong answer"), false).is_err());
    assert_eq!(f.state(&d), json!({"acknowledged":false}));
    let reply: Message =
        serde_json::from_value(f.complete(&d, Some("answer"), false).unwrap()).unwrap();
    assert_eq!(
        reply.envelope.in_reply_to.as_deref(),
        Some(original.id.as_str())
    );
    assert_eq!(
        reply.envelope.correlation_id.as_deref(),
        Some(original.id.as_str())
    );
    assert_eq!(reply.envelope.sender, "worker");
    assert_eq!(reply.envelope.recipient, "dot");
    assert_eq!(
        reply.envelope.idempotency_key,
        Some(format!("gw-reply-{}", original.id))
    );
    assert_eq!(f.state(&d), json!({"acknowledged":true}));
    let repeated: Message =
        serde_json::from_value(f.complete(&d, Some("answer"), false).unwrap()).unwrap();
    assert_eq!(repeated.id, reply.id);
    assert!(
        f.run(Action::Renew {
            message_id: original.id,
            receipt: d.receipt,
            lease_seconds: 60
        })
        .is_err()
    );
}

/// The receiver leases a request of each size that the other readers show.
#[test]
fn a_large_request_is_claimed_and_completed() {
    for bytes in [8193_i64, 16384] {
        let f = Fixture::new();
        let id = f.send(false).id;
        rusqlite::Connection::open(&f.db)
            .unwrap()
            .execute(
                "UPDATE messages SET body=printf('%.*c',?1,'x') WHERE id=?2",
                rusqlite::params![bytes, id],
            )
            .unwrap();
        let d = f.claim();
        assert_eq!(d.message.envelope.body.len() as i64, bytes);
        f.completed(&d, "answer");
        f.complete(&d, Some("answer"), false).unwrap();
        assert_eq!(f.state(&d), json!({"acknowledged":true}));
    }
}
#[test]
fn receipt_identity_and_namespace_cannot_be_spoofed() {
    let f = Fixture::new();
    f.send(false);
    let d = f.claim();
    let record = f.begin(&d);
    for action in [
        Action::Renew {
            message_id: d.message.id.clone(),
            receipt: "wrong".into(),
            lease_seconds: 60,
        },
        Action::Begin {
            message_id: d.message.id.clone(),
            receipt: "wrong".into(),
            payload_digest: "a".repeat(64),
        },
        Action::Load {
            message_id: d.message.id.clone(),
            receipt: "wrong".into(),
        },
        Action::Update {
            receipt: "wrong".into(),
            record: record.clone().into(),
        },
        Action::State {
            message_id: d.message.id.clone(),
            receipt: "wrong".into(),
        },
        Action::Complete {
            message_id: d.message.id.clone(),
            receipt: "wrong".into(),
            body: Some("answer".into()),
            failure: true,
        },
    ] {
        assert!(f.run(action).is_err());
    }
    for field in ["principal", "session", "profile", "mailbox"] {
        let mut request = f.request(Action::Load {
            message_id: d.message.id.clone(),
            receipt: d.receipt.clone(),
        });
        let principal = if field == "principal" {
            "another-principal"
        } else {
            "worker"
        };
        if field == "session" {
            request.session_id = "another-session".into();
        }
        if field == "profile" {
            request.profile_id = "another-profile".into();
        }
        if field == "mailbox" {
            request.recipient = "other".into();
        }
        assert!(receiver_api::execute(&f.db, &f.registry, principal, request, || Ok(())).is_err());
    }
    assert_eq!(f.state(&d), json!({"acknowledged":false}));
}

#[test]
fn proof_is_required_for_success_and_failure_is_an_explicit_completion() {
    let f = Fixture::new();
    f.send(false);
    let d = f.claim();
    assert!(f.complete(&d, Some("answer"), false).is_err());
    assert!(f.complete(&d, None, false).is_err());
    assert_eq!(f.state(&d), json!({"acknowledged":false}));
    let failed = f
        .complete(&d, Some("Native rejected the submission."), true)
        .unwrap();
    assert_eq!(f.state(&d), json!({"acknowledged":true}));
    assert_eq!(
        f.complete(&d, Some("Native rejected the submission."), true)
            .unwrap(),
        failed
    );
    assert!(f.complete(&d, Some("changed failure"), true).is_err());
}

#[test]
fn terminal_consumption_acks_only_the_answer_and_never_creates_a_reply() {
    let f = Fixture::new();
    let mut q = Queue::open_existing(&f.db).unwrap();
    let original = q
        .send(Envelope {
            sender: "worker".into(),
            recipient: "dot".into(),
            body: "question".into(),
            correlation_id: None,
            in_reply_to: None,
            idempotency_key: None,
        })
        .unwrap()
        .message;
    let terminal = q
        .send(Envelope {
            sender: "dot".into(),
            recipient: "worker".into(),
            body: "terminal".into(),
            correlation_id: Some(original.id.clone()),
            in_reply_to: Some(original.id),
            idempotency_key: None,
        })
        .unwrap()
        .message;
    let d = f.claim();
    assert_eq!(d.message.id, terminal.id);
    assert!(f.complete(&d, None, false).is_err());
    f.completed(&d, "consumed");
    assert!(f.complete(&d, Some("reply loop"), false).is_err());
    let returned: Message = serde_json::from_value(f.complete(&d, None, false).unwrap()).unwrap();
    assert_eq!(returned.id, terminal.id);
    assert_eq!(f.state(&d), json!({"acknowledged":true}));
    assert_eq!(
        f.complete(&d, None, false).unwrap(),
        serde_json::to_value(returned).unwrap()
    );
    let count: i64 = Connection::open(&f.db)
        .unwrap()
        .query_row("SELECT count(*) FROM messages", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);
}

#[test]
fn invalid_terminal_relationship_and_rpc_are_never_claimed() {
    let f = Fixture::new();
    let rpc = f.send(true);
    assert_eq!(
        f.run(Action::Claim { lease_seconds: 60 }).unwrap(),
        Value::Null
    );
    assert!(
        f.run(Action::State {
            message_id: rpc.id,
            receipt: "wrong".into()
        })
        .is_err()
    );
    let ordinary = f.send(false);
    let conn = Connection::open(&f.db).unwrap();
    conn.execute(
        "UPDATE messages SET in_reply_to='missing',correlation_id='missing' WHERE id=?1",
        [ordinary.id.clone()],
    )
    .unwrap();
    assert!(f.run(Action::Claim { lease_seconds: 60 }).is_err());
    let attempts: i64 = conn
        .query_row(
            "SELECT attempts FROM messages WHERE id=?1",
            [ordinary.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 0);
}

#[test]
fn revoked_sender_does_not_block_active_work_or_consume_an_attempt() {
    let f = Fixture::new();
    let first = f.send(false);
    let mut registry: Value = serde_json::from_slice(&std::fs::read(&f.registry).unwrap()).unwrap();
    registry["dot"]["revoked"] = json!(true);
    std::fs::write(&f.registry, registry.to_string()).unwrap();
    let mut active = first.envelope.clone();
    active.sender = "other".into();
    let second = Queue::open_existing(&f.db)
        .unwrap()
        .send(active)
        .unwrap()
        .message;
    let d = f.claim();
    assert_eq!(d.message.id, second.id);
    f.completed(&d, "answer");
    f.complete(&d, Some("answer"), false).unwrap();
    assert_eq!(
        f.run(Action::Claim { lease_seconds: 60 }).unwrap(),
        Value::Null
    );
    assert!(
        f.run(Action::Authorize {
            message_id: Some(first.id.clone())
        })
        .is_err()
    );

    // The candidate filter must still fail closed on broken registration.
    std::fs::write(&f.registry, "{").unwrap();
    assert!(f.run(Action::Claim { lease_seconds: 60 }).is_err());
    registry["dot"]["revoked"] = json!(false);
    std::fs::write(&f.registry, registry.to_string()).unwrap();
    let d = f.claim();
    assert_eq!(d.message.id, first.id);
    assert_eq!(d.attempt, 1);
}

#[test]
fn recovery_loop_changed_binding_skips_reserved_work() {
    for sender in ["dot", "other"] {
        for change in ["profile", "session", "principal"] {
            for began in [false, true] {
                let mut f = Fixture::new();
                let first = f.send(false);
                let lost = f.claim();
                if began {
                    f.begin(&lost);
                }
                let db = Connection::open(&f.db).unwrap();
                db.execute(
                    "UPDATE messages SET lease_until_ms=0 WHERE id=?1",
                    [&first.id],
                )
                .unwrap();
                let original = (f.profile, f.session, f.principal);
                match change {
                    "profile" => f.profile = "other-profile",
                    "session" => f.session = "other-session",
                    "principal" => f.principal = "other-principal",
                    _ => unreachable!(),
                }
                for _ in 0..2 {
                    let mut envelope = first.envelope.clone();
                    envelope.sender = sender.into();
                    let next = Queue::open_existing(&f.db)
                        .unwrap()
                        .send(envelope)
                        .unwrap()
                        .message;
                    let delivery = f.claim();
                    assert_eq!(delivery.message.id, next.id);
                    assert_eq!(delivery.attempt, 1);
                    f.completed(&delivery, "answer");
                    f.complete(&delivery, Some("answer"), false).unwrap();
                    assert_eq!(f.state(&delivery), json!({"acknowledged":true}));
                    assert!(matches!(
                        f.run(Action::Authorize {
                            message_id: Some(first.id.clone())
                        }),
                        Err(Error::Invalid("runtime_owner_mismatch"))
                    ));
                    assert_eq!(
                        f.run(Action::Claim { lease_seconds: 60 }).unwrap(),
                        Value::Null
                    );
                }
                (f.profile, f.session, f.principal) = original;
                let recovered = f.claim();
                assert_eq!(recovered.message.id, first.id);
                assert_eq!(recovered.attempt, 2);
                assert_ne!(recovered.receipt, lost.receipt);
                if began {
                    assert!(matches!(
                        f.run(Action::Begin {
                            message_id: first.id,
                            receipt: recovered.receipt,
                            payload_digest: "a".repeat(64),
                        }),
                        Err(Error::Invalid("existing_attempt_requires_reconciliation"))
                    ));
                } else {
                    f.completed(&recovered, "recovered");
                    f.complete(&recovered, Some("recovered"), false).unwrap();
                    assert_eq!(f.state(&recovered), json!({"acknowledged":true}));
                }
            }
        }
    }
}

#[test]
fn recovery_loop_malformed_reservation_fails_closed() {
    let f = Fixture::new();
    let first = f.send(false);
    f.claim();
    let db = Connection::open(&f.db).unwrap();
    db.execute(
        "UPDATE messages SET lease_until_ms=0 WHERE id=?1",
        [&first.id],
    )
    .unwrap();
    db.execute(
        "UPDATE runtime_admissions SET recipient='other' WHERE message_id=?1",
        [&first.id],
    )
    .unwrap();
    let second = f.send(false);
    for _ in 0..2 {
        assert!(f.run(Action::Claim { lease_seconds: 60 }).is_err());
    }
    db.execute(
        "UPDATE runtime_admissions SET recipient='worker' WHERE message_id=?1",
        [&first.id],
    )
    .unwrap();
    db.execute(
        "UPDATE runtime_admissions SET profile_id='' WHERE message_id=?1",
        [&first.id],
    )
    .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            f.run(Action::Claim { lease_seconds: 60 }),
            Err(Error::Invalid("invalid_runtime_identifier"))
        ));
    }
    db.execute(
        "UPDATE runtime_admissions SET profile_id=?2 WHERE message_id=?1",
        [&first.id, f.profile],
    )
    .unwrap();
    let recovered = f.claim();
    assert_eq!(recovered.message.id, first.id);
    assert_eq!(recovered.attempt, 2);
    let next = f.claim();
    assert_eq!(next.message.id, second.id);
    assert_eq!(next.attempt, 1);
}

#[test]
fn only_a_proven_pre_begin_claim_can_start_on_redelivery() {
    let f = Fixture::new();
    let id = f.send(false).id;
    let db = Connection::open(&f.db).unwrap();
    let expire = || {
        db.execute("UPDATE messages SET lease_until_ms=0 WHERE id=?1", [&id])
            .unwrap()
    };
    let begin = |d: &Delivery| Action::Begin {
        message_id: id.clone(),
        receipt: d.receipt.clone(),
        payload_digest: "a".repeat(64),
    };
    let first = f.claim();
    expire();
    assert!(f.run(begin(&first)).is_err());
    let mut other = f.request(Action::Claim { lease_seconds: 60 });
    other.profile_id = "another-profile".into();
    assert_eq!(
        receiver_api::execute(&f.db, &f.registry, "worker", other, || Ok(())).unwrap(),
        Value::Null
    );
    let second = f.claim();
    assert_eq!(second.attempt, 2);
    assert!(f.run(begin(&first)).is_err());
    expire();
    let third = f.claim();
    assert_eq!(third.attempt, 3);
    f.begin(&third);
    // A committed Begin with a lost reply is ambiguous even without a task ID.
    expire();
    let fourth = f.claim();
    assert!(f.run(begin(&fourth)).is_err());
}

#[test]
fn a_legacy_claim_without_pre_submit_evidence_cannot_be_replayed() {
    // Also cover a non-receiver lease between two otherwise recoverable claims.
    for prior_lease in [false, true] {
        let f = Fixture::new();
        let id = f.send(false).id;
        let db = Connection::open(&f.db).unwrap();
        let expire = || {
            db.execute("UPDATE messages SET lease_until_ms=0 WHERE id=?1", [&id])
                .unwrap()
        };
        if prior_lease {
            f.claim();
            expire();
        }
        let mut q = Queue::open_existing(&f.db).unwrap();
        q.receive("worker", Duration::from_secs(60))
            .unwrap()
            .unwrap();
        expire();
        let d = f.claim();
        assert!(
            f.run(Action::Begin {
                message_id: id,
                receipt: d.receipt,
                payload_digest: "a".repeat(64),
            })
            .is_err()
        );
    }
}

#[test]
fn revocation_after_lock_rolls_back_admission_and_claim() {
    let f = Fixture::new();
    let original = f.send(false);
    for fail_at in [3, 4] {
        let calls = Cell::new(0);
        let result = receiver_api::execute(
            &f.db,
            &f.registry,
            "worker",
            f.request(Action::Claim { lease_seconds: 60 }),
            || {
                calls.set(calls.get() + 1);
                if calls.get() == fail_at {
                    Err(Error::Invalid("revoked"))
                } else {
                    Ok(())
                }
            },
        );
        assert!(result.is_err());
        let conn = Connection::open(&f.db).unwrap();
        let attempts: i64 = conn
            .query_row(
                "SELECT attempts FROM messages WHERE id=?1",
                [&original.id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(attempts, 0);
    }
    let d = f.claim();
    let calls = Cell::new(0);
    let result = receiver_api::execute(
        &f.db,
        &f.registry,
        "worker",
        f.request(Action::Begin {
            message_id: original.id,
            receipt: d.receipt.clone(),
            payload_digest: "a".repeat(64),
        }),
        || {
            calls.set(calls.get() + 1);
            if calls.get() == 3 {
                Err(Error::Invalid("revoked"))
            } else {
                Ok(())
            }
        },
    );
    assert!(result.is_err());
    // The lease remains reserved. The failed Begin did not consume the reservation.
    assert_eq!(f.begin(&d).stage, "before_submit");
}

#[test]
fn renew_rejects_expired_acknowledged_zero_overflow_and_revoked_registration() {
    let f = Fixture::new();
    f.send(false);
    let d = f.claim();
    for seconds in [0, u64::MAX] {
        assert!(
            f.run(Action::Renew {
                message_id: d.message.id.clone(),
                receipt: d.receipt.clone(),
                lease_seconds: seconds
            })
            .is_err()
        );
    }
    Connection::open(&f.db)
        .unwrap()
        .execute(
            "UPDATE messages SET lease_until_ms=0 WHERE id=?1",
            [&d.message.id],
        )
        .unwrap();
    assert!(
        f.run(Action::Renew {
            message_id: d.message.id.clone(),
            receipt: d.receipt.clone(),
            lease_seconds: 60
        })
        .is_err()
    );
    let mut registry: Value = serde_json::from_slice(&std::fs::read(&f.registry).unwrap()).unwrap();
    registry["dot"]["revoked"] = json!(true);
    std::fs::write(&f.registry, serde_json::to_vec(&registry).unwrap()).unwrap();
    assert!(
        f.run(Action::Authorize {
            message_id: Some(d.message.id)
        })
        .is_err()
    );
    assert_eq!(
        f.run(Action::Authorize { message_id: None }).unwrap(),
        Value::Null
    );
    assert_eq!(
        f.run(Action::Claim { lease_seconds: 60 }).unwrap(),
        Value::Null
    );
    let fresh = Fixture::new();
    assert!(fresh.run(Action::Claim { lease_seconds: 0 }).is_err());
    assert!(
        fresh
            .run(Action::Claim {
                lease_seconds: u64::MAX
            })
            .is_err()
    );
    // The public queue renewal shares the same positive duration validation.
    assert!(
        Queue::open_existing(&fresh.db)
            .unwrap()
            .renew_lease("worker", "id", "receipt", Duration::ZERO)
            .is_err()
    );
}

#[test]
fn wire_rejects_spoofed_identity_unknown_fields_and_uses_explicit_operations() {
    let f = Fixture::new();
    let request = f.request(Action::Authorize { message_id: None });
    let mut value = serde_json::to_value(&request).unwrap();
    assert_eq!(value["action"]["operation"], "authorize");
    value["principal_id"] = json!("another");
    assert!(serde_json::from_value::<Request>(value).is_err());
    assert!(
        serde_json::from_value::<Action>(
            json!({"operation":"claim","lease_seconds":30,"mailbox":"other"})
        )
        .is_err()
    );
}

#[test]
fn inspection_reconciles_lost_admission_response_without_inventing_an_id() {
    let f = Fixture::new();
    f.send(false);
    let d = f.claim();
    let mut before = f.begin(&d);
    assert!(before.admission_id.is_none());
    before.stage = "requires_reconciliation".into();
    before.reason = Some("response_lost".into());
    let before = f.update(&d, before);
    let action = || Action::Reconcile {
        message_id: d.message.id.clone(),
        receipt: d.receipt.clone(),
        answer_digest: digest("recovered answer"),
    };
    let reconciled: Record = serde_json::from_value(f.run(action()).unwrap()).unwrap();
    assert_eq!(reconciled.stage, "reconciled_completed");
    assert_eq!(reconciled.admission_id, None);
    assert_eq!(reconciled.input_id, before.input_id);
    assert_eq!(reconciled.session_id, before.session_id);
    assert_eq!(reconciled.revision, before.revision + 1);
    let replay: Record = serde_json::from_value(f.run(action()).unwrap()).unwrap();
    assert_eq!(replay, reconciled);
    assert!(
        f.run(Action::Reconcile {
            message_id: d.message.id.clone(),
            receipt: d.receipt.clone(),
            answer_digest: digest("different answer")
        })
        .is_err()
    );
    assert_eq!(f.state(&d), json!({"acknowledged":false}));
    let completed = f.complete(&d, Some("recovered answer"), false).unwrap();
    assert_eq!(f.state(&d), json!({"acknowledged":true}));
    assert_eq!(
        f.complete(&d, Some("recovered answer"), false).unwrap(),
        completed
    );
    let after_ack: Record = serde_json::from_value(f.run(action()).unwrap()).unwrap();
    assert_eq!(after_ack, reconciled);
}

#[test]
fn reconciliation_requires_current_receipt_scoped_record_and_valid_immutable_digest() {
    let f = Fixture::new();
    f.send(false);
    let d = f.claim();
    let action = |receipt: String| Action::Reconcile {
        message_id: d.message.id.clone(),
        receipt,
        answer_digest: digest("answer"),
    };
    assert!(f.run(action(d.receipt.clone())).is_err()); // No Begin is recorded yet.
    let before = f.begin(&d);
    assert!(f.run(action("wrong".into())).is_err());
    for field in ["principal", "session", "profile", "mailbox"] {
        let mut request = f.request(action(d.receipt.clone()));
        let principal = if field == "principal" {
            "another-principal"
        } else {
            "worker"
        };
        if field == "session" {
            request.session_id = "another-session".into();
        }
        if field == "profile" {
            request.profile_id = "another-profile".into();
        }
        if field == "mailbox" {
            request.recipient = "other".into();
        }
        assert!(receiver_api::execute(&f.db, &f.registry, principal, request, || Ok(())).is_err());
    }
    assert!(
        f.run(Action::Reconcile {
            message_id: d.message.id.clone(),
            receipt: d.receipt.clone(),
            answer_digest: "bad-digest".into()
        })
        .is_err()
    );
    let loaded: Record = serde_json::from_value(
        f.run(Action::Load {
            message_id: d.message.id.clone(),
            receipt: d.receipt.clone(),
        })
        .unwrap(),
    )
    .unwrap();
    assert_eq!(loaded, before);
    let mut invalid = before;
    invalid.stage = "reconciled_completed".into();
    assert!(
        f.run(Action::Update {
            receipt: d.receipt.clone(),
            record: invalid.into()
        })
        .is_err()
    );
    assert_eq!(f.state(&d), json!({"acknowledged":false}));
}

#[test]
fn revocation_before_renew_commit_rolls_back_the_extension() {
    let f = Fixture::new();
    f.send(false);
    let d = f.claim();
    let calls = Cell::new(0);
    let result = receiver_api::execute(
        &f.db,
        &f.registry,
        "worker",
        f.request(Action::Renew {
            message_id: d.message.id.clone(),
            receipt: d.receipt.clone(),
            lease_seconds: 120,
        }),
        || {
            calls.set(calls.get() + 1);
            if calls.get() == 3 {
                Err(Error::Invalid("revoked"))
            } else {
                Ok(())
            }
        },
    );
    assert!(result.is_err());
    let until: i64 = Connection::open(&f.db)
        .unwrap()
        .query_row(
            "SELECT lease_until_ms FROM messages WHERE id=?1",
            [d.message.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(until, d.lease_until_ms);
}
