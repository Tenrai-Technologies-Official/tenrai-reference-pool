use super::*;
use crate::config::ATOMS_PER_TRAI as ATOMS;
use rusqlite::OptionalExtension;
use std::sync::{Arc, Mutex};

struct Daemon {
    archive: String,
    account: u32,
    chain: String,
    lose_ack: bool,
    supports_deferral: bool,
    supports_durable_deferral: bool,
    supports_compound_limit: bool,
    supports_payout_compound: bool,
    supports_smallest_first: bool,
    /// Compound answers name their transactions, which stay pending until a test settles them.
    track_ids: bool,
    tracked: Vec<(String, bool, u32)>,
    next_id: u64,
    targeted_per_call: usize,
    general_per_call: usize,
    preflight: Option<Preflight>,
    pending_sends: u64,
    outputs: u64,
    largest_output: Option<String>,
    targeted_compound_has_work: bool,
    compounds_open: Option<u64>,
    executable_compounds_open: Option<u64>,
    calls: Vec<Value>,
}

#[derive(Clone, Copy, Debug)]
enum Preflight {
    Valid(&'static str),
    LoseReply,
    RecoverReply,
    WrongArchive,
    WrongRpcId,
    SignedFields,
    UnsuccessfulHttp,
    UnknownReason,
}

async fn serving_archive(
    pool: &Path,
    journal: &Path,
) -> (Url, Arc<Mutex<Daemon>>, tokio::task::JoinHandle<()>) {
    let authority = Connection::open(journal).unwrap();
    authority
        .pragma_update(None, "synchronous", "FULL")
        .unwrap();
    authority.execute_batch("CREATE TABLE receipts(archive_id TEXT,account INTEGER,request_id TEXT,transaction_id TEXT,PRIMARY KEY(archive_id,account,request_id)); CREATE TABLE effects(request_id TEXT NOT NULL);").unwrap();
    drop(authority);
    let daemon = Arc::new(Mutex::new(Daemon {
        archive: "69".repeat(32),
        account: 0,
        chain: test_support::CHAIN.to_hex(),
        lose_ack: true,
        supports_deferral: false,
        supports_durable_deferral: false,
        supports_compound_limit: false,
        supports_payout_compound: false,
        supports_smallest_first: false,
        track_ids: false,
        tracked: Vec::new(),
        next_id: 0,
        targeted_per_call: 1,
        general_per_call: 1,
        preflight: None,
        pending_sends: 0,
        outputs: 9,
        largest_output: None,
        targeted_compound_has_work: true,
        compounds_open: Some(0),
        executable_compounds_open: None,
        calls: Vec::new(),
    }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let server_state = Arc::clone(&daemon);
    let pool = pool.to_owned();
    let journal = journal.to_owned();
    let task = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_rpc(&mut socket).await;
            let mut http_status = "200 OK";
            let mut response_id = request["id"].clone();
            let response = {
                let mut daemon = server_state.lock().unwrap();
                let result = match request["method"].as_str().unwrap() {
                    "status" => {
                        let mut status = json!({"network":"development","chain_id":daemon.chain,
                            "live":true,"outputs":daemon.outputs,"pending_sends":daemon.pending_sends,
                            "durable_request_ids":true,
                            "request_archive_id":daemon.archive,"account":daemon.account,
                            "send_many_preflight_deferral":daemon.supports_deferral,
                            "send_many_durable_preflight_deferral":daemon.supports_durable_deferral});
                        if let Some(open) = daemon.compounds_open {
                            status["pending_compounds"] = json!(open);
                        }
                        if let Some(open) = daemon.executable_compounds_open {
                            status["pending_executable_compounds"] = json!(open);
                        }
                        if daemon.supports_compound_limit {
                            status["compound_open_limit"] = json!(true);
                        }
                        if daemon.supports_payout_compound {
                            status["compound_for_payout"] = json!(true);
                        }
                        if daemon.supports_smallest_first {
                            status["compound_smallest_first"] = json!(true);
                        }
                        if daemon.track_ids {
                            status["pending_executable_compounds"] = json!(daemon.tracked.len());
                        }
                        Some(Ok(status))
                    }
                    "outputs" => {
                        let outputs = daemon
                            .largest_output
                            .iter()
                            .map(|amount| json!({"amount":amount}))
                            .collect::<Vec<_>>();
                        Some(Ok(json!({"snapshot_complete":true,"outputs":outputs})))
                    }
                    "compound" if daemon.track_ids => {
                        let targeted = request["params"]["payout_amount"].is_string();
                        let wanted = if targeted {
                            daemon.targeted_per_call
                        } else {
                            daemon.general_per_call
                        };
                        let room = request["params"]["max_open_transactions"]
                            .as_u64()
                            .map_or(usize::MAX, |limit| {
                                (limit as usize).saturating_sub(daemon.tracked.len())
                            });
                        let mut sent = Vec::new();
                        for _ in 0..wanted.min(room) {
                            daemon.next_id += 1;
                            let id = format!("{:096x}", daemon.next_id);
                            daemon.tracked.push((id.clone(), targeted, 0));
                            sent.push(json!({"transaction": id}));
                        }
                        Some(Ok(json!({"transactions": sent})))
                    }
                    "pending" => {
                        let pending = daemon
                            .tracked
                            .iter()
                            .map(|(id, _, _)| json!({"transaction": id}))
                            .collect::<Vec<_>>();
                        Some(Ok(json!({"pending": pending})))
                    }
                    "compound" => {
                        let targeted = request["params"]["payout_amount"].is_string();
                        if targeted && !daemon.targeted_compound_has_work {
                            Some(Ok(json!({"transactions":[]})))
                        } else {
                            if targeted {
                                daemon.executable_compounds_open = Some(1);
                            }
                            Some(Ok(json!({"transactions":[{}]})))
                        }
                    }
                    "send_many" => {
                        let parameters = &request["params"];
                        assert_eq!(parameters["dry_run"], false);
                        let request_id = parameters["request_id"].as_str().unwrap();
                        let durable = db::connect(&pool, false).unwrap();
                        let (attempted, archive, account, chain): (bool, String, u32, String) = durable.query_row(
                            "SELECT a.attempted,a.archive_id,a.account,a.chain_id FROM payout_attempts a JOIN payouts p ON p.id=a.payout_id WHERE p.request_id=?1",
                            [request_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                        ).unwrap();
                        assert!(
                            attempted,
                            "a committed attempt intent must be visible BEFORE the RPC POST"
                        );
                        assert_eq!(parameters["expected_request_archive_id"], archive);
                        assert_eq!(parameters["expected_account"], account);
                        assert_eq!(parameters["expected_chain_id"], chain);
                        if parameters["expected_request_archive_id"] != daemon.archive
                            || parameters["expected_account"] != daemon.account
                            || parameters["expected_chain_id"] != daemon.chain
                        {
                            Some(Err("request scope mismatch"))
                        } else if let Some(mode) = daemon.preflight.take() {
                            assert_eq!(parameters["allow_preflight_deferral"], true);
                            assert_eq!(
                                parameters["recovery_only"],
                                matches!(mode, Preflight::RecoverReply)
                            );
                            let mut result = json!({
                                "outcome":"deferred","reason":"node_sync","request_id":request_id,
                                "request_archive_id":daemon.archive,"account":daemon.account,"chain_id":daemon.chain,
                            });
                            let mut lose_reply = false;
                            match mode {
                                Preflight::Valid(reason) => result["reason"] = json!(reason),
                                Preflight::LoseReply => {
                                    daemon.preflight = Some(Preflight::RecoverReply);
                                    lose_reply = true;
                                }
                                Preflight::RecoverReply => {}
                                Preflight::WrongArchive => {
                                    result["request_archive_id"] = json!("70".repeat(32))
                                }
                                Preflight::WrongRpcId => response_id = json!(0),
                                Preflight::SignedFields => result["wire_hex"] = json!("00"),
                                Preflight::UnsuccessfulHttp => {
                                    http_status = "503 Service Unavailable"
                                }
                                Preflight::UnknownReason => result["reason"] = json!("unknown"),
                            }
                            (!lose_reply).then_some(Ok(result))
                        } else {
                            let mut authority = Connection::open(&journal).unwrap();
                            authority
                                .pragma_update(None, "synchronous", "FULL")
                                .unwrap();
                            let transaction = authority.transaction().unwrap();
                            let existing: Option<String> = transaction.query_row(
                                "SELECT transaction_id FROM receipts WHERE archive_id=?1 AND account=?2 AND request_id=?3",
                                params![daemon.archive, daemon.account, request_id], |row| row.get(0),
                            ).optional().unwrap();
                            if existing.is_none() && parameters["recovery_only"] == true {
                                Some(Err(
                                    "the original request is absent; retain its reservation",
                                ))
                            } else {
                                let duplicate = existing.is_some();
                                let tx = existing.unwrap_or_else(|| "ab".repeat(48));
                                if !duplicate {
                                    transaction
                                        .execute(
                                            "INSERT INTO receipts VALUES(?1,?2,?3,?4)",
                                            params![daemon.archive, daemon.account, request_id, tx],
                                        )
                                        .unwrap();
                                    transaction
                                        .execute("INSERT INTO effects VALUES(?1)", [request_id])
                                        .unwrap();
                                }
                                transaction.commit().unwrap();
                                if daemon.lose_ack {
                                    daemon.lose_ack = false;
                                    None // Close a real TCP connection after committing the monetary effect.
                                } else {
                                    let mut receipt = json!({
                                        "transaction":tx,"fee":"0.00000010",
                                        "valid_until":123,"duplicate":duplicate,
                                    });
                                    if duplicate {
                                        receipt["outcome"] = if daemon.supports_deferral {
                                            json!("pending")
                                        } else {
                                            json!("finalized")
                                        };
                                    }
                                    Some(Ok(receipt))
                                }
                            }
                        }
                    }
                    method => panic!("unexpected fixture RPC {method}"),
                };
                daemon.calls.push(request.clone());
                result.map(|result| match result {
                    Ok(result) => json!({"jsonrpc":"2.0","id":response_id,"result":result}),
                    Err(message) => json!({"jsonrpc":"2.0","id":response_id,"error":{"code":-32002,"message":message}}),
                })
            };
            if let Some(document) = response {
                let bytes = reply(http_status, &serde_json::to_vec(&document).unwrap());
                socket.write_all(&bytes).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        }
    });
    (base, daemon, task)
}

fn sends(daemon: &Arc<Mutex<Daemon>>) -> Vec<Value> {
    daemon
        .lock()
        .unwrap()
        .calls
        .iter()
        .filter(|call| call["method"] == "send_many")
        .map(|call| call["params"].clone())
        .collect()
}

fn effects(journal: &Path) -> i64 {
    Connection::open(journal)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM effects", [], |row| row.get(0))
        .unwrap()
}

#[tokio::test]
async fn a_parked_payout_reserves_its_balance_but_admits_an_independent_payment() {
    let path = test_support::temp_path("pool-independent-payout").with_extension("sqlite");
    let journal = test_support::temp_path("daemon-independent-payout").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    daemon.lock().unwrap().supports_durable_deferral = true;
    let (payouts, thread) = service(&path, base, true).await;
    let old = payouts
        .reader
        .read(read::open_payouts)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let old_items = vec![(test_support::address(2), RESERVED)];
    assert_eq!(
        payouts
            .send(old.id, &old.request_id, &old_items, &[1])
            .await,
        Sending::Unknown
    );
    assert_eq!(effects(&journal), 1);
    assert_reserved(&payouts, old.id, &old.request_id).await;
    payouts.writer.send(Op::Miner {
        id: 2,
        address: test_support::address(3),
        at: 1,
    });
    payouts.writer.flush().await;
    let connection = db::connect(&path, false).unwrap();
    connection
        .execute(
            "INSERT INTO balances(miner_id,unpaid,pending,paid,earned) VALUES(2,100,0,0,100)",
            [],
        )
        .unwrap();
    assert_eq!(read::payable(&connection, ANY, 10).unwrap().len(), 1);
    drop(connection);

    let (scope, _, _) = payouts
        .wallet
        .payment_scope(payouts.network, payouts.chain_id)
        .await
        .unwrap();
    let mut admission = read::PayoutAdmission {
        scope,
        before: 1,
        allow_parked: true,
        available: RESERVED + 11 + 100 + 10,
        policy: read::PayoutPolicy {
            fee: "minimum".into(),
            maximum_fee: 10,
            subtract_fee: false,
        },
    };
    let create = |admission: read::PayoutAdmission| {
        let writer = payouts.writer.clone();
        async move {
            writer
                .call(|done| Op::PayoutCreate {
                    request_prefix: "public-test-independent-".into(),
                    items: vec![(2, 100)],
                    admission: Some(admission),
                    at: 2,
                    done,
                })
                .await
        }
    };
    assert!(create(admission.clone()).await.is_err());
    let connection = db::connect(&path, false).unwrap();
    connection.execute(
        "INSERT INTO payout_policies(payout_id,fee,maximum_fee,subtract_fee) VALUES(?1,'minimum',11,0)",
        [old.id],
    ).unwrap();
    drop(connection);
    admission.available -= 1;
    assert!(create(admission.clone()).await.is_err());
    admission.available += 1;
    let mut foreign_scope = admission.clone();
    foreign_scope.scope.archive_id = "12".repeat(32);
    assert!(create(foreign_scope).await.is_err());
    let mut legacy_daemon = admission.clone();
    legacy_daemon.allow_parked = false;
    assert!(create(legacy_daemon).await.is_err());
    let (id, request_id) = create(admission.clone()).await.unwrap();
    assert!(create(admission).await.is_err());

    let items = vec![(test_support::address(3), 100)];
    assert_eq!(
        payouts.send(id, &request_id, &items, &[2]).await,
        Sending::Sent
    );
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(rows[0].request_id, old.request_id);
    assert_eq!(rows[0].status, PayoutStatus::Prepared);
    assert_eq!(rows[0].items, old.items);
    assert_eq!(rows[1].request_id, request_id);
    assert_eq!(rows[1].status, PayoutStatus::Sent);
    let outgoing = sends(&daemon);
    assert_eq!(outgoing.len(), 2);
    assert_eq!(outgoing[1]["request_id"], request_id);
    assert_eq!(outgoing[1]["recovery_only"], false);
    assert_eq!(outgoing[1]["max_fee"], "0.00000010");
    assert_eq!(effects(&journal), 2);
    drop(payouts);
    thread.join().unwrap();
    server.abort();
}

#[tokio::test]
async fn lost_preflight_reply_can_recover_the_same_reserved_payout_after_reopen() {
    let path = test_support::temp_path("pool-lost-deferral").with_extension("sqlite");
    let journal = test_support::temp_path("daemon-lost-deferral").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    {
        let mut state = daemon.lock().unwrap();
        state.supports_deferral = true;
        state.supports_durable_deferral = true;
        state.preflight = Some(Preflight::LoseReply);
        state.lose_ack = false;
    }
    let (payouts, writer) = service(&path, base.clone(), true).await;
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    let (id, request_id) = (rows[0].id, rows[0].request_id.clone());
    let recipients = [(test_support::address(2), RESERVED)];
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_reserved(&payouts, id, &request_id).await;
    assert_eq!(effects(&journal), 0);
    drop(payouts);
    writer.join().unwrap();

    let (payouts, writer) = service(&path, base, false).await;
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_reserved(&payouts, id, &request_id).await;
    assert_eq!(effects(&journal), 0);
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Sent
    );
    assert_eq!(effects(&journal), 1);
    let mut calls = sends(&daemon);
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0]["recovery_only"], false);
    assert_eq!(calls[1]["recovery_only"], true);
    assert_eq!(calls[2]["recovery_only"], false);
    assert!(
        calls
            .iter()
            .all(|call| call["allow_preflight_deferral"] == true)
    );
    for call in &mut calls {
        call.as_object_mut().unwrap().remove("recovery_only");
    }
    assert_eq!(calls[0], calls[1]);
    assert_eq!(calls[0], calls[2]);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
}

#[tokio::test]
async fn scoped_deferral_retries_once_after_reopen_and_adopts_an_active_receipt() {
    assert_safe_deferral_retry("node_sync").await;
}

#[tokio::test]
async fn compaction_deferral_keeps_the_reservation_and_retries_the_original() {
    assert_safe_deferral_retry("compound_needed").await;
}

#[tokio::test]
async fn compound_throttle_counts_executable_transactions_with_legacy_fallback() {
    let path = test_support::temp_path("pool-compound-limit").with_extension("sqlite");
    let journal = test_support::temp_path("daemon-compound-limit").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    let (payouts, writer) = service(&path, base, false).await;

    for (sends, compounds, executable, supports_limit, starts_wave) in [
        (2, Some(2), Some(1), true, false),
        (2, Some(2), Some(0), true, true),
        (2, Some(1), None, false, false),
        (2, Some(0), None, false, true),
        (1, None, None, false, false),
        (0, None, None, false, true),
    ] {
        {
            let mut state = daemon.lock().unwrap();
            state.pending_sends = sends;
            state.compounds_open = compounds;
            state.executable_compounds_open = executable;
            state.supports_compound_limit = supports_limit;
            state.calls.clear();
        }
        payouts.compound(false).await;
        let state = daemon.lock().unwrap();
        let expected = if starts_wave {
            vec!["status", "compound"]
        } else {
            vec!["status"]
        };
        let methods: Vec<_> = state
            .calls
            .iter()
            .map(|call| call["method"].as_str().unwrap())
            .collect();
        assert_eq!(methods, expected);
        if starts_wave {
            let parameters = &state.calls[1]["params"];
            assert_eq!(
                parameters.get("max_open_transactions"),
                supports_limit.then(|| json!(1)).as_ref()
            );
        }
    }

    assert_eq!(effects(&journal), 0);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
}

async fn assert_safe_deferral_retry(reason: &'static str) {
    let path = test_support::temp_path("pool-deferred").with_extension("sqlite");
    let journal = test_support::temp_path("daemon-deferred").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    {
        let mut state = daemon.lock().unwrap();
        state.supports_deferral = true;
        state.supports_compound_limit = true;
        state.supports_payout_compound = true;
        state.preflight = Some(Preflight::Valid(reason));
        state.pending_sends = 1;
        state.compounds_open = Some(1);
    }
    let (mut payouts, writer) = service(&path, base.clone(), true).await;
    payouts.settings.compound_above = 64;
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    let (id, request_id) = (rows[0].id, rows[0].request_id.clone());
    let recipients = [(test_support::address(2), RESERVED)];
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(effects(&journal), 0);
    assert_reserved(&payouts, id, &request_id).await;
    payouts.compound(false).await;
    assert!(
        !daemon
            .lock()
            .unwrap()
            .calls
            .iter()
            .any(|call| call["method"] == "compound")
    );
    daemon.lock().unwrap().compounds_open = Some(0);
    payouts.compound(false).await;
    payouts.compound(false).await;
    let compounds = daemon
        .lock()
        .unwrap()
        .calls
        .iter()
        .filter(|call| call["method"] == "compound")
        .count();
    assert_eq!(compounds, usize::from(reason == "compound_needed"));
    if reason == "compound_needed" {
        let state = daemon.lock().unwrap();
        let call = state
            .calls
            .iter()
            .find(|call| call["method"] == "compound")
            .unwrap();
        assert_eq!(
            call["params"]["payout_amount"],
            format_trai(RESERVED + FEE_RESERVE)
        );
        assert_eq!(call["params"]["max_open_transactions"], 1);
    }
    drop(payouts);
    writer.join().unwrap();

    let (payouts, writer) = service(&path, base, false).await;
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(effects(&journal), 1);
    assert_reserved(&payouts, id, &request_id).await;
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Sent
    );
    assert_eq!(effects(&journal), 1);
    let calls = sends(&daemon);
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0], calls[1]);
    assert_eq!(calls[0]["recovery_only"], false);
    assert_eq!(calls[0]["allow_preflight_deferral"], true);
    assert_eq!(calls[2]["recovery_only"], true);
    assert!(calls[2].get("allow_preflight_deferral").is_none());
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(rows[0].status, PayoutStatus::Sent);
    assert_eq!(rows[0].transaction_id.as_ref().unwrap(), &"ab".repeat(48));
    drop(payouts);
    writer.join().unwrap();
    server.abort();
}

#[tokio::test]
async fn invalid_preflight_responses_keep_the_attempt_recovery_only() {
    for mode in [
        Preflight::WrongArchive,
        Preflight::WrongRpcId,
        Preflight::SignedFields,
        Preflight::UnsuccessfulHttp,
        Preflight::UnknownReason,
    ] {
        let path = test_support::temp_path("pool-invalid-deferral").with_extension("sqlite");
        let journal = test_support::temp_path("daemon-invalid-deferral").with_extension("sqlite");
        let (base, daemon, server) = serving_archive(&path, &journal).await;
        {
            let mut state = daemon.lock().unwrap();
            state.supports_deferral = true;
            state.preflight = Some(mode);
        }
        let (payouts, writer) = service(&path, base, true).await;
        let rows = payouts.reader.read(read::open_payouts).await.unwrap();
        let (id, request_id) = (rows[0].id, rows[0].request_id.clone());
        let recipients = [(test_support::address(2), RESERVED)];
        for _ in 0..2 {
            assert_eq!(
                payouts.send(id, &request_id, &recipients, &[1]).await,
                Sending::Unknown,
                "{mode:?}"
            );
        }
        assert_eq!(effects(&journal), 0);
        assert_reserved(&payouts, id, &request_id).await;
        let calls = sends(&daemon);
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["recovery_only"], false);
        assert_eq!(calls[1]["recovery_only"], true);
        assert!(calls[1].get("allow_preflight_deferral").is_none());
        drop(payouts);
        writer.join().unwrap();
        server.abort();
    }
}

#[tokio::test]
async fn archive_swap_and_same_id_rollback_never_replace_a_lost_ack_payout_after_reopen() {
    let path = test_support::temp_path("archive-bound-pool").with_extension("sqlite");
    let journal = test_support::temp_path("archive-bound-daemon").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    let (payouts, writer) = service(&path, base.clone(), true).await;
    let original = payouts.reader.read(read::open_payouts).await.unwrap();
    let id = original[0].id;
    let request_id = original[0].request_id.clone();
    let recipients = [(test_support::address(2), RESERVED)];
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(effects(&journal), 1);
    assert_eq!(sends(&daemon).len(), 1);
    assert_eq!(sends(&daemon)[0]["recovery_only"], false);
    assert_reserved(&payouts, id, &request_id).await;
    drop(payouts);
    writer.join().unwrap();
    let (payouts, writer) = service(&path, base.clone(), false).await;
    // Both backends truthfully advertise permanent IDs; the new empty journal is foreign.
    daemon.lock().unwrap().archive = "70".repeat(32);
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(
        sends(&daemon).len(),
        1,
        "no POST may cross a persisted archive binding"
    );
    daemon.lock().unwrap().archive = "69".repeat(32);
    daemon.lock().unwrap().account = 1;
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(sends(&daemon).len(), 1);
    daemon.lock().unwrap().account = 0;
    daemon.lock().unwrap().chain = "71".repeat(48);
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(sends(&daemon).len(), 1);
    daemon.lock().unwrap().chain = test_support::CHAIN.to_hex();
    // Restore the same archive ID to a point before this request; effects is the independent oracle.
    Connection::open(&journal)
        .unwrap()
        .execute("DELETE FROM receipts", [])
        .unwrap();
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(effects(&journal), 1);
    let attempted = sends(&daemon);
    assert_eq!(attempted.len(), 2);
    assert_eq!(attempted[1]["recovery_only"], true);
    let mut first = attempted[0].clone();
    let mut retry = attempted[1].clone();
    first.as_object_mut().unwrap().remove("recovery_only");
    retry.as_object_mut().unwrap().remove("recovery_only");
    assert_eq!(
        first, retry,
        "only the recovery mode changes; scope, RID and payment stay immutable"
    );
    assert_reserved(&payouts, id, &request_id).await;
    drop(payouts);
    writer.join().unwrap();
    let (payouts, writer) = service(&path, base, false).await;
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(effects(&journal), 1);
    assert_reserved(&payouts, id, &request_id).await;
    // Restoring the real original receipt permits recovery, never a second effect.
    Connection::open(&journal)
        .unwrap()
        .execute(
            "INSERT INTO receipts VALUES(?1,0,?2,?3)",
            params!["69".repeat(32), request_id, "ab".repeat(48)],
        )
        .unwrap();
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Sent
    );
    assert_eq!(effects(&journal), 1);
    assert!(
        sends(&daemon)
            .iter()
            .skip(1)
            .all(|params| params["recovery_only"] == true)
    );
    let open = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].request_id, request_id);
    assert_eq!(open[0].status, PayoutStatus::Sent);
    let balance = payouts
        .reader
        .read(|connection| read::balance(connection, 1))
        .await
        .unwrap();
    assert_eq!(
        (
            balance.unpaid,
            balance.pending,
            balance.paid,
            balance.earned
        ),
        (0, RESERVED, 0, u128::from(RESERVED))
    );
    drop(payouts);
    writer.join().unwrap();
    server.abort();
}

#[tokio::test]
async fn six_recipient_payout_recovers_the_exact_first_send_after_reopen() {
    let path = test_support::temp_path("ordered-pool").with_extension("sqlite");
    let journal = test_support::temp_path("ordered-daemon").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    let (payouts, writer) = service(&path, base.clone(), false).await;
    let balances = [(2, 300), (3, 700), (4, 600), (5, 600), (6, 800), (7, 400)];
    for (miner, _) in balances {
        payouts.writer.send(Op::Miner {
            id: miner,
            address: test_support::address(miner as u8),
            at: 1,
        });
    }
    payouts.writer.flush().await;
    let connection = db::connect(&path, false).unwrap();
    for (miner, amount) in balances {
        connection
            .execute(
                "INSERT INTO balances(miner_id,unpaid,pending,paid,earned) VALUES(?1,?2,0,0,?2)",
                params![miner, amount],
            )
            .unwrap();
    }
    drop(connection);
    let payable = payouts
        .reader
        .read(|connection| read::payable(connection, ANY, 6))
        .await
        .unwrap();
    let items = fit(&payable, 3200, ANY);
    let entries: Vec<_> = items
        .iter()
        .map(|(miner, _, amount)| (*miner, *amount))
        .collect();
    assert_eq!(
        entries,
        [(6, 800), (3, 700), (4, 600), (5, 600), (7, 400), (2, 100)]
    );
    let (id, request_id) = payouts
        .writer
        .call(|done| Op::PayoutCreate {
            request_prefix: payouts.request_prefix.clone(),
            items: entries,
            admission: None,
            at: 1,
            done,
        })
        .await
        .unwrap();
    let recipients: Vec<_> = items
        .iter()
        .map(|(_, address, amount)| (address.clone(), *amount))
        .collect();
    let miners: Vec<_> = items.iter().map(|(miner, _, _)| *miner).collect();
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &miners).await,
        Sending::Unknown
    );
    assert_eq!(effects(&journal), 1);
    drop(payouts);
    writer.join().unwrap();

    let (payouts, writer) = service(&path, base, false).await;
    assert_eq!(payouts.settle().await.unwrap(), 0);
    let mut calls = sends(&daemon);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["recovery_only"], false);
    assert_eq!(calls[1]["recovery_only"], true);
    for call in &mut calls {
        call.as_object_mut().unwrap().remove("recovery_only");
    }
    assert_eq!(calls[0], calls[1]);
    assert_eq!(effects(&journal), 1);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
}

#[tokio::test]
async fn crash_after_intent_before_post_and_unbound_old_rows_remain_reserved_without_new_payments()
{
    let path = test_support::temp_path("intent-before-post").with_extension("sqlite");
    let journal = test_support::temp_path("intent-empty-daemon").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    let (payouts, writer) = service(&path, base.clone(), true).await;
    let original = payouts.reader.read(read::open_payouts).await.unwrap();
    let (id, request_id) = (original[0].id, original[0].request_id.clone());
    let (scope, _, _) = payouts
        .wallet
        .payment_scope(payouts.network, payouts.chain_id)
        .await
        .unwrap();
    assert!(
        !payouts
            .writer
            .call(|done| Op::PayoutAttempt {
                id,
                request_id: request_id.clone(),
                scope,
                done,
            })
            .await
            .unwrap()
    );
    assert!(sends(&daemon).is_empty());
    drop(payouts);
    writer.join().unwrap();
    let (payouts, writer) = service(&path, base.clone(), false).await;
    let recipients = [(test_support::address(2), RESERVED)];
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(
        effects(&journal),
        0,
        "a missing recovery cannot plan an initial payment"
    );
    assert_eq!(sends(&daemon).len(), 1);
    assert_eq!(sends(&daemon)[0]["recovery_only"], true);
    assert_reserved(&payouts, id, &request_id).await;
    // A pre-upgrade Prepared row has no marker. It cannot be silently attached to any new archive.
    db::connect(&path, false)
        .unwrap()
        .execute("DELETE FROM payout_attempts WHERE payout_id=?1", [id])
        .unwrap();
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(sends(&daemon).len(), 1);
    assert_eq!(effects(&journal), 0);
    assert_reserved(&payouts, id, &request_id).await;
    drop(payouts);
    writer.join().unwrap();
    let (payouts, writer) = service(&path, base, false).await;
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert_eq!(sends(&daemon).len(), 1);
    assert_reserved(&payouts, id, &request_id).await;
    drop(payouts);
    writer.join().unwrap();
    server.abort();
}

#[tokio::test]
async fn failed_intent_commit_never_posts_and_a_real_success_persists_before_the_first_post() {
    let path = test_support::temp_path("intent-commit-failure").with_extension("sqlite");
    let journal = test_support::temp_path("intent-commit-daemon").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    daemon.lock().unwrap().lose_ack = false;
    let (payouts, writer) = service(&path, base, true).await;
    let original = payouts.reader.read(read::open_payouts).await.unwrap();
    let (id, request_id) = (original[0].id, original[0].request_id.clone());
    db::connect(&path, false).unwrap().execute_batch(
        "CREATE TRIGGER fail_attempt BEFORE UPDATE ON payout_attempts BEGIN SELECT RAISE(ABORT,'controlled durable intent failure'); END;"
    ).unwrap();
    let recipients = [(test_support::address(2), RESERVED)];
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert!(sends(&daemon).is_empty());
    assert_eq!(effects(&journal), 0);
    assert_reserved(&payouts, id, &request_id).await;
    let attempted: bool = payouts
        .reader
        .read(move |connection| {
            connection.query_row(
                "SELECT attempted FROM payout_attempts WHERE payout_id=?1",
                [id],
                |row| row.get(0),
            )
        })
        .await
        .unwrap();
    assert!(!attempted);
    db::connect(&path, false)
        .unwrap()
        .execute_batch("DROP TRIGGER fail_attempt")
        .unwrap();
    // RAISE(IGNORE) is not an SQL error: it returns Ok(0). An acknowledged intent
    // still requires exactly one changed row before a POST can be authorized.
    db::connect(&path, false).unwrap().execute_batch(
        "CREATE TRIGGER ignore_attempt BEFORE UPDATE ON payout_attempts BEGIN SELECT RAISE(IGNORE); END;"
    ).unwrap();
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Unknown
    );
    assert!(sends(&daemon).is_empty());
    assert_eq!(effects(&journal), 0);
    assert_reserved(&payouts, id, &request_id).await;
    let attempted: bool = payouts
        .reader
        .read(move |connection| {
            connection.query_row(
                "SELECT attempted FROM payout_attempts WHERE payout_id=?1",
                [id],
                |row| row.get(0),
            )
        })
        .await
        .unwrap();
    assert!(!attempted);
    db::connect(&path, false)
        .unwrap()
        .execute_batch("DROP TRIGGER ignore_attempt")
        .unwrap();
    assert_eq!(
        payouts.send(id, &request_id, &recipients, &[1]).await,
        Sending::Sent
    );
    assert_eq!(effects(&journal), 1);
    assert_eq!(sends(&daemon).len(), 1);
    assert_eq!(sends(&daemon)[0]["recovery_only"], false);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
}

#[tokio::test]
async fn overflowing_or_unstorable_recipient_totals_cannot_post_or_mark_attempted() {
    let path = test_support::temp_path("payout-total-overflow").with_extension("sqlite");
    let journal = test_support::temp_path("payout-total-daemon").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    daemon.lock().unwrap().lose_ack = false;
    let (payouts, writer) = service(&path, base, true).await;
    let original = payouts.reader.read(read::open_payouts).await.unwrap();
    let (id, request_id) = (original[0].id, original[0].request_id.clone());
    for amounts in [vec![u64::MAX, 1], vec![i64::MAX as u64 + 1]] {
        let recipients: Vec<_> = amounts
            .into_iter()
            .map(|amount| (test_support::address(2), amount))
            .collect();
        assert_eq!(
            payouts.send(id, &request_id, &recipients, &[1]).await,
            Sending::Unknown
        );
        assert!(
            daemon.lock().unwrap().calls.is_empty(),
            "invalid total is refused before status or intent"
        );
        assert_eq!(effects(&journal), 0);
        assert_reserved(&payouts, id, &request_id).await;
        let attempted: bool = payouts
            .reader
            .read(move |connection| {
                connection.query_row(
                    "SELECT attempted FROM payout_attempts WHERE payout_id=?1",
                    [id],
                    |row| row.get(0),
                )
            })
            .await
            .unwrap();
        assert!(!attempted);
    }
    assert_eq!(
        payouts
            .send(
                id,
                &request_id,
                &[(test_support::address(2), RESERVED)],
                &[1]
            )
            .await,
        Sending::Sent
    );
    assert_eq!(effects(&journal), 1);
    assert_eq!(sends(&daemon).len(), 1);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
}

#[tokio::test]
async fn large_payouts_get_largest_input_merges_even_when_the_wallet_is_crowded() {
    let path = test_support::temp_path("crowded-payout-goal").with_extension("sqlite");
    let journal = test_support::temp_path("crowded-payout-journal").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    {
        let mut state = daemon.lock().unwrap();
        state.supports_compound_limit = true;
        state.supports_payout_compound = true;
        state.outputs = 5_550_000;
        state.executable_compounds_open = Some(10);
    }
    let (mut payouts, writer) = service(&path, base, false).await;
    payouts.settings.compound_above = 1_000;
    payouts.settings.compound_open = 128;
    let payable = test_support::address(2);
    let scope = RequestScope {
        archive_id: "69".repeat(32),
        account: 0,
        chain_id: test_support::CHAIN.to_hex(),
    };
    payouts.remember_liquidity_goal(
        [
            (payable.as_str(), 400_000 * ATOMS),
            (payouts.pool_address.as_str(), 72_000 * ATOMS),
            ("invalid-address", 65_000 * ATOMS),
            (payable.as_str(), 62_000 * ATOMS),
            (payable.as_str(), 48_000 * ATOMS),
        ]
        .into_iter(),
        8,
        304_000 * ATOMS,
        Some(1_096 * ATOMS),
        &scope,
    );
    payouts.compound(false).await;
    {
        let mut state = daemon.lock().unwrap();
        assert_eq!(state.calls.len(), 1);
        assert_eq!(state.calls[0]["method"], "status");
        state.executable_compounds_open = Some(0);
    }
    payouts.compound(false).await;
    payouts.compound(false).await;
    {
        let mut state = daemon.lock().unwrap();
        let compounds = state
            .calls
            .iter()
            .filter(|call| call["method"] == "compound")
            .collect::<Vec<_>>();
        assert_eq!(compounds.len(), 1);
        assert_eq!(
            compounds[0]["params"]["payout_amount"],
            format_trai(62_000 * ATOMS + FEE_RESERVE)
        );
        assert_eq!(compounds[0]["params"]["max_open_transactions"], 128);
        assert!(
            state
                .calls
                .iter()
                .any(|call| call["method"] == "outputs" && call["params"]["largest"] == 8)
        );
        state.executable_compounds_open = Some(0);
        state.largest_output = Some(format_trai(62_000 * ATOMS + FEE_RESERVE));
        state.calls.clear();
    }
    payouts.compound(false).await;
    {
        let mut state = daemon.lock().unwrap();
        assert_eq!(state.calls.len(), 2);
        assert_eq!(state.calls[1]["method"], "outputs");
        state.largest_output = None;
        state.targeted_compound_has_work = false;
        state.calls.clear();
    }
    payouts.compound(false).await;
    {
        let state = daemon.lock().unwrap();
        let compounds = state
            .calls
            .iter()
            .filter(|call| call["method"] == "compound")
            .collect::<Vec<_>>();
        assert_eq!(compounds.len(), 2);
        assert!(compounds[0]["params"]["payout_amount"].is_string());
        assert!(compounds[1]["params"].get("payout_amount").is_none());
        assert_eq!(compounds[1]["params"]["max_open_transactions"], 128);
    }
    assert!(payouts.unresolved.lock().unwrap().liquidity_goal.is_none());
    payouts.remember_liquidity_goal(
        [(payable.as_str(), 62_000 * ATOMS)].into_iter(),
        8,
        304_000 * ATOMS,
        Some(1_096 * ATOMS),
        &scope,
    );
    {
        let mut state = daemon.lock().unwrap();
        state.archive = "70".repeat(32);
        state.targeted_compound_has_work = true;
        state.calls.clear();
    }
    payouts.compound(false).await;
    {
        let state = daemon.lock().unwrap();
        let compounds = state
            .calls
            .iter()
            .filter(|call| call["method"] == "compound")
            .collect::<Vec<_>>();
        assert_eq!(compounds.len(), 1);
        assert!(compounds[0]["params"].get("payout_amount").is_none());
        assert!(state.calls.iter().all(|call| call["method"] != "outputs"));
    }
    assert!(payouts.unresolved.lock().unwrap().liquidity_goal.is_none());
    assert!(
        payouts
            .reader
            .read(read::open_payouts)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(effects(&journal), 0);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn a_payout_waiting_for_recovery_does_not_hold_back_compounding() {
    let path = test_support::temp_path("recovery-compound").with_extension("sqlite");
    let journal = test_support::temp_path("recovery-compound-daemon").with_extension("sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    {
        let mut state = daemon.lock().unwrap();
        state.supports_compound_limit = true;
        state.supports_payout_compound = true;
        state.outputs = 5_000;
    }
    let (payouts, writer) = service(&path, base.clone(), true).await;
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    let (id, request_id) = (rows[0].id, rows[0].request_id.clone());
    let (scope, _, _) = payouts
        .wallet
        .payment_scope(payouts.network, payouts.chain_id)
        .await
        .unwrap();
    assert!(
        !payouts
            .writer
            .call(|done| Op::PayoutAttempt {
                id,
                request_id: request_id.clone(),
                scope,
                done,
            })
            .await
            .unwrap()
    );
    drop(payouts);
    writer.join().unwrap();
    // Restarted between the attempt and the post: the daemon never saw the request.
    let (mut payouts, writer) = service(&path, base, false).await;
    payouts.settings.compound_above = 64;
    let recipients = [(test_support::address(2), RESERVED)];
    for _ in 0..2 {
        assert_eq!(
            payouts.send(id, &request_id, &recipients, &[1]).await,
            Sending::Unknown
        );
    }
    payouts.compound(false).await;
    let compounds = daemon
        .lock()
        .unwrap()
        .calls
        .iter()
        .filter(|call| call["method"] == "compound")
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(compounds.len(), 1);
    assert!(compounds[0]["params"].get("payout_amount").is_none());
    assert_reserved(&payouts, id, &request_id).await;
    assert_eq!(effects(&journal), 0);
    assert!(
        sends(&daemon)
            .iter()
            .all(|call| call["recovery_only"] == true)
    );
    drop(payouts);
    writer.join().unwrap();
    server.abort();
    let _ = server.await;
}

/// A pool with a crowded wallet whose daemon merges the smallest outputs first, ten compounds open.
async fn crowded_smallest_first(
    label: &str,
) -> (
    Payouts,
    std::thread::JoinHandle<()>,
    Arc<Mutex<Daemon>>,
    tokio::task::JoinHandle<()>,
    std::path::PathBuf,
) {
    let path = test_support::temp_path(label).with_extension("sqlite");
    let journal = test_support::temp_path(label).with_extension("journal.sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    {
        let mut state = daemon.lock().unwrap();
        state.supports_compound_limit = true;
        state.supports_payout_compound = true;
        state.supports_smallest_first = true;
        state.outputs = 5_550_000;
        state.executable_compounds_open = Some(10);
    }
    let (mut payouts, writer) = service(&path, base, false).await;
    payouts.settings.compound_above = 1_000;
    payouts.settings.compound_open = 128;
    (payouts, writer, daemon, server, journal)
}

fn compound_calls(daemon: &Mutex<Daemon>) -> Vec<Value> {
    daemon
        .lock()
        .unwrap()
        .calls
        .iter()
        .filter(|call| call["method"] == "compound")
        .cloned()
        .collect()
}

#[tokio::test]
async fn a_crowded_wallet_merges_its_smallest_outputs_beside_an_open_payout_wave() {
    let (payouts, writer, daemon, server, journal) =
        crowded_smallest_first("smallest-beside-goal").await;
    let wave_id = "21".repeat(48);
    {
        let mut state = daemon.lock().unwrap();
        state.track_ids = true;
        state.tracked.push((wave_id.clone(), true, 0));
    }
    payouts.unresolved.lock().unwrap().goal_wave.insert(wave_id);
    let scope = RequestScope {
        archive_id: "69".repeat(32),
        account: 0,
        chain_id: test_support::CHAIN.to_hex(),
    };
    let payable = test_support::address(2);
    payouts.remember_liquidity_goal(
        [(payable.as_str(), 62_000 * ATOMS)].into_iter(),
        8,
        304_000 * ATOMS,
        Some(1_096 * ATOMS),
        &scope,
    );
    payouts.compound(false).await;
    let compounds = compound_calls(&daemon);
    assert_eq!(
        compounds.len(),
        1,
        "an open payout wave no longer holds back merging"
    );
    assert_eq!(compounds[0]["params"]["smallest_first"], true);
    assert!(compounds[0]["params"].get("payout_amount").is_none());
    assert_eq!(compounds[0]["params"]["max_open_transactions"], 64);
    assert!(
        payouts.unresolved.lock().unwrap().liquidity_goal.is_some(),
        "the payout goal still waits for its own wave"
    );
    {
        let mut state = daemon.lock().unwrap();
        state
            .tracked
            .extend((0..127).map(|id| (format!("{id:096x}"), false, 0)));
        state.calls.clear();
    }
    payouts.compound(false).await;
    assert!(
        compound_calls(&daemon).is_empty(),
        "nothing more at the open limit"
    );
    assert_eq!(effects(&journal), 0);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn payouts_short_of_large_outputs_merge_the_largest_first_even_when_crowded() {
    let (payouts, writer, daemon, server, journal) =
        crowded_smallest_first("largest-when-short").await;
    daemon.lock().unwrap().executable_compounds_open = Some(0);
    payouts.unresolved.lock().unwrap().compound_requested = true;
    payouts.compound(false).await;
    let compounds = compound_calls(&daemon);
    assert_eq!(compounds.len(), 1);
    assert!(compounds[0]["params"].get("smallest_first").is_none());
    assert!(compounds[0]["params"].get("payout_amount").is_none());
    daemon.lock().unwrap().calls.clear();
    payouts.compound(false).await;
    let compounds = compound_calls(&daemon);
    assert_eq!(
        compounds.len(),
        1,
        "without a shortfall the crowded wallet merges its smallest"
    );
    assert_eq!(compounds[0]["params"]["smallest_first"], true);
    assert_eq!(effects(&journal), 0);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn a_wallet_below_the_compound_threshold_merges_nothing() {
    let (payouts, writer, daemon, server, journal) =
        crowded_smallest_first("smallest-quiet-wallet").await;
    {
        let mut state = daemon.lock().unwrap();
        state.outputs = 1_000;
        state.executable_compounds_open = Some(0);
    }
    payouts.compound(false).await;
    assert!(compound_calls(&daemon).is_empty());
    assert_eq!(effects(&journal), 0);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn a_single_available_compound_slot_can_merge_small_inputs() {
    let (mut payouts, writer, daemon, server, journal) =
        crowded_smallest_first("smallest-single-slot").await;
    payouts.settings.compound_open = 1;
    daemon.lock().unwrap().executable_compounds_open = Some(0);
    payouts.compound(false).await;
    let compounds = compound_calls(&daemon);
    assert_eq!(compounds.len(), 1);
    assert_eq!(compounds[0]["params"]["smallest_first"], true);
    assert_eq!(compounds[0]["params"]["max_open_transactions"], 1);
    assert_eq!(effects(&journal), 0);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn payout_waves_keep_their_turn_while_merging_never_lets_the_open_count_fall_to_zero() {
    let (payouts, writer, daemon, server, journal) =
        crowded_smallest_first("goal-under-merging").await;
    {
        let mut state = daemon.lock().unwrap();
        state.track_ids = true;
        state.executable_compounds_open = None;
        state.targeted_per_call = 8;
        state.general_per_call = 64;
    }
    let scope = RequestScope {
        archive_id: "69".repeat(32),
        account: 0,
        chain_id: test_support::CHAIN.to_hex(),
    };
    let payable = test_support::address(2);
    payouts.remember_liquidity_goal(
        [(payable.as_str(), 62_000 * ATOMS)].into_iter(),
        8,
        304_000 * ATOMS,
        Some(1_096 * ATOMS),
        &scope,
    );
    for _ in 0..40 {
        payouts.compound(false).await;
        let mut state = daemon.lock().unwrap();
        assert!(
            state.tracked.len() <= 128,
            "never more than --compound-open"
        );
        assert!(
            state.tracked.iter().any(|(_, targeted, _)| !targeted),
            "merging keeps compounds open in every round"
        );
        // Payout waves settle after two rounds, merges after five.
        for entry in &mut state.tracked {
            entry.2 += 1;
        }
        state
            .tracked
            .retain(|(_, targeted, age)| *age < if *targeted { 2 } else { 5 });
    }
    let compounds = compound_calls(&daemon);
    let waves = compounds
        .iter()
        .filter(|call| call["params"]["payout_amount"].is_string())
        .count();
    assert!(waves >= 12, "{waves} waves toward the payout in 40 rounds");
    assert!(compounds.iter().all(|call| {
        call["params"]["payout_amount"].is_string()
            || call["params"]["max_open_transactions"] == 128 - 64
    }));
    assert!(payouts.unresolved.lock().unwrap().liquidity_goal.is_some());
    assert_eq!(effects(&journal), 0);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn merging_leaves_the_largest_outputs_to_what_miners_are_owed() {
    let path = test_support::temp_path("merge-reserve").with_extension("sqlite");
    let journal = test_support::temp_path("merge-reserve").with_extension("journal.sqlite");
    let (base, daemon, server) = serving_archive(&path, &journal).await;
    {
        let mut state = daemon.lock().unwrap();
        state.supports_compound_limit = true;
        state.supports_payout_compound = true;
        state.supports_smallest_first = true;
        state.outputs = 1_100;
        state.pending_sends = 120;
        state.executable_compounds_open = Some(10);
        state.largest_output = Some("500.00000000".into());
    }
    let (mut payouts, writer) = service(&path, base, false).await;
    payouts.settings.compound_above = 1_000;
    payouts.settings.compound_open = 128;
    payouts.compound(false).await;
    let compounds = compound_calls(&daemon);
    assert_eq!(compounds.len(), 1);
    assert_eq!(compounds[0]["params"]["smallest_first"], true);
    assert_eq!(
        compounds[0]["params"]["max_open_transactions"],
        10 + 17,
        "1,100 outputs, 120 pending sends of up to 8 inputs and the largest output kept: 17 more compounds"
    );
    {
        let mut state = daemon.lock().unwrap();
        state.pending_sends = 137;
        state.calls.clear();
    }
    payouts.compound(false).await;
    assert!(
        compound_calls(&daemon).is_empty(),
        "pending sends that may hold every other output leave merging no room"
    );
    {
        let mut state = daemon.lock().unwrap();
        state.pending_sends = 0;
        state.calls.clear();
    }
    payouts.compound(true).await;
    assert!(
        daemon.lock().unwrap().calls.is_empty(),
        "nothing merges near a round"
    );
    assert_eq!(effects(&journal), 0);
    drop(payouts);
    writer.join().unwrap();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn near_a_round_only_the_compounding_a_deferred_payout_asked_for_goes_ahead() {
    for reason in ["node_sync", "compound_needed"] {
        let path = test_support::temp_path("quiet-deferral").with_extension("sqlite");
        let journal = test_support::temp_path("quiet-deferral").with_extension("journal.sqlite");
        let (base, daemon, server) = serving_archive(&path, &journal).await;
        {
            let mut state = daemon.lock().unwrap();
            state.supports_deferral = true;
            state.supports_compound_limit = true;
            state.supports_payout_compound = true;
            state.supports_smallest_first = true;
            state.preflight = Some(Preflight::Valid(reason));
            state.outputs = 5_000;
        }
        let (mut payouts, writer) = service(&path, base, true).await;
        payouts.settings.compound_above = 64;
        payouts.settings.compound_open = 128;
        let rows = payouts.reader.read(read::open_payouts).await.unwrap();
        let (id, request_id) = (rows[0].id, rows[0].request_id.clone());
        let recipients = [(test_support::address(2), RESERVED)];
        assert_eq!(
            payouts.send(id, &request_id, &recipients, &[1]).await,
            Sending::Unknown
        );
        daemon.lock().unwrap().calls.clear();
        payouts.compound(true).await;
        let compounds = compound_calls(&daemon);
        if reason == "compound_needed" {
            assert_eq!(
                compounds.len(),
                1,
                "a payout that needs compounding gets it"
            );
            assert!(compounds[0]["params"]["payout_amount"].is_string());
        } else {
            assert!(
                daemon.lock().unwrap().calls.is_empty(),
                "a payout deferred for node sync keeps every output free"
            );
        }
        assert_reserved(&payouts, id, &request_id).await;
        assert_eq!(effects(&journal), 0);
        drop(payouts);
        writer.join().unwrap();
        server.abort();
        let _ = server.await;
    }
}
