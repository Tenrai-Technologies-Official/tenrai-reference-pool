use super::*;
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::Response,
};
use libcrux_ml_dsa::ml_dsa_65::{self, MLDSA65SigningKey};
use sha2::{Digest, Sha384};
use sha3::{
    Shake256,
    digest::{ExtendableOutput, Update, XofReader},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy)]
enum Scenario {
    RebuiltBehind,
    UnknownExpired,
    HistoryUnavailable,
    LaggingStatus,
    RolledBack,
    ChangedSameHeight,
    FutureFinal,
    FinalWithoutCut,
    BrokenSignature,
    Finalized,
    AppliedFailure,
}

struct FixtureState {
    scenario: Scenario,
    heads: usize,
    sends: Vec<String>,
    requests: Vec<String>,
    wallet_methods: Vec<String>,
    balance_faults: VecDeque<(StatusCode, Value)>,
    largest_output: &'static str,
    closures: Vec<Value>,
    expired_unused: Option<String>,
    /// The wallet offers preflight deferral and defers this many payment requests for node sync.
    deferrals: bool,
    defer_sends: usize,
    available: &'static str,
    /// Like the daemon's journal, a request ID stays bound to its first payment intent.
    intents: HashMap<String, Value>,
}

struct Backend {
    state: Mutex<FixtureState>,
    signing: MLDSA65SigningKey,
    public_key: [u8; 1952],
    identity: [u8; 32],
}

fn backend() -> Arc<Backend> {
    let mut signing = MLDSA65SigningKey::zero();
    let mut public_key = [0; 1952];
    ml_dsa_65::portable::generate_key_pair_mut([0x69; 32], signing.as_ref_mut(), &mut public_key);
    let mut identity_hash = Shake256::default();
    Update::update(&mut identity_hash, b"TRAI/P2P/MLDSA65/NODE-ID/1");
    Update::update(&mut identity_hash, &public_key);
    let mut identity = [0; 32];
    identity_hash.finalize_xof().read(&mut identity);
    Arc::new(Backend {
        state: Mutex::new(FixtureState {
            scenario: Scenario::UnknownExpired,
            heads: 0,
            sends: Vec::new(),
            requests: Vec::new(),
            wallet_methods: Vec::new(),
            balance_faults: VecDeque::new(),
            largest_output: "10.00000000",
            closures: Vec::new(),
            expired_unused: None,
            deferrals: false,
            defer_sends: 0,
            available: "10.00000000",
            intents: HashMap::new(),
        }),
        signing,
        public_key,
        identity,
    })
}

fn scenario(state: &Arc<Backend>, scenario: Scenario) {
    let mut state = state.state.lock().unwrap();
    state.scenario = scenario;
    state.heads = 0;
}

fn canonical_head(height: u64, marker: u8) -> Value {
    json!({"chain_id":test_support::CHAIN.to_hex(),"height":height,
        "cut_id":format!("{marker:02x}").repeat(48),"state_root":"22".repeat(48),
        "validator_set_id":"33".repeat(48),"params_hash":"44".repeat(48)})
}

#[allow(clippy::too_many_arguments)]
fn signed_reply(
    backend: &Backend,
    request_headers: &HeaderMap,
    method: &str,
    target: &str,
    request_body: &[u8],
    status: StatusCode,
    document: Value,
    served_height: u64,
    damaged: bool,
) -> Response {
    let bytes = serde_json::to_vec(&document).unwrap();
    let mut response = Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(bytes.clone()))
        .unwrap();
    if let Some(nonce) = request_headers.get("x-tenrai-request-nonce") {
        let nonce: [u8; 32] = hex::decode(nonce.to_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        // Actual published response-envelope encoding, independently signed by the fixture key.
        let mut message = b"TRAI/API/ENVELOPE/1".to_vec();
        message.extend_from_slice(&1_u16.to_le_bytes());
        message.extend_from_slice(&test_support::CHAIN.0);
        message.push(u8::try_from(method.len()).unwrap());
        message.extend_from_slice(method.as_bytes());
        message.extend_from_slice(&u16::try_from(target.len()).unwrap().to_le_bytes());
        message.extend_from_slice(target.as_bytes());
        message.extend_from_slice(&Sha384::digest(request_body));
        message.extend_from_slice(&status.as_u16().to_le_bytes());
        message.extend_from_slice(&Sha384::digest(&bytes));
        message.extend_from_slice(&backend.identity);
        message.extend_from_slice(&nonce);
        message.extend_from_slice(&served_height.to_le_bytes());
        let signature = ml_dsa_65::portable::sign(
            &backend.signing,
            &message,
            b"TRAI/API/RESPONSE/1",
            [0x70; 32],
        )
        .unwrap();
        let mut signature = signature.as_ref().to_vec();
        if damaged {
            signature[0] ^= 1;
        }
        for (name, value) in [
            ("x-tenrai-node-identity", hex::encode(backend.identity)),
            ("x-tenrai-request-nonce", hex::encode(nonce)),
            ("x-tenrai-tip-height", served_height.to_string()),
            ("x-tenrai-signature", hex::encode(signature)),
            ("x-tenrai-envelope-version", "1".into()),
        ] {
            response
                .headers_mut()
                .insert(name, HeaderValue::from_str(&value).unwrap());
        }
    }
    response
}

async fn respond(State(backend): State<Arc<Backend>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(body, 65_536).await.unwrap();
    let path = parts.uri.path();
    let (status, document, served, damaged) = {
        let mut state = backend.state.lock().unwrap();
        state.requests.push(path.into());
        let height = if matches!(state.scenario, Scenario::RebuiltBehind) {
            5
        } else {
            200
        };
        if path == "/v1/node/identity" {
            (
                StatusCode::OK,
                json!({"api_version":1,"network":"development","chain_id":test_support::CHAIN.to_hex(),
                "identity":hex::encode(backend.identity),"public_key":hex::encode(backend.public_key),"key_scheme":"mldsa65"}),
                height,
                false,
            )
        } else if path == "/v1/chain/head" {
            let call = state.heads;
            state.heads += 1;
            let height = if call > 0 && matches!(state.scenario, Scenario::RolledBack) {
                190
            } else {
                height
            };
            let marker = if call > 0 && matches!(state.scenario, Scenario::ChangedSameHeight) {
                0x12
            } else {
                0x11
            };
            (
                StatusCode::OK,
                canonical_head(height, marker),
                height,
                false,
            )
        } else if path.starts_with("/v1/transactions/") && path.ends_with("/status") {
            match state.scenario {
                Scenario::LaggingStatus => (
                    StatusCode::OK,
                    json!({"lifecycle":"finalized","finalized_cut":{"height":3},"failure":null}),
                    5,
                    false,
                ),
                Scenario::RolledBack => (
                    StatusCode::OK,
                    json!({"lifecycle":"failed","finalized_cut":{"height":190},"failure":"conflict"}),
                    height,
                    false,
                ),
                Scenario::ChangedSameHeight => (
                    StatusCode::OK,
                    json!({"lifecycle":"finalized","finalized_cut":{"height":70},"failure":null}),
                    height,
                    false,
                ),
                Scenario::HistoryUnavailable => (
                    StatusCode::NOT_FOUND,
                    json!({"code":"not_found","message":"history unavailable","reason":"history_not_held"}),
                    height,
                    false,
                ),
                Scenario::Finalized
                | Scenario::BrokenSignature
                | Scenario::FutureFinal
                | Scenario::FinalWithoutCut => {
                    let cut = match state.scenario {
                        Scenario::FinalWithoutCut => Value::Null,
                        Scenario::FutureFinal => json!({"height":201}),
                        _ => json!({"height":70}),
                    };
                    (
                        StatusCode::OK,
                        json!({"lifecycle":"finalized","finalized_cut":cut,"failure":null}),
                        height,
                        matches!(state.scenario, Scenario::BrokenSignature),
                    )
                }
                Scenario::AppliedFailure => (
                    StatusCode::OK,
                    json!({"lifecycle":"failed","finalized_cut":{"height":190},"failure":"conflict"}),
                    height,
                    false,
                ),
                _ => (
                    StatusCode::NOT_FOUND,
                    json!({"code":"not_found","message":"unknown"}),
                    height,
                    false,
                ),
            }
        } else if path == "/v1/transactions/manifest" {
            (
                StatusCode::OK,
                json!({"transaction_limits":{"max_inputs":8,"max_outputs":8},"max_validity_cuts":1800}),
                height,
                false,
            )
        } else if path == "/v1/storage" {
            // Retain this tempting full-history answer: old expiry logic used it to recredit.
            (
                StatusCode::OK,
                json!({"body_history_floor":0}),
                height,
                false,
            )
        } else if path == "/v1/rpc" {
            let request: Value = serde_json::from_slice(&bytes).unwrap();
            let method = request["method"].as_str().unwrap();
            state.wallet_methods.push(method.to_owned());
            let fault = (method == "balance")
                .then(|| state.balance_faults.pop_front())
                .flatten();
            let closure = method == "send_many"
                && request["params"]["dry_run"] == true
                && request["params"]["recovery_only"] == true;
            if closure {
                state.closures.push(request["params"].clone());
            }
            let params = &request["params"];
            let conflict = method == "send_many"
                && params["request_id"].as_str().is_some_and(|id| {
                    let intent = json!([
                        params["recipients"],
                        params["fee"],
                        params["subtract_fee"],
                        params["max_fee"]
                    ]);
                    state
                        .intents
                        .entry(id.to_owned())
                        .or_insert_with(|| intent.clone())
                        != &intent
                });
            if let Some((status, mut reply)) = fault {
                if reply.get("id").is_none() {
                    reply["id"] = request["id"].clone();
                }
                (status, reply, height, false)
            } else if conflict {
                (
                    StatusCode::OK,
                    json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":-32602,
                        "message":"the request ID already belongs to a different payment intent"}}),
                    height,
                    false,
                )
            } else if let Some(transaction) = state.expired_unused.clone().filter(|_| closure) {
                (
                    StatusCode::OK,
                    json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":-32004,
                        "message":format!("original transaction {transaction} expired provably unused; this request will not plan another payment"),
                        "data":{"reason":"expired_unused","retryable":false}}}),
                    height,
                    false,
                )
            } else {
                let result = match method {
                    "status" => {
                        let mut status = json!({"network":"development","chain_id":test_support::CHAIN.to_hex(),
                    "live":true,"outputs":2,"pending_sends":0,"durable_request_ids":true,"account":0,"request_archive_id":"69".repeat(32)});
                        if state.deferrals {
                            status["send_many_preflight_deferral"] = json!(true);
                        }
                        status
                    }
                    "balance" => {
                        json!({"balance":state.available,"available":state.available,"outputs":2})
                    }
                    "outputs" => {
                        json!({"snapshot_complete":true,"outputs":[{"amount":state.largest_output,"reserved":false}]})
                    }
                    "quote_send_many" => {
                        json!({"unsigned":true,"submitted":false,"fee":"0.00000010"})
                    }
                    "send_many"
                        if state.defer_sends > 0
                            && request["params"]["allow_preflight_deferral"] == true =>
                    {
                        state.defer_sends -= 1;
                        json!({"outcome":"deferred","reason":"node_sync",
                            "request_id":request["params"]["request_id"],"request_archive_id":"69".repeat(32),
                            "account":0,"chain_id":test_support::CHAIN.to_hex()})
                    }
                    "send_many" => {
                        if request["params"]["dry_run"] != true {
                            state
                                .sends
                                .push(request["params"]["request_id"].as_str().unwrap().into());
                        }
                        json!({"transaction":"cd".repeat(48),"fee":"0.00000010","valid_until":400})
                    }
                    method => panic!("unexpected wallet method {method}"),
                };
                (
                    StatusCode::OK,
                    json!({"jsonrpc":"2.0","id":request["id"],"result":result}),
                    height,
                    false,
                )
            }
        } else {
            panic!("unexpected fixture request {path}");
        }
    };
    let target = parts.uri.path_and_query().unwrap().as_str();
    signed_reply(
        &backend,
        &parts.headers,
        parts.method.as_str(),
        target,
        &bytes,
        status,
        document,
        served,
        damaged,
    )
}

async fn serving() -> (Arc<Backend>, Url, tokio::task::JoinHandle<()>) {
    let backend = backend();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let app = Router::new()
        .fallback(respond)
        .with_state(Arc::clone(&backend));
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (backend, base, task)
}

async fn sent_service(
    path: &Path,
    base: Url,
    fresh: bool,
    pinned: bool,
    backend: &Arc<Backend>,
) -> (Payouts, std::thread::JoinHandle<()>) {
    let (mut payouts, writer) = service(path, base.clone(), fresh).await;
    if fresh {
        let original = payouts.reader.read(read::open_payouts).await.unwrap();
        payouts
            .writer
            .call(|done| Op::PayoutSent {
                id: original[0].id,
                transaction: "ab".repeat(48),
                fee: 10,
                valid_until: Some(100),
                fee_shares: Vec::new(),
                at: 2,
                done,
            })
            .await
            .unwrap();
    }
    let (_, cached_ahead) = watch::channel(300);
    payouts.heights = cached_ahead;
    if pinned {
        payouts
            .node
            .establish_trust(test_support::CHAIN, backend.identity)
            .await
            .unwrap();
    }
    (payouts, writer)
}

async fn still_reserved(payouts: &Payouts, request_id: &str) {
    let open = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].status, PayoutStatus::Sent);
    assert_eq!(open[0].request_id, request_id);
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
    assert!(
        payouts
            .reader
            .read(|connection| read::payable(connection, ANY, 10))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        payouts
            .reader
            .read(|connection| connection
                .query_row("SELECT COUNT(*) FROM payouts", [], |row| row
                    .get::<_, i64>(0)))
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn a_payout_round_only_retries_the_correlated_public_coin_index_error() {
    let modern = json!({"jsonrpc":"2.0","error":{"code":-32001,"message":"coin index is behind",
        "data":{"retryable":true,"reason":"public_coin_index_behind"}}});
    let legacy = json!({"jsonrpc":"2.0","error":{"code":-32000,
        "message":"public coins are behind a certified spend; refresh from an up-to-date node before planning",
        "data":{"retryable":false}}});
    let mut wrong_id = modern.clone();
    wrong_id["id"] = json!(10_000);
    let mut other_reason = modern.clone();
    other_reason["error"]["data"]["reason"] = json!("wallet_busy");
    for (case, replies, balance_calls, sent) in [
        (
            "recovered",
            vec![(StatusCode::OK, legacy), (StatusCode::OK, modern.clone())],
            3,
            true,
        ),
        ("limit", vec![(StatusCode::OK, modern.clone()); 3], 3, false),
        ("wrong-id", vec![(StatusCode::OK, wrong_id)], 1, false),
        (
            "other-reason",
            vec![(StatusCode::OK, other_reason)],
            1,
            false,
        ),
        (
            "http-failed",
            vec![(StatusCode::SERVICE_UNAVAILABLE, modern)],
            1,
            false,
        ),
    ] {
        let (backend, base, task) = serving().await;
        backend.state.lock().unwrap().balance_faults = replies.into();
        let path = test_support::temp_path(case).with_extension("sqlite");
        let (payouts, writer) = service(&path, base, false).await;
        payouts.writer.send(Op::Miner {
            id: 1,
            address: test_support::address(2),
            at: 1,
        });
        payouts.writer.flush().await;
        db::connect(&path, false)
            .unwrap()
            .execute(
                "INSERT INTO balances(miner_id,unpaid,pending,paid,earned) VALUES(1,?1,0,0,?1)",
                [RESERVED as i64],
            )
            .unwrap();

        assert_eq!(payouts.round().await.is_ok(), sent, "{case}");
        let mut expected = vec!["status"];
        expected.extend(std::iter::repeat_n("balance", balance_calls));
        if sent {
            expected.extend([
                "outputs",
                "quote_send_many",
                "status",
                "status",
                "send_many",
            ]);
        }
        assert_eq!(
            backend.state.lock().unwrap().wallet_methods,
            expected,
            "{case}"
        );
        let open = payouts.reader.read(read::open_payouts).await.unwrap();
        assert_eq!(open.len(), usize::from(sent), "{case}");
        let balance = payouts
            .reader
            .read(|connection| read::balance(connection, 1))
            .await
            .unwrap();
        assert_eq!(
            (balance.unpaid, balance.pending, balance.paid),
            if sent {
                (0, RESERVED, 0)
            } else {
                (RESERVED, 0, 0)
            },
            "{case}"
        );
        drop(payouts);
        writer.join().unwrap();
        task.abort();
        let _ = task.await;
    }
}

#[tokio::test]
async fn a_fragmented_round_rotates_partial_payments_to_other_miners() {
    let (backend, base, task) = serving().await;
    backend.state.lock().unwrap().largest_output = "1.00000000";
    let path = test_support::temp_path("payout-round-order").with_extension("sqlite");
    let (mut payouts, writer) = service(&path, base, false).await;
    payouts.settings.batches = 3;
    payouts.settings.fee_payer = FeePayer::Miners;
    let balances = [(1, 500_000_000), (2, 90_000_000), (3, 80_000_000)];
    for (miner, ..) in balances {
        payouts.writer.send(Op::Miner {
            id: miner,
            address: test_support::address((miner + 1) as u8),
            at: 1,
        });
    }
    payouts.writer.flush().await;
    let connection = db::connect(&path, false).unwrap();
    for (miner, amount) in balances {
        connection
            .execute(
                "INSERT INTO balances(miner_id,unpaid,pending,paid,earned) VALUES(?1,?2,0,0,?2)",
                (miner, amount),
            )
            .unwrap();
    }
    drop(connection);

    payouts.round().await.unwrap();
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(backend.state.lock().unwrap().sends.len(), 3);
    let paid: Vec<_> = rows
        .iter()
        .map(|row| {
            assert_eq!(row.status, PayoutStatus::Sent);
            assert_eq!(row.items.len(), 1);
            (row.items[0].0, row.items[0].2)
        })
        .collect();
    let [large, second, third] = [1, 2, 3];
    assert_eq!(
        paid,
        [
            (large, 100_000_000),
            (second, 90_000_000),
            (third, 80_000_000)
        ]
    );
    let balance = payouts
        .reader
        .read(|connection| read::balance(connection, 1))
        .await
        .unwrap();
    assert_eq!(
        (balance.unpaid, balance.pending),
        (400_000_000, 100_000_000)
    );
    drop(payouts);
    writer.join().unwrap();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn a_stopping_pool_starts_no_payout_in_a_round() {
    let (backend, base, task) = serving().await;
    let path = test_support::temp_path("payout-round-stop").with_extension("sqlite");
    let (mut payouts, writer) = service(&path, base, false).await;
    payouts.settings.batches = 3;
    let (stop, stopping) = watch::channel(true);
    payouts.shutdown = stopping;
    payouts.writer.send(Op::Miner {
        id: 1,
        address: test_support::address(2),
        at: 1,
    });
    payouts.writer.flush().await;
    let connection = db::connect(&path, false).unwrap();
    connection
        .execute(
            "INSERT INTO balances(miner_id,unpaid,pending,paid,earned) VALUES(1,?1,0,0,?1)",
            [500_000_000_i64],
        )
        .unwrap();
    drop(connection);

    payouts.round().await.unwrap();
    assert!(
        payouts
            .reader
            .read(read::open_payouts)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(backend.state.lock().unwrap().sends.is_empty());

    stop.send(false).unwrap();
    payouts.round().await.unwrap();
    assert_eq!(
        payouts.reader.read(read::open_payouts).await.unwrap().len(),
        1
    );
    assert_eq!(backend.state.lock().unwrap().sends.len(), 1);
    drop(payouts);
    writer.join().unwrap();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn unknown_expiry_backend_rollback_and_missing_history_never_recredit_or_create_a_new_id() {
    for pinned in [false, true] {
        let (backend, base, task) = serving().await;
        let path = test_support::temp_path("payout-fresh-context").with_extension("sqlite");
        let (mut payouts, mut writer) =
            sent_service(&path, base.clone(), true, pinned, &backend).await;
        let original = payouts.reader.read(read::open_payouts).await.unwrap();
        let request_id = original[0].request_id.clone();
        let id = original[0].id;
        for next in [
            Scenario::RebuiltBehind,
            Scenario::UnknownExpired,
            Scenario::HistoryUnavailable,
            Scenario::LaggingStatus,
            Scenario::RolledBack,
            Scenario::ChangedSameHeight,
            Scenario::FutureFinal,
            Scenario::FinalWithoutCut,
        ] {
            if !pinned && matches!(next, Scenario::LaggingStatus) {
                continue; // An unsigned local status has no authenticated tip to compare.
            }
            scenario(&backend, next);
            if matches!(next, Scenario::HistoryUnavailable) {
                assert!(
                    payouts.node.payout_status(&"ab".repeat(48)).await.is_err(),
                    "missing history is not converted to a complete unknown status"
                );
            }
            if pinned && matches!(next, Scenario::LaggingStatus) {
                assert_eq!(
                    payouts
                        .node
                        .payout_status(&"ab".repeat(48))
                        .await
                        .unwrap()
                        .authenticated_height,
                    Some(5)
                );
            }
            payouts.follow(id, &"ab".repeat(48), Some(100)).await;
            still_reserved(&payouts, &request_id).await;
            payouts.round().await.unwrap();
            still_reserved(&payouts, &request_id).await;
            assert!(backend.state.lock().unwrap().sends.is_empty());
        }
        drop(payouts);
        writer.join().unwrap();
        (payouts, writer) = sent_service(&path, base.clone(), false, pinned, &backend).await;
        still_reserved(&payouts, &request_id).await;
        if pinned {
            scenario(&backend, Scenario::BrokenSignature);
            payouts.follow(id, &"ab".repeat(48), Some(100)).await;
            still_reserved(&payouts, &request_id).await;
        }
        scenario(&backend, Scenario::Finalized);
        payouts.follow(id, &"ab".repeat(48), Some(100)).await;
        payouts.follow(id, &"ab".repeat(48), Some(100)).await;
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
            (0, 0, u128::from(RESERVED), u128::from(RESERVED))
        );
        assert!(payouts.unresolved.lock().unwrap().is_empty());
        assert!(backend.state.lock().unwrap().sends.is_empty());
        drop(payouts);
        writer.join().unwrap();
        let (payouts, writer) = sent_service(&path, base, false, pinned, &backend).await;
        assert!(
            payouts
                .reader
                .read(read::open_payouts)
                .await
                .unwrap()
                .is_empty()
        );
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
            (0, 0, u128::from(RESERVED), u128::from(RESERVED))
        );
        drop(payouts);
        writer.join().unwrap();
        task.abort();
        let _ = task.await;
    }
}

#[tokio::test]
async fn a_context_bound_terminal_failure_returns_credit_once_and_allows_one_new_payment() {
    let (backend, base, task) = serving().await;
    let path = test_support::temp_path("payout-terminal-failure-context").with_extension("sqlite");
    let (payouts, writer) = sent_service(&path, base, true, true, &backend).await;
    let original = payouts.reader.read(read::open_payouts).await.unwrap();
    let id = original[0].id;
    let request_id = original[0].request_id.clone();
    scenario(&backend, Scenario::AppliedFailure);
    payouts.follow(id, &"ab".repeat(48), Some(100)).await;
    payouts.follow(id, &"ab".repeat(48), Some(100)).await;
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
        (RESERVED, 0, 0, u128::from(RESERVED))
    );
    payouts.round().await.unwrap();
    let open = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_ne!(open[0].request_id, request_id);
    assert_eq!(open[0].status, PayoutStatus::Sent);
    assert_eq!(
        backend.state.lock().unwrap().sends.as_slice(),
        [open[0].request_id.clone()]
    );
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
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn only_the_daemons_expired_unused_closure_of_the_recorded_transaction_returns_credit() {
    for history in [Scenario::UnknownExpired, Scenario::HistoryUnavailable] {
        let (backend, base, task) = serving().await;
        let path = test_support::temp_path("payout-expired-unused").with_extension("sqlite");
        let (mut payouts, writer) = service(&path, base, true).await;
        let open = payouts.reader.read(read::open_payouts).await.unwrap();
        let (id, request_id) = (open[0].id, open[0].request_id.clone());
        let (scope, ..) = payouts
            .wallet
            .payment_scope(payouts.network, payouts.chain_id)
            .await
            .unwrap();
        let recovery_only = payouts
            .writer
            .call(|done| Op::PayoutAttempt {
                id,
                request_id: request_id.clone(),
                scope,
                done,
            })
            .await
            .unwrap();
        assert!(!recovery_only);
        payouts
            .writer
            .call(|done| Op::PayoutSent {
                id,
                transaction: "ab".repeat(48),
                fee: 10,
                valid_until: Some(100),
                fee_shares: Vec::new(),
                at: 2,
                done,
            })
            .await
            .unwrap();
        let (_, cached_ahead) = watch::channel(300);
        payouts.heights = cached_ahead;
        scenario(&backend, history);

        payouts.follow(id, &"ab".repeat(48), Some(100)).await;
        still_reserved(&payouts, &request_id).await;
        backend.state.lock().unwrap().expired_unused = Some("cd".repeat(48));
        payouts.follow(id, &"ab".repeat(48), Some(100)).await;
        still_reserved(&payouts, &request_id).await;

        backend.state.lock().unwrap().expired_unused = Some("ab".repeat(48));
        payouts.follow(id, &"ab".repeat(48), Some(100)).await;
        payouts.follow(id, &"ab".repeat(48), Some(100)).await;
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
            (RESERVED, 0, 0, u128::from(RESERVED))
        );
        {
            let state = backend.state.lock().unwrap();
            assert!(state.sends.is_empty());
            assert_eq!(state.closures.len(), 3);
            assert!(state.closures.iter().all(|params| {
                params["request_id"] == request_id.as_str()
                    && params["expected_request_archive_id"] == "69".repeat(32)
            }));
        }
        payouts.round().await.unwrap();
        let open = payouts.reader.read(read::open_payouts).await.unwrap();
        assert_eq!(open.len(), 1);
        assert_ne!(open[0].request_id, request_id);
        assert_eq!(
            backend.state.lock().unwrap().sends.as_slice(),
            [open[0].request_id.clone()]
        );
        drop(payouts);
        writer.join().unwrap();
        task.abort();
        let _ = task.await;
    }
}

#[tokio::test]
async fn a_round_a_node_sync_deferral_stopped_goes_on_once_that_payout_is_out() {
    let (backend, base, task) = serving().await;
    {
        let mut state = backend.state.lock().unwrap();
        state.largest_output = "100.00000000";
        state.deferrals = true;
        state.defer_sends = 1;
    }
    let path = test_support::temp_path("payout-round-deferral").with_extension("sqlite");
    let (mut payouts, writer) = service(&path, base, false).await;
    payouts.settings.batches = 3;
    let balances = [(1, 300_000_000), (2, 200_000_000), (3, 100_000_000)];
    for (miner, _) in balances {
        payouts.writer.send(Op::Miner {
            id: miner,
            address: test_support::address((miner + 1) as u8),
            at: 1,
        });
    }
    payouts.writer.flush().await;
    let connection = db::connect(&path, false).unwrap();
    for (miner, amount) in balances {
        connection
            .execute(
                "INSERT INTO balances(miner_id,unpaid,pending,paid,earned) VALUES(?1,?2,0,0,?2)",
                (miner, amount),
            )
            .unwrap();
    }
    drop(connection);

    // The first payout of the round is deferred for node sync: it stays prepared, the round stops after it.
    assert_eq!(payouts.round().await.unwrap(), Round::Deferred);
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, PayoutStatus::Prepared);
    assert!(backend.state.lock().unwrap().sends.is_empty());

    // The next check sends it under its own request id; the round then goes on with the miners it left.
    payouts.settle().await.unwrap();
    assert!(
        !payouts
            .reader
            .read(read::has_sendable_prepared_payouts)
            .await
            .unwrap()
    );
    assert_eq!(payouts.round().await.unwrap(), Round::Done);
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(rows.len(), 3);
    let mut paid: Vec<_> = rows
        .iter()
        .map(|row| {
            assert_eq!(row.status, PayoutStatus::Sent);
            assert_eq!(row.items.len(), 1);
            (row.items[0].0, row.items[0].2)
        })
        .collect();
    paid.sort_unstable();
    assert_eq!(paid, balances, "every miner once, with exactly its balance");
    let requests = backend.state.lock().unwrap().sends.clone();
    let mut unique = requests.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(requests.len(), 3);
    assert_eq!(unique.len(), 3, "no request was sent twice");
    drop(payouts);
    writer.join().unwrap();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn a_deferred_payout_goes_out_under_its_first_intent_when_the_longest_waiting_is_owed_less() {
    let (backend, base, task) = serving().await;
    {
        let mut state = backend.state.lock().unwrap();
        state.largest_output = "100.00000000";
        state.deferrals = true;
        state.defer_sends = 1;
    }
    let path = test_support::temp_path("payout-deferral-order").with_extension("sqlite");
    let (mut payouts, writer) = service(&path, base, false).await;
    payouts.settings.batch_size = 2;
    // Miner 1 has waited longer but is owed less, so waiting order and amount order differ.
    let balances = [(1, 100_000_000, 1_000), (2, 300_000_000, 2_000)];
    for (miner, ..) in balances {
        payouts.writer.send(Op::Miner {
            id: miner,
            address: test_support::address((miner + 1) as u8),
            at: 1,
        });
    }
    payouts.writer.flush().await;
    let connection = db::connect(&path, false).unwrap();
    for (miner, amount, since) in balances {
        connection
            .execute(
                "INSERT INTO balances(miner_id,unpaid,pending,paid,earned) VALUES(?1,?2,0,0,?2)",
                (miner, amount),
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO payable_since(miner_id,since) VALUES(?1,?2)",
                (miner, since),
            )
            .unwrap();
    }
    drop(connection);

    assert_eq!(payouts.round().await.unwrap(), Round::Deferred);
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].items.len(), 2);
    assert!(backend.state.lock().unwrap().sends.is_empty());

    // The retry reads the payout back from the database; the daemon refuses any other intent.
    payouts.settle().await.unwrap();
    let rows = payouts.reader.read(read::open_payouts).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].status,
        PayoutStatus::Sent,
        "the wallet refused the retry as another payment intent"
    );
    assert_eq!(backend.state.lock().unwrap().sends.len(), 1);
    for (miner, amount, _) in balances {
        let balance = payouts
            .reader
            .read(move |connection| read::balance(connection, miner))
            .await
            .unwrap();
        assert_eq!((balance.unpaid, balance.pending), (0, amount));
    }
    drop(payouts);
    writer.join().unwrap();
    task.abort();
    let _ = task.await;
}

/// High load over many rounds: 250 miners, each with its own address, earn between rounds; a node-sync deferral
/// hits every third round, payouts are finalized as they come and the pool restarts halfway. Every atom earned is
/// paid exactly once, to its own miner.
#[tokio::test]
async fn many_rounds_with_deferrals_and_a_restart_pay_every_earned_atom_exactly_once() {
    const MINERS: u32 = 250;
    let (backend, base, task) = serving().await;
    {
        let mut state = backend.state.lock().unwrap();
        state.largest_output = "1000000.00000000";
        state.available = "1000000.00000000";
        state.deferrals = true;
    }
    scenario(&backend, Scenario::Finalized);
    let path = test_support::temp_path("payout-many-rounds").with_extension("sqlite");
    let (mut payouts, mut writer) = service(&path, base.clone(), false).await;
    for miner in 1..=MINERS {
        payouts.writer.send(Op::Miner {
            id: miner,
            address: test_support::address((miner % 250 + 2) as u8),
            at: 1,
        });
    }
    payouts.writer.flush().await;
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut earned = std::collections::BTreeMap::<u32, u64>::new();
    for step in 0..40 {
        let connection = db::connect(&path, false).unwrap();
        for _ in 0..30 {
            let miner = (next() % u64::from(MINERS)) as u32 + 1;
            let amount = (next() % 500 + 1) * 1_000_000;
            connection
                .execute(
                    "INSERT INTO balances(miner_id,unpaid,pending,paid,earned) VALUES(?1,?2,0,'0',CAST(?2 AS TEXT))
                     ON CONFLICT(miner_id) DO UPDATE SET unpaid=unpaid+?2,
                     earned=CAST(CAST(earned AS INTEGER)+?2 AS TEXT)",
                    (miner, amount as i64),
                )
                .unwrap();
            *earned.entry(miner).or_default() += amount;
        }
        drop(connection);
        backend.state.lock().unwrap().defer_sends = usize::from(step % 3 == 0);
        payouts.settings.batches = 7;
        payouts.settings.batch_size = 7;
        payouts.settle().await.unwrap();
        let at = now_millis();
        payouts
            .writer
            .call(|done| Op::PayableSince {
                minimum: ANY,
                at,
                done,
            })
            .await
            .unwrap();
        payouts.round().await.unwrap();
        if step == 20 {
            drop(payouts);
            writer.join().unwrap();
            (payouts, writer) = service(&path, base.clone(), false).await;
        }
    }
    backend.state.lock().unwrap().defer_sends = 0;
    payouts.settings.batches = 7;
    payouts.settings.batch_size = 7;
    for _ in 0..40 {
        payouts.settle().await.unwrap();
        payouts.round().await.unwrap();
        let open = payouts.reader.read(read::open_payouts).await.unwrap();
        let owed = payouts.reader.read(read::payout_reserve).await.unwrap();
        if open.is_empty() && owed == 0 {
            break;
        }
    }
    assert!(
        payouts
            .reader
            .read(read::open_payouts)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(payouts.reader.read(read::payout_reserve).await.unwrap(), 0);

    let connection = db::connect(&path, false).unwrap();
    let mut by_miner = std::collections::BTreeMap::<u32, u64>::new();
    let mut statement = connection
        .prepare("SELECT i.miner_id, i.amount FROM payout_items i JOIN payouts p ON p.id=i.payout_id WHERE p.status=?1")
        .unwrap();
    let rows = statement
        .query_map([PayoutStatus::Paid.code()], |row| {
            Ok((row.get::<_, u32>(0)?, row.get::<_, i64>(1)?))
        })
        .unwrap();
    for row in rows {
        let (miner, amount) = row.unwrap();
        *by_miner.entry(miner).or_default() += amount as u64;
    }
    assert_eq!(
        by_miner, earned,
        "every miner was paid exactly what it earned"
    );
    let open: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM balances WHERE unpaid<>0 OR pending<>0 OR paid<>earned",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(open, 0, "no balance is left open or counted twice");
    let mismatched: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM payouts p WHERE total <> (SELECT SUM(amount) FROM payout_items i WHERE i.payout_id=p.id)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(mismatched, 0, "every payout total is the sum of its items");
    let paid_payouts: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM payouts WHERE status=?1",
            [PayoutStatus::Paid.code()],
            |row| row.get(0),
        )
        .unwrap();
    drop(statement);
    drop(connection);
    let sends = backend.state.lock().unwrap().sends.clone();
    let mut unique = sends.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(
        unique.len(),
        sends.len(),
        "no payment request reached the wallet twice"
    );
    assert_eq!(
        sends.len() as i64,
        paid_payouts,
        "every paid payout was sent once, and only those"
    );
    assert!(sends.len() > 40, "many rounds paid many payouts");
    drop(payouts);
    writer.join().unwrap();
    task.abort();
    let _ = task.await;
}

#[path = "bounds.rs"]
mod bounds_tests;
