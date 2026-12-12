use super::*;
use crate::pow::template::preimage;
use axum::{
    Json, Router,
    response::IntoResponse,
    routing::{get, post},
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU32};

fn document(revision: u32, registration_height: u64) -> Value {
    let response = crate::test_support::response(
        &crate::test_support::lock(1),
        [0xff; 32],
        registration_height,
    );
    json!({
        "job_id": response.job_id,
        "chain_id": response.chain_id,
        "pow_algorithm_id": response.pow_algorithm_id,
        "spec_revision": revision,
        "work_ref": response.work_ref,
        "target": response.target,
        "registration_height": response.registration_height,
        "registration_window_end": response.registration_window_end,
        "parents_root": response.parents_root,
        "payload_root": response.payload_root,
        "payload_length": response.payload_length,
        "payload_mass": response.payload_mass,
        "reward_lock": response.reward_lock,
        "body_hex": response.body_hex,
    })
}

fn source(node: NodeClient, hashers: Arc<Hashers>, height: u64) -> Source {
    let (heights, _) = watch::channel(height);
    Source {
        node,
        payout: (
            crate::test_support::address(1),
            crate::test_support::lock(1),
        ),
        chain_id: CHAIN,
        hashers,
        heights,
        stats: Arc::new(Stats::new(
            Default::default(),
            [0, 0],
            crate::day::Day::default(),
        )),
        pending: VecDeque::new(),
        shared: None,
        outage: NodeOutage::new(NODE_PATIENCE, WAIT_REMINDER),
        sync_progress: None,
        leased_retry: Backoff::default(),
        empty_retry: Backoff::default(),
        leased_fetches: 0,
        filler: watch::channel(None).0,
        filler_due: true,
        optional_leases: OptionalLeases::default(),
        probe_timeout: LEASE_PROBE_TIMEOUT,
        active_leases_since_empty: 0,
        backlog: Backlog::default(),
    }
}

#[tokio::test]
async fn only_active_templates_request_the_optional_mempool_marker() {
    let router = Router::new().route(
        "/v1/mining/templates",
        post(|Json(request): Json<Value>| async move {
            let limit = request["max_transactions"].as_u64().unwrap();
            if limit == 0 {
                assert!(request.get("report_mempool_empty").is_none());
            } else {
                assert_eq!(request["report_mempool_empty"], true);
            }
            let mut response = document(tenq::SPEC_REVISION, 2);
            if limit == 2 {
                response["mempool_empty"] = json!(true);
            }
            Json(response)
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url: url::Url = format!("http://{}/", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let (stop, stopping) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = stopping.await;
            })
            .await
            .unwrap();
    });
    let node = NodeClient::new(url.clone(), url).unwrap();
    let payout = crate::test_support::address(1);
    for (limit, expected) in [(0, false), (1, false), (2, true)] {
        assert_eq!(
            node.template(&payout, limit).await.unwrap().mempool_empty,
            expected
        );
    }
    stop.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn http_work_identity_is_checked_before_tables_and_enables_prefetch() {
    let height = epoch_start(1) - PREFETCH_HEIGHTS - 1;
    let revision = Arc::new(AtomicU32::new(tenq::SPEC_REVISION - 1));
    let served_revision = Arc::clone(&revision);
    let router = Router::new().route(
        "/v1/mining/templates",
        post(move || {
            let revision = served_revision.load(Ordering::SeqCst);
            async move { Json(document(revision, height + 1)) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url: url::Url = format!("http://{}/", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let (stop, stopping) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = stopping.await;
            })
            .await
            .unwrap();
    });
    let node = NodeClient::new(url.clone(), url).unwrap();
    let hashers = hashers(TenQMode::Full, || None);
    let source = source(node, Arc::clone(&hashers), height);

    let Err(error) = source.fetch(0).await else {
        panic!("previous-revision HTTP work must be rejected");
    };
    assert!(error.to_string().contains("unsupported TenQ"));
    assert!(!hashers.lifetime.prefetch_running());
    assert!(hashers.epochs().is_empty());

    revision.store(tenq::SPEC_REVISION, Ordering::SeqCst);
    let work = source.fetch(0).await.unwrap();
    assert_eq!(work.template.height(), height);
    assert!(!work.hasher.is_full());
    let input = preimage(&work.template.header(&[0; 32], &[1; 32]));
    let light = work.hasher.evaluate(&input).unwrap();
    settled(&hashers).await;
    let warmed = source.fetch(0).await.unwrap();
    assert!(warmed.hasher.is_full());
    assert_eq!(Some(light), warmed.hasher.evaluate(&input));
    settled(&hashers).await;
    let next = hashers.get(1).unwrap();
    assert!(next.is_full());
    hashers.advance(epoch_start(1) - 1);
    assert!(Arc::ptr_eq(&next, &hashers.ensure(1).await.unwrap()));

    hashers.close().await.unwrap();
    stop.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn continuous_transaction_requests_leave_a_slot_for_standby() {
    let height = 5;
    let fixture = document(tenq::SPEC_REVISION, height + 1);
    let work_ref = Hash384::from_hex(fixture["work_ref"].as_str().unwrap()).unwrap();
    let issued = Hash384::from_hex(fixture["job_id"].as_str().unwrap()).unwrap();
    let surplus = Arc::new(AtomicBool::new(true));
    let served_surplus = Arc::clone(&surplus);
    let router = Router::new().route(
        "/v1/mining/templates",
        post(move |Json(request): Json<Value>| {
            let mut answer = fixture.clone();
            let surplus = served_surplus.load(Ordering::SeqCst);
            async move {
                if request["max_transactions"].as_u64().unwrap() > 0 || surplus {
                    answer["body_hex"] = json!("0000000001ff");
                    answer["payload_length"] = json!(6);
                } else {
                    answer["job_id"] = json!(Hash384([17; 48]).to_hex());
                }
                Json(answer)
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap())
        .parse::<url::Url>()
        .unwrap();
    let (stop, stopping) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stopping.await;
            })
            .await
            .unwrap();
    });
    let hashers = hashers(TenQMode::Light, || None);
    hashers.ensure(0).await.unwrap();
    let mut source = source(
        NodeClient::new(url.clone(), url).unwrap(),
        Arc::clone(&hashers),
        height,
    );
    let Err(error) = source.fetch(0).await else {
        panic!("a zero-transaction request may only return empty work");
    };
    assert!(
        error
            .to_string()
            .contains("more transactions than requested")
    );
    surplus.store(false, Ordering::SeqCst);
    let standby = StandbyRequest {
        work_ref,
        height,
        after: Instant::now(),
        epoch: 0,
        target: [0xff; 32],
        with_transactions: false,
        prefer_transactions: false,
    };
    let mut enqueue = |standby: Option<StandbyRequest>| {
        let (reply, receive) = oneshot::channel();
        source.pending.push_back(Request {
            reply,
            excluded: [None, None],
            issued: standby.map_or_else(BTreeSet::new, |_| BTreeSet::from([issued])),
            standby,
        });
        receive
    };
    let mut standby = enqueue(Some(standby));
    let mut active = (0..5).map(|_| enqueue(None)).collect::<Vec<_>>();
    let mut probe = None;
    for receiver in active.iter_mut().take(3) {
        let (selection, result) = source.serve(&mut probe, false).unwrap().await;
        source.finish_fetch(selection, result);
        assert_eq!(
            receiver.try_recv().unwrap().unwrap().template.transactions,
            1
        );
        assert!(matches!(
            standby.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
    let (selection, result) = source.serve(&mut probe, false).unwrap().await;
    source.finish_fetch(selection, result);
    assert_eq!(
        standby.try_recv().unwrap().unwrap().template.transactions,
        0
    );
    assert!(matches!(
        active[3].try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let (selection, result) = source.serve(&mut probe, false).unwrap().await;
    source.finish_fetch(selection, result);
    assert_eq!(
        active[3].try_recv().unwrap().unwrap().template.transactions,
        1
    );
    hashers.close().await.unwrap();
    stop.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn cached_empty_work_does_not_skip_a_transaction_standby_probe() {
    let height = 5;
    let router = Router::new().route(
        "/v1/mining/templates",
        post(move |Json(request): Json<Value>| async move {
            let mut answer = document(tenq::SPEC_REVISION, height + 1);
            if request["max_transactions"].as_u64().unwrap() > 0 {
                answer = transaction_document(height + 1);
                answer["job_id"] = json!(Hash384([17; 48]).to_hex());
            }
            Json(answer)
        }),
    );
    let (node, server) = test_server(router).await;
    let hashers = hashers(TenQMode::Light, || None);
    hashers.ensure(0).await.unwrap();
    let mut source = source(node, Arc::clone(&hashers), height);
    let after = Instant::now();
    let work = source.fetch(0).await.unwrap();
    let standby = StandbyRequest {
        work_ref: work.template.work_ref,
        height,
        after,
        epoch: work.template.epoch,
        target: work.template.target,
        with_transactions: true,
        prefer_transactions: false,
    };
    source.finish_fetch(
        FetchSelection {
            request_transactions: false,
            reserve_for_standby: false,
            standby: false,
        },
        Ok(work),
    );
    let (reply, mut receive) = oneshot::channel();
    source.take(Request {
        reply,
        excluded: [None, None],
        issued: BTreeSet::new(),
        standby: Some(standby),
    });
    assert!(matches!(
        receive.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let mut probe = None;
    assert!(source.serve(&mut probe, false).is_none());
    let (request, work) = probe.unwrap().await;
    source.finish_probe(request, work);
    assert_eq!(receive.await.unwrap().unwrap().template.transactions, 1);
    hashers.close().await.unwrap();
    server.abort();
}

fn transaction_document(registration_height: u64) -> Value {
    let mut value = document(tenq::SPEC_REVISION, registration_height);
    value["body_hex"] = json!("0000000001ff");
    value["payload_length"] = json!(6);
    value
}

async fn test_server(router: Router) -> (NodeClient, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap())
        .parse::<url::Url>()
        .unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (NodeClient::new(url.clone(), url).unwrap(), server)
}

async fn requested_active_work(
    requests: &mpsc::Sender<Request>,
) -> oneshot::Receiver<Result<Arc<Work>, String>> {
    let (reply, work) = oneshot::channel();
    requests
        .send(Request {
            reply,
            excluded: [None, None],
            issued: BTreeSet::new(),
            standby: None,
        })
        .await
        .unwrap();
    work
}

#[tokio::test]
async fn a_paused_outage_recovers_while_its_periodic_sync_request_is_pending() {
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_test_writer()
        .finish();
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let sync_count = Arc::new(AtomicU32::new(0));
    let sync_gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (entered, waiting) = oneshot::channel();
    let started = Arc::new(Mutex::new(Some(entered)));
    let calls = Arc::clone(&sync_count);
    let gate = Arc::clone(&sync_gate);
    let fail = Arc::new(AtomicBool::new(true));
    let router = Router::new()
        .route(
            "/v1/node/sync",
            get(move || {
                let gate = Arc::clone(&gate);
                let started = started.lock().unwrap().take();
                calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    if let Some(started) = started {
                        started.send(()).unwrap();
                    }
                    let _permit = gate.acquire().await.unwrap();
                    Json(
                        json!({"synced": false, "finalized_height": 5, "peers": 1, "behind_by": 1}),
                    )
                }
            }),
        )
        .route(
            "/v1/mining/templates",
            post(move || {
                let failed = fail.swap(false, Ordering::SeqCst);
                async move {
                    if failed {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({"message": "node is still syncing"})),
                        )
                            .into_response();
                    }
                    Json(transaction_document(6)).into_response()
                }
            }),
        );
    let (node, server) = test_server(router).await;
    let hashers = hashers(TenQMode::Light, || None);
    hashers.ensure(0).await.unwrap();
    let mut source = source(node, Arc::clone(&hashers), 5);
    source.filler_due = false;
    assert_eq!(
        source.outage.failed_at(Instant::now() - NODE_PATIENCE),
        Outage::Brief
    );
    let (requests, receiver) = mpsc::channel(4);
    let actor = tokio::spawn(source.run(receiver, 50));
    tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .unwrap()
        .unwrap();

    let started = Instant::now();
    let work = tokio::time::timeout(
        Duration::from_millis(2500),
        requested_active_work(&requests).await,
    )
    .await;
    let elapsed = started.elapsed();
    let count = sync_count.load(Ordering::SeqCst);
    sync_gate.add_permits(2);
    drop(requests);
    actor.await.unwrap();
    hashers.close().await.unwrap();
    server.abort();

    let work = work
        .expect("active work must recover while node sync is still pending")
        .unwrap()
        .unwrap();
    assert_eq!(work.template.transactions, 1);
    assert_eq!(count, 1);
    eprintln!(
        "active work after outage: {} ms, sync calls while held: {count}",
        elapsed.as_millis()
    );
}

#[tokio::test]
async fn cold_empty_refill_does_not_block_active_work() {
    let height = 5;
    let router = Router::new().route(
        "/v1/mining/templates",
        post(move |Json(request): Json<Value>| async move {
            if request["max_transactions"].as_u64() == Some(0) {
                Json(document(tenq::SPEC_REVISION, height + 1))
            } else {
                Json(transaction_document(height + 1))
            }
        }),
    );
    let (node, server) = test_server(router).await;
    let hashers = hashers(TenQMode::Light, || None);
    let source = source(node, Arc::clone(&hashers), height);
    assert!(source.refill(height).is_none());
    let mut filler = source.filler.subscribe();
    let (requests, receiver) = mpsc::channel(4);
    let actor = tokio::spawn(source.run(receiver, 50));
    let started = Instant::now();
    let reply = requested_active_work(&requests).await;
    let work = tokio::time::timeout(Duration::from_secs(3), reply)
        .await
        .expect("active work must not wait for the cold refill")
        .unwrap()
        .unwrap();
    assert_eq!(work.template.height(), height);
    assert_eq!(work.template.transactions, 1);
    let active_elapsed = started.elapsed();
    let published = tokio::time::timeout(Duration::from_secs(2), filler.wait_for(Option::is_some))
        .await
        .expect("first active work must schedule a same-Cut empty refill")
        .unwrap()
        .as_ref()
        .unwrap()
        .clone();
    assert_eq!(published.template.height(), height);
    assert_eq!(published.template.transactions, 0);
    assert!(Arc::ptr_eq(&published.hasher, &work.hasher));
    eprintln!(
        "cold active work after {active_elapsed:?}; same-Cut filler after {:?}",
        started.elapsed()
    );

    drop(requests);
    actor.await.unwrap();
    hashers.close().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn a_pending_empty_refill_allows_active_work_and_discards_an_old_height() {
    let node_height = Arc::new(AtomicU64::new(5));
    let served_height = Arc::clone(&node_height);
    let (empty, mut empty_requests) = mpsc::unbounded_channel();
    let (release, paused) = oneshot::channel();
    let (release_next, paused_next) = oneshot::channel();
    let empty_gates = Arc::new(Mutex::new(VecDeque::from([paused, paused_next])));
    let router = Router::new().route(
        "/v1/mining/templates",
        post(move |Json(request): Json<Value>| {
            let height = served_height.load(Ordering::SeqCst);
            let empty_request = request["max_transactions"].as_u64() == Some(0);
            let paused = empty_request
                .then(|| empty_gates.lock().unwrap().pop_front())
                .flatten();
            if empty_request {
                empty.send(height).unwrap();
            }
            async move {
                if let Some(paused) = paused {
                    let _ = paused.await;
                }
                if empty_request {
                    Json(document(tenq::SPEC_REVISION, height + 1))
                } else {
                    Json(transaction_document(height + 1))
                }
            }
        }),
    );
    let (node, server) = test_server(router).await;
    let hashers = hashers(TenQMode::Light, || None);
    hashers.ensure(0).await.unwrap();
    let source = source(node, Arc::clone(&hashers), 5);
    let heights = source.heights.clone();
    let filler = source.filler.clone();
    let (requests, receiver) = mpsc::channel(4);
    let actor = tokio::spawn(source.run(receiver, 50));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), empty_requests.recv())
            .await
            .unwrap(),
        Some(5)
    );

    let started = Instant::now();
    let work = tokio::time::timeout(
        Duration::from_secs(1),
        requested_active_work(&requests).await,
    )
    .await;
    let elapsed = started.elapsed();
    node_height.store(6, Ordering::SeqCst);
    heights.send(6).unwrap();
    assert!(matches!(
        empty_requests.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    release.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), empty_requests.recv())
            .await
            .unwrap(),
        Some(6)
    );
    let stale_published = filler.borrow().is_some();
    heights.send(6).unwrap();
    release_next.send(()).unwrap();
    let new_filler = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(current) = filler.borrow().as_ref() {
                return current.template.height();
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    let another_refill = tokio::time::timeout(Duration::from_millis(100), empty_requests.recv())
        .await
        .is_ok();
    drop(requests);
    actor.await.unwrap();
    hashers.close().await.unwrap();
    server.abort();

    let work = work
        .expect("active work must arrive while the empty refill is still pending")
        .unwrap()
        .unwrap();
    assert_eq!(work.template.transactions, 1);
    assert!(!stale_published);
    assert_eq!(new_filler, 6);
    assert!(!another_refill);
    eprintln!("active work with refill held: {} ms", elapsed.as_millis());
}

#[test]
fn transactions_wait_until_an_empty_mempool_or_a_lease_without_them() {
    let backlog = Backlog::default();
    assert!(!backlog.waiting());
    backlog.noted_transactions();
    assert!(backlog.waiting());
    backlog.noted_empty_mempool();
    assert!(!backlog.waiting());
    backlog.noted_transactions();
    *backlog.last() = Instant::now().checked_sub(TEMPLATE_LEASE);
    assert!(
        !backlog.waiting(),
        "a lease without transactions ends the wait"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_answer_while_transactions_wait_does_not_stand_for_later_requests() {
    // Replies contain transactions, then no transactions, then an empty mempool flag.
    let height = 5;
    let mode = Arc::new(AtomicU32::new(0));
    let answers = Arc::clone(&mode);
    let router = Router::new().route(
        "/v1/mining/templates",
        post(move |Json(request): Json<Value>| {
            let answers = Arc::clone(&answers);
            async move {
                let leased = request["max_transactions"].as_u64().unwrap() > 0;
                let mut answer = document(tenq::SPEC_REVISION, height + 1);
                match answers.load(std::sync::atomic::Ordering::SeqCst) {
                    0 if leased => {
                        answer = transaction_document(height + 1);
                        answer["job_id"] = json!(Hash384([17; 48]).to_hex());
                    }
                    2 if leased => answer["mempool_empty"] = json!(true),
                    _ => {}
                }
                Json(answer)
            }
        }),
    );
    let (node, server) = test_server(router).await;
    let hashers = hashers(TenQMode::Light, || None);
    hashers.ensure(0).await.unwrap();
    let mut source = source(node, Arc::clone(&hashers), height);
    let leased = || FetchSelection {
        request_transactions: true,
        reserve_for_standby: false,
        standby: true,
    };

    let work = source.fetch(MAX_TRANSACTIONS).await.unwrap();
    source.finish_fetch(leased(), Ok(work));
    assert!(source.backlog.waiting());

    mode.store(1, std::sync::atomic::Ordering::SeqCst);
    let work = source.fetch(MAX_TRANSACTIONS).await.unwrap();
    assert_eq!(work.template.transactions, 0);
    source.finish_fetch(leased(), Ok(work));
    assert!(source.backlog.waiting());
    assert!(
        !source.shared.as_ref().unwrap().requested_transactions,
        "with transactions waiting, later requests for them lease again"
    );

    mode.store(2, std::sync::atomic::Ordering::SeqCst);
    let work = source.fetch(MAX_TRANSACTIONS).await.unwrap();
    source.finish_fetch(leased(), Ok(work));
    assert!(!source.backlog.waiting());
    assert!(
        source.shared.as_ref().unwrap().requested_transactions,
        "an empty mempool answers later requests for transactions as before"
    );
    hashers.close().await.unwrap();
    server.abort();
}

#[path = "fetches.rs"]
mod fetches;
