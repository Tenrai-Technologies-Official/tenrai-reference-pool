use super::*;
use std::sync::atomic::{AtomicU8, AtomicUsize};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_miners_get_a_few_leased_fetches_at_once_and_never_more() {
    let height = 5;
    let running = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let issued = Arc::new(AtomicU8::new(0));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let served = (
        Arc::clone(&running),
        Arc::clone(&most),
        Arc::clone(&issued),
        Arc::clone(&gate),
    );
    let router = Router::new().route(
        "/v1/mining/templates",
        post(move |Json(request): Json<Value>| {
            let (running, most, issued, gate) = (
                Arc::clone(&served.0),
                Arc::clone(&served.1),
                Arc::clone(&served.2),
                Arc::clone(&served.3),
            );
            async move {
                if request["max_transactions"].as_u64() == Some(0) {
                    return Json(document(tenq::SPEC_REVISION, height + 1));
                }
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                let _held = gate.acquire().await.unwrap();
                running.fetch_sub(1, Ordering::SeqCst);
                let serial = issued.fetch_add(1, Ordering::SeqCst) + 1;
                let mut answer = transaction_document(height + 1);
                answer["job_id"] = json!(Hash384([serial; 48]).to_hex());
                Json(answer)
            }
        }),
    );
    let (node, server) = test_server(router).await;
    let hashers = hashers(TenQMode::Light, || None);
    hashers.ensure(0).await.unwrap();
    let mut source = source(node, Arc::clone(&hashers), height);
    source.filler_due = false;
    let (requests, receiver) = mpsc::channel(16);
    let actor = tokio::spawn(source.run(receiver, 50));
    let mut waiting = Vec::new();
    for _ in 0..6 {
        waiting.push(requested_active_work(&requests).await);
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        while running.load(Ordering::SeqCst) < MAX_ORDINARY_FETCHES {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("waiting miners get leased fetches at once");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(running.load(Ordering::SeqCst), MAX_ORDINARY_FETCHES);

    gate.add_permits(64);
    let mut templates = BTreeSet::new();
    for answer in waiting {
        let work = tokio::time::timeout(Duration::from_secs(3), answer)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(work.template.transactions, 1);
        assert!(
            templates.insert(work.template.id),
            "each waiting miner gets its own leased template"
        );
    }
    assert_eq!(most.load(Ordering::SeqCst), MAX_ORDINARY_FETCHES);
    drop(requests);
    actor.await.unwrap();
    hashers.close().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn a_failing_leased_request_does_not_pause_the_empty_filler() {
    let height = 5;
    let router = Router::new().route(
        "/v1/mining/templates",
        post(move |Json(request): Json<Value>| async move {
            if request["max_transactions"].as_u64() == Some(0) {
                return Json(document(tenq::SPEC_REVISION, height + 1)).into_response();
            }
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"message": "transaction selection failed"})),
            )
                .into_response()
        }),
    );
    let (node, server) = test_server(router).await;
    let hashers = hashers(TenQMode::Light, || None);
    hashers.ensure(0).await.unwrap();
    let mut source = source(node, Arc::clone(&hashers), height);
    let (reply, _answer) = oneshot::channel();
    source.pending.push_back(Request {
        reply,
        excluded: [None, None],
        issued: BTreeSet::new(),
        standby: None,
    });
    let mut probe = None;
    let (selection, result) = source.serve(&mut probe, false).unwrap().await;
    assert!(selection.request_transactions);
    assert!(result.is_err());
    source.finish_fetch(selection, result);
    assert!(
        source.serve(&mut probe, false).is_none(),
        "leased requests wait out their pause"
    );
    assert!(source.serve_waiting().is_none());
    let filler = source
        .refill(height)
        .expect("the empty filler does not wait for a failed leased request")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(filler.template.transactions, 0);
    hashers.close().await.unwrap();
    server.abort();
}
