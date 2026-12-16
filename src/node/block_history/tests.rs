use super::*;
use axum::{Json, Router, extract::State, response::IntoResponse, routing::get};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

const CHAIN: Hash384 = Hash384([9; 48]);
struct Scenario {
    floors: [u64; 2],
    heights: [u64; 2],
    wrong_chain: bool,
    changed_tip: bool,
    positive: bool,
    pooled: bool,
    typed: bool,
    floor_calls: AtomicUsize,
    head_calls: AtomicUsize,
}
impl Default for Scenario {
    fn default() -> Self {
        Self {
            floors: [0, 0],
            heights: [110, 110],
            wrong_chain: false,
            changed_tip: false,
            positive: false,
            pooled: false,
            typed: true,
            floor_calls: AtomicUsize::new(0),
            head_calls: AtomicUsize::new(0),
        }
    }
}
struct Service {
    client: NodeClient,
    stop: oneshot::Sender<()>,
    server: JoinHandle<()>,
}
impl Service {
    async fn close(self) {
        let Self {
            client,
            stop,
            server,
        } = self;
        drop(client);
        let _ = stop.send(());
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .unwrap()
            .unwrap();
    }
}
async fn service(scenario: Scenario) -> Service {
    let app = Router::new()
        .route("/v1/chain/head", get(head))
        .route("/v1/storage", get(storage))
        .route("/v1/blocks/{id}", get(block))
        .with_state(Arc::new(scenario));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    Service {
        client: NodeClient::new(url.clone(), url).unwrap(),
        stop,
        server,
    }
}
async fn head(State(state): State<Arc<Scenario>>) -> Json<serde_json::Value> {
    let step = state.head_calls.fetch_add(1, Ordering::SeqCst).min(1);
    let height = state.heights[step];
    let tip = if state.changed_tip && step == 1 { 8 } else { 7 };
    Json(
        serde_json::json!({"chain_id":if state.wrong_chain { Hash384([99;48]).to_hex() } else { CHAIN.to_hex() },
        "height":height,"cut_id":Hash384([tip;48]).to_hex(),"state_root":"11".repeat(48),
        "validator_set_id":"22".repeat(48),"params_hash":"33".repeat(48)}),
    )
}
async fn storage(State(state): State<Arc<Scenario>>) -> Json<serde_json::Value> {
    let step = state.floor_calls.fetch_add(1, Ordering::SeqCst).min(1);
    Json(serde_json::json!({"body_history_floor":state.floors[step]}))
}
async fn block(State(state): State<Arc<Scenario>>) -> axum::response::Response {
    if state.pooled {
        return Json(serde_json::json!({"state":"pooled","registration_height":null,"execution_height":null,"reward":null})).into_response();
    }
    if state.positive {
        return Json(
            serde_json::json!({"state":"executed","registration_height":6,"execution_height":7,
            "reward":{"state":"paid","fees":"5","subsidy":"10","payable_from_height":9}}),
        )
        .into_response();
    }
    let mut value =
        serde_json::json!({"code":"not_found","message":"unknown or outside retained history"});
    if state.typed {
        value["reason"] = serde_json::json!("history_not_held");
    }
    (StatusCode::NOT_FOUND, Json(value)).into_response()
}

// Genuine loopback HTTP with bounded fixture metadata; no consensus-certificate claim.
#[tokio::test]
async fn typed_history_gaps_never_expire_old_or_inconsistently_observed_work() {
    for scenario in [
        Scenario {
            floors: [7, 7],
            ..Default::default()
        },
        Scenario {
            floors: [6, 7],
            ..Default::default()
        },
        Scenario {
            heights: [110, 109],
            ..Default::default()
        },
        Scenario {
            heights: [100, 100],
            ..Default::default()
        },
        Scenario {
            wrong_chain: true,
            ..Default::default()
        },
        Scenario {
            changed_tip: true,
            ..Default::default()
        },
        Scenario {
            typed: false,
            ..Default::default()
        },
    ] {
        let fixture = service(scenario).await;
        assert!(
            fixture
                .client
                .block_in_registration_window(Hash384([1; 48]), 5, 100, CHAIN)
                .await
                .is_err()
        );
        fixture.close().await;
    }
}
#[tokio::test]
async fn the_first_registration_cut_is_inclusive_and_supports_the_genesis_anchor() {
    for (anchor, floor, end) in [(0, 1, 1), (5, 6, 100)] {
        let fixture = service(Scenario {
            floors: [floor, floor],
            ..Default::default()
        })
        .await;
        assert!(
            fixture
                .client
                .block_in_registration_window(Hash384([1; 48]), anchor, end, CHAIN)
                .await
                .unwrap()
                .is_none()
        );
        fixture.close().await;
    }
}
#[tokio::test]
async fn an_old_positive_reward_is_usable_after_its_raw_history_horizon() {
    let fixture = service(Scenario {
        floors: [10000, 10000],
        positive: true,
        ..Default::default()
    })
    .await;
    let state = fixture
        .client
        .block_in_registration_window(Hash384([1; 48]), 5, 100, CHAIN)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.reward.unwrap().paid().unwrap(), Some(15));
    fixture.close().await;
}
#[tokio::test]
async fn an_unscoped_block_query_cannot_promote_a_404_history_gap_to_absence() {
    let fixture = service(Scenario::default()).await;
    assert!(fixture.client.block(Hash384([1; 48])).await.is_err());
    fixture.close().await;
}

#[tokio::test]
async fn an_unregistered_pool_entry_requires_the_same_complete_window_as_a_missing_one() {
    for scenario in [
        Scenario {
            pooled: true,
            floors: [7, 7],
            ..Default::default()
        },
        Scenario {
            pooled: true,
            heights: [100, 100],
            ..Default::default()
        },
    ] {
        let fixture = service(scenario).await;
        assert!(
            fixture
                .client
                .block_in_registration_window(Hash384([1; 48]), 5, 100, CHAIN)
                .await
                .is_err()
        );
        fixture.close().await;
    }
}

#[derive(Default)]
struct Page {
    floors: [u64; 2],
    heights: [u64; 2],
    wrong_chain: bool,
    changed_tip: bool,
    broken_floor: bool,
    delay: Duration,
    floor_calls: AtomicUsize,
    head_calls: AtomicUsize,
    block_calls: AtomicUsize,
    running: AtomicUsize,
    most: AtomicUsize,
}
async fn page_service(page: Page) -> (Service, Arc<Page>) {
    let page = Arc::new(page);
    let app = Router::new()
        .route("/v1/chain/head", get(page_head))
        .route("/v1/storage", get(page_storage))
        .route("/v1/blocks/{id}", get(page_block))
        .with_state(Arc::clone(&page));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let service = Service {
        client: NodeClient::new(url.clone(), url).unwrap(),
        stop,
        server,
    };
    (service, page)
}
async fn page_head(State(page): State<Arc<Page>>) -> Json<serde_json::Value> {
    let step = page.head_calls.fetch_add(1, Ordering::SeqCst).min(1);
    let tip = if page.changed_tip && step == 1 { 8 } else { 7 };
    let chain = if page.wrong_chain {
        Hash384([99; 48])
    } else {
        CHAIN
    };
    Json(
        serde_json::json!({"chain_id":chain.to_hex(),"height":page.heights[step],
        "cut_id":Hash384([tip;48]).to_hex(),"state_root":"11".repeat(48),
        "validator_set_id":"22".repeat(48),"params_hash":"33".repeat(48)}),
    )
}
async fn page_storage(State(page): State<Arc<Page>>) -> axum::response::Response {
    let step = page.floor_calls.fetch_add(1, Ordering::SeqCst).min(1);
    if page.broken_floor && step == 1 {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    Json(serde_json::json!({"body_history_floor":page.floors[step]})).into_response()
}
async fn page_block(
    State(page): State<Arc<Page>>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> axum::response::Response {
    page.block_calls.fetch_add(1, Ordering::SeqCst);
    let running = page.running.fetch_add(1, Ordering::SeqCst) + 1;
    page.most.fetch_max(running, Ordering::SeqCst);
    tokio::time::sleep(page.delay).await;
    page.running.fetch_sub(1, Ordering::SeqCst);
    let missing = |reason: Option<&str>| {
        let mut value =
            serde_json::json!({"code":"not_found","message":"outside retained history"});
        if let Some(reason) = reason {
            value["reason"] = serde_json::json!(reason);
        }
        (StatusCode::NOT_FOUND, Json(value)).into_response()
    };
    match Hash384::from_hex(&id).unwrap().0[0] {
        1 => missing(Some("history_not_held")),
        2 => Json(
            serde_json::json!({"state":"pooled","registration_height":null,
            "execution_height":null,"reward":null}),
        )
        .into_response(),
        3 => Json(
            serde_json::json!({"state":"executed","registration_height":6,
            "execution_height":7,"reward":{"state":"paid","fees":"5","subsidy":"10",
            "payable_from_height":9}}),
        )
        .into_response(),
        4 => missing(None),
        5 => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        _ => axum::response::Response::builder()
            .header("content-type", "application/json")
            .body(axum::body::Body::from_stream(futures_util::stream::iter([
                Ok(axum::body::Bytes::from_static(b"{\"state\":")),
                Err(std::io::Error::other("cut off")),
            ])))
            .unwrap(),
    }
}
fn query(kind: u8, anchor: u64, window_end: u64) -> WindowQuery {
    WindowQuery {
        id: Hash384([kind; 48]),
        anchor,
        window_end,
    }
}
fn base() -> Page {
    Page {
        heights: [110, 112],
        floors: [6, 6],
        ..Default::default()
    }
}

#[tokio::test]
async fn one_context_brackets_a_page_and_single_answers_stay_single() {
    let (fixture, page) = page_service(base()).await;
    let queries = [
        query(1, 5, 100),
        query(2, 5, 100),
        query(3, 5, 100),
        query(4, 5, 100),
        query(5, 5, 100),
        query(1, 100, 100),
    ];
    let answers = fixture
        .client
        .blocks_in_registration_windows(&queries, CHAIN, 4)
        .await
        .unwrap();
    assert!(answers[0].as_ref().unwrap().is_none());
    let pooled = answers[1].as_ref().unwrap().as_ref().unwrap();
    assert_eq!(pooled.state, "pooled");
    let executed = answers[2].as_ref().unwrap().as_ref().unwrap();
    assert_eq!(executed.reward.as_ref().unwrap().paid().unwrap(), Some(15));
    assert!(answers[3..].iter().all(Result::is_err));
    assert_eq!(page.head_calls.load(Ordering::SeqCst), 2);
    assert_eq!(page.floor_calls.load(Ordering::SeqCst), 2);
    assert_eq!(page.block_calls.load(Ordering::SeqCst), 5);
    fixture.close().await;
}

#[tokio::test]
async fn a_page_with_an_unusable_context_or_a_cut_answer_settles_nothing() {
    let cases = [
        Page {
            wrong_chain: true,
            ..base()
        },
        Page {
            heights: [110, 109],
            ..base()
        },
        Page {
            heights: [110, 110],
            changed_tip: true,
            ..base()
        },
        Page {
            broken_floor: true,
            ..base()
        },
    ];
    for case in cases {
        let (fixture, _) = page_service(case).await;
        let answers = fixture
            .client
            .blocks_in_registration_windows(&[query(1, 5, 100), query(3, 5, 100)], CHAIN, 4)
            .await;
        assert!(answers.is_err());
        fixture.close().await;
    }
    let (fixture, _) = page_service(base()).await;
    let answers = fixture
        .client
        .blocks_in_registration_windows(&[query(1, 5, 100), query(9, 5, 100)], CHAIN, 4)
        .await;
    assert!(matches!(answers, Err(NodeError::Transport(_))));
    fixture.close().await;
}

#[tokio::test]
async fn absence_needs_the_head_past_the_grace_and_the_window_held_before_and_after() {
    for (heights, floors, absent) in [
        ([104, 104], [6, 6], false),
        ([104, 105], [6, 6], false),
        ([105, 105], [6, 6], true),
        ([110, 110], [7, 7], false),
        ([110, 110], [6, 7], false),
        ([110, 110], [0, 6], true),
    ] {
        let (fixture, _) = page_service(Page {
            heights,
            floors,
            ..Default::default()
        })
        .await;
        let queries = [query(1, 5, 100), query(2, 5, 100), query(3, 5, 100)];
        let answers = fixture
            .client
            .blocks_in_registration_windows(&queries, CHAIN, 4)
            .await
            .unwrap();
        assert_eq!(answers[0].is_ok(), absent, "{heights:?} {floors:?}");
        assert_eq!(answers[1].is_ok(), absent, "{heights:?} {floors:?}");
        assert!(
            answers[2].as_ref().unwrap().is_some(),
            "positive facts stay usable"
        );
        fixture.close().await;
    }
}

#[tokio::test]
async fn page_lookups_run_bounded_in_parallel_and_spaced() {
    let (fixture, page) = page_service(Page {
        delay: Duration::from_millis(100),
        ..base()
    })
    .await;
    let queries = vec![query(1, 5, 100); 40];
    let started = std::time::Instant::now();
    let answers = fixture
        .client
        .blocks_in_registration_windows(&queries, CHAIN, 4)
        .await
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(195));
    assert!(
        answers
            .iter()
            .all(|answer| answer.as_ref().unwrap().is_none())
    );
    assert_eq!(page.most.load(Ordering::SeqCst), 8);
    fixture.close().await;
}
