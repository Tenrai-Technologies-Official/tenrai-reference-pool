use super::*;
use crate::{
    db::{
        self,
        accepted::{AcceptedWork, FoundWork, tests::request},
    },
    pow::template::block_id,
    test_support::temp_path,
};
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};

#[tokio::test]
async fn optional_stage_cache_is_bounded_and_monotonic_without_controlling_money() {
    let path = temp_path("block-stage").with_extension("sqlite");
    let (writer, reader, thread) = db::open(&path).unwrap();
    let blocks = Blocks::new(reader.clone());
    let id = Hash384([1; 48]);
    blocks.advance(id, Stage::Registered);
    blocks.advance(id, Stage::Executed);
    blocks.advance(id, Stage::Registered);
    assert_eq!(blocks.stage(&id), Some(Stage::Executed));
    for n in 0..10_000_u64 {
        let mut hash = [0; 48];
        hash[..8].copy_from_slice(&n.to_le_bytes());
        blocks.advance(Hash384(hash), Stage::Registered);
    }
    assert!(blocks.stages.lock().unwrap().len() <= 4096);
    // A display-cache row never invents an unpaid block or a reward.
    assert!(blocks.get(id).await.unwrap().is_none());
    blocks.close(&id);
    assert_eq!(blocks.stage(&id), None);
    drop(blocks);
    drop(reader);
    drop(writer);
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    for suffix in ["", "-wal", "-shm"] {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(name));
    }
}

fn found_block(number: u64) -> AcceptedWork {
    let mut work = request(number, Mode::Pplns, "owner");
    work.found = Some(FoundWork {
        header: work.header,
        body_hex: "00".into(),
        height: 10,
        window_end: work.window_end,
        network_difficulty: 1000,
        window_work: 1000,
        fee_bps: 100,
    });
    work
}

/// A node that accepts every candidate and remembers each submission.
async fn candidate_node() -> (NodeClient, Arc<Mutex<Vec<Hash384>>>) {
    let submitted = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&submitted);
    let router = Router::new().route(
        "/v1/mining/candidates",
        post(move |Json(request): Json<Value>| {
            let seen = Arc::clone(&seen);
            async move {
                let header: [u8; 312] = hex::decode(request["header_hex"].as_str().unwrap())
                    .unwrap()
                    .try_into()
                    .unwrap();
                let id = block_id(&header);
                seen.lock().unwrap().push(id);
                Json(json!({"block_id": id.to_hex(), "status": "accepted"}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url: url::Url = format!("http://{}/", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (NodeClient::new(url.clone(), url).unwrap(), submitted)
}

fn outbox(writer: &Writer, reader: &Reader, node: NodeClient) -> (Outbox, watch::Sender<bool>) {
    let (stop, shutdown) = watch::channel(false);
    let outbox = Outbox {
        reader: reader.clone(),
        writer: writer.clone(),
        heights: watch::channel(10).1,
        shutdown,
        tally: Arc::new(Tally::default()),
        node,
        slot: 0,
        workers: 1,
    };
    (outbox, stop)
}

async fn until_submitted(submitted: &Mutex<Vec<Hash384>>, count: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while submitted.lock().unwrap().len() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{count} submissions"));
}

fn distinct(submitted: &Mutex<Vec<Hash384>>) -> (usize, usize) {
    let submitted = submitted.lock().unwrap();
    let unique = submitted.iter().collect::<std::collections::BTreeSet<_>>();
    (submitted.len(), unique.len())
}

fn remove(path: &std::path::Path) {
    for suffix in ["", "-wal", "-shm"] {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(name));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_attempt_record_never_lets_a_block_go_out_twice() {
    let path = temp_path("outbox-pipelined").with_extension("sqlite");
    let (writer, reader, thread) = db::open(&path).unwrap();
    for number in 1..=20 {
        writer.accept(found_block(number)).await.unwrap();
    }
    let (node, submitted) = candidate_node().await;
    let lock = db::connect(&path, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (outbox, stop) = outbox(&writer, &reader, node);
    let task = tokio::spawn(outbox.run());

    // A page is 16 blocks; the rest goes out while the first record still waits for the disk.
    until_submitted(&submitted, 20).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(distinct(&submitted), (20, 20));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let scheduled = || async {
        reader
            .read(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM found_payload WHERE retry_at>0",
                    [],
                    |row| row.get::<_, u64>(0),
                )
            })
            .await
            .unwrap()
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while scheduled().await < 20 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every attempt is still recorded");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(distinct(&submitted), (20, 20));

    stop.send(true).unwrap();
    task.abort();
    let _ = task.await;
    writer.shutdown().await.unwrap();
    drop((reader, writer));
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    remove(&path);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_attempt_record_offers_its_blocks_again() {
    let path = temp_path("outbox-failed-record").with_extension("sqlite");
    let (writer, reader, thread) = db::open(&path).unwrap();
    for number in 1..=3 {
        writer.accept(found_block(number)).await.unwrap();
    }
    let control = db::connect(&path, false).unwrap();
    control
        .execute_batch(
            "CREATE TRIGGER fail_attempt BEFORE UPDATE ON found_payload \
             BEGIN SELECT RAISE(ABORT, 'controlled attempt record failure'); END",
        )
        .unwrap();
    let (node, submitted) = candidate_node().await;
    let (outbox, stop) = outbox(&writer, &reader, node);
    let task = tokio::spawn(outbox.run());
    until_submitted(&submitted, 6).await;
    let (total, unique) = distinct(&submitted);
    assert_eq!(
        unique, 3,
        "a block whose attempt was not written stays fresh"
    );
    assert!(total >= 6);

    control.execute_batch("DROP TRIGGER fail_attempt").unwrap();
    drop(control);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let settled = distinct(&submitted).0;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        distinct(&submitted).0,
        settled,
        "recorded attempts wait for their retry"
    );

    stop.send(true).unwrap();
    task.abort();
    let _ = task.await;
    writer.shutdown().await.unwrap();
    drop((reader, writer));
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    remove(&path);
}
