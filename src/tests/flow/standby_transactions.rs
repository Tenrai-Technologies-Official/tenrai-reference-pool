use super::*;
use std::collections::VecDeque;

fn is_leased(job: &Value) -> bool {
    job["header"]
        .as_str()
        .unwrap()
        .contains(&LEASED_ROOT.to_hex())
}

fn append(jobs: &mut VecDeque<Value>, message: &Value) {
    assert_eq!(
        message["params"]["replaces"],
        jobs.back().unwrap()["job_id"]
    );
    let job = message["params"]["job"].clone();
    assert!(jobs.iter().all(|known| known["job_id"] != job["job_id"]));
    jobs.push_back(job);
}

async fn fill_window(client: &mut Client, jobs: &mut VecDeque<Value>, length: usize) {
    while jobs.len() < length {
        let message = client.read().await;
        if message["method"] == "mining.standby" {
            append(jobs, &message);
        }
    }
}

async fn submit(client: &mut Client, jobs: &VecDeque<Value>, id: u64) -> (Value, Hash384) {
    let job = jobs.front().unwrap();
    let (nonce, block) = client.block_proof(job, 0);
    let params = json!(["rig", job["job_id"], hex::encode(nonce)]);
    client
        .writer
        .write_all(
            (json!({"id":id,"method":"mining.submit","params":params}).to_string() + "\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    (params, block)
}

/// The block's prepared successor may follow at once; its answer waits for the durable commit.
async fn confirm(client: &mut Client, jobs: &mut VecDeque<Value>, id: u64) {
    let (mut accepted, mut promoted) = (false, false);
    while !accepted || !promoted {
        let message = client.read().await;
        if message["id"] == id {
            assert_eq!(message["result"], true, "{message}");
            accepted = true;
        } else if message["method"] == "mining.standby" {
            append(jobs, &message);
        } else if message["method"] == "mining.notify" {
            assert!(!promoted, "one successor per block: {message}");
            jobs.pop_front().unwrap();
            assert_eq!(message["params"], *jobs.front().unwrap());
            promoted = true;
        }
    }
}

async fn prepare(rig: &Rig) -> (Client, VecDeque<Value>) {
    prepare_on(rig, 0, 6).await
}

/// A native miner on `listener` (0 PPLNS, 1 SOLO) with a standby window of `window` jobs.
async fn prepare_on(rig: &Rig, listener: usize, window: usize) -> (Client, VecDeque<Value>) {
    let mut client = Client::connect(rig.config.listeners[listener].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([window])).await["result"],
        true
    );
    let offered = client.submit_block().await;
    let mut jobs = VecDeque::from([client.job.clone().unwrap()]);
    for offer in offered {
        append(&mut jobs, &offer);
    }
    fill_window(&mut client, &mut jobs, window + 1).await;
    (client, jobs)
}

async fn get_browser_job(url: &str, origin: &str) -> Value {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{
        connect_async,
        tungstenite::{Message, client::IntoClientRequest, http::header::ORIGIN},
    };

    let mut socket = until("the browser mining socket", async || {
        let mut request = url.into_client_request().unwrap();
        request
            .headers_mut()
            .insert(ORIGIN, origin.parse().unwrap());
        connect_async(request).await.ok().map(|(stream, _)| stream)
    })
    .await;
    let subscription = json!({"id":1,"method":"mining.subscribe","params":[
        "flow-browser/1","flow",crate::pow::tenq::ALGORITHM_ID,crate::pow::tenq::SPEC_REVISION]});
    let authorization = json!({"id":2,"method":"mining.authorize","params":[format!("{}.browser", address(10)), "x"]});
    for request in [subscription, authorization] {
        socket
            .send(Message::Text(request.to_string().into()))
            .await
            .unwrap();
    }
    loop {
        let message = tokio::time::timeout(WAIT, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let value: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
        if value["id"] == 1 {
            assert!(value["result"].get("standby_window").is_none());
        }
        if value["method"] == "mining.notify" {
            return value["params"].clone();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_native_winner_gets_one_exclusive_leased_tail() {
    exclusive_leased_tail(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_solo_winner_gets_one_exclusive_leased_tail_too() {
    exclusive_leased_tail(1).await;
}

async fn exclusive_leased_tail(listener: usize) {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let (mut client, mut jobs) = prepare_on(&rig, listener, 6).await;
    let before = {
        let mut chain = rig.node.chain.lock().unwrap();
        chain.leased = true;
        chain.transaction_templates
    };

    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (submitted, _) = submit(&mut client, &jobs, 6901).await;
    // The empty successor follows at once; the answer and the leased tail wait for the commit.
    let promoted = client.read().await;
    assert_eq!(promoted["method"], "mining.notify");
    jobs.pop_front().unwrap();
    assert_eq!(promoted["params"], *jobs.front().unwrap());
    assert!(
        tokio::time::timeout(Duration::from_millis(80), async {
            loop {
                let message = client.read().await;
                assert!(message["id"].is_null(), "{message}");
                if message["method"] == "mining.standby" {
                    append(&mut jobs, &message);
                }
            }
        })
        .await
        .is_err()
    );
    assert_eq!(rig.node.chain.lock().unwrap().transaction_templates, before);
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    loop {
        let message = client.read().await;
        if message["id"] == 6901 {
            assert_eq!(message["result"], true, "{message}");
            break;
        }
        if message["method"] == "mining.standby" {
            append(&mut jobs, &message);
        }
    }
    fill_window(&mut client, &mut jobs, 7).await;
    assert!(jobs.iter().all(|job| !is_leased(job)));

    let duplicate = client.call("mining.submit", submitted).await;
    assert_eq!(duplicate["result"], true);
    assert_eq!(rig.node.chain.lock().unwrap().transaction_templates, before);

    submit(&mut client, &jobs, 6902).await;
    confirm(&mut client, &mut jobs, 6902).await;
    fill_window(&mut client, &mut jobs, 7).await;
    assert_eq!(jobs.iter().filter(|job| is_leased(job)).count(), 1);
    assert!(is_leased(jobs.back().unwrap()));
    assert_eq!(
        rig.node.chain.lock().unwrap().transaction_templates,
        before + 1
    );

    let mut next_id = 6903;
    while !is_leased(jobs.front().unwrap()) {
        submit(&mut client, &jobs, next_id).await;
        confirm(&mut client, &mut jobs, next_id).await;
        next_id += 1;
    }
    let (_, block) = submit(&mut client, &jobs, next_id).await;
    loop {
        let answer = client.read().await;
        if answer["id"] == next_id {
            assert_eq!(answer["result"], true, "{answer}");
            break;
        }
    }
    until("the leased block is delivered", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transaction_standby_successors_are_durable_before_the_batch_reply() {
    let rig = rig().await;
    rig.node.chain.lock().unwrap().leased = true;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([6, true])).await["result"],
        true
    );
    let mut offers = client.submit_block().await.into_iter();
    let (active, offer) = loop {
        let frame = match offers.next() {
            Some(frame) => frame,
            None => client.read().await,
        };
        let active = client.job.as_ref().unwrap();
        if frame["method"] == "mining.standby" && frame["params"]["replaces"] == active["job_id"] {
            break (active.clone(), frame);
        }
    };
    let next = &offer["params"]["job"];
    assert_eq!(next["registration_height"], active["registration_height"]);
    assert!(is_leased(&active) && is_leased(next));
    assert_eq!(offer["params"]["batchable"], true);

    // With quick template fetches the successor can arrive before the new active job.
    let tail_offer = match offers.next() {
        Some(frame) => frame,
        None => client.read().await,
    };
    assert_eq!(tail_offer["method"], "mining.standby");
    assert_eq!(tail_offer["params"]["replaces"], next["job_id"]);
    assert_eq!(tail_offer["params"]["batchable"], true);
    let tail = &tail_offer["params"]["job"];
    assert!(is_leased(tail));
    assert_eq!(tail["registration_height"], active["registration_height"]);

    let (first_nonce, first) = client.block_proof(&active, 10);
    let (next_nonce, second) = client.block_proof(next, 20);
    let (tail_nonce, third) = client.block_proof(tail, 30);
    assert_ne!(first, second);
    assert_ne!(second, third);
    assert_ne!(first, third);
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let batch = json!({"id": 6951, "method": "mining.submit_batch", "params": [
        [6951, active["job_id"], hex::encode(first_nonce)],
        [6952, next["job_id"], hex::encode(next_nonce)],
        [6953, tail["job_id"], hex::encode(tail_nonce)]
    ]});
    client
        .writer
        .write_all((batch.to_string() + "\n").as_bytes())
        .await
        .unwrap();
    // Nothing answers the batch before its blocks are durable; successors and offers may come.
    while let Ok(line) =
        tokio::time::timeout(Duration::from_millis(80), client.lines.next_line()).await
    {
        let frame: Value = serde_json::from_str(&line.unwrap().unwrap()).unwrap();
        assert!(frame["id"].is_null(), "{frame}");
    }
    assert!(!rig.node.candidates().contains(&first));
    assert!(!rig.node.candidates().contains(&second));
    assert!(!rig.node.candidates().contains(&third));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    for id in [6951, 6952, 6953] {
        loop {
            let frame = client.read().await;
            if frame["id"] == id {
                assert_eq!(frame["result"], true, "{frame}");
                break;
            }
        }
        let database = crate::db::connect(&rig.database, true).unwrap();
        let durable: u64 = database
            .query_row(
                "SELECT COUNT(*) FROM blocks WHERE hash IN (?1, ?2, ?3)",
                rusqlite::params![first.to_hex(), second.to_hex(), third.to_hex()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(durable, 3);
    }
    until("the transaction blocks reach the node", async || {
        let candidates = rig.node.candidates();
        [first, second, third]
            .iter()
            .all(|block| candidates.contains(block))
            .then_some(())
    })
    .await;
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batching_miner_gets_transaction_successors_up_to_its_window() {
    let rig = rig().await;
    rig.node.chain.lock().unwrap().leased = true;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([4, true])).await["result"],
        true
    );
    let mut offers = client.submit_block().await.into_iter();
    let mut jobs = VecDeque::new();
    tokio::time::timeout(WAIT, async {
        while jobs.len() < 5 {
            let frame = match offers.next() {
                Some(frame) => frame,
                None => client.read().await,
            };
            if frame["method"] != "mining.standby" {
                continue;
            }
            if jobs.is_empty() {
                let active = client.job.clone().unwrap();
                if frame["params"]["replaces"] != active["job_id"] {
                    continue;
                }
                jobs.push_back(active);
            } else if frame["params"]["replaces"] != jobs.back().unwrap()["job_id"] {
                continue;
            }
            assert_eq!(frame["params"]["batchable"], true);
            let job = frame["params"]["job"].clone();
            assert!(is_leased(&job));
            jobs.push_back(job);
        }
    })
    .await
    .expect("four transaction successors, not two");
    let leased = jobs
        .iter()
        .skip(1)
        .map(|job| job["job_id"].as_str().unwrap());
    assert_eq!(leased.collect::<std::collections::BTreeSet<_>>().len(), 4);
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_optional_template_keeps_normal_jobs_and_the_empty_window_available() {
    let mut rig = rig().await;
    let origin = "https://miner.example";
    rig.config.web_origins = crate::stratum::WebOrigins::parse(&[origin.into()]).unwrap();
    rig.config.listeners[1].web = true;
    let browser = format!("ws://{}/", rig.config.listeners[1].address);
    let (stop, pool) = start(&rig.config);
    let (mut client, mut jobs) = prepare(&rig).await;
    submit(&mut client, &jobs, 6911).await;
    confirm(&mut client, &mut jobs, 6911).await;
    fill_window(&mut client, &mut jobs, 7).await;
    rig.node.templates_answered().await;
    let (started, waiting) = oneshot::channel();
    let (release, paused) = oneshot::channel();
    {
        let mut chain = rig.node.chain.lock().unwrap();
        chain.leased = true;
        chain.next_transaction_template = Some((started, paused));
    }

    submit(&mut client, &jobs, 6912).await;
    confirm(&mut client, &mut jobs, 6912).await;
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    let (legacy, browser) = tokio::join!(
        async {
            let mut legacy = Client::connect(rig.config.listeners[0].address.port()).await;
            legacy.login(&format!("{}.plain", address(9))).await;
            legacy.job.unwrap()
        },
        get_browser_job(&browser, origin)
    );
    assert!(is_leased(&legacy));
    assert!(is_leased(&browser));
    fill_window(&mut client, &mut jobs, 7).await;
    assert!(jobs.iter().all(|job| !is_leased(job)));
    let _ = release.send(());
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_or_old_cut_tail_cannot_replace_its_confirmed_parent() {
    for expires in [true, false] {
        let mut rig = rig().await;
        // Give the leased tail time to arrive.
        rig.config.lease_probe_timeout = Some(WAIT);
        let (stop, pool) = start(&rig.config);
        let (mut client, mut jobs) = prepare(&rig).await;
        rig.node.templates_answered().await;
        rig.node.chain.lock().unwrap().leased = true;
        for id in [6921, 6922] {
            submit(&mut client, &jobs, id).await;
            confirm(&mut client, &mut jobs, id).await;
            fill_window(&mut client, &mut jobs, 7).await;
        }
        let tail = jobs.back().unwrap().clone();
        assert!(is_leased(&tail));
        let mut id = 6923;
        while jobs.len() > 2 {
            submit(&mut client, &jobs, id).await;
            confirm(&mut client, &mut jobs, id).await;
            id += 1;
        }
        rig.node.chain.lock().unwrap().leased = false;
        let mut prior = None;
        if expires {
            tokio::time::sleep(crate::work::TEMPLATE_LEASE).await;
            let (params, _) = submit(&mut client, &jobs, id).await;
            prior = Some(params);
        } else {
            rig.node.cut(&[]);
        }
        // The next job may come before the block's answer.
        let (mut accepted, mut moved) = (false, false);
        while !moved || (expires && !accepted) {
            let row = client.read().await;
            if row["id"] == id {
                assert_eq!(row["result"], true, "{row}");
                accepted = true;
            } else if row["method"] == "mining.notify" && !moved {
                let offer = &row["params"];
                assert_ne!(offer["job_id"], tail["job_id"]);
                if expires
                    || offer["registration_height"].as_u64() > tail["registration_height"].as_u64()
                {
                    assert!(!is_leased(offer));
                    moved = true;
                }
            }
        }
        let replay = if let Some(prior) = prior {
            assert!(accepted);
            prior
        } else {
            let (prior, _) = submit(&mut client, &jobs, id).await;
            loop {
                let row = client.read().await;
                if row["id"] == id {
                    assert_eq!(row["result"], true, "{row}");
                    break;
                }
                assert_ne!(row["params"]["job_id"], tail["job_id"]);
            }
            prior
        };
        assert_eq!(client.call("mining.submit", replay).await["result"], true);
        let _ = stop.send(());
        pool.await.unwrap().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_window_gets_one_leased_successor_after_a_win() {
    for (listener, window) in [(0, 1), (0, 2), (1, 1), (1, 2)] {
        let rig = rig().await;
        let (stop, pool) = start(&rig.config);
        let (mut client, mut jobs) = prepare_on(&rig, listener, window).await;
        rig.node.chain.lock().unwrap().leased = true;
        let mut next_id = 7001;
        while !jobs.iter().any(is_leased) {
            assert!(
                next_id < 7006,
                "window {window} on {listener} never got a leased successor"
            );
            submit(&mut client, &jobs, next_id).await;
            confirm(&mut client, &mut jobs, next_id).await;
            fill_window(&mut client, &mut jobs, window + 1).await;
            next_id += 1;
        }
        assert_eq!(jobs.iter().filter(|job| is_leased(job)).count(), 1);
        while !is_leased(jobs.front().unwrap()) {
            submit(&mut client, &jobs, next_id).await;
            confirm(&mut client, &mut jobs, next_id).await;
            next_id += 1;
        }
        let (_, block) = submit(&mut client, &jobs, next_id).await;
        loop {
            let answer = client.read().await;
            if answer["id"] == next_id {
                assert_eq!(answer["result"], true, "{answer}");
                break;
            }
        }
        until("the leased block is delivered", async || {
            rig.node.candidates().contains(&block).then_some(())
        })
        .await;
        let _ = stop.send(());
        pool.await.unwrap().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_batching_miner_leases_no_successor_it_cannot_reach() {
    let rig = rig().await;
    {
        let mut chain = rig.node.chain.lock().unwrap();
        chain.leased = true;
        chain.network_difficulty = Some(1 << 40);
    }
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([4, true])).await["result"],
        true
    );
    tokio::time::timeout(WAIT, async {
        while !client.job.as_ref().is_some_and(is_leased) {
            client.read().await;
        }
    })
    .await
    .expect("the active job carries a transaction");
    let job = client.job.clone().unwrap();
    let nonce = client.share_nonce();
    let id = client
        .send(
            "mining.submit",
            json!(["rig", job["job_id"], hex::encode(nonce)]),
        )
        .await;
    let mut offers = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while offers.len() < 4 {
            let message = client.read().await;
            if message["id"] == id {
                assert_eq!(message["result"], true, "{message}");
            } else if message["method"] == "mining.standby" {
                offers.push(message["params"]["job"].clone());
            }
        }
    })
    .await;
    assert!(!offers.is_empty(), "the window still gets successors");
    assert!(
        offers.iter().all(|job| !is_leased(job)),
        "a miner that finds a block every few hours leased a successor"
    );
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}
