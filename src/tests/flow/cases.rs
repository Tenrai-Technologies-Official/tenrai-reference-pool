use super::*;
use crate::stratum::protocol::RejectReason;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opted_in_idle_job_credits_only_two_nonce_distinct_blocks() {
    let mut rig = rig().await;
    // Keep commit latency outside the second-block deadline.
    rig.config.second_block_window = Some(WAIT);
    rig.node.chain.lock().unwrap().report_idle_mempool = true;
    let (stop, pool) = start(&rig.config);
    let port = rig.config.listeners[0].address.port();
    let miner = address(5);
    let mut client = Client::connect(port).await;
    let subscribed = client.login(&format!("{miner}.rig")).await;
    assert_eq!(subscribed["empty_burst_v1"], true);
    assert!(client.job.as_ref().unwrap().get("block_quota").is_none());
    assert_eq!(
        client.call("mining.enable_empty_burst", json!([])).await["result"],
        true
    );
    until("the event stream", async || {
        (rig.node.listeners() > 0).then_some(())
    })
    .await;
    rig.node.cut(&[]);
    let job = loop {
        let message = client.read().await;
        if message["method"] == "mining.notify" && message["params"]["block_quota"] == 2 {
            break message["params"].clone();
        }
    };
    assert_eq!(job["single_block"], true);

    let mut start_nonce = 0;
    let mut nonces = Vec::new();
    let mut blocks = Vec::new();
    for _ in 0..3 {
        let (nonce, block) = client.block_proof(&job, start_nonce);
        start_nonce = u64::from_le_bytes(nonce[..8].try_into().unwrap()) + 1;
        nonces.push(hex::encode(nonce));
        blocks.push(block);
    }
    let mut submissions = Vec::new();
    for nonce in &nonces {
        submissions.push(
            client
                .send("mining.submit", json!(["rig", job["job_id"], nonce]))
                .await,
        );
    }
    let mut results = Vec::new();
    while results.len() < submissions.len() {
        let message = client.read().await;
        if message["id"]
            .as_u64()
            .is_some_and(|id| submissions.contains(&id))
        {
            results.push(message);
        }
    }
    assert_eq!(results[0]["result"], true, "{results:?}");
    assert_eq!(results[1]["result"], true, "{results:?}");
    assert_eq!(results[2]["error"][0], 21, "{results:?}");
    until("both exact candidates", async || {
        let received = rig.node.candidates();
        (received.contains(&blocks[0]) && received.contains(&blocks[1])).then_some(())
    })
    .await;
    assert!(!rig.node.candidates().contains(&blocks[2]));

    let mut reconnected = Client::connect(port).await;
    reconnected.login(&format!("{miner}.reconnected")).await;
    for nonce in &nonces[..2] {
        let replay = reconnected
            .call(
                "mining.submit",
                json!(["reconnected", job["job_id"], nonce]),
            )
            .await;
        assert_eq!(replay["result"], true, "{replay}");
    }
    let connection = crate::db::connect(&rig.database, true).unwrap();
    let credited: (u64, u64) = connection
        .query_row(
            "SELECT (SELECT COUNT(*) FROM blocks),(SELECT COUNT(*) FROM accepted_receipts)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(credited, (2, 2));
    drop((connection, reconnected));

    let mut height = job["registration_height"].as_u64().unwrap();
    for (report_idle, leased) in [(false, false), (true, true)] {
        tokio::time::sleep(HINT_SPACING).await;
        {
            let mut chain = rig.node.chain.lock().unwrap();
            chain.report_idle_mempool = report_idle;
            chain.leased = leased;
        }
        rig.node.cut(&[]);
        height += 1;
        loop {
            let message = client.read().await;
            let params = &message["params"];
            if message["method"] == "mining.notify" && params["registration_height"] == height {
                assert!(params.get("block_quota").is_none(), "{params}");
                assert_eq!(params["single_block"], true);
                break;
            }
        }
    }
    drop(client);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consumed_idle_burst_offers_same_cut_standby_during_the_second_commit() {
    check_idle_burst_standby(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_idle_block_offers_same_cut_standby_before_the_second_proof() {
    check_idle_burst_standby(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_burst_offers_a_replacement_delivered_during_the_second_commit() {
    check_idle_burst_standby(true, true).await;
}

async fn check_idle_burst_standby(submit_second: bool, late: bool) {
    let mut rig = rig().await;
    if submit_second {
        // Exclude database lock and verification delays from the test deadline.
        rig.config.second_block_window = Some(WAIT);
    }
    rig.node.chain.lock().unwrap().report_idle_mempool = true;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([6, true])).await["result"],
        true
    );
    assert_eq!(
        client.call("mining.enable_empty_burst", json!([])).await["result"],
        true
    );
    until("the event stream", async || {
        (rig.node.subscriptions() > 0).then_some(())
    })
    .await;
    rig.node.cut(&[]);
    let old = loop {
        let frame = client.read().await;
        if frame["method"] == "mining.notify" && frame["params"]["block_quota"] == 2 {
            break frame["params"].clone();
        }
    };
    let (first_nonce, first_block) = client.block_proof(&old, 0);
    let after_first = u64::from_le_bytes(first_nonce[..8].try_into().unwrap()) + 1;
    let (second_nonce, second_block) = client.block_proof(&old, after_first);
    let first = json!(["rig", old["job_id"], hex::encode(first_nonce)]);
    let second = json!(["rig", old["job_id"], hex::encode(second_nonce)]);
    let (requested, request) = oneshot::channel();
    let (release, paused) = oneshot::channel();
    rig.node.chain.lock().unwrap().next_transaction_template = Some((requested, paused));
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let first_id = client.send("mining.submit", first.clone()).await;
    tokio::time::timeout(WAIT, request).await.unwrap().unwrap();
    let http = crate::tls::http_client(Duration::from_secs(2)).unwrap();
    let metrics = format!("http://{}/metrics", rig.config.web.unwrap());
    let release = if late {
        Some(release)
    } else {
        let prefetched_since = crate::db::now_millis();
        release.send(()).unwrap();
        until("the same-cut replacement", async || {
            let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
            let age = text
                .lines()
                .find_map(|line| line.strip_prefix("tenrai_pool_job_age_seconds "))?
                .parse::<f64>()
                .ok()?;
            (crate::db::now_millis().saturating_sub((age * 1_000.0).round() as u64)
                >= prefetched_since)
                .then_some(())
        })
        .await;
        None
    };
    lock.execute_batch("COMMIT").unwrap();
    loop {
        let frame = client.read().await;
        if frame["id"] == first_id {
            assert_eq!(frame["result"], true, "{frame}");
            break;
        }
        assert_ne!(frame["method"], "mining.standby");
    }

    if !submit_second {
        drop(lock);
        let mut offer = None;
        let started = Instant::now();
        let successor = loop {
            let frame = client.read().await;
            if frame["method"] == "mining.standby" {
                assert!(offer.is_none());
                assert_eq!(frame["params"]["replaces"], old["job_id"]);
                assert!(frame["params"].get("batchable").is_none());
                assert!(frame["params"]["job"].get("block_quota").is_none());
                offer = Some((frame["params"]["job"].clone(), started.elapsed()));
            }
            if frame["method"] == "mining.notify" {
                break frame["params"].clone();
            }
        };
        assert_eq!(successor["registration_height"], old["registration_height"]);
        assert_ne!(successor["job_id"], old["job_id"]);
        assert_eq!(client.call("mining.submit", second).await["error"][0], 21);
        assert_eq!(client.call("mining.submit", first).await["result"], true);
        let (nonce, next_block) = client.block_proof(&successor, 0);
        let next = json!(["rig", successor["job_id"], hex::encode(nonce)]);
        assert_eq!(client.call("mining.submit", next).await["result"], true);
        until("the two committed blocks", async || {
            let blocks = rig.node.candidates();
            (blocks.contains(&first_block) && blocks.contains(&next_block)).then_some(())
        })
        .await;
        assert!(!rig.node.candidates().contains(&second_block));
        let read = crate::db::connect(&rig.database, true).unwrap();
        let credits: u64 = read
            .query_row("SELECT COUNT(*) FROM accepted_receipts", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(credits, 2);
        drop((client, read));
        stop.send(()).unwrap();
        pool.await.unwrap().unwrap();
        let (offered, elapsed) =
            offer.expect("a standby offered without submitting a second proof");
        assert_eq!(offered, successor);
        eprintln!("same-cut standby after first durable reply: {elapsed:?}");
        return;
    }

    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let templates = rig.node.templates();
    let second_id = client.send("mining.submit", second.clone()).await;
    if let Some(release) = release {
        until("the second block held by the writer", async || {
            let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
            text.lines()
                .any(|line| line == "tenrai_pool_test_acceptance_writes_in_flight 1")
                .then_some(())
        })
        .await;
        release.send(()).unwrap();
    }
    let started = Instant::now();
    let offer = tokio::time::timeout(Duration::from_millis(450), async {
        loop {
            let frame = client.read().await;
            assert_ne!(frame["id"], second_id);
            assert_ne!(frame["method"], "mining.notify");
            if frame["method"] == "mining.standby" {
                assert_eq!(frame["params"]["replaces"], old["job_id"]);
                assert!(frame["params"].get("batchable").is_none());
                let ready = frame["params"]["job"].clone();
                assert_eq!(ready["registration_height"], old["registration_height"]);
                assert_ne!(ready["job_id"], old["job_id"]);
                assert!(ready["block_quota"].is_null());
                break ready;
            }
        }
    })
    .await
    .ok();
    let before_commit = offer.as_ref().map(|_| started.elapsed());
    let read = crate::db::connect(&rig.database, true).unwrap();
    let count = |db: &rusqlite::Connection| -> u64 {
        db.query_row("SELECT COUNT(*) FROM accepted_receipts", [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    assert_eq!(count(&read), 1);
    assert_eq!(rig.node.templates(), templates);
    assert!(!rig.node.candidates().contains(&second_block));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);

    let mut second_acked = false;
    let successor = loop {
        let frame = client.read().await;
        if frame["id"] == second_id {
            assert_eq!(frame["result"], true, "{frame}");
            second_acked = true;
        }
        if frame["method"] == "mining.notify" {
            assert!(second_acked);
            break frame["params"].clone();
        }
    };
    if let Some(offer) = &offer {
        assert_eq!(&successor, offer);
    }
    let (nonce, third_block) = client.block_proof(&successor, 0);
    let third = json!(["rig", successor["job_id"], hex::encode(nonce)]);
    for proof in [third, first, second] {
        assert_eq!(client.call("mining.submit", proof).await["result"], true);
    }
    let after_second = u64::from_le_bytes(second_nonce[..8].try_into().unwrap()) + 1;
    let (nonce, stale) = client.block_proof(&old, after_second);
    let proof = json!(["rig", old["job_id"], hex::encode(nonce)]);
    assert_eq!(client.call("mining.submit", proof).await["error"][0], 21);
    assert_eq!(count(&read), 3);
    until("the three committed blocks", async || {
        let blocks = rig.node.candidates();
        [first_block, second_block, third_block]
            .iter()
            .all(|block| blocks.contains(block))
            .then_some(())
    })
    .await;
    assert!(!rig.node.candidates().contains(&stale));
    drop(read);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
    eprintln!("two-proof standby notice before the second commit: {before_commit:?}");
    assert!(before_commit.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn current_empty_work_reaches_a_waiting_miner_during_an_ordinary_fetch() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let port = rig.config.listeners[0].address.port();
    let mut warm = Client::connect(port).await;
    warm.login(&format!("{}.warm", address(8))).await;
    let previous = warm.job.as_ref().unwrap()["registration_height"]
        .as_u64()
        .unwrap();
    drop(warm);
    until("the event stream", async || {
        (rig.node.subscriptions() > 0).then_some(())
    })
    .await;

    let (empty_started, empty_request) = oneshot::channel();
    let (release_empty, empty_pause) = oneshot::channel();
    let (ordinary_started, ordinary_request) = oneshot::channel();
    let (release_ordinary, ordinary_pause) = oneshot::channel();
    {
        let mut chain = rig.node.chain.lock().unwrap();
        chain.next_empty_template = Some((empty_started, empty_pause));
        chain.next_transaction_template = Some((ordinary_started, ordinary_pause));
        chain.leased = true;
    }
    rig.node.cut(&[]);
    tokio::time::timeout(WAIT, empty_request)
        .await
        .unwrap()
        .unwrap();

    let mut client = Client::connect(port).await;
    let subscription = client
        .call(
            "mining.subscribe",
            json!([
                "flow-miner/1",
                "flow",
                crate::pow::tenq::ALGORITHM_ID,
                crate::pow::tenq::SPEC_REVISION
            ]),
        )
        .await;
    client.prefix = hex::decode(subscription["result"]["nonce_prefix"].as_str().unwrap()).unwrap();
    let login = format!("{}.rig", address(8));
    assert_eq!(
        client.call("mining.authorize", json!([login, "x"])).await["result"],
        true
    );
    tokio::time::timeout(WAIT, ordinary_request)
        .await
        .unwrap()
        .unwrap();

    let http = crate::tls::http_client(Duration::from_secs(2)).unwrap();
    let metrics = format!("http://{}/metrics", rig.config.web.unwrap());
    let last_ordinary_age = || async {
        http.get(&metrics)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("tenrai_pool_job_age_seconds "))
            .unwrap()
            .parse::<f64>()
            .unwrap()
    };
    let before = last_ordinary_age().await;
    let started = Instant::now();
    release_empty.send(()).unwrap();
    let fallback = tokio::time::timeout(Duration::from_millis(450), async {
        loop {
            let frame = client.read().await;
            if frame["method"] == "mining.notify" {
                break frame["params"].clone();
            }
        }
    })
    .await
    .ok();
    let fallback_elapsed = fallback.as_ref().map(|_| started.elapsed());
    assert!(last_ordinary_age().await >= before);
    if let Some(job) = fallback {
        assert_eq!(job["registration_height"], previous + 1);
        assert!(job["single_block"] == true && job.get("block_quota").is_none());
        assert!(
            !job["header"]
                .as_str()
                .unwrap()
                .contains(&LEASED_ROOT.to_hex())
        );
        let (nonce, block) = client.block_proof(&job, 0);
        let receipt = client
            .call(
                "mining.submit",
                json!(["rig", job["job_id"], hex::encode(nonce)]),
            )
            .await;
        assert_eq!(receipt["result"], true);
        until("the fallback block", async || {
            rig.node.candidates().contains(&block).then_some(())
        })
        .await;
    }

    release_ordinary.send(()).unwrap();
    loop {
        let frame = client.read().await;
        if frame["method"] == "mining.notify"
            && frame["params"]["header"]
                .as_str()
                .unwrap()
                .contains(&LEASED_ROOT.to_hex())
        {
            assert_eq!(frame["params"]["registration_height"], previous + 1);
            break;
        }
    }
    drop(client);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
    eprintln!("current filler before ordinary RPC release: {fallback_elapsed:?}");
    assert!(
        fallback_elapsed.is_some(),
        "verified current filler must reach the waiting miner"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shares_blocks_credits_and_payouts_flow_end_to_end() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let pplns_port = rig.config.listeners[0].address.port();
    let solo_port = rig.config.listeners[1].address.port();
    let miner = address(5);
    let soloist = address(6);

    let mut stranger = Client::connect(pplns_port).await;
    stranger
        .call(
            "mining.subscribe",
            json!([
                "flow-miner/1",
                "",
                crate::pow::tenq::ALGORITHM_ID,
                crate::pow::tenq::SPEC_REVISION
            ]),
        )
        .await;
    let refused = stranger
        .call("mining.authorize", json!(["trai1qyqswpc8qurswpc8qurswpc8qurswpc8qurswpc8qurswpc8qurswpc8qurswpc8qurscucsz2.rig", "x"]))
        .await;
    assert_eq!(
        refused["error"][0], 27,
        "a mainnet address is refused on development"
    );
    let garbage = stranger
        .call("mining.authorize", json!(["dtrai1notanaddress.rig", "x"]))
        .await;
    assert_eq!(garbage["error"][0], 27);

    let mut client = Client::connect(pplns_port).await;
    let subscribed = client.login(&format!("{miner}.rig")).await;
    assert_eq!(subscribed["pool_address"], address(POOL));
    let job = client.job.clone().unwrap();
    let nonce = hex::encode(client.share_nonce());
    let first = client
        .call("mining.submit", json!(["rig", job["job_id"], nonce]))
        .await;
    assert_eq!(first["result"], true);
    let duplicate = client
        .call("mining.submit", json!(["rig", job["job_id"], nonce]))
        .await;
    assert_eq!(
        duplicate["result"], true,
        "a durable retry returns its original receipt"
    );
    let mut reconnect = Client::connect(pplns_port).await;
    reconnect.login(&format!("{miner}.reconnected")).await;
    let retry = reconnect
        .call(
            "mining.submit",
            json!(["reconnected", job["job_id"], nonce]),
        )
        .await;
    assert_eq!(
        retry["result"], true,
        "a new nonce prefix does not hide the original committed receipt"
    );
    drop(reconnect);
    let connection = crate::db::connect(&rig.database, true).unwrap();
    let durable:(u64,u64,u64)=connection.query_row("SELECT (SELECT COUNT(*) FROM shares),(SELECT COUNT(*) FROM workers),(SELECT SUM(accepted) FROM workers)",[],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?))).unwrap();
    assert_eq!(
        durable,
        (1, 1, 1),
        "neither replay creates another accepted share or worker"
    );
    drop(connection);
    let unknown = client
        .call("mining.submit", json!(["rig", "ab".repeat(48), nonce]))
        .await;
    assert_eq!(unknown["error"][0], 21);
    let foreign = client
        .call(
            "mining.submit",
            json!(["rig", job["job_id"], "00".repeat(32)]),
        )
        .await;
    assert_eq!(
        foreign["error"][0], 26,
        "a nonce without the session prefix is malformed"
    );

    until("the event stream", async || {
        (rig.node.listeners() > 0).then_some(())
    })
    .await;
    let block = client.mine_block(0).await;
    until("the candidate", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    until_stage(&rig.config, block, "found").await;
    rig.node.cut(&[(block, REWARD)]);
    let credited = until("the PPLNS credit", async || {
        let view = miner_view(&rig.config, &miner).await?;
        (view["earned"] != "0.00000000").then_some(view)
    })
    .await;
    assert_eq!(
        credited["earned"], "0.00990000",
        "one miner earns the reward less 1 %"
    );
    assert_eq!(credited["workers"][0]["name"], "rig");

    let mut solo = Client::connect(solo_port).await;
    solo.login(&format!("{soloist}.box")).await;
    let solo_block = solo.mine_block(1_000).await;
    until("the SOLO candidate", async || {
        rig.node.candidates().contains(&solo_block).then_some(())
    })
    .await;
    until_stage(&rig.config, solo_block, "found").await;
    rig.node.cut(&[(solo_block, REWARD)]);
    let solo_view = until("the SOLO credit", async || {
        let view = miner_view(&rig.config, &soloist).await?;
        (view["earned"] != "0.00000000").then_some(view)
    })
    .await;
    assert_eq!(solo_view["earned"], "0.00990000");
    let after = miner_view(&rig.config, &miner).await.unwrap();
    assert_eq!(
        after["earned"], "0.00990000",
        "a SOLO block pays no PPLNS miner"
    );

    let paid = until("both payouts", async || {
        let view = miner_view(&rig.config, &miner).await?;
        let other = miner_view(&rig.config, &soloist).await?;
        (view["paid"] == "0.00990000" && other["paid"] == "0.00990000").then_some(view)
    })
    .await;
    assert_eq!(paid["unpaid"], "0.00000000");
    let sends = rig.daemon.lock().unwrap().sends.clone();
    let total: usize = sends.iter().map(|(_, recipients)| recipients.len()).sum();
    assert_eq!(total, 2, "{sends:?}");
    assert!(
        sends
            .iter()
            .all(|(request, _)| request.starts_with("pool-"))
    );

    let _ = stop.send(());
    pool.await.unwrap().unwrap();
    let (stop, pool) = start(&rig.config);
    let restarted = until("the restarted pool", async || {
        miner_view(&rig.config, &miner).await
    })
    .await;
    assert_eq!(restarted["paid"], "0.00990000");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        rig.daemon.lock().unwrap().sends.len(),
        sends.len(),
        "a restart pays nothing twice"
    );
    let history = get_json(format!("http://{}/api/v1/blocks", rig.config.web.unwrap()))
        .await
        .unwrap();
    let statuses: Vec<&str> = history["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|block| block["status"].as_str().unwrap())
        .collect();
    assert_eq!(statuses, ["confirmed", "confirmed"]);
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
    for suffix in ["", "-wal", "-shm"] {
        let mut name = rig.database.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(name));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_used_leased_body_hands_the_miner_the_empty_template_at_once() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    let leased = LEASED_ROOT.to_hex();
    let carries = |job: &Value| job["header"].as_str().unwrap().contains(&leased);
    assert!(!carries(client.job.as_ref().unwrap()));
    rig.node.chain.lock().unwrap().leased = true;
    rig.node.cut(&[]);
    while !carries(client.job.as_ref().unwrap()) {
        client.read().await;
    }

    let mined = client.job.clone().unwrap();
    let (nonce, _) = client.block_proof(&mined, 0);
    let submitted = client
        .send(
            "mining.submit",
            json!(["rig", mined["job_id"], hex::encode(nonce)]),
        )
        .await;
    // The first job after the block, whether it comes before or after the answer.
    let (mut next, mut answered) = (None, false);
    while next.is_none() || !answered {
        let message = client.read().await;
        if message["id"] == submitted {
            assert_eq!(message["result"], true, "{message}");
            answered = true;
        } else if message["method"] == "mining.notify" && next.is_none() {
            next = Some(message["params"].clone());
        }
    }
    assert!(
        !carries(&next.unwrap()),
        "the miner goes on with the empty template while the next leased one is fetched"
    );
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_next_empty_template_goes_out_while_the_block_receipt_is_pending() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.job.as_ref().unwrap()["single_block"],
        true,
        "an empty template ends with its first block, too"
    );
    let fetched = rig.node.templates();
    rig.node.chain.lock().unwrap().duplicate_next_template = true;

    let previous = client.job.as_ref().unwrap();
    let previous_id = previous["job_id"].clone();
    let (nonce, block) = client.block_proof(previous, 0);

    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let submitted = client
        .send(
            "mining.submit",
            json!(["rig", previous_id, hex::encode(nonce)]),
        )
        .await;
    until(
        "distinct replacement after the node repeats the empty template",
        async || (rig.node.templates() >= fetched + 2).then_some(()),
    )
    .await;
    // The miner moves on during the commit; the answer and the relay wait for it.
    let next = loop {
        let message = client.read().await;
        assert_ne!(
            message["id"], submitted,
            "an answer before the commit: {message}"
        );
        assert_ne!(message["method"], "mining.standby");
        if message["method"] == "mining.notify" {
            break message["params"].clone();
        }
    };
    assert_ne!(next["job_id"], previous_id);
    assert_eq!(next["single_block"], true);
    assert!(!rig.node.candidates().contains(&block));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let receipt = loop {
        let message = client.read().await;
        if message["id"] == submitted {
            break message;
        }
    };
    assert_eq!(receipt["result"], true, "{receipt}");
    until("the durable block reaches the node", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

async fn opted_in_pair(rig: &Rig) -> (Client, Value, Value) {
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    let subscribed = client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(subscribed["standby_v1"], true);
    assert_eq!(
        client.call("mining.enable_standby", json!([])).await["result"],
        true
    );
    // The offer may come before the block's answer, now that its successor goes out at once.
    let early = client.submit_block().await.into_iter().next();
    let notice = match early {
        Some(notice) => notice,
        None => loop {
            let notice = client.read().await;
            if notice["method"] == "mining.standby" {
                break notice;
            }
        },
    };
    let active = client.job.clone().unwrap();
    let standby = notice["params"]["job"].clone();
    assert_eq!(notice["params"]["replaces"], active["job_id"]);
    assert_ne!(standby["job_id"], active["job_id"]);
    assert_ne!(standby["header"], active["header"]);
    assert_eq!(
        standby["registration_height"],
        active["registration_height"]
    );
    assert_eq!(standby["share_target"], active["share_target"]);
    assert_eq!(standby["single_block"], true);
    (client, active, standby)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_share_starts_prefetch_before_the_first_block() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([1])).await["result"],
        true
    );
    let active = client.job.clone().unwrap();
    let nonce = client.share_nonce();
    let started = Instant::now();
    assert_eq!(
        client
            .call(
                "mining.submit",
                json!(["rig", active["job_id"], hex::encode(nonce)])
            )
            .await["result"],
        true,
    );
    let offer = tokio::time::timeout(Duration::from_secs(5), client.read())
        .await
        .unwrap();
    assert_eq!(offer["method"], "mining.standby");
    assert_eq!(offer["params"]["replaces"], active["job_id"]);
    assert_ne!(offer["params"]["job"]["job_id"], active["job_id"]);
    assert!(rig.node.candidates().is_empty());
    println!("first share to standby offer: {:.2?}", started.elapsed());

    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (nonce, block) = client.block_proof(&active, 0);
    let submission = json!({
        "id": 4001,
        "method": "mining.submit",
        "params": ["rig", active["job_id"], hex::encode(nonce)]
    })
    .to_string()
        + "\n";
    client
        .writer
        .write_all(submission.as_bytes())
        .await
        .unwrap();
    // The prepared successor follows at once; the answer waits for the durable commit.
    let promoted = client.read().await;
    assert_eq!(promoted["method"], "mining.notify");
    assert_eq!(promoted["params"], offer["params"]["job"]);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), async {
            while client.read().await["id"].is_null() {}
        })
        .await
        .is_err()
    );
    assert!(!rig.node.candidates().contains(&block));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);

    let accepted = loop {
        let row = client.read().await;
        if !row["id"].is_null() {
            break row;
        }
    };
    assert_eq!(accepted["id"], 4001);
    assert_eq!(accepted["result"], true, "{accepted}");

    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_active_request_checks_for_transactions_after_an_empty_standby() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let (_standby_client, _, standby) = opted_in_pair(&rig).await;
    rig.node.chain.lock().unwrap().leased = true;

    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(9))).await;
    let job = client.job.unwrap();
    assert_eq!(job["registration_height"], standby["registration_height"]);
    assert!(
        job["header"]
            .as_str()
            .unwrap()
            .contains(&LEASED_ROOT.to_hex()),
        "the active template must include transactions available in the same cut"
    );

    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quiet_session_refreshes_work_when_the_verified_cut_advances() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    until("the event stream", async || {
        (rig.node.subscriptions() > 0).then_some(())
    })
    .await;
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(7))).await;
    let first = client.job.clone().unwrap();
    let previous_height = first["registration_height"].as_u64().unwrap();
    assert_eq!(
        client.call("mining.enable_standby", json!([6, true])).await["result"],
        true
    );

    let started = Instant::now();
    rig.node.cut(&[]);
    let replacement = loop {
        let notice = client.read().await;
        if notice["method"] == "mining.notify"
            && notice["params"]["registration_height"] == previous_height + 1
        {
            break notice["params"].clone();
        }
    };
    let elapsed = started.elapsed();
    assert_ne!(replacement["job_id"], first["job_id"]);

    let (nonce, block) = client.block_proof(&first, 0);
    let proof = json!(["rig", first["job_id"], hex::encode(nonce)]);
    assert_eq!(
        client.call("mining.submit", proof.clone()).await["result"],
        true
    );
    assert_eq!(client.call("mining.submit", proof).await["result"], true);
    until("the previous job's candidate", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    let connection = crate::db::connect(&rig.database, true).unwrap();
    let accepted: u64 = connection
        .query_row("SELECT COUNT(*) FROM shares", [], |row| row.get(0))
        .unwrap();
    assert_eq!(accepted, 1);
    drop(connection);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();

    eprintln!("quiet Stratum session received the new Cut job after {elapsed:?}");
    assert!(elapsed < Duration::from_millis(450));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pending_sync_check_does_not_delay_new_work() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(7))).await;
    let first = client.job.clone().unwrap();
    let previous_height = first["registration_height"].as_u64().unwrap();

    let (requested, started) = oneshot::channel();
    let (release, paused) = oneshot::channel();
    rig.node.chain.lock().unwrap().next_sync = Some((requested, paused));
    tokio::time::timeout(WAIT, started).await.unwrap().unwrap();
    let started = Instant::now();
    rig.node.cut(&[]);
    let replacement = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let notice = client.read().await;
            if notice["method"] == "mining.notify"
                && notice["params"]["registration_height"].as_u64() == Some(previous_height + 1)
            {
                return notice["params"].clone();
            }
        }
    })
    .await;
    let elapsed = started.elapsed();
    release.send(()).unwrap();
    let _ = stop.send(());
    pool.await.unwrap().unwrap();

    let replacement = replacement.expect("a Cut job must arrive while the sync check is pending");
    eprintln!(
        "new Cut job arrived after {} ms with sync pending",
        elapsed.as_millis()
    );
    assert_ne!(replacement["job_id"], first["job_id"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standby_requires_the_predecessor_and_both_acknowledgements_are_durable() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let (mut client, active, standby) = opted_in_pair(&rig).await;
    let (first, first_block) = client.block_proof(&active, 0);
    let (second, second_block) = client.block_proof(&standby, 0);
    let first = json!(["rig", active["job_id"], hex::encode(first)]);
    let second = json!(["rig", standby["job_id"], hex::encode(second)]);
    let prior = client.call("mining.submit", second.clone()).await;
    assert_eq!(prior["error"][0], RejectReason::StaleJob.code());

    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    for (id, params) in [(6001, first), (6002, second.clone())] {
        let line = json!({"id": id, "method":"mining.submit", "params":params}).to_string() + "\n";
        client.writer.write_all(line.as_bytes()).await.unwrap();
    }
    // The standby follows the first block at once; neither answer comes before the commit.
    let promoted = client.read().await;
    assert_eq!(promoted["method"], "mining.notify");
    assert_eq!(promoted["params"], standby);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), async {
            while client.read().await["id"].is_null() {}
        })
        .await
        .is_err()
    );
    assert!(!rig.node.candidates().contains(&first_block));
    assert!(!rig.node.candidates().contains(&second_block));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    for id in [6001, 6002] {
        loop {
            let answer = client.read().await;
            if !answer["id"].is_null() {
                assert_eq!(answer["id"], id);
                assert_eq!(answer["result"], true, "{answer}");
                break;
            }
        }
    }
    assert_eq!(client.call("mining.submit", second).await["result"], true);
    let (another, _) = client.block_proof(&standby, 10_000);
    let refused = client
        .call(
            "mining.submit",
            json!(["rig", standby["job_id"], hex::encode(another)]),
        )
        .await;
    assert_eq!(refused["error"][0], RejectReason::StaleJob.code());
    let read = crate::db::connect(&rig.database, true).unwrap();
    let blocks: i64 = read
        .query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(blocks, 3);
    drop(read);
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_cut_reports_discarded_standby_shares() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let (mut client, active, standby) = opted_in_pair(&rig).await;

    rig.node.cut(&[]);
    loop {
        let row = client.read().await;
        if row["method"] == "mining.notify"
            && row["params"]["registration_height"].as_u64()
                > active["registration_height"].as_u64()
        {
            break;
        }
    }

    let (first, _) = client.block_proof(&active, 0);
    let (second, unconfirmed_block) = client.block_proof(&standby, 0);
    let accepted = client
        .call(
            "mining.submit",
            json!(["rig", active["job_id"], hex::encode(first)]),
        )
        .await;
    assert_eq!(accepted["result"], true, "{accepted}");
    let stale = client
        .call(
            "mining.submit",
            json!(["rig", standby["job_id"], hex::encode(second)]),
        )
        .await;
    assert_eq!(stale["error"][0], RejectReason::StaleJob.code());
    assert!(!rig.node.candidates().contains(&unconfirmed_block));

    let metrics = crate::tls::http_client(Duration::from_secs(2))
        .unwrap()
        .get(format!("http://{}/metrics", rig.config.web.unwrap()))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains("tenrai_pool_stale_share_reasons_total{reason=\"standby_discarded\"} 1")
    );
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_predecessor_commit_does_not_admit_standby() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let (mut client, active, standby) = opted_in_pair(&rig).await;
    let (first, first_block) = client.block_proof(&active, 0);
    let (second, second_block) = client.block_proof(&standby, 0);
    let connection = crate::db::connect(&rig.database, false).unwrap();
    connection.execute_batch("CREATE TRIGGER test_failed_receipt BEFORE INSERT ON accepted_receipts BEGIN SELECT RAISE(ABORT, 'controlled predecessor commit failure'); END").unwrap();
    drop(connection);
    let lines = [(6001, active, first), (6002, standby.clone(), second)]
        .map(|(id, job, nonce)| json!({"id": id, "method":"mining.submit", "params":["rig", job["job_id"], hex::encode(nonce)]}).to_string() + "\n")
        .concat();
    client.writer.write_all(lines.as_bytes()).await.unwrap();
    // Only the prepared successor went out early; the unknown outcome ends the session unanswered.
    let mut promoted = Vec::new();
    while let Some(line) = tokio::time::timeout(WAIT, client.lines.next_line())
        .await
        .unwrap()
        .unwrap()
    {
        let row: Value = serde_json::from_str(&line).unwrap();
        assert!(
            row["id"].is_null(),
            "no acknowledgement on unknown durable outcome: {row}"
        );
        if row["method"] == "mining.notify" {
            promoted.push(row["params"].clone());
        }
    }
    assert_eq!(promoted.first(), Some(&standby));
    assert!(!rig.node.candidates().contains(&first_block));
    assert!(!rig.node.candidates().contains(&second_block));
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_handed_over_early_stays_durable_when_its_miner_leaves_during_the_commit() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let (mut client, active, standby) = opted_in_pair(&rig).await;
    let (nonce, block) = client.block_proof(&active, 0);
    let proof = json!(["rig", active["job_id"], hex::encode(nonce)]);
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    client.send("mining.submit", proof.clone()).await;
    let promoted = client.read().await;
    assert_eq!(promoted["method"], "mining.notify");
    assert_eq!(promoted["params"], standby);
    drop(client);
    assert!(!rig.node.candidates().contains(&block));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    until("the durable block reaches the node", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    let mut retry = Client::connect(rig.config.listeners[0].address.port()).await;
    retry.login(&format!("{}.rig", address(8))).await;
    assert_eq!(retry.call("mining.submit", proof).await["result"], true);
    let read = crate::db::connect(&rig.database, true).unwrap();
    let blocks: i64 = read
        .query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        blocks, 2,
        "the warm-up block and the one handed over early, once each"
    );
    drop(read);
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_pool_hands_out_a_leased_successor_before_commit() {
    let rig = rig().await;
    rig.node.chain.lock().unwrap().leased = true;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([6, true])).await["result"],
        true
    );
    let active = client.job.clone().unwrap();
    let (nonce, block) = client.block_proof(&active, 0);
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let submitted = client
        .send(
            "mining.submit",
            json!(["rig", active["job_id"], hex::encode(nonce)]),
        )
        .await;

    // Leased work goes out while the commit waits; the answer and the relay wait for it.
    let leased = LEASED_ROOT.to_hex();
    loop {
        let frame = client.read().await;
        assert_ne!(
            frame["id"], submitted,
            "an answer before the commit: {frame}"
        );
        if frame["method"] == "mining.notify"
            && frame["params"]["job_id"] != active["job_id"]
            && frame["params"]["header"]
                .as_str()
                .unwrap()
                .contains(&leased)
        {
            break;
        }
    }
    assert!(!rig.node.candidates().contains(&block));

    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    loop {
        let frame = client.read().await;
        if frame["id"] == submitted {
            assert_eq!(frame["result"], true);
            break;
        }
    }
    until("the durable block reaches the node", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    drop(client);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_goes_out_during_the_first_block_write_and_answers_wait_for_it() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([6])).await["result"],
        true
    );

    let (requested, request) = oneshot::channel();
    let (release, paused) = oneshot::channel();
    rig.node.chain.lock().unwrap().next_empty_template = Some((requested, paused));
    let active = client.job.clone().unwrap();

    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (nonce, first_block) = client.block_proof(&active, 0);
    let line = json!({"id": 4001,"method":"mining.submit","params":["rig",active["job_id"],hex::encode(nonce)]}).to_string() + "\n";
    client.writer.write_all(line.as_bytes()).await.unwrap();
    let http = crate::tls::http_client(Duration::from_secs(2)).unwrap();
    let metrics = format!("http://{}/metrics", rig.config.web.unwrap());
    until("predecessor physically waiting for commit", async || {
        let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
        text.lines()
            .any(|line| line == "tenrai_pool_acceptances_in_flight 1")
            .then_some(())
    })
    .await;

    tokio::time::timeout(Duration::from_secs(2), request)
        .await
        .unwrap()
        .unwrap();
    release.send(()).unwrap();
    let child = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let row = client.read().await;
            assert!(row["id"].is_null(), "an answer before the commit: {row}");
            if row["method"] == "mining.notify" && row["params"]["job_id"] != active["job_id"] {
                break row["params"].clone();
            }
        }
    })
    .await
    .expect("a successor while the writer is locked");
    let (nonce, second_block) = client.block_proof(&child, 0);
    let line = json!({"id":4002,"method":"mining.submit","params":["rig",child["job_id"],hex::encode(nonce)]}).to_string() + "\n";
    client.writer.write_all(line.as_bytes()).await.unwrap();
    let early_reply = tokio::time::timeout(Duration::from_millis(50), async {
        loop {
            let row = client.read().await;
            if !row["id"].is_null() {
                break row;
            }
        }
    })
    .await;
    assert!(early_reply.is_err(), "no answer before the commit");
    assert!(!rig.node.candidates().contains(&first_block));
    assert!(!rig.node.candidates().contains(&second_block));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);

    // Both answers follow in order once the commit is durable.
    let mut answered = Vec::new();
    while answered.len() < 2 {
        let row = client.read().await;
        if let Some(id) = row["id"].as_u64() {
            assert_eq!(row["result"], true, "{row}");
            answered.push(id);
        }
    }
    assert_eq!(answered, [4001, 4002]);
    until("both durable blocks reach the node", async || {
        let candidates = rig.node.candidates();
        (candidates.contains(&first_block) && candidates.contains(&second_block)).then_some(())
    })
    .await;
    let reader = crate::db::connect(&rig.database, true).unwrap();
    let count: i64 = reader
        .query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 2);
    drop(reader);
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_standby_window_is_bounded_and_confirms_each_durable_predecessor() {
    check_native_standby_window(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_standby_batch_commits_ordered_proofs_before_acknowledging() {
    check_native_standby_window(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_session_receives_verified_new_cut_work_during_an_old_commit() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    until("the event stream", async || {
        (rig.node.subscriptions() > 0).then_some(())
    })
    .await;
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([6, true])).await["result"],
        true
    );
    let previous = client.job.clone().unwrap();
    let previous_height = previous["registration_height"].as_u64().unwrap();
    let (old_nonce, old_block) = client.block_proof(&previous, 0);
    let old_proof = json!(["rig", previous["job_id"], hex::encode(old_nonce)]);
    let http = crate::tls::http_client(Duration::from_secs(2)).unwrap();
    let metrics = format!("http://{}/metrics", rig.config.web.unwrap());

    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let old_id = client.send("mining.submit", old_proof.clone()).await;
    until("the old acceptance in flight", async || {
        let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
        text.lines()
            .any(|line| line == "tenrai_pool_acceptances_in_flight 1")
            .then_some(())
    })
    .await;
    rig.node.cut(&[]);
    let head_row = format!("tenrai_pool_node_height {previous_height}");
    until("the verified new cut", async || {
        let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
        text.lines().any(|line| line == head_row).then_some(())
    })
    .await;
    // The new cut's work goes out during the old commit; the old answer waits for it.
    let job = tokio::time::timeout(Duration::from_millis(450), async {
        loop {
            let notice = client.read().await;
            assert_ne!(
                notice["id"], old_id,
                "the old receipt must await the commit"
            );
            if notice["method"] == "mining.notify"
                && notice["params"]["registration_height"] == previous_height + 1
            {
                break notice["params"].clone();
            }
        }
    })
    .await
    .expect("the new cut's work before the old commit");
    assert!(!rig.node.candidates().contains(&old_block));
    let read = crate::db::connect(&rig.database, true).unwrap();
    let count = |connection: &rusqlite::Connection| -> u64 {
        connection
            .query_row("SELECT COUNT(*) FROM shares", [], |row| row.get(0))
            .unwrap()
    };
    assert_eq!(count(&read), 0);
    let (nonce, new_block) = client.block_proof(&job, 0);
    let new_proof = json!(["rig", job["job_id"], hex::encode(nonce)]);
    let new_id = client.send("mining.submit", new_proof.clone()).await;
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let mut answered = Vec::new();
    while answered.len() < 2 {
        let frame = client.read().await;
        if frame["id"] == old_id || frame["id"] == new_id {
            assert_eq!(frame["result"], true, "{frame}");
            answered.push(frame["id"].clone());
        }
    }
    assert_eq!(answered, [json!(old_id), json!(new_id)]);
    assert_ne!(old_block, new_block);
    assert_eq!(
        client.call("mining.submit", old_proof).await["result"],
        true
    );
    assert_eq!(
        client.call("mining.submit", new_proof).await["result"],
        true
    );
    assert_eq!(count(&read), 2);
    until("both durable blocks delivered", async || {
        let candidates = rig.node.candidates();
        (candidates.contains(&old_block) && candidates.contains(&new_block)).then_some(())
    })
    .await;
    drop(read);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_burst_receives_verified_new_cut_work_during_an_old_commit() {
    check_verified_new_cut_work_during_an_old_commit().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_leased_work_moves_on_before_the_commit() {
    check_leased_work_during_commit(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_leased_work_moves_on_before_the_commit() {
    check_leased_work_during_commit(false).await;
}

async fn check_leased_work_during_commit(native: bool) {
    let rig = rig().await;
    rig.node.chain.lock().unwrap().leased = true;
    let (stop, pool) = start(&rig.config);
    until("the event stream", async || {
        (rig.node.subscriptions() > 0).then_some(())
    })
    .await;
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    if native {
        assert_eq!(
            client.call("mining.enable_standby", json!([6, true])).await["result"],
            true
        );
    }
    let old = client.job.clone().unwrap();
    assert!(
        old["header"]
            .as_str()
            .unwrap()
            .contains(&LEASED_ROOT.to_hex())
    );
    assert!(old["block_quota"].is_null());
    let height = old["registration_height"].as_u64().unwrap();
    let (nonce, old_block) = client.block_proof(&old, 0);
    let old_proof = json!(["rig", old["job_id"], hex::encode(nonce)]);

    let http = crate::tls::http_client(Duration::from_secs(2)).unwrap();
    let metrics = format!("http://{}/metrics", rig.config.web.unwrap());
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let first = client.send("mining.submit", old_proof.clone()).await;
    until("the leased acceptance in flight", async || {
        let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
        text.lines()
            .any(|line| line == "tenrai_pool_acceptances_in_flight 1")
            .then_some(())
    })
    .await;
    // The miner moves on at once; the old receipt waits for the commit.
    let next = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let frame = client.read().await;
            assert_ne!(frame["id"], first, "the old receipt must await the commit");
            if frame["method"] == "mining.notify" && frame["params"]["job_id"] != old["job_id"] {
                break frame["params"].clone();
            }
        }
    })
    .await
    .expect("the next job during the commit");
    assert_eq!(next["registration_height"], height);
    let read = crate::db::connect(&rig.database, true).unwrap();
    let shares = |db: &rusqlite::Connection| -> u64 {
        db.query_row("SELECT COUNT(*) FROM shares", [], |record| record.get(0))
            .unwrap()
    };
    assert_eq!(shares(&read), 0);
    assert!(!rig.node.candidates().contains(&old_block));

    let (next_nonce, next_block) = client.block_proof(&next, 0);
    let next_proof = json!(["rig", next["job_id"], hex::encode(next_nonce)]);
    let second = client.send("mining.submit", next_proof.clone()).await;
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let mut answered = Vec::new();
    while answered.len() < 2 {
        let frame = client.read().await;
        if frame["id"] == first || frame["id"] == second {
            assert_eq!(frame["result"], true, "{frame}");
            answered.push(frame["id"].clone());
        }
    }
    assert_eq!(answered, [json!(first), json!(second)]);
    assert_ne!(next_block, old_block);
    assert_eq!(
        client.call("mining.submit", old_proof).await["result"],
        true
    );
    assert_eq!(
        client.call("mining.submit", next_proof).await["result"],
        true
    );
    let stale_counter = u64::from_le_bytes(nonce[..8].try_into().unwrap()) + 1;
    let (stale_nonce, stale_block) = client.block_proof(&old, stale_counter);
    let stale = json!(["rig", old["job_id"], hex::encode(stale_nonce)]);
    assert_eq!(client.call("mining.submit", stale).await["error"][0], 21);
    assert_eq!(shares(&read), 2);
    until("the committed work reaches the node", async || {
        let blocks = rig.node.candidates();
        (blocks.contains(&old_block) && blocks.contains(&next_block)).then_some(())
    })
    .await;
    assert!(!rig.node.candidates().contains(&stale_block));
    drop(read);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

/// An empty burst's second block follows its durable first one, so it keeps its own hold.
async fn check_verified_new_cut_work_during_an_old_commit() {
    let rig = rig().await;
    rig.node.chain.lock().unwrap().report_idle_mempool = true;
    let (stop, pool) = start(&rig.config);
    until("the event stream", async || {
        (rig.node.subscriptions() > 0).then_some(())
    })
    .await;
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([6, true])).await["result"],
        true
    );
    assert_eq!(
        client.call("mining.enable_empty_burst", json!([])).await["result"],
        true
    );
    rig.node.cut(&[]);
    let previous = loop {
        let frame = client.read().await;
        if frame["method"] == "mining.notify" && frame["params"]["block_quota"] == 2 {
            break frame["params"].clone();
        }
    };
    tokio::time::sleep(HINT_SPACING).await;
    let previous_height = previous["registration_height"].as_u64().unwrap();
    let (old_nonce, old_block) = client.block_proof(&previous, 0);
    let old_proof = json!(["rig", previous["job_id"], hex::encode(old_nonce)]);
    let http = crate::tls::http_client(Duration::from_secs(2)).unwrap();
    let metrics = format!("http://{}/metrics", rig.config.web.unwrap());

    let initial_templates = rig.node.chain.lock().unwrap().transaction_templates;
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let old_id = client.send("mining.submit", old_proof.clone()).await;
    until("the old acceptance in flight", async || {
        let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
        text.lines()
            .any(|line| line == "tenrai_pool_acceptances_in_flight 1")
            .then_some(())
    })
    .await;
    until("the idle job's active replacement request", async || {
        (rig.node.chain.lock().unwrap().transaction_templates > initial_templates).then_some(())
    })
    .await;
    let transaction_templates = rig.node.chain.lock().unwrap().transaction_templates;

    rig.node.cut(&[]);
    let head_row = format!("tenrai_pool_node_height {previous_height}");
    until("the verified new cut", async || {
        let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
        text.lines().any(|line| line == head_row).then_some(())
    })
    .await;
    let verified = Instant::now();
    let observe = Duration::from_millis(450);
    let early = tokio::time::timeout(observe, async {
        loop {
            let notice = client.read().await;
            assert_ne!(
                notice["id"], old_id,
                "the old receipt must await the commit"
            );
            if notice["method"] == "mining.notify"
                && notice["params"]["registration_height"] == previous_height + 1
            {
                break notice["params"].clone();
            }
        }
    })
    .await
    .ok();
    let before_commit = early.as_ref().map(|_| verified.elapsed());
    assert!(!rig.node.candidates().contains(&old_block));
    let read = crate::db::connect(&rig.database, true).unwrap();
    let count = |connection: &rusqlite::Connection| -> u64 {
        connection
            .query_row("SELECT COUNT(*) FROM shares", [], |row| row.get(0))
            .unwrap()
    };
    assert_eq!(count(&read), 0);
    let new_proof = |client: &Client, job: &Value| {
        let (nonce, block) = client.block_proof(job, 0);
        (json!(["rig", job["job_id"], hex::encode(nonce)]), block)
    };
    let mut second = if let Some(job) = &early {
        let (proof, block) = new_proof(&client, job);
        let id = client.send("mining.submit", proof.clone()).await;
        tokio::time::sleep(HINT_SPACING).await;
        rig.node.cut(&[]);
        let head_row = format!("tenrai_pool_node_height {}", previous_height + 1);
        until(
            "the second verified cut during the same commit",
            async || {
                let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
                text.lines().any(|line| line == head_row).then_some(())
            },
        )
        .await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), client.read())
                .await
                .is_err(),
            "one replacement per unresolved receipt"
        );
        Some((proof, block, id))
    } else {
        None
    };
    assert_eq!(
        rig.node.chain.lock().unwrap().transaction_templates,
        transaction_templates
    );
    assert_eq!(count(&read), 0);
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let mut first_ack = false;
    let mut second_ack = false;
    while !first_ack || !second_ack {
        let frame = client.read().await;
        if frame["id"] == old_id {
            assert_eq!(frame["result"], true);
            first_ack = true;
        }
        if second.as_ref().is_some_and(|(_, _, id)| frame["id"] == *id) {
            assert!(first_ack);
            assert_eq!(frame["result"], true);
            second_ack = true;
        }
        if second.is_none()
            && frame["method"] == "mining.notify"
            && frame["params"]["registration_height"] == previous_height + 1
        {
            let (proof, block) = new_proof(&client, &frame["params"]);
            let id = client.send("mining.submit", proof.clone()).await;
            second = Some((proof, block, id));
        }
    }
    let (proof, new_block, _) = second.unwrap();
    assert_ne!(old_block, new_block);
    assert_eq!(
        client.call("mining.submit", old_proof).await["result"],
        true
    );
    assert_eq!(client.call("mining.submit", proof).await["result"], true);
    let next_nonce = u64::from_le_bytes(old_nonce[..8].try_into().unwrap()) + 1;
    let (nonce, block) = client.block_proof(&previous, next_nonce);
    let stale_proof = json!(["rig", previous["job_id"], hex::encode(nonce)]);
    assert_eq!(
        client.call("mining.submit", stale_proof).await["error"][0],
        21
    );
    assert!(!rig.node.candidates().contains(&block));
    assert_eq!(count(&read), 2);
    until("both durable blocks delivered", async || {
        let candidates = rig.node.candidates();
        (candidates.contains(&old_block) && candidates.contains(&new_block)).then_some(())
    })
    .await;
    drop(read);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();

    eprintln!(
        "verified new Cut job before old commit: {before_commit:?}; observed for {observe:?}"
    );
    assert!(before_commit.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_batch_delivers_standby_during_commit() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([6, true])).await["result"],
        true
    );
    let (requested, request) = oneshot::channel();
    let (release, paused) = oneshot::channel();
    {
        let mut chain = rig.node.chain.lock().unwrap();
        chain.empty_templates_before_pause = 1;
        chain.next_empty_template = Some((requested, paused));
    }
    let active = client.job.clone().unwrap();
    let nonce = client.share_nonce();
    assert_eq!(
        client
            .call(
                "mining.submit",
                json!(["rig", active["job_id"], hex::encode(nonce)])
            )
            .await["result"],
        true
    );
    let first_offer = client.read().await;
    assert_eq!(first_offer["method"], "mining.standby");
    assert_eq!(first_offer["params"]["replaces"], active["job_id"]);
    let standby = first_offer["params"]["job"].clone();
    tokio::time::timeout(WAIT, request).await.unwrap().unwrap();

    let (first, first_block) = client.block_proof(&active, 0);
    let (second, second_block) = client.block_proof(&standby, 0);
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let batch = json!({"id": 8600, "method": "mining.submit_batch", "params": [
        [8600, active["job_id"], hex::encode(first)],
        [8601, standby["job_id"], hex::encode(second)],
    ]})
    .to_string()
        + "\n";
    client.writer.write_all(batch.as_bytes()).await.unwrap();
    let http = crate::tls::http_client(Duration::from_secs(2)).unwrap();
    let metrics = format!("http://{}/metrics", rig.config.web.unwrap());
    until("the batch waiting for commit", async || {
        let text = http.get(&metrics).send().await.ok()?.text().await.ok()?;
        text.lines()
            .any(|line| line == "tenrai_pool_acceptances_in_flight 2")
            .then_some(())
    })
    .await;

    let started = tokio::time::Instant::now();
    release.send(()).unwrap();
    // The batch hands over at once: its standby is confirmed while the commit waits.
    let confirmed = tokio::time::timeout(WAIT, async {
        loop {
            let message = client.read().await;
            assert!(
                message["id"].is_null(),
                "an answer before the commit: {message}"
            );
            if message["method"] == "mining.notify" {
                break message["params"].clone();
            }
        }
    })
    .await
    .expect("the standby confirmed during the commit");
    assert_eq!(confirmed, standby);
    let lead_time = started.elapsed();
    let candidates = rig.node.candidates();
    assert!(!candidates.contains(&first_block));
    assert!(!candidates.contains(&second_block));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);

    // Both answers follow in order once the commit is durable.
    let mut answered = Vec::new();
    while answered.len() < 2 {
        let message = client.read().await;
        if let Some(id) = message["id"].as_u64() {
            assert_eq!(message["result"], true, "{message}");
            answered.push(id);
        }
    }
    assert_eq!(answered, [8600, 8601]);
    until("both durable blocks delivered", async || {
        let candidates = rig.node.candidates();
        (candidates.contains(&first_block) && candidates.contains(&second_block)).then_some(())
    })
    .await;
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
    println!("standby confirmed during the commit after {lead_time:?}");
}

async fn check_native_standby_window(batch: bool) {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    let subscribed = client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(subscribed["standby_v1"], true);
    assert_eq!(subscribed["standby_window"], 6);
    assert_eq!(subscribed["standby_batch_v1"], true);
    let rejected = client.call("mining.enable_standby", json!([7])).await;
    assert_eq!(rejected["error"][0], RejectReason::Unsupported.code());
    let enable = if batch { json!([6, true]) } else { json!([6]) };
    assert_eq!(
        client.call("mining.enable_standby", enable).await["result"],
        true
    );
    let changed = client.call("mining.enable_standby", json!([3])).await;
    assert_eq!(changed["error"][0], RejectReason::Unsupported.code());
    let mut offered = client.submit_block().await.into_iter();
    let mut jobs = vec![client.job.clone().unwrap()];
    while jobs.len() < 7 {
        let row = match offered.next() {
            Some(row) => row,
            None => client.read().await,
        };
        if row["method"] != "mining.standby" {
            continue;
        }
        let next = row["params"]["job"].clone();
        assert_eq!(row["params"]["replaces"], jobs.last().unwrap()["job_id"]);
        assert!(jobs.iter().all(|job| job["job_id"] != next["job_id"]));
        assert_eq!(next["registration_height"], jobs[0]["registration_height"]);
        assert_eq!(next["share_target"], jobs[0]["share_target"]);
        assert_eq!(next["single_block"], true);
        assert_eq!(row["params"]["batchable"].as_bool(), batch.then_some(true));
        jobs.push(next);
    }
    let fetched = rig.node.templates();
    assert!(
        tokio::time::timeout(Duration::from_millis(80), client.lines.next_line())
            .await
            .is_err()
    );
    assert_eq!(rig.node.templates(), fetched);

    let mut submissions = String::new();
    let mut group = Vec::new();
    let mut blocks = Vec::new();
    for (index, job) in jobs.iter().enumerate() {
        let (nonce, block) = client.block_proof(job, 0);
        blocks.push(block);
        let id = 6000 + index;
        if batch && index < 6 {
            group.push(json!([id, job["job_id"], hex::encode(nonce)]));
            if group.len() == 6 {
                submissions.push_str(
                    &json!({"id":6000,"method":"mining.submit_batch","params":group}).to_string(),
                );
                submissions.push('\n');
            }
        } else {
            submissions.push_str(&json!({"id":id,"method":"mining.submit","params":["rig",job["job_id"],hex::encode(nonce)]}).to_string());
            submissions.push('\n');
        }
    }
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    client
        .writer
        .write_all(submissions.as_bytes())
        .await
        .unwrap();
    // The lock delays acknowledgements, but all six successors must arrive immediately.
    let mut confirmed = 0;
    tokio::time::timeout(WAIT, async {
        while confirmed + 1 < jobs.len() {
            let row = client.read().await;
            assert!(row["id"].is_null(), "an answer before the commit: {row}");
            if row["method"] == "mining.notify" {
                confirmed += 1;
                assert_eq!(row["params"], jobs[confirmed]);
            }
        }
    })
    .await
    .expect("the window's successors go out during the commit");
    assert_eq!(confirmed, 6);
    assert!(
        blocks
            .iter()
            .all(|block| !rig.node.candidates().contains(block))
    );
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);

    let mut accepted = 0;
    while accepted < jobs.len() {
        let row = client.read().await;
        if let Some(id) = row["id"].as_u64() {
            assert_eq!(id, 6000 + accepted as u64);
            assert_eq!(row["result"], true, "{row}");
            if batch && accepted == 0 {
                let reader = crate::db::connect(&rig.database, true).unwrap();
                let count: i64 = reader
                    .query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0))
                    .unwrap();
                assert!(
                    count >= 7,
                    "all six proofs are durable before the first reply"
                );
            }
            accepted += 1;
        }
    }
    if batch {
        let replay =
            json!({"id":6000,"method":"mining.submit_batch","params":group}).to_string() + "\n";
        client.writer.write_all(replay.as_bytes()).await.unwrap();
        for id in 6000..6006 {
            loop {
                let reply = client.read().await;
                if reply["id"] == id {
                    assert_eq!(reply["result"], true, "{reply}");
                    break;
                }
            }
        }
    }
    let read = crate::db::connect(&rig.database, true).unwrap();
    let count: i64 = read
        .query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 8);
    let mut statement = read
        .prepare("SELECT hash FROM blocks ORDER BY id LIMIT 7 OFFSET 1")
        .unwrap();
    let persisted = statement
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        persisted,
        blocks.iter().map(Hash384::to_hex).collect::<Vec<_>>()
    );
    drop(statement);
    drop(read);
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_standby_batch_keeps_a_valid_first_block_when_the_next_job_is_out_of_order() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let (mut client, jobs) = ready_batch(&rig, 3).await;
    let (first, winning) = client.block_proof(&jobs[0], 0);
    let (second, later) = client.block_proof(&jobs[1], 0);
    let (third, skipped) = client.block_proof(&jobs[2], 0);
    let input = json!({"id": 8000, "method": "mining.submit_batch", "params": [
        [8000, jobs[0]["job_id"], hex::encode(first)],
        [8001, jobs[2]["job_id"], hex::encode(third)],
        [8002, jobs[1]["job_id"], hex::encode(second)],
    ]})
    .to_string()
        + "\n";
    client.writer.write_all(input.as_bytes()).await.unwrap();
    for expected in 8000..8003 {
        loop {
            let reply = client.read().await;
            if reply["id"].as_u64().is_some() {
                assert_eq!(reply["id"], expected);
                if expected == 8000 {
                    assert_eq!(reply["result"], true);
                } else {
                    assert_eq!(reply["error"][0], RejectReason::StaleJob.code());
                }
                break;
            }
        }
    }
    let read = crate::db::connect(&rig.database, true).unwrap();
    for (hash, expected) in [(winning, true), (skipped, false), (later, false)] {
        let persisted = read
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM blocks WHERE hash=?1)",
                [hash.to_hex()],
                |row| row.get::<_, bool>(0),
            )
            .unwrap();
        assert_eq!(persisted, expected);
    }
    drop(read);
    assert_eq!(
        client
            .call(
                "mining.submit",
                json!(["rig", jobs[1]["job_id"], hex::encode(second)])
            )
            .await["result"],
        true
    );
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_standby_batch_reissues_work_if_storage_refuses_the_tail() {
    check_refused_batch_tail(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_early_standby_batch_keeps_its_successor_if_storage_refuses_the_tail() {
    check_refused_batch_tail(true).await;
}

/// Storage refuses the batch's second block. The successors took over at receipt either way, so
/// the refused block's job is not reissued.
async fn check_refused_batch_tail(early: bool) {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut release = None;
    let (mut client, jobs) = if early {
        ready_batch(&rig, 3).await
    } else {
        let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
        client.login(&format!("{}.rig", address(8))).await;
        assert_eq!(
            client.call("mining.enable_standby", json!([6, true])).await["result"],
            true
        );
        let (requested, request) = oneshot::channel();
        let (held, paused) = oneshot::channel::<()>();
        {
            let mut chain = rig.node.chain.lock().unwrap();
            chain.empty_templates_before_pause = 1;
            chain.next_empty_template = Some((requested, paused));
        }
        release = Some(held);
        let active = client.job.clone().unwrap();
        let share = client.share_nonce();
        let armed = client
            .call(
                "mining.submit",
                json!(["rig", active["job_id"], hex::encode(share)]),
            )
            .await;
        assert_eq!(armed["result"], true, "{armed}");
        let offer = client.read().await;
        assert_eq!(offer["method"], "mining.standby");
        assert_eq!(offer["params"]["replaces"], active["job_id"]);
        tokio::time::timeout(WAIT, request).await.unwrap().unwrap();
        (client, vec![active, offer["params"]["job"].clone()])
    };
    let (first, winning) = client.block_proof(&jobs[0], 0);
    let (second, refused) = client.block_proof(&jobs[1], 0);
    let fault = crate::db::connect(&rig.database, false).unwrap();
    fault
        .execute_batch(&format!(
            "CREATE TRIGGER batch_refusal BEFORE INSERT ON blocks WHEN NEW.hash='{}' \
             BEGIN SELECT RAISE(ABORT,'test rejected block'); END;",
            refused.to_hex()
        ))
        .unwrap();
    let input = json!({"id": 8000, "method": "mining.submit_batch", "params": [
        [8000, jobs[0]["job_id"], hex::encode(first)],
        [8001, jobs[1]["job_id"], hex::encode(second)],
    ]})
    .to_string()
        + "\n";
    client.writer.write_all(input.as_bytes()).await.unwrap();
    let mut replies = 0;
    let mut promoted = Vec::new();
    while replies < 2 {
        let frame = client.read().await;
        match frame["id"].as_u64() {
            Some(8000) => {
                assert_eq!(replies, 0);
                assert_eq!(frame["result"], true);
                replies += 1;
            }
            Some(8001) => {
                assert_eq!(replies, 1);
                assert_eq!(frame["error"][0], RejectReason::RateLimited.code());
                replies += 1;
            }
            _ if frame["method"] == "mining.notify" => {
                promoted.push(frame["params"]["job_id"].clone());
            }
            _ => {}
        }
    }
    if early {
        assert_eq!(
            promoted,
            [jobs[1]["job_id"].clone(), jobs[2]["job_id"].clone()]
        );
    } else {
        // Without a successor for the refused job the session moved on to other work.
        let moved = promoted.iter().any(|job| *job != jobs[1]["job_id"]);
        if !moved {
            loop {
                let frame = client.read().await;
                if frame["method"] == "mining.notify"
                    && frame["params"]["job_id"] != jobs[1]["job_id"]
                {
                    break;
                }
            }
        }
    }
    fault.execute_batch("DROP TRIGGER batch_refusal").unwrap();
    client.submit_block().await;
    let counts: (i64, bool, bool) = fault
        .query_row(
            "SELECT COUNT(*), SUM(hash=?1)>0, SUM(hash=?2)>0 FROM blocks",
            [winning.to_hex(), refused.to_hex()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    // The early session found its warm-up block before the batch.
    assert_eq!(counts, (if early { 3 } else { 2 }, true, false));
    drop(fault);
    drop(release);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

async fn ready_batch(rig: &Rig, count: usize) -> (Client, Vec<Value>) {
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    assert_eq!(
        client.call("mining.enable_standby", json!([6, true])).await["result"],
        true
    );
    let mut offered = client.submit_block().await.into_iter();
    let mut jobs = vec![client.job.clone().unwrap()];
    while jobs.len() < count {
        let row = match offered.next() {
            Some(row) => row,
            None => client.read().await,
        };
        if row["method"] == "mining.notify" && row["params"]["job_id"] != jobs[0]["job_id"] {
            jobs.truncate(1);
            jobs[0] = row["params"].clone();
        } else if row["method"] == "mining.standby" {
            assert_eq!(row["params"]["replaces"], jobs.last().unwrap()["job_id"]);
            assert_eq!(row["params"]["batchable"], true);
            jobs.push(row["params"]["job"].clone());
        }
    }
    (client, jobs)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn websocket_standby_accepts_two_distinct_blocks_in_order() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{
        connect_async,
        tungstenite::{Message, client::IntoClientRequest, http::header::ORIGIN},
    };

    let mut rig = rig().await;
    let origin = "https://miner.example";
    rig.config.web_origins = crate::stratum::WebOrigins::parse(&[origin.into()]).unwrap();
    let listener = &mut rig.config.listeners[0];
    listener.web = true;
    let url = format!("ws://{}/", listener.address);
    let (stop, pool) = start(&rig.config);
    let stream = until("the mining WebSocket", async || {
        let mut request = url.as_str().into_client_request().unwrap();
        request
            .headers_mut()
            .insert(ORIGIN, origin.parse().unwrap());
        connect_async(request).await.ok().map(|(stream, _)| stream)
    })
    .await;
    let (mut write, mut read) = stream.split();
    let mut send = async |id, method, params| {
        let row = json!({"id": id, "method": method, "params": params});
        write
            .send(Message::Text(row.to_string().into()))
            .await
            .unwrap();
    };
    let mut next = async || -> Value {
        let frame = tokio::time::timeout(WAIT, read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(frame.to_text().unwrap()).unwrap()
    };

    send(
        1,
        "mining.subscribe",
        json!([
            "flow-web/1",
            "flow",
            crate::pow::tenq::ALGORITHM_ID,
            crate::pow::tenq::SPEC_REVISION
        ]),
    )
    .await;
    let subscribed = next().await;
    assert_eq!(subscribed["id"], 1);
    assert_eq!(subscribed["result"]["standby_v1"], true);
    assert!(subscribed["result"].get("standby_window").is_none());
    let prefix = hex::decode(subscribed["result"]["nonce_prefix"].as_str().unwrap()).unwrap();
    send(
        2,
        "mining.authorize",
        json!([format!("{}.rig", address(8)), "x"]),
    )
    .await;
    send(3, "mining.enable_standby", json!([])).await;

    let mut active = None;
    let mut enabled = false;
    while active.is_none() || !enabled {
        let row = next().await;
        if row["method"] == "mining.notify" {
            active = Some(row["params"].clone());
        } else if row["id"] == 2 || row["id"] == 3 {
            assert_eq!(row["result"], true, "{row}");
            enabled |= row["id"] == 3;
        }
    }
    let mut active = active.unwrap();
    let (warmup, _) = block_proof(&active, &prefix, 0);
    send(
        4,
        "mining.submit",
        json!(["rig", active["job_id"], hex::encode(warmup)]),
    )
    .await;
    // The warm-up block's answer may follow its successor and standby offer.
    let (mut standby, mut warmed) = (None, false);
    while standby.is_none() || !warmed {
        let row = next().await;
        if row["id"] == 4 {
            assert_eq!(row["result"], true, "{row}");
            warmed = true;
        } else if row["method"] == "mining.notify" && standby.is_none() {
            active = row["params"].clone();
        } else if row["method"] == "mining.standby" && standby.is_none() {
            assert_eq!(row["params"]["replaces"], active["job_id"]);
            standby = Some(row["params"]["job"].clone());
        }
    }
    let standby = standby.unwrap();
    assert_ne!(active["job_id"], standby["job_id"]);
    assert_eq!(standby["single_block"], true);
    let (first, first_block) = block_proof(&active, &prefix, 0);
    let (second, second_block) = block_proof(&standby, &prefix, 0);
    assert_ne!(first_block, second_block);
    for (id, job, nonce) in [(5, &active, first), (6, &standby, second)] {
        send(
            id,
            "mining.submit",
            json!(["rig", job["job_id"], hex::encode(nonce)]),
        )
        .await;
    }
    // The standby follows the first block at once, ahead of its durable answer.
    let mut confirmed = false;
    for id in [5, 6] {
        loop {
            let row = next().await;
            if row["method"] == "mining.notify" {
                if !confirmed {
                    assert_eq!(id, 5);
                    assert_eq!(row["params"], standby);
                }
                confirmed = true;
            } else if !row["id"].is_null() {
                assert_eq!(row["id"], id);
                assert_eq!(row["result"], true, "{row}");
                break;
            }
        }
    }
    assert!(confirmed);
    let read = crate::db::connect(&rig.database, true).unwrap();
    let blocks: i64 = read
        .query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(blocks, 3);
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_block_waits_for_the_cut_that_pays_it() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let miner = address(7);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{miner}.rig")).await;
    until("the event stream", async || {
        (rig.node.listeners() > 0).then_some(())
    })
    .await;
    let block = client.mine_block(0).await;
    until("the candidate", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    until_stage(&rig.config, block, "found").await;

    rig.node.cut(&[]);
    until_stage(&rig.config, block, "registered").await;
    tokio::time::sleep(HINT_SPACING).await;
    rig.node.execute(&[block]);
    until_stage(&rig.config, block, "executed").await;

    let _ = stop.send(());
    pool.await.unwrap().unwrap();
    let (stop, pool) = start(&rig.config);
    until_stage(&rig.config, block, "executed").await;
    until("the new event stream", async || {
        (rig.node.subscriptions() > 1).then_some(())
    })
    .await;

    rig.node.describe(
        block,
        json!({"state": "executed", "registration_height": 6, "execution_height": 7,
            "reward": {"state": "queued", "fees": "0", "subsidy": REWARD.to_string(), "payable_from_height": 12}}),
    );
    let lookups = rig.node.lookups();
    // The pool looks a block up only after its registration window; these cuts are missed.
    for _ in 0..100 {
        rig.node.skip();
    }
    rig.node.cut(&[]);
    until("the lookup after the gap", async || {
        (rig.node.lookups() > lookups).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let waiting = pool_block(&rig.config, block).await.unwrap();
    assert_eq!(
        waiting["status"], "pending",
        "a queued reward is not booked: {waiting}"
    );
    assert_eq!(waiting["stage"], "executed");
    assert_eq!(
        miner_view(&rig.config, &miner).await.unwrap()["earned"],
        "0.00000000"
    );

    tokio::time::sleep(HINT_SPACING).await;
    rig.node.cut(&[(block, REWARD)]);
    let paid = until_stage(&rig.config, block, "finalized").await;
    assert_eq!(paid["status"], "confirmed");
    assert_eq!(paid["reward"], "0.01000000");
    let credited = until("the PPLNS credit", async || {
        let view = miner_view(&rig.config, &miner).await?;
        (view["earned"] != "0.00000000").then_some(view)
    })
    .await;
    assert_eq!(credited["earned"], "0.00990000");

    let _ = stop.send(());
    pool.await.unwrap().unwrap();
    for suffix in ["", "-wal", "-shm"] {
        let mut name = rig.database.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(name));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_without_the_wallet_daemon_needs_leave_and_an_address() {
    let mut rig = rig().await;
    rig.config.wallet = url::Url::parse(&format!("http://127.0.0.1:{}", free_port())).unwrap();
    let refused = crate::serve(rig.config.clone(), std::future::pending::<()>())
        .await
        .unwrap_err();
    assert!(
        format!("{refused:#}").contains("--no-wallet-check"),
        "{refused:#}"
    );

    rig.config.wallet_check = false;
    let unknown = crate::serve(rig.config.clone(), std::future::pending::<()>())
        .await
        .unwrap_err();
    assert!(
        format!("{unknown:#}").contains("--pool-address"),
        "{unknown:#}"
    );

    rig.config.pool_address = Some(address(POOL));
    let (stop, pool) = start(&rig.config);
    let view = until("the pool without its daemon", async || {
        get_json(format!("http://{}/api/v1/pool", rig.config.web.unwrap())).await
    })
    .await;
    assert_eq!(view["pool_address"], address(POOL));
    assert_eq!(rig.daemon.lock().unwrap().sends.len(), 0);
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
    for suffix in ["", "-wal", "-shm"] {
        let mut name = rig.database.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(name));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_found_intent_survives_complete_pool_stop_and_reopen() {
    let rig = rig().await;
    rig.node.chain.lock().unwrap().submit_busy = true;
    let (stop, pool) = start(&rig.config);
    let port = rig.config.listeners[0].address.port();
    let mut client = Client::connect(port).await;
    client.login(&format!("{}.rig", address(8))).await;
    let block = client.mine_block(0).await;
    let stored = {
        let c = crate::db::connect(&rig.database, true).unwrap();
        c.query_row("SELECT (SELECT COUNT(*) FROM shares),(SELECT COUNT(*) FROM accepted_receipts),(SELECT COUNT(*) FROM blocks),(SELECT COUNT(*) FROM found_payload)",[],|r|Ok((r.get::<_,u64>(0)?,r.get::<_,u64>(1)?,r.get::<_,u64>(2)?,r.get::<_,u64>(3)?))).unwrap()
    };
    assert_eq!((stored.2, stored.3), (1, 1));
    assert!(!rig.node.candidates().contains(&block));
    // Keep the client open: shutdown must own, stop and join its listener session as well.
    stop.send(()).unwrap();
    tokio::time::timeout(WAIT, pool)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(client);
    rig.node.chain.lock().unwrap().submit_busy = false;
    let (stop, pool) = start(&rig.config);
    until("durable outbox resubmission", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    let c = crate::db::connect(&rig.database, true).unwrap();
    let held: u64 = c
        .query_row("SELECT COUNT(*) FROM found_payload", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        held, 1,
        "a mempool ACK is not finality and cannot discard the recovery payload"
    );
    drop(c);
    until("restored event stream", async || {
        (rig.node.listeners() > 0).then_some(())
    })
    .await;
    rig.node.cut(&[(block, REWARD)]);
    until("finalized intent retirement",async||{
        let c=crate::db::connect(&rig.database,true).unwrap();
        let state:(u64,u64)=c.query_row("SELECT (SELECT COUNT(*) FROM found_payload),(SELECT COUNT(*) FROM blocks WHERE status=2)",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        (state==(0,1)).then_some(())
    }).await;
    let c = crate::db::connect(&rig.database, true).unwrap();
    let restored:(u64,u64,u64)=c.query_row("SELECT (SELECT COUNT(*) FROM shares),(SELECT COUNT(*) FROM accepted_receipts),(SELECT COUNT(*) FROM blocks)",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(
        restored,
        (stored.0, stored.1, 1),
        "submission recovery cannot create new shares, work receipts or block claims"
    );
    drop(c);
    stop.send(()).unwrap();
    tokio::time::timeout(WAIT, pool)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_during_a_real_verified_share_commit_never_reports_a_false_rejection() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let port = rig.config.listeners[0].address.port();
    let owner = address(9);
    let mut original = Client::connect(port).await;
    original.login(&format!("{owner}.first")).await;
    let job = original.job.as_ref().unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let nonce = hex::encode(original.share_nonce());
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (first_job, first_nonce) = (job.clone(), nonce.clone());
    let submitting = tokio::spawn(async move {
        let result = original
            .call("mining.submit", json!(["first", first_job, first_nonce]))
            .await;
        (original, result)
    });
    until("physically pending real share", async || {
        let client = crate::tls::http_client(Duration::from_secs(2)).unwrap();
        let response = client
            .get(format!("http://{}/metrics", rig.config.web.unwrap()))
            .send()
            .await
            .ok()?;
        let text = response.text().await.ok()?;
        text.lines()
            .find_map(|line| line.strip_prefix("tenrai_pool_acceptances_in_flight "))?
            .parse::<u64>()
            .ok()
            .filter(|count| *count > 0)
            .map(|_| ())
    })
    .await;
    let mut replay = Client::connect(port).await;
    replay.login(&format!("{owner}.replay")).await;
    let request = json!({"id":9001,"method":"mining.submit","params":["replay",job,nonce]})
        .to_string()
        + "\n";
    replay.writer.write_all(request.as_bytes()).await.unwrap();
    let before_commit = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            let Some(line) = replay.lines.next_line().await? else {
                return Ok::<Option<Value>, std::io::Error>(None);
            };
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["id"] == json!(9001) {
                return Ok(Some(message));
            }
        }
    })
    .await;
    match before_commit {
        Err(_) => {}       // The writer FIFO fence is still behind the original physical commit.
        Ok(Ok(None)) => {} // The pre-write physical verifier is pending: typed unknown disconnect.
        other => panic!(
            "an unresolved physical share received a definite reply before commit: {other:?}"
        ),
    }
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    drop(replay);
    let (original, accepted) = submitting.await.unwrap();
    assert_eq!(accepted["result"], true);
    drop(original);
    let mut retry = Client::connect(port).await;
    retry.login(&format!("{owner}.retry")).await;
    let answer = retry
        .call("mining.submit", json!(["retry", job, nonce]))
        .await;
    assert_eq!(answer["result"], true);
    let c = crate::db::connect(&rig.database, true).unwrap();
    let amounts:(u64,u64,u64)=c.query_row("SELECT (SELECT COUNT(*) FROM accepted_receipts),(SELECT COUNT(*) FROM shares),(SELECT SUM(accepted) FROM workers)",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(amounts, (1, 1, 1));
    drop(c);
    drop(retry);
    stop.send(()).unwrap();
    tokio::time::timeout(WAIT, pool)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mismatched_pow_identity_never_subscribes_or_enables_work() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let port = rig.config.listeners[0].address.port();
    for (algorithm, revision) in [
        (
            crate::pow::tenq::ALGORITHM_ID,
            crate::pow::tenq::SPEC_REVISION - 1,
        ),
        (
            crate::pow::tenq::ALGORITHM_ID ^ 1,
            crate::pow::tenq::SPEC_REVISION,
        ),
    ] {
        let mut client = Client::connect(port).await;
        let authorized = client
            .call(
                "mining.authorize",
                json!([format!("{}.rig", address(31)), "x"]),
            )
            .await;
        assert_eq!(
            authorized["error"][0], 24,
            "authorization needs a valid subscription"
        );
        let subscribed = client
            .call(
                "mining.subscribe",
                json!(["wrong-pow/1", "", algorithm, revision]),
            )
            .await;
        assert_eq!(subscribed["error"][0], 20, "{subscribed}");
        assert!(client.job.is_none());
        let authorized = client
            .call(
                "mining.authorize",
                json!([format!("{}.rig", address(31)), "x"]),
            )
            .await;
        assert_eq!(
            authorized["error"][0], 24,
            "a rejected identity cannot authorize"
        );
        let submitted = client
            .call(
                "mining.submit",
                json!(["rig", "00".repeat(48), "00".repeat(32)]),
            )
            .await;
        assert_eq!(
            submitted["error"][0], 24,
            "identity rejection must leave the session unsubscribed"
        );
    }
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
    for suffix in ["", "-wal", "-shm"] {
        let mut name = rig.database.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(name));
    }
}
