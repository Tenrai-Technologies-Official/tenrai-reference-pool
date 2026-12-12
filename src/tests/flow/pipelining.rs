use super::*;
use crate::stratum::protocol::RejectReason;

/// Distinct nonces of `job` that are shares but not blocks.
fn share_nonces(client: &Client, job: &Value, count: usize) -> Vec<[u8; 32]> {
    let hasher = hasher();
    let target = |field: &str| -> [u8; 32] {
        hex::decode(job[field].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap()
    };
    let (share, block) = (target("share_target"), target("target"));
    let mut header: [u8; HEADER_BYTES] = hex::decode(job["header"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    (2_000_000..)
        .map(|counter| client.nonce(counter))
        .filter(|nonce| {
            header[248..280].copy_from_slice(nonce);
            let value = hasher.evaluate(&preimage(&header)).unwrap();
            meets(&value, &share) && !meets(&value, &block)
        })
        .take(count)
        .collect()
}

async fn submit_shares(client: &mut Client, job: &Value, nonces: &[[u8; 32]]) -> Vec<u64> {
    let mut ids = Vec::new();
    for nonce in nonces {
        let params = json!(["rig", job["job_id"], hex::encode(nonce)]);
        ids.push(client.send("mining.submit", params).await);
    }
    ids
}

async fn next_reply(client: &mut Client) -> Value {
    loop {
        let message = client.read().await;
        if !message["id"].is_null() {
            return message;
        }
    }
}

/// Fails if any reply arrives within `quiet`; notices are allowed.
async fn assert_no_reply(client: &mut Client, quiet: Duration) {
    let _ = tokio::time::timeout(quiet, async {
        loop {
            let message = client.read().await;
            assert!(
                message["id"].is_null(),
                "answered before durable: {message}"
            );
        }
    })
    .await;
}

async fn writes_in_flight(rig: &Rig) -> Option<u64> {
    let client = crate::tls::http_client(Duration::from_secs(2)).ok()?;
    let text = client
        .get(format!("http://{}/metrics", rig.config.web.unwrap()))
        .send()
        .await
        .ok()?
        .text()
        .await
        .ok()?;
    text.lines()
        .find_map(|line| line.strip_prefix("tenrai_pool_test_acceptance_writes_in_flight "))?
        .parse()
        .ok()
}

async fn until_in_flight(rig: &Rig, count: u64) {
    until(
        &format!("{count} acceptances held by the writer"),
        async || (writes_in_flight(rig).await? == count).then_some(()),
    )
    .await;
}

fn durable(read: &rusqlite::Connection, nonce: &[u8; 32]) -> bool {
    read.query_row(
        "SELECT EXISTS(SELECT 1 FROM accepted_receipts WHERE nonce=?1)",
        [nonce.as_slice()],
        |row| row.get(0),
    )
    .unwrap()
}

fn durable_order(read: &rusqlite::Connection) -> Vec<[u8; 32]> {
    let mut statement = read
        .prepare("SELECT nonce FROM accepted_receipts ORDER BY id")
        .unwrap();
    statement
        .query_map([], |row| row.get::<_, Vec<u8>>(0))
        .unwrap()
        .map(|nonce| nonce.unwrap().try_into().unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_shares_are_answered_in_order_and_only_once_durable() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    let job = client.job.clone().unwrap();
    let nonces = share_nonces(&client, &job, 4);
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let ids = submit_shares(&mut client, &job, &nonces).await;
    until_in_flight(&rig, 4).await;
    assert_no_reply(&mut client, Duration::from_millis(150)).await;

    let read = crate::db::connect(&rig.database, true).unwrap();
    assert!(durable_order(&read).is_empty());
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    for (id, nonce) in ids.iter().zip(&nonces) {
        let reply = next_reply(&mut client).await;
        assert_eq!(reply["id"], *id, "answers keep the submission order");
        assert_eq!(reply["result"], true, "{reply}");
        assert!(durable(&read, nonce), "an answered share is durable");
    }
    assert_eq!(
        durable_order(&read),
        nonces,
        "commits keep the submission order"
    );
    let shares: u64 = read
        .query_row("SELECT COUNT(*) FROM shares", [], |row| row.get(0))
        .unwrap();
    assert_eq!(shares, 4);
    drop(read);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_next_job_arrives_while_a_share_commit_is_slow() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    until("the event stream", async || {
        (rig.node.subscriptions() > 0).then_some(())
    })
    .await;
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(7))).await;
    let job = client.job.clone().unwrap();
    let height = job["registration_height"].as_u64().unwrap();
    let nonces = share_nonces(&client, &job, 1);
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let ids = submit_shares(&mut client, &job, &nonces).await;
    until_in_flight(&rig, 1).await;

    rig.node.cut(&[]);
    let next = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let message = client.read().await;
            assert!(
                message["id"].is_null(),
                "answered before durable: {message}"
            );
            if message["method"] == "mining.notify"
                && message["params"]["registration_height"] == height + 1
            {
                return message["params"].clone();
            }
        }
    })
    .await
    .expect("the new cut's job must not wait for the commit");
    assert_ne!(next["job_id"], job["job_id"]);
    assert_eq!(writes_in_flight(&rig).await, Some(1));

    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let reply = next_reply(&mut client).await;
    assert_eq!(reply["id"], ids[0]);
    assert_eq!(reply["result"], true, "{reply}");
    let shares = client
        .call(
            "mining.submit",
            json!([
                "rig",
                next["job_id"],
                hex::encode(share_nonces(&client, &next, 1)[0])
            ]),
        )
        .await;
    assert_eq!(shares["result"], true, "{shares}");
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_commit_answers_no_queued_share_and_closes_as_before() {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let port = rig.config.listeners[0].address.port();
    let mut client = Client::connect(port).await;
    client.login(&format!("{}.rig", address(8))).await;
    let job = client.job.clone().unwrap();
    let nonces = share_nonces(&client, &job, 3);
    let fault = crate::db::connect(&rig.database, false).unwrap();
    fault
        .execute_batch(
            "CREATE TRIGGER test_failed_share BEFORE INSERT ON accepted_receipts \
             BEGIN SELECT RAISE(ABORT, 'controlled share commit failure'); END",
        )
        .unwrap();
    submit_shares(&mut client, &job, &nonces).await;
    let line = tokio::time::timeout(WAIT, client.lines.next_line())
        .await
        .unwrap()
        .unwrap();
    assert!(
        line.is_none(),
        "an unknown outcome is never answered: {line:?}"
    );
    let count = |c: &rusqlite::Connection| -> u64 {
        c.query_row("SELECT COUNT(*) FROM accepted_receipts", [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    assert_eq!(count(&fault), 0);

    fault
        .execute_batch("DROP TRIGGER test_failed_share")
        .unwrap();
    let mut retry = Client::connect(port).await;
    retry.login(&format!("{}.rig", address(8))).await;
    let answer = retry
        .call(
            "mining.submit",
            json!(["rig", job["job_id"], hex::encode(nonces[0])]),
        )
        .await;
    assert_eq!(
        answer["error"][0],
        RejectReason::StaleJob.code(),
        "a proof without a durable receipt is not acknowledged later"
    );
    assert_eq!(count(&fault), 0);
    drop(fault);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_receipt_queue_stops_reading_and_drops_no_share() {
    const QUEUE: u64 = 16;
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    let mut client = Client::connect(rig.config.listeners[0].address.port()).await;
    client.login(&format!("{}.rig", address(8))).await;
    let job = client.job.clone().unwrap();
    let nonces = share_nonces(&client, &job, QUEUE as usize + 4);
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let ids = submit_shares(&mut client, &job, &nonces).await;
    until_in_flight(&rig, QUEUE).await;
    assert_no_reply(&mut client, Duration::from_millis(200)).await;
    assert_eq!(
        writes_in_flight(&rig).await,
        Some(QUEUE),
        "input waits at the bound instead of taking more"
    );
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    for id in &ids {
        let reply = next_reply(&mut client).await;
        assert_eq!(reply["id"], *id);
        assert_eq!(reply["result"], true, "{reply}");
    }
    let read = crate::db::connect(&rig.database, true).unwrap();
    assert_eq!(durable_order(&read), nonces);
    drop(read);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pool_killed_with_queued_shares_loses_no_answered_share() {
    let rig = rig().await;
    let (_stop, pool) = start(&rig.config);
    let port = rig.config.listeners[0].address.port();
    let miner = address(8);
    let mut client = Client::connect(port).await;
    client.login(&format!("{miner}.rig")).await;
    let job = client.job.clone().unwrap();
    let nonces = share_nonces(&client, &job, 6);
    for nonce in &nonces[..2] {
        let params = json!(["rig", job["job_id"], hex::encode(nonce)]);
        assert_eq!(client.call("mining.submit", params).await["result"], true);
    }
    let lock = crate::db::connect(&rig.database, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    submit_shares(&mut client, &job, &nonces[2..]).await;
    until_in_flight(&rig, 4).await;

    // A crash: no shutdown, no settling of the queue.
    pool.abort();
    assert!(pool.await.unwrap_err().is_cancelled());
    let mut answered = Vec::new();
    while let Ok(Ok(Some(line))) =
        tokio::time::timeout(Duration::from_secs(2), client.lines.next_line()).await
    {
        let message: Value = serde_json::from_str(&line).unwrap();
        if !message["id"].is_null() {
            answered.push(message);
        }
    }
    assert!(
        answered.is_empty(),
        "nothing is answered before it is durable: {answered:?}"
    );
    drop(client);

    // The killed pool's writer still owns what it admitted; let it finish.
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let mut owner = rig.database.as_os_str().to_owned();
    owner.push(".pool-owner.lock");
    let owner = PathBuf::from(owner);
    until("the killed pool's database owner", async || {
        tenrai_platform::lock_exclusive_file(&owner).ok().map(drop)
    })
    .await;
    let read = crate::db::connect(&rig.database, true).unwrap();
    let written = durable_order(&read);
    assert_eq!(
        &written[..2],
        &nonces[..2],
        "answered shares survive the crash"
    );
    assert!(written.len() <= nonces.len());

    let (stop, pool) = start(&rig.config);
    let mut retry = Client::connect(port).await;
    retry.login(&format!("{miner}.again")).await;
    for nonce in &nonces {
        let params = json!(["again", job["job_id"], hex::encode(nonce)]);
        let answer = retry.call("mining.submit", params).await;
        if written.contains(nonce) {
            assert_eq!(answer["result"], true, "a durable proof keeps its receipt");
        } else {
            assert_eq!(answer["error"][0], RejectReason::StaleJob.code());
        }
    }
    let counted: (u64, u64) = read
        .query_row(
            "SELECT (SELECT COUNT(*) FROM accepted_receipts),(SELECT COUNT(*) FROM shares)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        counted,
        (written.len() as u64, written.len() as u64),
        "a retried proof is never counted twice"
    );
    drop(read);
    drop(retry);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
}

/// Earnings and payouts of two PPLNS miners after one block; the first miner's shares are
/// queued behind a held commit when `queued`.
async fn earnings(queued: bool) -> [(String, String); 2] {
    let rig = rig().await;
    let (stop, pool) = start(&rig.config);
    until("the event stream", async || {
        (rig.node.listeners() > 0).then_some(())
    })
    .await;
    let port = rig.config.listeners[0].address.port();
    let (first, second) = (address(5), address(6));
    let mut finder = Client::connect(port).await;
    finder.login(&format!("{first}.rig")).await;
    let mut helper = Client::connect(port).await;
    helper.login(&format!("{second}.rig")).await;

    let job = finder.job.clone().unwrap();
    let nonces = share_nonces(&finder, &job, 3);
    if queued {
        let lock = crate::db::connect(&rig.database, false).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        submit_shares(&mut finder, &job, &nonces).await;
        until_in_flight(&rig, 3).await;
        lock.execute_batch("COMMIT").unwrap();
        for _ in &nonces {
            assert_eq!(next_reply(&mut finder).await["result"], true);
        }
    } else {
        for nonce in &nonces {
            let params = json!(["rig", job["job_id"], hex::encode(nonce)]);
            assert_eq!(finder.call("mining.submit", params).await["result"], true);
        }
    }
    let other = helper.job.clone().unwrap();
    let nonce = share_nonces(&helper, &other, 1)[0];
    let params = json!(["rig", other["job_id"], hex::encode(nonce)]);
    assert_eq!(helper.call("mining.submit", params).await["result"], true);

    let (nonce, block) = finder.block_proof(&job, 3_000_000);
    let params = json!(["rig", job["job_id"], hex::encode(nonce)]);
    assert_eq!(finder.call("mining.submit", params).await["result"], true);
    until("the candidate", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    until_stage(&rig.config, block, "found").await;
    rig.node.cut(&[(block, REWARD)]);
    until("both credits", async || {
        for miner in [&first, &second] {
            let view = miner_view(&rig.config, miner).await?;
            (view["earned"] != "0.00000000").then_some(())?;
        }
        Some(())
    })
    .await;
    // The fake node finalizes payout transactions at the next cut.
    tokio::time::sleep(HINT_SPACING).await;
    rig.node.cut(&[]);
    let views = until("both payouts", async || {
        let mut views = Vec::new();
        for miner in [&first, &second] {
            let view = miner_view(&rig.config, miner).await?;
            (view["paid"] != "0.00000000" && view["unpaid"] == "0.00000000").then_some(())?;
            views.push(view);
        }
        Some(views)
    })
    .await;
    let read = crate::db::connect(&rig.database, true).unwrap();
    let shares: u64 = read
        .query_row("SELECT COUNT(*) FROM shares", [], |row| row.get(0))
        .unwrap();
    assert_eq!(shares, 5);
    drop(read);
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
    let amounts = |view: &Value| {
        (
            view["earned"].as_str().unwrap().to_owned(),
            view["paid"].as_str().unwrap().to_owned(),
        )
    };
    [amounts(&views[0]), amounts(&views[1])]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_shares_earn_and_pay_exactly_like_answered_ones() {
    let one_by_one = earnings(false).await;
    let queued = earnings(true).await;
    assert_eq!(queued, one_by_one);
    assert_eq!(
        [queued[0].0.as_str(), queued[1].0.as_str()],
        ["0.00792000", "0.00198000"],
        "four of five window shares earn four fifths of the reward after the fee"
    );
}
