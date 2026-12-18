use super::*;
use crate::{
    chain::domain_hash,
    db::{self, Op},
    pow::template::receipt_anchor,
    stats::WorkerKey,
    test_support::temp_path,
};

pub(crate) fn request(number: u64, mode: Mode, address: &str) -> AcceptedWork {
    let mut header = [0; 312];
    header[..8].copy_from_slice(&number.to_le_bytes());
    header[248..256].copy_from_slice(&number.to_le_bytes());
    AcceptedWork {
        fingerprint: domain_hash(b"TRAI_POOL_ACCEPTED_WORK_V1", &[&header]),
        header,
        job_id: Hash384([7; 48]),
        window_end: 100,
        key: WorkerKey {
            address: address.into(),
            name: "rig".into(),
            mode,
        },
        time: 1_000,
        weight: 100,
        lookback_millis: 3_600_000,
        source: Some([9; 16]),
        found: None,
    }
}
fn found(request: &mut AcceptedWork) {
    request.found = Some(FoundWork {
        header: request.header,
        body_hex: "00".into(),
        height: 10,
        window_end: 100,
        network_difficulty: 1000,
        window_work: 1000,
        fee_bps: 100,
    });
}
fn memory() -> Connection {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(db::SCHEMA).unwrap();
    c
}

#[test]
fn one_canonical_proof_cannot_move_credit_to_another_login_mode_or_source() {
    let mut c = memory();
    let first = {
        let tx = c.transaction().unwrap();
        let mut work = request(1, Mode::Pplns, "first");
        found(&mut work);
        let receipt = apply(&tx, work).unwrap();
        tx.commit().unwrap();
        receipt
    };
    let duplicate = {
        let tx = c.transaction().unwrap();
        let mut work = request(1, Mode::Solo, "thief");
        work.source = Some([99; 16]);
        let receipt = apply(&tx, work).unwrap();
        tx.commit().unwrap();
        receipt
    };
    assert!(first.fresh);
    assert!(!duplicate.fresh);
    assert_eq!(
        (
            first.id,
            first.miner,
            first.worker,
            first.mode,
            first.block.clone()
        ),
        (
            duplicate.id,
            duplicate.miner,
            duplicate.worker,
            duplicate.mode,
            duplicate.block
        )
    );
    let counts:(u64,u64,u64,u64,u64)=c.query_row(
        "SELECT (SELECT COUNT(*) FROM miners),(SELECT COUNT(*) FROM workers),(SELECT COUNT(*) FROM shares),
         (SELECT COUNT(*) FROM blocks),(SELECT COUNT(*) FROM found_payload)",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
    assert_eq!(counts, (1, 1, 1, 1, 1));
    assert!(
        read::replay(&c, Hash384([7; 48]), first_nonce(1), "first")
            .unwrap()
            .is_some()
    );
    assert!(
        read::replay(&c, Hash384([7; 48]), first_nonce(1), "thief")
            .unwrap()
            .is_none()
    );
    let accepted: u64 = c
        .query_row("SELECT accepted FROM workers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(accepted, 1);
    let source: Vec<u8> = c
        .query_row("SELECT source FROM share_sources", [], |r| r.get(0))
        .unwrap();
    assert_eq!(source, [9; 16]);
}
fn first_nonce(number: u64) -> [u8; 32] {
    let mut nonce = [0; 32];
    nonce[..8].copy_from_slice(&number.to_le_bytes());
    nonce
}

#[test]
fn checked_identifiers_fail_before_creating_a_partial_share_or_registry_entry() {
    let mut c = memory();
    db::put_setting(&c, "accepted_work_sequence", &i64::MAX.to_string()).unwrap();
    {
        let tx = c.transaction().unwrap();
        assert!(apply(&tx, request(1, Mode::Pplns, "owner")).is_err());
    }
    let n: u64 = c
        .query_row("SELECT COUNT(*) FROM miners", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0);
    db::put_setting(&c, "accepted_work_sequence", "0").unwrap();
    c.execute(
        "INSERT INTO miners(id,address,first_seen) VALUES(?1,'maximum',0)",
        [u32::MAX],
    )
    .unwrap();
    {
        let tx = c.transaction().unwrap();
        assert!(apply(&tx, request(1, Mode::Pplns, "overflow")).is_err());
    }
    let n: u64 = c
        .query_row("SELECT COUNT(*) FROM accepted_receipts", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0);
    let tx = c.transaction().unwrap();
    assert!(apply(&tx, request(1, Mode::Pplns, "maximum")).is_ok());
    tx.commit().unwrap();
}

#[test]
fn an_exhausted_worker_counter_never_records_a_share() {
    let mut c = memory();
    let tx = c.transaction().unwrap();
    apply(&tx, request(1, Mode::Pplns, "owner")).unwrap();
    tx.commit().unwrap();
    c.execute("UPDATE workers SET accepted=?1", [i64::MAX])
        .unwrap();
    let tx = c.transaction().unwrap();
    assert!(apply(&tx, request(2, Mode::Pplns, "owner")).is_err());
    tx.commit().unwrap();
    let totals: (i64, i64, i64) = c
        .query_row(
            "SELECT accepted, (SELECT count(*) FROM shares),
         (SELECT count(*) FROM accepted_receipts) FROM workers",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(totals, (i64::MAX, 1, 1));
}

#[test]
fn already_retired_eligible_history_is_not_silently_replaced_by_a_shorter_window() {
    let mut c = memory();
    let tx = c.transaction().unwrap();
    for id in 1..=3 {
        let mut work = request(id, Mode::Pplns, "owner");
        work.time = id * 100;
        apply(&tx, work).unwrap();
    }
    tx.commit().unwrap();
    c.execute("DELETE FROM shares WHERE id=1", []).unwrap();
    db::put_setting(&c, "shares_pruned_through", "100").unwrap();
    assert!(window(&c, 3, 300, 0).is_err());
    assert_eq!(
        window(&c, 3, 200, 0).unwrap().total,
        200,
        "complete required work precedes the missing tail"
    );
    assert_eq!(
        window(&c, 3, 300, 101).unwrap().total,
        200,
        "the retired row lies outside the requested time window"
    );
}

#[test]
fn retry_filters_keep_payloads_live_on_a_halted_head_and_across_clock_rollback() {
    let mut c = memory();
    let mut work = request(1, Mode::Pplns, "owner");
    found(&mut work);
    let tx = c.transaction().unwrap();
    let receipt = apply(&tx, work).unwrap();
    tx.commit().unwrap();
    let block = receipt.block.unwrap();
    c.execute("UPDATE blocks SET status=1 WHERE id=?1", [block.id])
        .unwrap();
    c.execute(
        "UPDATE found_payload SET retry_height=11,retry_at=6000 WHERE block_id=?1",
        [block.id],
    )
    .unwrap();
    let due = |height, now| {
        read::replay_payload(&c, Default::default(), 0, 1, height, now)
            .unwrap()
            .1
            .is_some()
    };
    assert!(!due(11, 1001));
    assert!(!due(12, 1001), "a new cut does not bypass the delay");
    assert!(
        due(11, 6000),
        "a halted head still retries after five seconds"
    );
    assert!(
        due(11, 0),
        "clock rollback cannot postpone the retry indefinitely"
    );
    assert!(
        !due(101, 0),
        "the actual registration height determines eligibility"
    );
    assert_eq!(
        read::payloads(&c, 0).unwrap().len(),
        1,
        "no retry predicate deletes the durable payload"
    );
}

#[test]
fn current_first_attempts_and_old_replays_get_bounded_disjoint_turns() {
    let c = memory();
    c.execute_batch(
        "WITH RECURSIVE seq(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM seq WHERE id<530)
         INSERT INTO blocks(id,hash,mode,status,miner_id,worker_id,height,window_end,found_at,
                            network_difficulty,round_work,fee_bps)
         SELECT id,printf('%096x',id),0,0,1,1,
                CASE WHEN id=1 OR id BETWEEN 490 AND 529 THEN 99 ELSE 80 END,200,0,1,1,0 FROM seq;
         INSERT INTO found_payload(block_id,retry_at,header,body)
         SELECT id,CASE WHEN id=1 OR id>=490 THEN 0 WHEN id=400 THEN 5000 ELSE 7000 END,
                zeroblob(312),X'00' FROM blocks;",
    )
    .unwrap();
    for (slot, latest) in [(0, 528), (1, 529)] {
        let fresh = read::fresh_payloads(&c, slot, 2, 100, &[]).unwrap();
        let ids: Vec<_> = fresh.iter().map(|payload| payload.block.id).collect();
        assert_eq!(
            ids,
            (0..read::PAYLOAD_PAGE)
                .map(|offset| latest - 2 * offset as i64)
                .collect::<Vec<_>>()
        );
    }
    let (_, old_first_attempt) =
        read::replay_payload(&c, Default::default(), 1, 2, 100, 6000).unwrap();
    assert_eq!(old_first_attempt.unwrap().block.id, 1);
    let (cursor, empty_page) =
        read::replay_payload(&c, Default::default(), 0, 2, 100, 6000).unwrap();
    assert!(empty_page.is_none());
    let (_, next_page) = read::replay_payload(&c, cursor, 0, 2, 100, 6000).unwrap();
    assert_eq!(next_page.unwrap().block.id, 400);
}

#[test]
fn recent_retries_skip_sparse_history_without_taking_other_slots_or_unready_work() {
    let c = memory();
    c.execute_batch(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<12834)
         INSERT INTO blocks(id,hash,mode,status,miner_id,worker_id,height,window_end,found_at,
                            network_difficulty,round_work,fee_bps,progress)
         SELECT n*10,printf('%096x',n*10),0,1,1,1,80,200,0,1,1,0,
                CASE WHEN n<=12360 THEN 2 WHEN n<=12480 THEN 1 ELSE 0 END FROM seq;
         WITH variations(id,status,progress,height,window_end) AS (VALUES
           (128341,0,0,99,200),(128342,0,0,99,200),(128344,0,0,99,200),(128346,0,0,99,200),
           (128348,0,0,99,200),(128350,1,0,99,200),(128352,0,1,99,200),(128354,0,0,99,200),
           (128356,0,0,99,99),(128358,0,0,100,200),(128360,2,0,99,200))
         INSERT INTO blocks(id,hash,mode,status,miner_id,worker_id,height,window_end,found_at,
                            network_difficulty,round_work,fee_bps,progress)
         SELECT id,printf('%096x',id),0,status,1,1,height,window_end,0,1,1,0,progress FROM variations;
         INSERT INTO found_payload(block_id,retry_at,header,body)
         SELECT id,CASE id WHEN 128341 THEN 12000 WHEN 128342 THEN 5000 WHEN 128344 THEN 4000
                 WHEN 128346 THEN 4500 WHEN 128348 THEN 0 WHEN 128354 THEN 6500 ELSE 5000 END,
                zeroblob(312),X'00' FROM blocks;",
    )
    .unwrap();
    let ids = |page: Vec<read::Payload>| {
        page.into_iter()
            .map(|payload| payload.block.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ids(read::fresh_payloads(&c, 0, 2, 100, &[]).unwrap()),
        [128348]
    );
    assert_eq!(
        ids(read::recent_retries(&c, 0, 2, 100, 6000, &[]).unwrap()),
        [128344, 128346]
    );
    assert_eq!(
        ids(read::recent_retries(&c, 1, 2, 100, 6000, &[]).unwrap()),
        [128341]
    );
    let (_, older) = read::replay_payload(&c, Default::default(), 0, 2, 100, 6000).unwrap();
    assert!(older.is_none());
    c.execute("UPDATE blocks SET status=0,progress=0 WHERE id=10", [])
        .unwrap();
    let (_, older) = read::replay_payload(&c, Default::default(), 0, 2, 100, 6000).unwrap();
    assert_eq!(older.unwrap().block.id, 10);
    c.execute(
        "UPDATE found_payload SET retry_at=11000 WHERE block_id IN (128344,128346)",
        [],
    )
    .unwrap();
    assert_eq!(
        ids(read::recent_retries(&c, 0, 2, 100, 6000, &[]).unwrap()),
        [128342]
    );
}

#[tokio::test]
async fn registered_work_skips_submissions_and_retains_payload_until_reward_credit() {
    let path = temp_path("accepted-settlement").with_extension("sqlite");
    let (writer, reader, thread) = db::open(&path).unwrap();
    let mut work = request(1, Mode::Pplns, "owner");
    found(&mut work);
    let receipt = writer.accept(work).await.unwrap();
    let block = receipt.block.unwrap();
    let attempt = |acknowledged, retry_height, at| {
        move |done| Op::BlockAttempts {
            rows: vec![(block.id, acknowledged)],
            retry_height,
            at,
            done,
        }
    };
    assert_eq!(
        reader
            .read(|c| read::fresh_payloads(c, 0, 1, 11, &[]))
            .await
            .unwrap()
            .len(),
        1
    );
    writer.call(attempt(false, 11, 1000)).await.unwrap();
    writer.shutdown().await.unwrap();
    drop(reader);
    drop(writer);
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    let (writer, reader, thread) = db::open(&path).unwrap();
    let state: (i64, u64) = reader.read(move |c| c.query_row(
        "SELECT b.status,p.retry_at FROM blocks b JOIN found_payload p ON p.block_id=b.id WHERE b.id=?1",
        [block.id], |row| Ok((row.get(0)?, row.get(1)?)),
    )).await.unwrap();
    assert_eq!(state, (0, 6000));
    assert!(
        reader
            .read(|c| read::fresh_payloads(c, 0, 1, 12, &[]))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        reader
            .read(|c| read::replay_payload(c, Default::default(), 0, 1, 12, 6000))
            .await
            .unwrap()
            .1
            .is_some()
    );
    writer.call(attempt(true, 13, 6000)).await.unwrap();
    writer
        .call(|done| Op::BlockProgress {
            rows: vec![(block.hash, crate::blocks::Stage::Registered)],
            done,
        })
        .await
        .unwrap();
    writer.call(attempt(false, 14, 6001)).await.unwrap();
    assert!(
        reader
            .read(|c| read::replay_payload(c, Default::default(), 0, 1, 13, 11000))
            .await
            .unwrap()
            .1
            .is_none()
    );
    let retry: (i64, u64, u64) = reader
        .read(move |c| {
            c.query_row(
                "SELECT b.status,p.retry_height,p.retry_at FROM blocks b JOIN found_payload p ON p.block_id=b.id WHERE b.id=?1",
                [block.id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })
        .await
        .unwrap();
    assert_eq!(retry, (1, 13, 11000));
    writer
        .call(|done| Op::BlockProgress {
            rows: vec![
                (block.hash, crate::blocks::Stage::Executed),
                (block.hash, crate::blocks::Stage::Registered),
            ],
            done,
        })
        .await
        .unwrap();
    writer.shutdown().await.unwrap();
    drop(reader);
    drop(writer);
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    let (writer, reader, thread) = db::open(&path).unwrap();
    assert!(
        reader
            .read(|c| read::replay_payload(c, Default::default(), 0, 1, 14, 12000))
            .await
            .unwrap()
            .1
            .is_none()
    );
    let retained = reader.read(|c| read::payloads(c, 0)).await.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].block, block);
    assert_eq!(retained[0].header, request(1, Mode::Pplns, "owner").header);
    assert_eq!(retained[0].body_hex, "00");
    let detail = reader
        .read(move |c| db::read::block(c, block.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        detail.0.progress,
        Some(crate::blocks::Stage::Executed),
        "persisted progress is monotonic and independent of the bounded display cache"
    );
    assert_eq!(detail.1, 100);
    assert_eq!(detail.2, Some(100));
    assert!(
        detail.3.is_some(),
        "extended row columns preserve exact split offsets"
    );
    let make_credit = || {
        vec![db::BlockCredit {
            id: block.id,
            reward: 100,
            fee: 1,
            credits: vec![(receipt.miner, 99)],
        }]
    };
    let first = writer
        .call(|done| Op::Credit {
            cut: 20,
            blocks: make_credit(),
            at: 2000,
            done,
        })
        .await
        .unwrap();
    assert_eq!(first, 1);
    let again = writer
        .call(|done| Op::Credit {
            cut: 21,
            blocks: make_credit(),
            at: 3000,
            done,
        })
        .await
        .unwrap();
    assert_eq!(again, 0);
    assert!(
        reader
            .read(|c| read::payloads(c, 0))
            .await
            .unwrap()
            .is_empty()
    );
    let balance = reader
        .read(move |c| db::read::balance(c, receipt.miner))
        .await
        .unwrap();
    assert_eq!((balance.unpaid, balance.earned), (99, 99));
    writer.shutdown().await.unwrap();
    drop(reader);
    drop(writer);
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    remove(&path);
}

#[test]
fn a_failed_found_intent_rolls_back_share_metadata_source_and_sequence() {
    let mut c = memory();
    let mut work = request(1, Mode::Pplns, "first");
    found(&mut work);
    work.found.as_mut().unwrap().body_hex = "not hex".into();
    {
        let tx = c.transaction().unwrap();
        assert!(apply(&tx, work).is_err());
    }
    for table in [
        "miners",
        "workers",
        "shares",
        "accepted_participants",
        "share_sources",
        "blocks",
        "found_payload",
        "accepted_work",
        "accepted_receipts",
        "settings",
    ] {
        let count: u64 = c
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
    let tx = c.transaction().unwrap();
    assert_eq!(apply(&tx, request(2, Mode::Pplns, "other")).unwrap().id, 1);
    tx.commit().unwrap();
}

#[test]
fn exact_disk_window_includes_accepted_work_evicted_from_optional_cache() {
    let mut c = memory();
    let mut cache = crate::pplns::ShareLog::new(1);
    let tx = c.transaction().unwrap();
    for id in 1..=9000_u64 {
        let work = request(id, Mode::Pplns, if id % 2 == 0 { "even" } else { "odd" });
        let row = apply(&tx, work).unwrap();
        cache
            .record(row.id, row.time, row.miner, row.weight)
            .unwrap();
    }
    tx.commit().unwrap();
    assert_eq!(cache.len(), MAX_SHARE_CACHE);
    assert!(cache.window(9000, 900_000, 0).is_err());
    let exact = window(&c, 9000, 900_000, 0).unwrap();
    assert_eq!(exact.total, 900_000);
    assert_eq!(exact.shares, 9000);
    assert_eq!(exact.weights, vec![(1, 450_000), (2, 450_000)]);
    assert!(window(&c, 9001, 1, 0).is_err());
    let capped = window(&c, 9000, 150, 0).unwrap();
    assert_eq!(capped.total, 150);
    assert_eq!(capped.shares, 2);
}

#[test]
fn active_participant_bound_refuses_new_metadata_without_truncating_existing_work() {
    let mut c = memory();
    let tx = c.transaction().unwrap();
    for id in 1..=MAX_ACTIVE_PARTICIPANTS {
        tx.execute(
            "INSERT INTO miners(id,address,first_seen) VALUES(?1,?2,0)",
            params![id as u64, format!("miner{id}")],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO accepted_participants(miner_id,last_seen) VALUES(?1,1000)",
            [id as u64],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    {
        let tx = c.transaction().unwrap();
        assert!(apply(&tx, request(1, Mode::Pplns, "newcomer")).is_err());
    }
    let count: u64 = c
        .query_row("SELECT COUNT(*) FROM miners", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, MAX_ACTIVE_PARTICIPANTS as u64);
    let tx = c.transaction().unwrap();
    let row = apply(&tx, request(2, Mode::Pplns, "miner1")).unwrap();
    assert_eq!(row.miner, 1);
    tx.commit().unwrap();
    assert_eq!(window(&c, row.id, 100, 0).unwrap().weights, vec![(1, 100)]);
}

#[tokio::test]
async fn full_ack_survives_real_close_reopen_and_sequence_survives_receipt_pruning() {
    let path = temp_path("accepted-reopen").with_extension("sqlite");
    let (writer, reader, thread) = db::open(&path).unwrap();
    let mut work = request(1, Mode::Pplns, "owner");
    found(&mut work);
    let receipt = writer.accept(work).await.unwrap();
    assert!(receipt.fresh);
    let other = request(1, Mode::Solo, "other");
    let (anchor, fingerprint) = (receipt_anchor(&other.header), other.fingerprint);
    assert!(
        reader
            .read(move |c| Ok(super::receipt(c, anchor, fingerprint).unwrap().is_some()))
            .await
            .unwrap()
    );
    drop(reader);
    drop(writer);
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    let (writer, reader, thread) = db::open(&path).unwrap();
    let retry = writer
        .accept(request(1, Mode::Solo, "other"))
        .await
        .unwrap();
    assert!(!retry.fresh);
    assert_eq!(retry.miner, receipt.miner);
    let pending = reader.read(|c| read::payloads(c, 0)).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].block.id, receipt.block.unwrap().id);
    // Age alone cannot permit re-credit while a halted chain still accepts that header.
    writer
        .call(|done| Op::PruneAccepted {
            shares_before: 0,
            hashrate_before: 0,
            splits_before: 0,
            sources_before: 0,
            receipts_before: 2000,
            height: 100,
            done,
        })
        .await
        .unwrap();
    assert!(
        !writer
            .accept(request(1, Mode::Pplns, "owner"))
            .await
            .unwrap()
            .fresh
    );
    writer
        .call(|done| Op::PruneAccepted {
            shares_before: 2000,
            hashrate_before: 0,
            splits_before: 0,
            sources_before: 0,
            receipts_before: 2000,
            height: 101,
            done,
        })
        .await
        .unwrap();
    assert_eq!(reader.read(db::read::next_share_id).await.unwrap(), 2);
    let mut next = request(2, Mode::Pplns, "owner");
    next.window_end = 101; // The next proof uses a still-open canonical job window.
    assert_eq!(writer.accept(next).await.unwrap().id, 2);
    drop(reader);
    drop(writer);
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    remove(&path);
}

fn remove(path: &std::path::Path) {
    for suffix in ["", "-wal", "-shm"] {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(name));
    }
}

#[tokio::test]
async fn a_found_block_on_the_genesis_anchor_commits_before_its_receipt_and_survives_restart() {
    let path = temp_path("accepted-genesis-found").with_extension("sqlite");
    let (writer, reader, thread) = db::open(&path).unwrap();
    let mut work = request(1, Mode::Pplns, "genesis-miner");
    found(&mut work);
    work.found.as_mut().unwrap().height = 0;
    let receipt = writer.accept(work).await.unwrap();
    let block = receipt.block.unwrap();
    assert_eq!(block.height, 0);
    let hash = block.hash;
    assert_eq!(
        reader
            .read(move |c| read::open(c, hash))
            .await
            .unwrap()
            .unwrap()
            .height,
        0
    );
    assert_eq!(
        reader.read(|c| read::payloads(c, 0)).await.unwrap().len(),
        1
    );
    writer.shutdown().await.unwrap();
    drop((writer, reader));
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    let (writer, reader, thread) = db::open(&path).unwrap();
    let mut retry = request(1, Mode::Solo, "another-claimant");
    found(&mut retry);
    retry.found.as_mut().unwrap().height = 0;
    let replay = writer.accept(retry).await.unwrap();
    assert!(!replay.fresh);
    assert_eq!(replay.miner, receipt.miner);
    assert_eq!(replay.mode, Mode::Pplns);
    assert_eq!(replay.block.unwrap().height, 0);
    assert_eq!(
        reader.read(|c| read::payloads(c, 0)).await.unwrap().len(),
        1
    );
    writer.shutdown().await.unwrap();
    drop((writer, reader));
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    for suffix in ["", "-wal", "-shm"] {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(name));
    }
}

mod retirement_race;
mod two_tables;

fn open_blocks(connection: &rusqlite::Connection, from: u64, count: u64, status: i64) {
    let mut insert = connection
        .prepare(
            "INSERT INTO blocks(hash,mode,status,miner_id,worker_id,height,window_end,
             found_at,network_difficulty,round_work,fee_bps) VALUES (printf('%096x',?1),0,?2,1,1,1,10,1,10,10,0)",
        )
        .unwrap();
    for id in from..from + count {
        insert
            .execute(rusqlite::params![id as i64, status])
            .unwrap();
    }
}

#[test]
fn the_open_block_bound_counts_again_after_new_records() {
    let c = memory();
    open_blocks(&c, 1, 100, 0);
    let tx = c.unchecked_transaction().unwrap();
    let mut bound = OpenBound::default();
    bound.admit(&tx).unwrap();
    assert_eq!(bound.cached_open(), Some(100));
    tx.execute("UPDATE blocks SET status=2 WHERE id<=50", [])
        .unwrap();
    for _ in 0..RECOUNT_EVERY {
        bound.admit(&tx).unwrap();
        bound.added();
    }
    assert_eq!(bound.cached_open(), Some(100 + RECOUNT_EVERY));
    bound.admit(&tx).unwrap();
    assert_eq!(bound.cached_open(), Some(50));
}

#[test]
fn the_open_block_bound_refuses_at_capacity_and_tracks_closures() {
    let c = memory();
    let limit = MAX_OPEN_BLOCKS as u64;
    let tx = c.unchecked_transaction().unwrap();
    open_blocks(&tx, 1, limit - 1, 0);
    let mut bound = OpenBound::default();
    bound.admit(&tx).unwrap();
    open_blocks(&tx, limit, 1, 0);
    bound.added();
    assert_eq!(bound.cached_open(), Some(limit));
    assert!(
        bound
            .admit(&tx)
            .unwrap_err()
            .to_string()
            .contains("backlog is full")
    );

    tx.execute("UPDATE blocks SET status=3 WHERE id=1", [])
        .unwrap();
    bound.closed(1);
    bound.admit(&tx).unwrap();
    assert_eq!(bound.cached_open(), Some(limit - 1));
    open_blocks(&tx, limit + 1, 1, 0);
    bound.added();
    assert!(bound.admit(&tx).is_err());

    tx.execute("UPDATE blocks SET status=3 WHERE id=2", [])
        .unwrap();
    for _ in 1..FULL_RECOUNT_EVERY {
        assert!(bound.admit(&tx).is_err());
    }
    bound.admit(&tx).unwrap();
    assert_eq!(bound.cached_open(), Some(limit - 1));
}

#[test]
fn a_failed_block_receipt_does_not_consume_open_capacity() {
    let c = memory();
    c.execute_batch(
        "CREATE TRIGGER refuse_receipt BEFORE INSERT ON accepted_receipts
         BEGIN SELECT RAISE(ABORT,'refused receipt'); END;",
    )
    .unwrap();
    let mut bound = OpenBound::default();
    let tx = c.unchecked_transaction().unwrap();
    tx.execute_batch("SAVEPOINT accept_one_work").unwrap();
    let mut work = request(1, Mode::Solo, "miner");
    found(&mut work);
    let err = apply_bounded(&tx, work, &mut bound).unwrap_err();
    assert!(err.to_string().contains("refused receipt"));
    tx.execute_batch("ROLLBACK TO accept_one_work; RELEASE accept_one_work")
        .unwrap();
    assert_eq!(bound.cached_open(), Some(0));
    tx.execute_batch("DROP TRIGGER refuse_receipt").unwrap();

    let mut work = request(1, Mode::Solo, "miner");
    found(&mut work);
    let receipt = apply_bounded(&tx, work, &mut bound).unwrap();
    assert!(receipt.fresh && receipt.block.is_some());
    assert_eq!(bound.cached_open(), Some(1));

    let mut duplicate = request(1, Mode::Solo, "miner");
    found(&mut duplicate);
    assert!(!apply_bounded(&tx, duplicate, &mut bound).unwrap().fresh);
    assert_eq!(bound.cached_open(), Some(1));
}

#[test]
fn last_seen_moves_in_steps_and_only_a_new_source_trims_the_kept_sixteen() {
    let mut c = memory();
    let seen = |c: &Connection| -> (u64, u64) {
        c.query_row(
            "SELECT (SELECT last_seen FROM accepted_participants),(SELECT MAX(last_seen) FROM share_sources)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    let share = |c: &mut Connection, number: u64, time: u64, source: [u8; 16]| {
        let tx = c.transaction().unwrap();
        let mut work = request(number, Mode::Pplns, "miner");
        work.time = time;
        work.source = Some(source);
        apply(&tx, work).unwrap();
        tx.commit().unwrap();
    };
    for (number, time) in [(1, 1_000), (2, 1_500), (3, 1_999)] {
        share(&mut c, number, time, [9; 16]);
    }
    assert_eq!(
        seen(&c),
        (1_000, 1_000),
        "within one step nothing is rewritten"
    );
    share(&mut c, 4, 2_000, [9; 16]);
    assert_eq!(seen(&c), (2_000, 2_000));
    let accepted: u64 = c
        .query_row("SELECT accepted FROM workers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(accepted, 4, "every share still counts");
    for source in 0..17_u8 {
        share(
            &mut c,
            10 + u64::from(source),
            3_000 + u64::from(source),
            [source; 16],
        );
    }
    let (kept, oldest): (u64, Vec<u8>) = c
        .query_row(
            "SELECT COUNT(*),(SELECT source FROM share_sources ORDER BY last_seen LIMIT 1) FROM share_sources",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(kept, 16, "the seventeenth source pushes the oldest out");
    assert_eq!(oldest, [1; 16]);
}

#[test]
fn open_blocks_are_counted_and_walked_through_their_one_partial_index() {
    let c = memory();
    for query in [
        "SELECT COUNT(*) FROM blocks WHERE status<2",
        "SELECT id FROM blocks WHERE status<2 ORDER BY id",
    ] {
        let plan = c
            .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
            .unwrap()
            .query_map([], |r| r.get::<_, String>(3))
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        assert!(
            plan.iter().any(|row| row.contains("blocks_open_id")),
            "{query}: {plan:?}"
        );
    }
}

#[test]
fn expired_work_is_walked_by_window_end_through_the_submission_index_without_a_sort() {
    let c = memory();
    let plan = c
        .prepare(&format!("EXPLAIN QUERY PLAN {}", read::EXPIRY_QUERY))
        .unwrap()
        .query_map([20, 0, 0, 256], |r| r.get::<_, String>(3))
        .unwrap()
        .map(Result::unwrap)
        .collect::<Vec<_>>();
    assert!(
        plan.iter().any(|row| row.contains("blocks_submission")),
        "{plan:?}"
    );
    assert!(
        !plan.iter().any(|row| row.contains("TEMP B-TREE")),
        "{plan:?}"
    );
    c.execute_batch(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<700)
         INSERT INTO blocks(id,hash,mode,status,miner_id,worker_id,height,window_end,found_at,
                            network_difficulty,round_work,fee_bps,progress)
         SELECT n,printf('%096x',n),0,
                CASE n%100 WHEN 1 THEN 2 WHEN 3 THEN 3 WHEN 5 THEN 4 ELSE n%2 END,1,1,
                CASE WHEN n%10=9 THEN 995 ELSE 5+n%7 END,
                CASE WHEN n%10=9 THEN 1000 ELSE 10+n%7 END,0,1,1,0,
                CASE WHEN n%50=0 THEN 1 ELSE 0 END FROM seq;",
    )
    .unwrap();
    for before in [17, 13] {
        let mut expected = (1..=700_i64)
            .filter(|n| !matches!(n % 100, 1 | 3 | 5) && n % 10 != 9 && 10 + n % 7 < before)
            .map(|n| ((10 + n % 7) as u64, n))
            .collect::<Vec<_>>();
        expected.sort_unstable();
        let mut walked = Vec::new();
        let mut after = (0, 0);
        loop {
            let page = read::expiry_page(&c, before as u64, after).unwrap();
            assert!(page.len() <= read::EXPIRY_PAGE);
            let Some((_, last, _)) = page.last() else {
                break;
            };
            after = (last.window_end, last.id);
            for (hash, block, untouched) in page {
                assert_eq!(hash.to_hex(), format!("{:096x}", block.id));
                assert_eq!(untouched, block.id % 50 != 0);
                assert_eq!(block.height + 5, block.window_end);
                walked.push((block.window_end, block.id));
            }
        }
        assert_eq!(walked, expected, "before {before}");
    }
    assert!(read::expiry_page(&c, 10, (0, 0)).unwrap().is_empty());
}
