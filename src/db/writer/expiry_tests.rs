use super::*;
use crate::{blocks::Stage, db::accepted::read};

fn hash(id: i64) -> Hash384 {
    Hash384::from_hex(&format!("{id:096x}")).unwrap()
}

fn row(id: i64) -> ExpiredBlock {
    ExpiredBlock {
        id,
        hash: hash(id),
        height: 5,
        window_end: 100,
        reason: "gone",
    }
}

fn memory() -> Connection {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();
    c.execute_batch(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<8)
         INSERT INTO blocks(id,hash,mode,status,miner_id,worker_id,height,window_end,found_at,
                            network_difficulty,round_work,fee_bps)
         SELECT n,printf('%096x',n),0,0,1,1,5,100,0,1,1,0 FROM seq;
         INSERT INTO found_payload(block_id,retry_at,header,body)
         SELECT id,0,zeroblob(312),X'00' FROM blocks;",
    )
    .unwrap();
    c
}

/// `None` when the batch failed before it could answer.
fn expire(
    c: &mut Connection,
    before: Vec<Op>,
    rows: Vec<ExpiredBlock>,
    at: u64,
) -> Option<Vec<i64>> {
    let (done, mut answer) = oneshot::channel();
    let mut batch = before;
    batch.push(Op::BlocksExpired { rows, at, done });
    commit(c, batch, &BlockIds::default());
    answer.try_recv().ok().map(Result::unwrap)
}

fn states(c: &Connection) -> Vec<(i64, i64, bool)> {
    c.prepare(
        "SELECT b.id,b.status,p.block_id IS NOT NULL FROM blocks b
         LEFT JOIN found_payload p ON p.block_id=b.id ORDER BY b.id",
    )
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

#[test]
fn only_rows_still_matching_their_checked_identity_window_and_progress_close() {
    let mut c = memory();
    c.execute_batch(
        "UPDATE blocks SET progress=1 WHERE id=5; UPDATE blocks SET status=2 WHERE id=6;
         UPDATE blocks SET status=1 WHERE id=7;",
    )
    .unwrap();
    let mut rows = (1..=7).map(row).collect::<Vec<_>>();
    rows[1].hash = hash(99);
    rows[2].height = 6;
    rows[3].window_end = 101;
    assert_eq!(expire(&mut c, Vec::new(), rows, 4_000), Some(vec![1, 7]));
    assert_eq!(
        states(&c),
        [
            (1, 3, false),
            (2, 0, true),
            (3, 0, true),
            (4, 0, true),
            (5, 0, true),
            (6, 2, true),
            (7, 3, false),
            (8, 0, true)
        ]
    );
    let closed: (String, i64) = c
        .query_row("SELECT reason,done_at FROM blocks WHERE id=7", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(closed, ("gone".into(), 4_000));
}

#[test]
fn a_failure_inside_the_batch_closes_nothing_and_keeps_every_payload() {
    let mut c = memory();
    c.execute_batch(
        "CREATE TRIGGER refuse BEFORE UPDATE OF status ON blocks WHEN new.id=7
         BEGIN SELECT RAISE(ABORT,'refused close'); END;",
    )
    .unwrap();
    let setting = Op::Setting {
        key: "expiry_probe",
        value: "1".into(),
    };
    assert_eq!(
        expire(&mut c, vec![setting], (1..=8).map(row).collect(), 4_000),
        None
    );
    assert!(
        states(&c)
            .iter()
            .all(|&(_, status, payload)| status == 0 && payload)
    );
    assert_eq!(crate::db::setting(&c, "expiry_probe").unwrap(), None);
}

#[test]
fn a_lost_answer_is_read_back_by_its_own_close_time() {
    let mut c = memory();
    assert_eq!(
        expire(&mut c, Vec::new(), vec![row(4)], 1_000),
        Some(vec![4])
    );
    let (done, answer) = oneshot::channel();
    drop(answer);
    commit(
        &mut c,
        vec![Op::BlocksExpired {
            rows: vec![row(1), row(2), row(4)],
            at: 2_000,
            done,
        }],
        &BlockIds::default(),
    );
    assert_eq!(read::expired_at(&c, &[1, 2, 3, 4], 2_000).unwrap(), [1, 2]);
    assert_eq!(read::expired_at(&c, &[1, 2, 3, 4], 1_000).unwrap(), [4]);
}

#[test]
fn an_oversized_batch_is_refused_whole() {
    let mut c = memory();
    let rows = (1..=257).map(row).collect();
    assert_eq!(expire(&mut c, Vec::new(), rows, 4_000), None);
    assert!(
        states(&c)
            .iter()
            .all(|&(_, status, payload)| status == 0 && payload)
    );
}

#[test]
fn progress_or_credit_committed_first_keeps_the_block_out_of_expiry() {
    let mut c = memory();
    let (progress, _) = oneshot::channel();
    let (credit, _) = oneshot::channel();
    let before = vec![
        Op::BlockProgress {
            rows: vec![(hash(1), Stage::Registered)],
            done: progress,
        },
        Op::Credit {
            cut: 120,
            blocks: vec![BlockCredit {
                id: 2,
                reward: 10,
                fee: 10,
                credits: Vec::new(),
            }],
            at: 3_000,
            done: credit,
        },
    ];
    assert_eq!(
        expire(&mut c, before, vec![row(1), row(2), row(3)], 4_000),
        Some(vec![3])
    );
    assert_eq!(
        &states(&c)[..3],
        [(1, 0, true), (2, 2, false), (3, 3, false)]
    );
}

#[test]
fn an_expiry_is_a_durable_urgent_write() {
    let (done, _) = oneshot::channel();
    let op = Op::BlocksExpired {
        rows: Vec::new(),
        at: 0,
        done,
    };
    assert!(op.durable() && op.urgent() && !op.flush_soon());
    assert_eq!(op.kind(), "expired blocks");
}

#[test]
fn a_single_expiry_also_leaves_recorded_progress_open() {
    let mut c = memory();
    c.execute("UPDATE blocks SET progress=1 WHERE id=1", [])
        .unwrap();
    let outcome = |id, done| Op::BlockOutcome {
        id,
        retry_height: 0,
        status: BlockStatus::Expired,
        reason: Some("gone".into()),
        at: 4_000,
        done,
    };
    let (first, mut first_answer) = oneshot::channel();
    let (second, mut second_answer) = oneshot::channel();
    commit(
        &mut c,
        vec![outcome(1, first), outcome(2, second)],
        &BlockIds::default(),
    );
    assert_eq!(first_answer.try_recv().unwrap(), Ok(false));
    assert_eq!(second_answer.try_recv().unwrap(), Ok(true));
    assert_eq!(&states(&c)[..2], [(1, 0, true), (2, 3, false)]);
}

#[test]
fn the_writer_updates_open_capacity_only_for_committed_closures() {
    let mut c = memory();
    let mut bound = OpenBound::default();
    let tx = c.transaction().unwrap();
    bound.admit(&tx).unwrap();
    tx.commit().unwrap();
    assert_eq!(bound.cached_open(), Some(8));

    let mut write = |c: &mut Connection, ops| {
        commit_with_gather(
            c,
            ops,
            &BlockIds::default(),
            Duration::ZERO,
            &Default::default(),
            &Default::default(),
            &mut bound,
        );
        bound.cached_open()
    };
    let close = |id, status| Op::BlockState {
        id,
        status,
        reason: None,
        at: 1,
    };
    let outcome = |id| Op::BlockOutcome {
        id,
        retry_height: 0,
        status: BlockStatus::Expired,
        reason: None,
        at: 1,
        done: oneshot::channel().0,
    };
    let sweep = || Op::BlocksExpired {
        rows: vec![row(4), row(4)],
        at: 1,
        done: oneshot::channel().0,
    };
    let pay = || Op::Credit {
        cut: 120,
        blocks: vec![BlockCredit {
            id: 5,
            reward: 10,
            fee: 0,
            credits: Vec::new(),
        }],
        at: 1,
        done: oneshot::channel().0,
    };
    assert_eq!(write(&mut c, vec![close(1, BlockStatus::Pending)]), Some(8));
    for _ in 0..2 {
        assert_eq!(
            write(
                &mut c,
                vec![outcome(2), close(3, BlockStatus::Rejected), sweep(), pay()],
            ),
            Some(4)
        );
    }

    c.execute_batch(
        "CREATE TRIGGER refuse BEFORE UPDATE OF status ON blocks WHEN new.id=7
         BEGIN SELECT RAISE(ABORT,'refused close'); END;",
    )
    .unwrap();
    assert_eq!(write(&mut c, vec![outcome(6), outcome(7)]), Some(4));
    let actual: u64 = c
        .query_row("SELECT COUNT(*) FROM blocks WHERE status<2", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(actual, 4);
}
