use super::*;
use crate::{
    config::Mode,
    db::{
        self,
        accepted::{
            AcceptanceError, AcceptedWork, FoundWork, MAX_ACCEPTING, pending::WorkLease,
            tests::request,
        },
    },
    test_support::temp_path,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_cancellation_cannot_release_physical_write_slots_or_lose_committed_work() {
    let path = temp_path("accepted-cancel").with_extension("sqlite");
    let (writer, reader, thread) = db::open(&path).unwrap();
    let lock = db::connect(&path, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut callers = Vec::new();
    for n in 1..=MAX_ACCEPTING {
        let writer = writer.clone();
        callers.push(tokio::spawn(async move {
            writer.accept(request(n as u64, Mode::Pplns, "owner")).await
        }));
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        while writer.accepting.available_permits() != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    for caller in callers {
        caller.abort();
        let _ = caller.await;
    }
    assert_eq!(
        writer.accepting.available_permits(),
        0,
        "the physical writer still owns every cancelled request"
    );
    assert!(matches!(
        writer.accept(request(9999, Mode::Pplns, "other")).await,
        Err(AcceptanceError::Busy)
    ));
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    writer.flush().await;
    assert_eq!(writer.accepting.available_permits(), MAX_ACCEPTING);
    let count: u64 = reader
        .read(|c| c.query_row("SELECT COUNT(*) FROM accepted_receipts", [], |r| r.get(0)))
        .await
        .unwrap();
    assert_eq!(count, MAX_ACCEPTING as u64);
    let again = writer
        .accept(request(1, Mode::Solo, "other"))
        .await
        .unwrap();
    assert!(!again.fresh);
    assert_eq!(again.mode, Mode::Pplns);
    drop(reader);
    drop(writer);
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    remove(&path);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bad_intent_in_one_batch_does_not_rollback_other_miners_accepted_work() {
    let path = temp_path("accepted-savepoint").with_extension("sqlite");
    let (writer, reader, thread) = db::open(&path).unwrap();
    let mut bad = request(1, Mode::Pplns, "bad");
    bad.weight = 0;
    let (a, b, c) = tokio::join!(
        writer.accept(request(2, Mode::Pplns, "first")),
        writer.accept(bad),
        writer.accept(request(3, Mode::Pplns, "second"))
    );
    assert!(a.unwrap().fresh);
    assert!(matches!(b, Err(AcceptanceError::Unknown(_))));
    assert!(c.unwrap().fresh);
    let (shares, miners): (u64, u64) = reader
        .read(|c| {
            c.query_row(
                "SELECT (SELECT COUNT(*) FROM shares),(SELECT COUNT(*) FROM miners)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .await
        .unwrap();
    assert_eq!((shares, miners), (2, 2));
    drop(reader);
    drop(writer);
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    remove(&path);
}

fn claimed_block(writer: &Writer, number: u64) -> (AcceptedWork, Arc<WorkLease>) {
    let mut work = request(number, Mode::Pplns, "owner");
    work.found = Some(FoundWork {
        header: work.header,
        body_hex: "00".into(),
        height: 10,
        window_end: work.window_end,
        network_difficulty: 16,
        window_work: 32,
        fee_bps: 250,
    });
    let nonce = work.header[248..280].try_into().unwrap();
    let lease = writer.claim_work(work.job_id, nonce).unwrap();
    (work, lease)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_batch_acknowledges_only_a_durable_prefix_and_holds_every_slot() {
    let path = temp_path("block-batch-prefix").with_extension("sqlite");
    let (writer, reader, thread) = db::open(&path).unwrap();
    let lock = db::connect(&path, false).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let first = claimed_block(&writer, 1);
    let mut refused = claimed_block(&writer, 2);
    refused.0.weight = 0;
    let tail = claimed_block(&writer, 3);
    let tail_hash = tail.0.fingerprint;
    let tail_anchor = crate::pow::template::receipt_anchor(&tail.0.header);
    let batch = {
        let writer = writer.clone();
        tokio::spawn(async move {
            writer
                .admit_batch(vec![first, refused, tail])?
                .await
                .map_err(AcceptanceError::Unknown)
        })
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        while writer.accepting.available_permits() != MAX_ACCEPTING - 3 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert!(!batch.is_finished());
    assert_eq!(writer.pending_work(), 3);
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let replies = batch.await.unwrap().unwrap();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].id, 1);
    assert!(replies[0].fresh && replies[0].block.is_some());
    assert_eq!(writer.pending_work(), 0);
    assert_eq!(writer.accepting.available_permits(), MAX_ACCEPTING);
    drop((writer, reader));
    tokio::task::spawn_blocking(move || thread.join().unwrap())
        .await
        .unwrap();
    let reopened = db::connect(&path, true).unwrap();
    let count: u64 = reopened
        .query_row("SELECT COUNT(*) FROM blocks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 1);
    assert!(
        db::accepted::receipt(&reopened, tail_anchor, tail_hash)
            .unwrap()
            .is_none()
    );
    drop(reopened);
    remove(&path);
}

fn remove(path: &std::path::Path) {
    for suffix in ["", "-wal", "-shm"] {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(name));
    }
}
