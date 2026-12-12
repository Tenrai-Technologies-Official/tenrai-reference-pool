use super::{FLUSH_DELAY, Gathering, NewBlock, Op, OpenBound, WriterWake, commit_with_gather};
use std::{
    sync::Arc,
    task::{Context, Waker},
    thread,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};

fn progress() -> Op {
    Op::BlockProgress {
        rows: Vec::new(),
        done: oneshot::channel().0,
    }
}

fn attempts() -> Op {
    Op::BlockAttempts {
        rows: Vec::new(),
        retry_height: 0,
        at: 0,
        done: oneshot::channel().0,
    }
}

fn miner() -> Op {
    Op::Miner {
        id: 1,
        address: String::new(),
        at: 0,
    }
}

/// Gathers a batch that starts with `first` while `queued` already waits behind it.
fn gather(window: Option<Duration>, first: Op, queued: Vec<Op>) -> (Vec<Op>, Duration) {
    let (sender, mut receiver) = mpsc::channel(16);
    for op in queued {
        sender.try_send(op).unwrap();
    }
    let waker = Waker::from(Arc::new(WriterWake(thread::current())));
    let mut context = Context::from_waker(&waker);
    let started = Instant::now();
    let batch = Gathering::new(window).gather(&mut receiver, &mut context, first, started);
    let elapsed = started.elapsed();
    drop(sender);
    (batch, elapsed)
}

#[test]
fn without_a_window_an_urgent_write_ends_the_batch_at_once() {
    let (batch, elapsed) = gather(None, progress(), vec![progress()]);
    assert_eq!(batch.len(), 2, "what already waits joins the batch");
    assert!(elapsed < FLUSH_DELAY / 2, "{elapsed:?}");
}

#[test]
fn a_window_holds_urgent_writes_until_it_ends() {
    let window = Duration::from_millis(100);
    let (batch, elapsed) = gather(Some(window), progress(), vec![progress(), attempts()]);
    assert_eq!(batch.len(), 3);
    assert!(elapsed >= window, "{elapsed:?}");
    assert!(elapsed < FLUSH_DELAY, "{elapsed:?}");
}

#[test]
fn flush_and_shutdown_never_wait_for_a_window() {
    let window = Duration::from_millis(900);
    let (batch, elapsed) = gather(Some(window), Op::Flush(oneshot::channel().0), Vec::new());
    assert_eq!(batch.len(), 1);
    assert!(elapsed < window / 2, "{elapsed:?}");
    let (batch, elapsed) = gather(
        Some(window),
        progress(),
        vec![Op::Shutdown(oneshot::channel().0)],
    );
    assert_eq!(batch.len(), 2);
    assert!(elapsed < window / 2, "{elapsed:?}");
}

#[test]
fn a_write_due_soon_shortens_a_background_batch_to_the_window() {
    let window = Duration::from_millis(50);
    let (batch, elapsed) = gather(Some(window), miner(), vec![attempts()]);
    assert_eq!(batch.len(), 2);
    assert!(elapsed >= window, "{elapsed:?}");
    assert!(elapsed < FLUSH_DELAY / 2, "{elapsed:?}");
}

#[test]
fn without_a_window_shares_wait_the_short_delay_only() {
    let (batch, elapsed) = gather(None, attempts(), Vec::new());
    assert_eq!(batch.len(), 1);
    assert!(elapsed >= super::SHORT_FLUSH_DELAY, "{elapsed:?}");
    assert!(elapsed < FLUSH_DELAY / 2, "{elapsed:?}");
}

#[test]
fn a_rolled_back_batch_leaves_the_open_block_count_unchanged() {
    let mut connection = rusqlite::Connection::open_in_memory().unwrap();
    connection.execute_batch(crate::db::SCHEMA).unwrap();
    let mut open = OpenBound::default();
    let transaction = connection.transaction().unwrap();
    open.admit(&transaction).unwrap();
    transaction.commit().unwrap();
    let before = open;
    let (done, mut reply) = oneshot::channel();
    let found = Op::BlockFound {
        block: NewBlock {
            hash: "aa".repeat(48),
            mode: crate::config::Mode::Solo,
            miner: 1,
            worker: 1,
            height: 1,
            window_end: 1,
            found_at: 1,
            network_difficulty: 1,
            round_work: 1,
            fee_bps: 0,
            share_id: None,
            window_work: None,
            window_shares: None,
            split: None,
        },
        done,
    };
    let invalid = Op::BlockProgress {
        rows: vec![
            (
                crate::chain::Hash384([0; 48]),
                crate::blocks::Stage::Registered
            );
            257
        ],
        done: oneshot::channel().0,
    };
    commit_with_gather(
        &mut connection,
        vec![found, invalid],
        &Default::default(),
        Duration::ZERO,
        &Default::default(),
        &Default::default(),
        &mut open,
    );
    assert!(reply.try_recv().unwrap().is_err());
    assert_eq!(open, before);
}
