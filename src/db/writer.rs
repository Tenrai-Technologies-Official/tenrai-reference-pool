use super::{
    BlockIds, BlockStatus, PayoutStatus, Reader, accepted::OpenBound, bundle::CommitBundle, int,
    put_setting,
};
use crate::{CANDIDATE_WORKERS, chain::Hash384, config::Mode};
use anyhow::{Result, anyhow};
use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use std::{
    collections::BTreeMap,
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll, Wake, Waker},
    thread::{self, Thread},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, mpsc, oneshot};

type OutboxSignals = [Notify; CANDIDATE_WORKERS];

const QUEUE: usize = 65_536;
const MAX_BATCH: usize = 8_192;
pub(crate) const MAX_ACCEPT_BATCH: usize = 6;
/// Writes are batched for up to this long; every commit rewrites the pages it touched.
const FLUSH_DELAY: Duration = Duration::from_secs(1);
const SHORT_FLUSH_DELAY: Duration = Duration::from_millis(5);
const SLOW_COMMIT: Duration = Duration::from_millis(500);
/// Rows deleted per rule and `TrimBlocks` call, which keeps commits short.
pub const TRIM_ROWS: usize = 500;

pub struct NewBlock {
    pub hash: String,
    pub mode: Mode,
    pub miner: u32,
    pub worker: super::WorkerId,
    pub height: u64,
    pub window_end: u64,
    pub found_at: u64,
    pub network_difficulty: u128,
    pub round_work: u128,
    pub fee_bps: u32,
    pub share_id: Option<u64>,
    pub window_work: Option<u128>,
    pub window_shares: Option<u32>,
    pub split: Option<Vec<u8>>,
}

pub struct BlockCredit {
    pub id: i64,
    pub reward: u64,
    pub fee: u64,
    pub credits: Vec<(u32, u64)>,
}

pub struct ExpiredBlock {
    pub id: i64,
    pub hash: Hash384,
    pub height: u64,
    pub window_end: u64,
    pub reason: &'static str,
}

pub enum Op {
    AcceptWork {
        request: Box<super::accepted::AcceptedWork>,
        permit: std::sync::Arc<tokio::sync::OwnedSemaphorePermit>,
        pending: Option<std::sync::Arc<super::accepted::pending::WorkLease>>,
        done: oneshot::Sender<Result<super::accepted::AcceptedReceipt, String>>,
    },
    AcceptBatch {
        requests: Vec<(
            super::accepted::AcceptedWork,
            Arc<super::accepted::pending::WorkLease>,
        )>,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
        done: oneshot::Sender<Result<Vec<super::accepted::AcceptedReceipt>, String>>,
    },
    ReplayWork {
        job: Hash384,
        nonce: [u8; 32],
        address: String,
        pending: std::sync::Arc<super::accepted::pending::PendingWork>,
        permit: std::sync::Arc<tokio::sync::OwnedSemaphorePermit>,
        done: oneshot::Sender<Result<super::accepted::ReplayReceipt, String>>,
    },
    EnsureMiner {
        address: String,
        at: u64,
        done: oneshot::Sender<Result<u32, String>>,
    },
    Miner {
        id: u32,
        address: String,
        at: u64,
    },
    #[cfg(test)]
    Worker {
        id: super::WorkerId,
        miner: u32,
        name: String,
        at: u64,
    },
    Share {
        id: u64,
        time: u64,
        miner: u32,
        worker: super::WorkerId,
        weight: u64,
    },
    Telemetry(Telemetry),
    BlockFound {
        block: NewBlock,
        done: oneshot::Sender<Result<i64, String>>,
    },
    BlockProgress {
        rows: Vec<(Hash384, crate::blocks::Stage)>,
        done: oneshot::Sender<Result<(), String>>,
    },
    BlockAttempts {
        rows: Vec<(i64, bool)>,
        retry_height: u64,
        at: u64,
        done: oneshot::Sender<Result<(), String>>,
    },
    BlockOutcome {
        id: i64,
        retry_height: u64,
        status: BlockStatus,
        reason: Option<String>,
        at: u64,
        done: oneshot::Sender<Result<bool, String>>,
    },
    BlockState {
        id: i64,
        status: BlockStatus,
        reason: Option<String>,
        at: u64,
    },
    /// Answers the IDs it closed; a row that changed since it was read stays open.
    BlocksExpired {
        rows: Vec<ExpiredBlock>,
        at: u64,
        done: oneshot::Sender<Result<Vec<i64>, String>>,
    },
    /// Credits confirmed blocks once; blocks that are no longer open are skipped.
    Credit {
        cut: u64,
        blocks: Vec<BlockCredit>,
        at: u64,
        done: oneshot::Sender<Result<u64, String>>,
    },
    CutHeight(u64),
    PayoutCreate {
        request_prefix: String,
        items: Vec<(u32, u64)>,
        admission: Option<super::read::PayoutAdmission>,
        at: u64,
        done: oneshot::Sender<Result<(i64, String), String>>,
    },
    PayoutAttempt {
        id: i64,
        request_id: String,
        scope: crate::wallet::RequestScope,
        done: oneshot::Sender<Result<bool, String>>,
    },
    PayoutPreflightDeferred {
        id: i64,
        request_id: String,
        scope: crate::wallet::RequestScope,
        done: oneshot::Sender<Result<(), String>>,
    },
    PayoutSent {
        id: i64,
        transaction: String,
        fee: u64,
        valid_until: Option<u64>,
        fee_shares: Vec<(u32, u64)>,
        at: u64,
        done: oneshot::Sender<Result<(), String>>,
    },
    PayoutNeverSigned {
        id: i64,
        request_id: String,
        scope: crate::wallet::RequestScope,
        at: u64,
        done: oneshot::Sender<Result<(), String>>,
    },
    PayoutClosed {
        id: i64,
        paid: bool,
        error: Option<String>,
        at: u64,
        done: oneshot::Sender<Result<(), String>>,
    },
    PruneAccepted {
        shares_before: u64,
        hashrate_before: u64,
        splits_before: u64,
        sources_before: u64,
        receipts_before: u64,
        height: u64,
        done: oneshot::Sender<Result<bool, String>>,
    },
    RetireWorkers {
        before: u64,
        done: oneshot::Sender<Result<bool, String>>,
    },
    Prune {
        shares_before: u64,
        hashrate_before: u64,
        /// Drops the PPLNS split of blocks settled before this time.
        splits_before: u64,
        sources_before: u64,
    },
    TrimBlocks {
        candidates: Vec<(i64, String)>,
        lease: Arc<OwnedMutexGuard<()>>,
        done: oneshot::Sender<Result<usize, String>>,
    },
    Setting {
        key: &'static str,
        value: String,
    },
    /// Notes since when each miner has been due a payout; answers the rows it changed.
    PayableSince {
        minimum: u64,
        at: u64,
        done: oneshot::Sender<Result<u64, String>>,
    },
    Flush(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct Writer {
    sender: mpsc::Sender<Op>,
    accepting: std::sync::Arc<tokio::sync::Semaphore>,
    replaying: std::sync::Arc<tokio::sync::Semaphore>,
    pending: std::sync::Arc<super::accepted::pending::PendingWork>,
    telemetry: telemetry::Budget,
    block_trimming: Arc<Mutex<()>>,
    commit_timings: Arc<commit_timing::CommitTimings>,
    outbox: Arc<OutboxSignals>,
    _checkpoint: std::sync::Arc<super::checkpoint::Owner>,
}

static DROPPED: AtomicU64 = AtomicU64::new(0);

impl Writer {
    pub(crate) fn process_lease(&self) -> Result<super::ProcessLease> {
        self._checkpoint
            .process_lease()
            .ok_or_else(|| anyhow!("physical pool work needs a process database owner"))
    }
    pub(super) fn start(
        connection: Connection,
        ids: BlockIds,
        checkpoint: std::sync::Arc<super::checkpoint::Owner>,
        bundle: CommitBundle,
    ) -> Result<(Self, std::thread::JoinHandle<()>)> {
        let (sender, receiver) = mpsc::channel(QUEUE);
        let worker_checkpoint = std::sync::Arc::clone(&checkpoint);
        let commit_timings = Arc::new(commit_timing::CommitTimings::default());
        let worker_timings = Arc::clone(&commit_timings);
        let outbox = Arc::<OutboxSignals>::default();
        let worker_outbox = Arc::clone(&outbox);
        let thread = std::thread::Builder::new()
            .name("pool-db".into())
            .spawn(move || {
                let _checkpoint = worker_checkpoint;
                let shared = Shared {
                    ids: &ids,
                    timings: &worker_timings,
                    outbox: &worker_outbox,
                    bundle: &bundle,
                };
                run(connection, receiver, &shared);
            })?;
        Ok((
            Self {
                sender,
                accepting: std::sync::Arc::new(tokio::sync::Semaphore::new(
                    super::accepted::MAX_ACCEPTING,
                )),
                replaying: std::sync::Arc::new(tokio::sync::Semaphore::new(
                    super::accepted::pending::MAX_REPLAYING,
                )),
                pending: std::sync::Arc::new(super::accepted::pending::PendingWork::default()),
                telemetry: telemetry::Budget::default(),
                block_trimming: Arc::default(),
                commit_timings,
                outbox,
                _checkpoint: checkpoint,
            },
            thread,
        ))
    }

    /// Queues a write. If the queue is full, the write is dropped and counted.
    pub fn send(&self, op: Op) {
        if self.sender.try_send(op).is_err()
            && DROPPED
                .fetch_add(1, Ordering::Relaxed)
                .is_multiple_of(10_000)
        {
            tracing::error!("the database falls behind; writes are being dropped");
        }
    }

    pub async fn call<T>(
        &self,
        op: impl FnOnce(oneshot::Sender<Result<T, String>>) -> Op,
    ) -> Result<T> {
        let (done, answer) = oneshot::channel();
        self.sender
            .send(op(done))
            .await
            .map_err(|_| anyhow!("the database writer stopped"))?;
        answer
            .await
            .map_err(|_| anyhow!("the database writer stopped"))?
            .map_err(|error| anyhow!(error))
    }

    /// Queues an acknowledged write without waiting for its commit.
    pub async fn submit<T>(
        &self,
        op: impl FnOnce(oneshot::Sender<Result<T, String>>) -> Op,
    ) -> Result<oneshot::Receiver<Result<T, String>>> {
        let (done, answer) = oneshot::channel();
        self.sender
            .send(op(done))
            .await
            .map_err(|_| anyhow!("the database writer stopped"))?;
        Ok(answer)
    }

    pub async fn flush(&self) {
        let (done, answer) = oneshot::channel();
        if self.sender.send(Op::Flush(done)).await.is_ok() {
            let _ = answer.await;
        }
    }

    pub async fn trim_blocks(
        &self,
        reader: &Reader,
        before: Option<u64>,
        keep: Option<u64>,
    ) -> Result<usize> {
        let lease = Arc::new(Arc::clone(&self.block_trimming).lock_owned().await);
        let mut removed = 0;
        for rule in [
            before.map(retention::BlockTrim::Age),
            keep.map(retention::BlockTrim::Count),
        ]
        .into_iter()
        .flatten()
        {
            let started = Instant::now();
            let candidates = reader
                .read(move |connection| retention::block_candidates(connection, rule))
                .await?;
            let elapsed = started.elapsed();
            if elapsed > SLOW_COMMIT {
                tracing::info!(
                    "selected {} block trim candidates in {} ms",
                    candidates.len(),
                    elapsed.as_millis()
                );
            }
            if !candidates.is_empty() {
                removed += self
                    .call(|done| Op::TrimBlocks {
                        candidates,
                        lease: Arc::clone(&lease),
                        done,
                    })
                    .await?;
            }
        }
        Ok(removed)
    }

    pub(crate) async fn wait_for_outbox(
        &self,
        slot: usize,
        workers: usize,
        fallback: Duration,
    ) -> bool {
        if workers != CANDIDATE_WORKERS {
            tokio::time::sleep(fallback).await;
            return false;
        }
        tokio::time::timeout(fallback, self.outbox[slot].notified())
            .await
            .is_ok()
    }

    pub fn queued(&self) -> usize {
        self.sender.max_capacity() - self.sender.capacity()
    }

    pub fn dropped() -> u64 {
        DROPPED.load(Ordering::Relaxed)
    }

    pub(crate) fn write_commit_metrics(&self, out: &mut String) {
        self.commit_timings.write_metrics(out);
    }
}

struct Shared<'a> {
    ids: &'a BlockIds,
    timings: &'a commit_timing::CommitTimings,
    outbox: &'a OutboxSignals,
    bundle: &'a CommitBundle,
}

fn run(mut connection: Connection, mut receiver: mpsc::Receiver<Op>, shared: &Shared<'_>) {
    let mut open = OpenBound::default();
    let waker = Waker::from(Arc::new(WriterWake(thread::current())));
    let mut context = Context::from_waker(&waker);
    while let Some(first) = receiver.blocking_recv() {
        let started = Instant::now();
        let window = Gathering::new(shared.bundle.window());
        let batch = window.gather(&mut receiver, &mut context, first, started);
        let stopping = batch.iter().any(|op| matches!(op, Op::Shutdown(_)));
        if stopping {
            receiver.close();
        }
        let gather = started.elapsed();
        commit_with_gather(
            &mut connection,
            batch,
            shared.ids,
            gather,
            shared.timings,
            shared.outbox,
            &mut open,
        );
        if stopping {
            return;
        }
    }
}

/// An explicit commit window can hold urgent writes. Flush and shutdown still end it early.
#[derive(Clone, Copy)]
struct Gathering {
    short: Duration,
    holds_urgent: bool,
}

impl Gathering {
    fn new(window: Option<Duration>) -> Self {
        match window {
            Some(short) => Self {
                short,
                holds_urgent: true,
            },
            None => Self {
                short: SHORT_FLUSH_DELAY,
                holds_urgent: false,
            },
        }
    }

    fn prompt(self, op: &Op) -> bool {
        op.flush_soon() || (self.holds_urgent && op.urgent())
    }

    fn ends(self, op: &Op) -> bool {
        if self.holds_urgent {
            op.immediate()
        } else {
            op.urgent()
        }
    }

    fn gather(
        self,
        receiver: &mut mpsc::Receiver<Op>,
        context: &mut Context<'_>,
        first: Op,
        started: Instant,
    ) -> Vec<Op> {
        let mut ending = self.ends(&first);
        let mut deadline = started
            + if self.prompt(&first) {
                self.short
            } else {
                FLUSH_DELAY
            };
        let mut batch = vec![first];
        while batch.len() < MAX_BATCH && !ending {
            let Some(op) = receive_before(receiver, context, deadline) else {
                break;
            };
            if self.prompt(&op) {
                deadline = deadline.min(Instant::now() + self.short);
            }
            ending = self.ends(&op);
            batch.push(op);
        }
        while batch.len() < MAX_BATCH {
            match receiver.try_recv() {
                Ok(op) => batch.push(op),
                Err(_) => break,
            }
        }
        batch
    }
}

struct WriterWake(Thread);

impl Wake for WriterWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn receive_before(
    receiver: &mut mpsc::Receiver<Op>,
    context: &mut Context<'_>,
    deadline: Instant,
) -> Option<Op> {
    loop {
        if let Poll::Ready(op) = receiver.poll_recv(context) {
            return op;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return None;
        }
        thread::park_timeout(remaining);
    }
}

/// Block rows added and removed by a commit, applied to the hash map once it is durable.
#[derive(Default)]
struct BlockRows {
    added: Vec<(Hash384, i64)>,
    removed: Vec<Hash384>,
}

#[cfg(test)]
fn commit(connection: &mut Connection, batch: Vec<Op>, ids: &BlockIds) {
    commit_with_gather(
        connection,
        batch,
        ids,
        Duration::ZERO,
        &Default::default(),
        &Default::default(),
        &mut OpenBound::default(),
    );
}

fn commit_with_gather(
    connection: &mut Connection,
    batch: Vec<Op>,
    ids: &BlockIds,
    gather: Duration,
    timings: &commit_timing::CommitTimings,
    outbox: &OutboxSignals,
    open: &mut OpenBound,
) {
    let started = Instant::now();
    let count = batch.len();
    // These permits survive every await cancellation and remain held through physical commit
    // or rollback, even when apply consumes an operation before the transaction finishes.
    let accepting = batch
        .iter()
        .filter_map(|op| match op {
            Op::AcceptWork { permit, .. }
            | Op::AcceptBatch { permit, .. }
            | Op::ReplayWork { permit, .. } => Some(std::sync::Arc::clone(permit)),
            _ => None,
        })
        .collect::<Vec<_>>();
    let mut pending_work = Vec::new();
    for op in &batch {
        match op {
            Op::AcceptWork { pending, .. } => pending_work.extend(pending.iter().cloned()),
            Op::AcceptBatch { requests, .. } => {
                pending_work.extend(requests.iter().map(|(_, lease)| Arc::clone(lease)));
            }
            _ => {}
        }
    }
    let telemetry = batch
        .iter()
        .filter_map(|op| match op {
            Op::Telemetry(record) => Some(record.keep_alive()),
            _ => None,
        })
        .collect::<Vec<_>>();
    // Keep trim selection serialized even if its async caller is cancelled during commit.
    let trimming = batch.iter().find_map(|op| match op {
        Op::TrimBlocks { lease, .. } => Some(Arc::clone(lease)),
        _ => None,
    });
    let mut kinds = BTreeMap::<&str, usize>::new();
    for op in &batch {
        *kinds.entry(op.kind()).or_default() += 1;
    }
    let kinds = kinds
        .iter()
        .map(|(kind, count)| format!("{count} {kind}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut replies = Vec::new();
    let sync = if batch.iter().any(Op::durable) {
        "FULL"
    } else {
        "NORMAL"
    };
    let mut rows = BlockRows::default();
    let mut pending_open = *open;
    let (mut lock_time, mut apply_time, mut sync_time) =
        (Duration::ZERO, Duration::ZERO, Duration::ZERO);
    let result = (|| -> Result<()> {
        // A failed FULL-sync request may never acknowledge monetary intent or effects.
        connection.pragma_update(None, "synchronous", sync)?;
        // IMMEDIATE takes the write lock at BEGIN, where the busy timeout applies; an upgrade would not wait.
        let lock_started = Instant::now();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate);
        lock_time = lock_started.elapsed();
        let transaction = transaction?;
        let apply_started = Instant::now();
        let applied = batch
            .into_iter()
            .try_for_each(|op| apply(&transaction, op, &mut replies, &mut rows, &mut pending_open));
        apply_time = apply_started.elapsed();
        applied?;
        let sync_started = Instant::now();
        let committed = transaction.commit();
        sync_time = sync_started.elapsed();
        committed?;
        Ok(())
    })();
    if result.is_ok() {
        *open = pending_open;
        let mut ready = [false; CANDIDATE_WORKERS];
        for (_, id) in &rows.added {
            ready[id.rem_euclid(CANDIDATE_WORKERS as i64) as usize] = true;
        }
        ids.change(rows.added, rows.removed);
        for (signal, ready) in outbox.iter().zip(ready) {
            if ready {
                signal.notify_one();
            }
        }
    }
    let failed = result.as_ref().err().map(|error| format!("{error:#}"));
    if let Some(error) = &failed {
        tracing::error!("database write of {count} changes failed: {error}");
    }
    // A batch's places go back on commit or rollback, before any reply.
    drop((accepting, pending_work, telemetry, trimming));
    for reply in replies {
        reply(failed.clone());
    }
    let elapsed = started.elapsed();
    timings.observe(gather, lock_time, apply_time, sync_time, result.is_ok());
    if elapsed > SLOW_COMMIT {
        tracing::warn!(
            gather_ms = gather.as_secs_f64() * 1000.0,
            lock_ms = lock_time.as_secs_f64() * 1000.0,
            apply_ms = apply_time.as_secs_f64() * 1000.0,
            sync_ms = sync_time.as_secs_f64() * 1000.0,
            %sync,
            "database commit of {count} changes ({kinds}) took {} ms",
            elapsed.as_millis()
        );
    } else {
        tracing::debug!(
            gather_ms = gather.as_secs_f64() * 1000.0,
            lock_ms = lock_time.as_secs_f64() * 1000.0,
            apply_ms = apply_time.as_secs_f64() * 1000.0,
            sync_ms = sync_time.as_secs_f64() * 1000.0,
            %sync,
            "database commit of {count} changes ({kinds}) in {} ms",
            elapsed.as_millis()
        );
    }
}

type Reply = Box<dyn FnOnce(Option<String>)>;

fn answer<T: 'static>(done: oneshot::Sender<Result<T, String>>, value: T) -> Reply {
    Box::new(move |failed: Option<String>| {
        let _ = done.send(match failed {
            Some(error) => Err(error),
            None => Ok(value),
        });
    })
}

fn apply(
    transaction: &Transaction<'_>,
    op: Op,
    replies: &mut Vec<Reply>,
    rows: &mut BlockRows,
    open: &mut OpenBound,
) -> Result<()> {
    match op {
        Op::AcceptWork {
            request,
            permit: _,
            pending: _,
            done,
        } => {
            accepted::apply(transaction, *request, done, replies, rows, open)?;
        }
        Op::AcceptBatch { requests, done, .. } => {
            accepted::apply_batch(transaction, requests, done, replies, rows, open)?;
        }
        Op::ReplayWork {
            job,
            nonce,
            address,
            pending,
            permit: _,
            done,
        } => {
            let receipt = accepted::replay(transaction, job, nonce, &address, &pending)?;
            replies.push(answer(done, receipt));
        }
        Op::EnsureMiner { address, at, done } => {
            let id = super::accepted::miner(transaction, &address, at)?;
            replies.push(answer(done, id));
        }
        Op::Miner { id, address, at } => {
            transaction.execute(
                "INSERT OR IGNORE INTO miners (id, address, first_seen) VALUES (?1, ?2, ?3)",
                params![id, address, int(at.into())],
            )?;
        }
        #[cfg(test)]
        Op::Worker {
            id,
            miner,
            name,
            at,
        } => {
            let inserted = transaction.execute(
                "INSERT OR IGNORE INTO workers (id, miner_id, name, first_seen, last_seen)
                 VALUES (?1, ?2, ?3, ?4, ?4)",
                params![id, miner, name, int(at.into())],
            )?;
            super::worker_lifetime::note_import(transaction, id, inserted)?;
        }
        Op::Share {
            id,
            time,
            miner,
            worker,
            weight,
        } => {
            transaction
                .prepare_cached(
                    "INSERT OR IGNORE INTO shares (id, time, miner_id, worker_id, weight)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                )?
                .execute(params![
                    int(id.into()),
                    int(time.into()),
                    miner,
                    worker,
                    int(weight.into())
                ])?;
            // Alias retirement relies on every share's worker being seen no earlier than the share.
            transaction
                .prepare_cached("UPDATE workers SET last_seen=MAX(last_seen,?2) WHERE id=?1")?
                .execute(params![worker, int(time.into())])?;
        }
        Op::Telemetry(record) => record.apply(transaction)?,
        Op::BlockFound { block, done } => {
            accepted::record_block(transaction, block, done, replies, rows, open)?
        }
        Op::BlockProgress { rows, done } => {
            accepted::progress(transaction, &rows)?;
            replies.push(answer(done, ()));
        }
        Op::BlockAttempts {
            rows,
            retry_height,
            at,
            done,
        } => {
            accepted::block_attempts(transaction, &rows, retry_height, at)?;
            replies.push(answer(done, ()));
        }
        Op::BlockOutcome {
            id,
            retry_height,
            status,
            reason,
            at,
            done,
        } => {
            if accepted::outcome(
                transaction,
                id,
                retry_height,
                status,
                reason,
                at,
                done,
                replies,
            )? {
                open.closed(1);
            }
        }
        Op::BlockState {
            id,
            status,
            reason,
            at,
        } => {
            let done = matches!(status, BlockStatus::Expired | BlockStatus::Rejected)
                .then(|| int(at.into()));
            let changed = transaction
                .prepare_cached(
                    "UPDATE blocks SET status = ?2, reason = COALESCE(?3, reason),
                     done_at = COALESCE(?4, done_at) WHERE id = ?1 AND status < 2",
                )?
                .execute(params![id, status.code(), reason, done])?;
            if changed == 1 && status.code() >= 2 {
                open.closed(1);
            }
        }
        Op::BlocksExpired { rows, at, done } => {
            let closed = accepted::expire(transaction, &rows, at)?;
            open.closed(closed.len() as u64);
            replies.push(answer(done, closed));
        }
        Op::Credit {
            cut,
            blocks,
            at,
            done,
        } => {
            let credited = credit(transaction, cut, blocks, at)?;
            open.closed(credited);
            raise_cut_height(transaction, cut)?;
            replies.push(answer(done, credited));
        }
        Op::CutHeight(height) => raise_cut_height(transaction, height)?,
        Op::PayoutCreate {
            request_prefix,
            items,
            admission,
            at,
            done,
        } => replies.push(
            match create_payout(transaction, &request_prefix, &items, admission.as_ref(), at) {
                Ok(created) => answer(done, created),
                Err(error) => {
                    let message = format!("{error:#}");
                    Box::new(move |_| {
                        let _ = done.send(Err(message));
                    })
                }
            },
        ),
        Op::PayoutAttempt {
            id,
            request_id,
            scope,
            done,
        } => match payout_attempt(transaction, id, &request_id, &scope) {
            Ok(recovery_only) => replies.push(answer(done, recovery_only)),
            Err(error) => {
                let message = format!("{error:#}");
                replies.push(Box::new(move |_| {
                    let _ = done.send(Err(message));
                }));
            }
        },
        Op::PayoutPreflightDeferred {
            id,
            request_id,
            scope,
            done,
        } => match defer_payout_attempt(transaction, id, &request_id, &scope) {
            Ok(()) => replies.push(answer(done, ())),
            Err(error) => {
                let message = format!("{error:#}");
                replies.push(Box::new(move |_| {
                    let _ = done.send(Err(message));
                }));
            }
        },
        Op::PayoutSent {
            id,
            transaction: transaction_id,
            fee,
            valid_until,
            fee_shares,
            at,
            done,
        } => {
            transaction.execute(
                "UPDATE payouts SET status = ?2, transaction_id = ?3, fee = ?4, sent_at = ?5,
                 valid_until = ?7 WHERE id = ?1 AND status = ?6",
                params![
                    id,
                    PayoutStatus::Sent.code(),
                    transaction_id,
                    super::money::amount(fee)?,
                    int(at.into()),
                    PayoutStatus::Prepared.code(),
                    valid_until.map(|height| int(height.into()))
                ],
            )?;
            for (miner, share) in fee_shares {
                transaction.execute(
                    "UPDATE payout_items SET fee_share = ?3 WHERE payout_id = ?1 AND miner_id = ?2",
                    params![id, miner, super::money::amount(share)?],
                )?;
            }
            replies.push(answer(done, ()));
        }
        Op::PayoutNeverSigned {
            id,
            request_id,
            scope,
            at,
            done,
        } => {
            accounting::close_never_signed(transaction, id, &request_id, &scope, at)?;
            replies.push(answer(done, ()));
        }
        Op::PayoutClosed {
            id,
            paid,
            error,
            at,
            done,
        } => {
            close_payout(transaction, id, paid, error, at)?;
            replies.push(answer(done, ()));
        }
        Op::PruneAccepted {
            shares_before,
            hashrate_before,
            splits_before,
            sources_before,
            receipts_before,
            height,
            done,
        } => {
            let more = retention::prune(
                transaction,
                shares_before,
                hashrate_before,
                splits_before,
                sources_before,
                receipts_before,
                height,
            )?;
            replies.push(answer(done, more));
        }
        Op::Prune {
            shares_before,
            hashrate_before,
            splits_before,
            sources_before,
        } => {
            retention::prune(
                transaction,
                shares_before,
                hashrate_before,
                splits_before,
                sources_before,
                0,
                0,
            )?;
        }
        Op::RetireWorkers { before, done } => {
            let more = super::worker_lifetime::retire(transaction, before)?;
            replies.push(answer(done, more));
        }
        Op::TrimBlocks {
            candidates, done, ..
        } => {
            let removed = retention::delete_blocks(transaction, &candidates, &mut rows.removed)?;
            replies.push(answer(done, removed));
        }
        Op::Setting { key, value } => put_setting(transaction, key, &value)?,
        Op::PayableSince { minimum, at, done } => {
            let changed = payable::note(transaction, minimum, at)?;
            replies.push(answer(done, changed));
        }
        Op::Shutdown(done) | Op::Flush(done) => replies.push(Box::new(move |_| {
            let _ = done.send(());
        })),
    }
    Ok(())
}

/// The cut height the event stream resumes from only moves forward.
fn raise_cut_height(transaction: &Transaction<'_>, height: u64) -> Result<()> {
    let known = super::setting(transaction, "cut_height")?
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    if height > known {
        put_setting(transaction, "cut_height", &height.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
mod money_tests;

mod accounting;
use accounting::*;

mod accepted;

mod commit_timing;

mod retention;

#[cfg(test)]
mod accepted_tests;

#[cfg(test)]
mod expiry_tests;

#[cfg(test)]
mod gathering_tests;
mod op;
mod payable;
#[cfg(test)]
mod replay_tests;

mod telemetry;
pub use telemetry::Telemetry;
