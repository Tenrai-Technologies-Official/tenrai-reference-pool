//! Commit found work and its share before acknowledging it to the miner.
use crate::{
    chain::Hash384,
    config::Mode,
    console::Tally,
    db::{
        BlockStatus, ExpiredBlock, Op, Reader, Writer,
        accepted::{CommittedBlock, read},
        now_millis,
    },
    hub::Hub,
    node::{NodeClient, Submission},
    pplns::decode_split,
};
use anyhow::{Result, anyhow, ensure};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{
    oneshot::{self, error::TryRecvError},
    watch,
};

const REPLAY_INTERVAL: Duration = Duration::from_millis(500);
const OUTBOX_IDLE: Duration = Duration::from_millis(100);
/// Attempt records a slot may have in the writer before it waits for the oldest.
const MAX_OPEN_ATTEMPTS: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd, Ord)]
pub enum Stage {
    Registered,
    Executed,
}
impl Stage {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Registered => "registered",
            Self::Executed => "executed",
        }
    }
}

/// Load settlement metadata while keeping the split on disk.
#[derive(Clone, Debug)]
pub struct OpenBlock {
    pub id: i64,
    pub mode: Mode,
    pub miner: u32,
    pub height: u64,
    pub window_end: u64,
    pub found_at: u64,
    pub fee_bps: u32,
}

pub struct Blocks {
    reader: Reader,
    stages: Mutex<HashMap<Hash384, Stage>>,
}
impl Blocks {
    pub fn new(reader: Reader) -> Self {
        Self {
            reader,
            stages: Mutex::new(HashMap::new()),
        }
    }
    /// Every read of the found-work outbox and the ledger has finished before this returns.
    pub async fn drain(&self) -> Result<()> {
        self.reader.drain().await
    }
    pub async fn get(&self, id: Hash384) -> Result<Option<OpenBlock>> {
        self.reader.read(move |c| read::open(c, id)).await
    }
    pub async fn page(&self, after: i64) -> Result<Vec<(Hash384, OpenBlock)>> {
        self.reader.read(move |c| read::open_page(c, after)).await
    }
    pub async fn expiry_page(
        &self,
        before: u64,
        after: (u64, i64),
    ) -> Result<Vec<(Hash384, OpenBlock, bool)>> {
        self.reader
            .read(move |c| read::expiry_page(c, before, after))
            .await
    }
    pub async fn expire(
        &self,
        hub: &Hub,
        rows: Vec<(Hash384, OpenBlock, &'static str)>,
    ) -> Result<usize> {
        let at = now_millis();
        let batch = rows
            .iter()
            .map(|(hash, block, reason)| ExpiredBlock {
                id: block.id,
                hash: *hash,
                height: block.height,
                window_end: block.window_end,
                reason,
            })
            .collect();
        let closed = match hub
            .writer
            .call(|done| Op::BlocksExpired {
                rows: batch,
                at,
                done,
            })
            .await
        {
            Ok(closed) => closed,
            Err(error) => {
                // A lost answer can follow a commit.
                let ids = rows
                    .iter()
                    .map(|(_, block, _)| block.id)
                    .collect::<Vec<_>>();
                let closed = match self
                    .reader
                    .read(move |c| read::expired_at(c, &ids, at))
                    .await
                {
                    Ok(closed) if !closed.is_empty() => closed,
                    Ok(_) => return Err(error),
                    Err(read) => {
                        return Err(
                            error.context(format!("the outcome read-back failed: {read:#}"))
                        );
                    }
                };
                tracing::warn!(
                    "{} expired blocks closed despite an unclear answer: {error:#}",
                    closed.len()
                );
                closed
            }
        };
        let closed = closed.into_iter().collect::<HashSet<_>>();
        for (hash, block, _) in &rows {
            if closed.contains(&block.id) {
                self.close(hash);
                hub.stats.block_closed(block.mode, false);
            }
        }
        Ok(closed.len())
    }
    /// Open blocks and their committed splits, read in one query slot.
    pub async fn open_with_splits(
        &self,
        ids: Vec<Hash384>,
    ) -> Result<Vec<Option<(OpenBlock, Option<Vec<u8>>)>>> {
        self.reader
            .read(move |c| {
                ids.into_iter()
                    .map(|id| {
                        let Some(block) = read::open(c, id)? else {
                            return Ok(None);
                        };
                        let split = match block.mode {
                            Mode::Solo => None,
                            Mode::Pplns => read::split(c, block.id)?,
                        };
                        Ok(Some((block, split)))
                    })
                    .collect()
            })
            .await
    }
    pub fn weights(block: &OpenBlock, split: Option<Vec<u8>>) -> Result<Vec<(u32, u128)>> {
        if block.mode == Mode::Solo {
            return Ok(vec![(block.miner, 1)]);
        }
        let bytes = split.ok_or_else(|| anyhow!("open PPLNS block has no committed split"))?;
        let weights =
            decode_split(&bytes).ok_or_else(|| anyhow!("invalid committed PPLNS split"))?;
        ensure!(!weights.is_empty(), "empty committed PPLNS split");
        ensure!(
            weights
                .iter()
                .all(|(miner, weight)| *miner > 0 && *weight > 0)
                && weights.windows(2).all(|pair| pair[0].0 < pair[1].0),
            "noncanonical committed PPLNS split"
        );
        Ok(weights)
    }
    /// Display-only stage cache. Settlement reads durable state.
    pub fn advance(&self, id: Hash384, stage: Stage) {
        if let Ok(mut stages) = self.stages.lock() {
            if stages.len() >= 4096 && !stages.contains_key(&id) {
                stages.clear();
            }
            let known = stages.entry(id).or_insert(stage);
            *known = (*known).max(stage);
        }
    }
    pub async fn record_stages(&self, hub: &Hub, rows: &[(Hash384, Stage)]) -> Result<()> {
        for page in rows.chunks(256) {
            hub.writer
                .call(|done| Op::BlockProgress {
                    rows: page.to_vec(),
                    done,
                })
                .await?;
            for &(id, stage) in page {
                self.advance(id, stage);
            }
        }
        Ok(())
    }
    pub fn stage(&self, id: &Hash384) -> Option<Stage> {
        self.stages.lock().ok()?.get(id).copied()
    }
    pub fn close(&self, id: &Hash384) {
        if let Ok(mut stages) = self.stages.lock() {
            stages.remove(id);
        }
    }
    pub fn committed(
        &self,
        hub: &Hub,
        key: &crate::stats::WorkerKey,
        block: &CommittedBlock,
        network: u128,
    ) {
        hub.stats.block_found(
            key,
            network,
            block.found_at,
            hub.config.vardiff.measures_effort(network),
        );
    }
    pub async fn reject(
        &self,
        hub: &Hub,
        block: OpenBlock,
        id: Hash384,
        status: BlockStatus,
        reason: String,
    ) -> Result<()> {
        let changed = hub
            .writer
            .call(|done| Op::BlockOutcome {
                id: block.id,
                retry_height: 0,
                status,
                reason: Some(reason),
                at: now_millis(),
                done,
            })
            .await?;
        if changed {
            self.close(&id);
            hub.stats.block_closed(block.mode, false);
        }
        Ok(())
    }
}

pub fn start(hub: Arc<Hub>, node: NodeClient, workers: usize) -> Vec<tokio::task::JoinHandle<()>> {
    let workers = workers.clamp(1, 64);
    (0..workers)
        .map(|slot| {
            let outbox = Outbox {
                reader: hub.blocks.reader.clone(),
                writer: hub.writer.clone(),
                heights: hub.heights.clone(),
                shutdown: hub.shutdown.clone(),
                tally: Arc::clone(&hub.tally),
                node: node.clone(),
                slot,
                workers,
            };
            crate::lifecycle::spawn(hub.shutdown.clone(), outbox.run())
        })
        .collect()
}

/// Logs the time from the share to the first node response.
fn trace_relay<E>(found_at: u64, outcome: &Result<Submission, E>) {
    let answer = match outcome {
        Ok(Submission::Accepted) => "accepted",
        Ok(Submission::Known) => "known",
        Ok(Submission::Stale(_)) => "stale",
        Ok(Submission::Rejected(_)) => "rejected",
        Err(_) => "unavailable",
    };
    tracing::debug!(
        target: "tenrai_pool::job_timing",
        relay_ms = now_millis().saturating_sub(found_at),
        answer,
        "found block relayed"
    );
}

/// One partition of the found-work outbox.
struct Outbox {
    reader: Reader,
    writer: Writer,
    heights: watch::Receiver<u64>,
    shutdown: watch::Receiver<bool>,
    tally: Arc<Tally>,
    node: NodeClient,
    slot: usize,
    workers: usize,
}

impl Outbox {
    fn registration_height(&self) -> u64 {
        self.heights.borrow().saturating_add(1)
    }

    async fn run(self) {
        let (slot, workers) = (self.slot, self.workers);
        let mut cursor = read::ReplayCursor::default();
        let mut next_replay = Instant::now();
        let mut attempts = Attempts::default();
        loop {
            if *self.shutdown.borrow() {
                return;
            }
            // Answered records leave the set only between reads, so later reads see them.
            if attempts.reap() {
                tokio::time::sleep(OUTBOX_IDLE).await;
            }
            let registration_height = self.registration_height();
            let skip = attempts.ids();
            let page = match self
                .reader
                .read(move |c| read::fresh_payloads(c, slot, workers, registration_height, &skip))
                .await
            {
                Ok(page) => page,
                Err(error) => {
                    tracing::warn!("cannot read found-work outbox: {error:#}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            let fresh = !page.is_empty();
            if self.submit_fresh(page, &mut attempts).await {
                tokio::time::sleep(OUTBOX_IDLE).await;
                continue;
            }
            if Instant::now() >= next_replay {
                next_replay = Instant::now() + REPLAY_INTERVAL;
                let height = self.registration_height();
                let skip = attempts.ids();
                match self
                    .reader
                    .read(move |c| {
                        read::recent_retries(c, slot, workers, height, now_millis(), &skip)
                    })
                    .await
                {
                    Ok(page) => {
                        if self.submit_page(page, &mut attempts).await {
                            tokio::time::sleep(OUTBOX_IDLE).await;
                            continue;
                        }
                    }
                    Err(error) => {
                        tracing::warn!("cannot read due found-work retries: {error:#}")
                    }
                }
                let height = self.registration_height();
                match self
                    .reader
                    .read(move |c| {
                        read::replay_payload(c, cursor, slot, workers, height, now_millis())
                    })
                    .await
                {
                    Ok((next, replay)) => {
                        cursor = next;
                        let replay = replay.filter(|payload| !attempts.holds(payload.block.id));
                        if replay.is_some() && self.submit_page(replay, &mut attempts).await {
                            tokio::time::sleep(OUTBOX_IDLE).await;
                        }
                    }
                    Err(error) => tracing::warn!("cannot read found-work replay: {error:#}"),
                }
            }
            if !fresh {
                self.writer
                    .wait_for_outbox(slot, workers, OUTBOX_IDLE)
                    .await;
            }
        }
    }

    /// Sends fresh blocks and records their relay time.
    async fn submit_fresh(
        &self,
        page: impl IntoIterator<Item = read::Payload>,
        attempts: &mut Attempts,
    ) -> bool {
        self.send_page(page, attempts, true).await
    }

    async fn submit_page(
        &self,
        page: impl IntoIterator<Item = read::Payload>,
        attempts: &mut Attempts,
    ) -> bool {
        self.send_page(page, attempts, false).await
    }

    /// The next page goes out while the outcome of this one is still being written.
    async fn send_page(
        &self,
        page: impl IntoIterator<Item = read::Payload>,
        attempts: &mut Attempts,
        first: bool,
    ) -> bool {
        let mut tried = Vec::new();
        let mut unavailable = false;
        for payload in page {
            let block = &payload.block;
            if self.registration_height() > block.window_end || attempts.holds(block.id) {
                continue;
            }
            let outcome = self.node.submit(&payload.header, &payload.body_hex).await;
            if first {
                trace_relay(block.found_at, &outcome);
            }
            let acknowledged = match outcome {
                Ok(Submission::Accepted) => {
                    self.tally.accepted(block.height);
                    true
                }
                Ok(Submission::Known) => true,
                Ok(Submission::Stale(reason) | Submission::Rejected(reason)) => {
                    tracing::debug!("found block awaits authoritative lookup: {reason}");
                    false
                }
                Err(error) => {
                    tracing::debug!("durable block submission will retry: {error}");
                    unavailable = true;
                    false
                }
            };
            tried.push((block.id, acknowledged));
            if unavailable {
                break;
            }
        }
        if tried.is_empty() {
            return unavailable;
        }
        attempts.make_room().await;
        let ids = tried.iter().map(|(id, _)| *id).collect();
        let recorded = self
            .writer
            .submit(|done| Op::BlockAttempts {
                rows: tried,
                retry_height: self.registration_height().saturating_add(1),
                at: now_millis(),
                done,
            })
            .await;
        match recorded {
            Ok(recorded) => attempts.open.push_back((ids, recorded)),
            Err(error) => {
                tracing::warn!(
                    "found-work outcome is uncertain; durable intent retained: {error:#}"
                );
                return true;
            }
        }
        unavailable
    }
}

type Recorded = oneshot::Receiver<Result<(), String>>;

/// Blocks whose attempt is still being written; no page offers them until it is.
#[derive(Default)]
struct Attempts {
    open: VecDeque<(Vec<i64>, Recorded)>,
}

impl Attempts {
    fn ids(&self) -> Vec<i64> {
        self.open
            .iter()
            .flat_map(|(ids, _)| ids.iter().copied())
            .collect()
    }

    fn holds(&self, id: i64) -> bool {
        self.open.iter().any(|(ids, _)| ids.contains(&id))
    }

    /// Forgets written records; true if one failed and its blocks count as fresh again.
    fn reap(&mut self) -> bool {
        let mut failed = false;
        self.open.retain_mut(|(_, recorded)| {
            let outcome = match recorded.try_recv() {
                Err(TryRecvError::Empty) => return true,
                Err(TryRecvError::Closed) => Err("the database writer stopped".into()),
                Ok(outcome) => outcome,
            };
            failed |= uncertain(outcome);
            false
        });
        failed
    }

    async fn make_room(&mut self) {
        while self.open.len() >= MAX_OPEN_ATTEMPTS
            && let Some((_, recorded)) = self.open.front_mut()
        {
            let outcome = recorded
                .await
                .unwrap_or_else(|_| Err("the database writer stopped".into()));
            self.open.pop_front();
            uncertain(outcome);
        }
    }
}

fn uncertain(outcome: Result<(), String>) -> bool {
    if let Err(error) = &outcome {
        tracing::warn!("found-work outcome is uncertain; durable intent retained: {error}");
    }
    outcome.is_err()
}

pub fn short(address: &str) -> &str {
    let at = address
        .char_indices()
        .nth(16)
        .map_or(address.len(), |(at, _)| at);
    &address[..at]
}

#[cfg(test)]
#[path = "tests/blocks.rs"]
mod tests;
