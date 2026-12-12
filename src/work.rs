//! Work templates and epoch datasets.

mod backoff;
mod lifetime;
use backoff::Backoff;
use lifetime::{BuildLifetime, SourceControl};

use crate::{
    chain::{Hash384, Lock},
    node::{NodeClient, NodeError, NodeInfo, SyncStatus},
    outage::{NODE_PATIENCE, NodeOutage, Outage, WAIT_REMINDER, waited},
    pow::{Hasher, Missing, TenQMode, epoch_for, epoch_start, room, template::Template},
    stats::Stats,
};
use anyhow::{Context, Result, anyhow};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use reqwest::StatusCode;
use std::future::Future;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex as AsyncMutex, mpsc, oneshot, watch},
    time::{MissedTickBehavior, interval},
};

/// Lifetime of a transaction lease on the node.
pub const TEMPLATE_LEASE: Duration = Duration::from_secs(5);
const REQUEST_QUEUE: usize = 8_192;
const SYNC_CHECK: Duration = Duration::from_secs(5);
const NODE_RETRY: Duration = Duration::from_secs(1);
const NODE_BUSY_RETRY: Duration = Duration::from_millis(100);
const MAX_SHORT_TEMPLATE_RETRIES: u8 = 3;
/// Start the next epoch's dataset this many heights in advance.
const PREFETCH_HEIGHTS: u64 = 1_024;
/// Retain the previous epoch for this many heights.
const PREVIOUS_EPOCH_HEIGHTS: u64 = 64;
/// Memory headroom for background dataset builds.
const SPARE_MEMORY_BYTES: u64 = 512 << 20;
const DATASET_RETRY: Duration = Duration::from_secs(60);
const MAX_TRANSACTIONS: usize = 64;
const MAX_ACTIVE_LEASES_BEFORE_STANDBY: u8 = 3;
/// Template requests in flight at once; more than one only while miners wait for leased work.
const MAX_ORDINARY_FETCHES: usize = 3;
pub(crate) const LEASE_PROBE_TIMEOUT: Duration = Duration::from_millis(60);
const LEASE_PROBE_SPACING: Duration = Duration::from_millis(125);
const MAX_OPTIONAL_LEASES: usize = 32;

pub struct Work {
    pub template: Template,
    pub hasher: Arc<Hasher>,
    pub fetched: Instant,
}

type Reply = oneshot::Sender<Result<Arc<Work>, String>>;
type LeaseProbe = BoxFuture<'static, (Request, Option<Arc<Work>>)>;
type EmptyRefill = BoxFuture<'static, Result<Option<Arc<Work>>>>;

type OrdinaryFetch = BoxFuture<'static, (FetchSelection, Result<Arc<Work>>)>;
struct FetchSelection {
    request_transactions: bool,
    reserve_for_standby: bool,
    standby: bool,
}

type SyncCheck = BoxFuture<'static, (Result<NodeInfo, NodeError>, Result<SyncStatus, NodeError>)>;

async fn next_result<T>(pending: &mut Option<BoxFuture<'static, T>>) -> T {
    match pending {
        Some(pending) => pending.await,
        None => std::future::pending().await,
    }
}

struct Request {
    reply: Reply,
    excluded: [Option<Hash384>; 2],
    issued: BTreeSet<Hash384>,
    standby: Option<StandbyRequest>,
}

#[derive(Clone, Copy)]
struct StandbyRequest {
    work_ref: Hash384,
    height: u64,
    after: Instant,
    epoch: u32,
    target: [u8; 32],
    with_transactions: bool,
    prefer_transactions: bool,
}

impl Request {
    fn accepts(&self, work: &Work, requested_transactions: bool) -> bool {
        self.matches(work)
            && self.standby.as_ref().is_none_or(|request| {
                if request.prefer_transactions {
                    requested_transactions
                } else {
                    work.template.transactions == 0
                }
            })
    }

    fn matches(&self, work: &Work) -> bool {
        !self.excluded.contains(&Some(work.template.id))
            && !self.issued.contains(&work.template.id)
            && self.standby.as_ref().is_none_or(|request| {
                work.template.height() == request.height
                    && work.template.work_ref == request.work_ref
                    && work.fetched > request.after
            })
    }
}

#[derive(Default)]
struct OptionalLeases {
    ends: VecDeque<Instant>,
    next_start: Option<Instant>,
}

impl OptionalLeases {
    fn start(&mut self, now: Instant, timeout: Duration) -> bool {
        while self.ends.front().is_some_and(|end| *end <= now) {
            self.ends.pop_front();
        }
        if self.ends.len() >= MAX_OPTIONAL_LEASES || self.next_start.is_some_and(|next| now < next)
        {
            return false;
        }
        self.next_start = Some(now + LEASE_PROBE_SPACING);
        self.ends.push_back(now + timeout + TEMPLATE_LEASE);
        true
    }
}

/// How a work source paces its template requests.
#[derive(Clone, Copy, Debug)]
pub struct SourcePace {
    /// Budget eight template requests per block slot.
    pub block_rate: u32,
    /// Standby probe timeout before falling back to empty work.
    pub probe_timeout: Duration,
}

#[derive(Clone)]
pub struct WorkSource {
    requests: mpsc::Sender<Request>,
    filler: Filler,
    control: Arc<SourceControl>,
    backlog: Backlog,
}

type Filler = watch::Sender<Option<Arc<Work>>>;
pub(crate) type FillerUpdates = watch::Receiver<Option<Arc<Work>>>;

impl WorkSource {
    pub(crate) fn stop_builds(&self) {
        self.control.stop_builds();
    }

    /// Stop intake and drain work sources and dataset builds before releasing the database.
    pub async fn close(&self) -> Result<()> {
        self.control.close().await?;
        self.filler.send_replace(None);
        Ok(())
    }
    pub fn start(
        node: NodeClient,
        payout: (String, Lock),
        chain_id: Hash384,
        hashers: Arc<Hashers>,
        heights: watch::Sender<u64>,
        pace: SourcePace,
        stats: Arc<Stats>,
    ) -> Self {
        let (requests, receiver) = mpsc::channel(REQUEST_QUEUE);
        let (filler, _) = watch::channel(None);
        let backlog = Backlog::default();
        let source = Source {
            node,
            payout,
            chain_id,
            hashers,
            heights,
            stats,
            pending: VecDeque::new(),
            shared: None,
            outage: NodeOutage::new(NODE_PATIENCE, WAIT_REMINDER),
            sync_progress: None,
            leased_retry: Backoff::default(),
            empty_retry: Backoff::default(),
            leased_fetches: 0,
            filler: filler.clone(),
            filler_due: true,
            optional_leases: OptionalLeases::default(),
            probe_timeout: pace.probe_timeout,
            active_leases_since_empty: 0,
            backlog: backlog.clone(),
        };
        let control = SourceControl::start(source, receiver, pace.block_rate);
        Self {
            requests,
            filler,
            control,
            backlog,
        }
    }

    /// Whether transactions wait at the node, see [`Backlog`].
    pub(crate) fn backlog(&self) -> bool {
        self.backlog.waiting()
    }

    /// Shared empty template for sessions whose leased body is used up.
    pub fn filler(&self) -> Option<Arc<Work>> {
        if self.control.closed() {
            return None;
        }
        self.filler.borrow().clone()
    }

    pub(crate) fn filler_updates(&self) -> FillerUpdates {
        let mut updates = self.filler.subscribe();
        updates.mark_changed();
        updates
    }

    /// Return `None` at the queue limit. A spent empty template requires different work.
    pub fn request(
        &self,
        spent: Option<Hash384>,
    ) -> Option<oneshot::Receiver<Result<Arc<Work>, String>>> {
        self.request_excluding([spent, None])
    }

    pub(crate) fn request_excluding(
        &self,
        excluded: [Option<Hash384>; 2],
    ) -> Option<oneshot::Receiver<Result<Arc<Work>, String>>> {
        self.request_fresh(excluded, BTreeSet::new())
    }

    pub(crate) fn request_fresh(
        &self,
        excluded: [Option<Hash384>; 2],
        issued: BTreeSet<Hash384>,
    ) -> Option<oneshot::Receiver<Result<Arc<Work>, String>>> {
        self.queue(excluded, issued, None)
    }

    pub(crate) fn request_standby(
        &self,
        current: &Work,
        spent: Option<Hash384>,
        issued: BTreeSet<Hash384>,
        with_transactions: bool,
    ) -> Option<oneshot::Receiver<Result<Arc<Work>, String>>> {
        self.queue(
            [spent, Some(current.template.id)],
            issued,
            Some(StandbyRequest {
                work_ref: current.template.work_ref,
                height: current.template.height(),
                after: current.fetched,
                epoch: current.template.epoch,
                target: current.template.target,
                with_transactions,
                // One empty job must not starve a winner's successors of transactions.
                prefer_transactions: with_transactions
                    && (current.template.transactions > 0 || self.backlog()),
            }),
        )
    }

    fn queue(
        &self,
        excluded: [Option<Hash384>; 2],
        issued: BTreeSet<Hash384>,
        standby: Option<StandbyRequest>,
    ) -> Option<oneshot::Receiver<Result<Arc<Work>, String>>> {
        if self.control.closed() {
            return None;
        }
        let (reply, answer) = oneshot::channel();
        self.requests
            .try_send(Request {
                reply,
                excluded,
                issued,
                standby,
            })
            .ok()?;
        Some(answer)
    }
}

/// Remember a nonempty reply for one lease or until the node reports an empty mempool.
#[derive(Clone, Default)]
struct Backlog(Arc<Mutex<Option<Instant>>>);

impl Backlog {
    fn last(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn waiting(&self) -> bool {
        self.last().is_some_and(|at| at.elapsed() < TEMPLATE_LEASE)
    }

    fn noted_transactions(&self) {
        *self.last() = Some(Instant::now());
    }

    fn noted_empty_mempool(&self) {
        *self.last() = None;
    }
}

struct SharedEmpty {
    work: Arc<Work>,
    height: u64,
    requested_transactions: bool,
}

struct Source {
    node: NodeClient,
    payout: (String, Lock),
    chain_id: Hash384,
    hashers: Arc<Hashers>,
    heights: watch::Sender<u64>,
    stats: Arc<Stats>,
    pending: VecDeque<Request>,
    shared: Option<SharedEmpty>,
    outage: NodeOutage,
    sync_progress: Option<(Instant, String)>,
    leased_retry: Backoff,
    empty_retry: Backoff,
    leased_fetches: usize,
    filler: Filler,
    filler_due: bool,
    optional_leases: OptionalLeases,
    /// How long an optional leased standby template may take.
    probe_timeout: Duration,
    active_leases_since_empty: u8,
    backlog: Backlog,
}

impl Source {
    async fn run(mut self, mut requests: mpsc::Receiver<Request>, block_rate: u32) {
        // Eight template fetches per block slot: a miner's standby window refills one job per tick,
        // and under transaction load every job needs a template of its own, so the tick set how
        // long a miner went without work.
        let slot = Duration::from_nanos(125_000_000 / u64::from(block_rate.max(1)));
        let mut ticker = interval(slot);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut sync = interval(SYNC_CHECK);
        sync.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut heights = self.heights.subscribe();
        let mut probe = None;
        let mut refill = None;
        let mut ordinary = FuturesUnordered::new();
        let mut last_refill_height = None;
        let mut sync_check: Option<SyncCheck> = None;
        loop {
            tokio::select! {
                request = requests.recv() => match request {
                    Some(request) => self.take(request),
                    None => return,
                },
                changed = heights.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    drop(heights.borrow_and_update());
                    self.shared = None;
                    self.filler_due = true;
                    self.active_leases_since_empty = 0;
                }
                _ = ticker.tick(), if !self.pending.is_empty() || self.filler_due => {
                    if ordinary.is_empty()
                        && !self.pending.is_empty()
                        && let Some(fetch) = self.serve(&mut probe, refill.is_some())
                    {
                        ordinary.push(fetch);
                    }
                    while ordinary.len() < MAX_ORDINARY_FETCHES
                        && let Some(fetch) = self.serve_waiting()
                    {
                        ordinary.push(fetch);
                    }
                    if ordinary.is_empty() && refill.is_none() && probe.is_none() {
                        refill = self.start_refill(&mut last_refill_height);
                    }
                }
                Some((selection, result)) = ordinary.next(), if !ordinary.is_empty() => {
                    self.finish_fetch(selection, result);
                    if ordinary.is_empty() && refill.is_none() && probe.is_none() {
                        refill = self.start_refill(&mut last_refill_height);
                    }
                }
                (request, work) = next_result(&mut probe) => {
                    probe = None;
                    self.finish_probe(request, work);
                }
                result = next_result(&mut refill) => {
                    refill = None;
                    self.finish_refill(result);
                }
                _ = sync.tick(), if sync_check.is_none() => {
                    let node = self.node.clone();
                    sync_check = Some(Box::pin(async move { tokio::join!(node.info(), node.sync()) }));
                }
                (info, status) = next_result(&mut sync_check) => {
                    sync_check = None;
                    self.finish_sync(info, status);
                }
            }
        }
    }

    fn take(&mut self, request: Request) {
        if request.reply.is_closed() {
            return;
        }
        let height = *self.heights.borrow();
        match &self.shared {
            Some(shared)
                if shared.height == height
                    && (shared.requested_transactions || request.standby.is_some())
                    && request.standby.is_none_or(|standby| {
                        !standby.with_transactions || standby.prefer_transactions
                    })
                    && shared.work.fetched.elapsed() < TEMPLATE_LEASE
                    && request.accepts(&shared.work, shared.requested_transactions) =>
            {
                let _ = request.reply.send(Ok(Arc::clone(&shared.work)));
            }
            _ if self.pending.len() < REQUEST_QUEUE => self.pending.push_back(request),
            _ => {
                let _ = request
                    .reply
                    .send(Err("the work request queue is full".into()));
            }
        }
    }

    fn serve(&mut self, probe: &mut Option<LeaseProbe>, refilling: bool) -> Option<OrdinaryFetch> {
        let height = *self.heights.borrow();
        self.pending.retain(|request| {
            !request.reply.is_closed()
                && request
                    .standby
                    .as_ref()
                    .is_none_or(|standby| standby.height >= height)
        });
        if self.pending.is_empty() {
            return None;
        }
        let active = self.pending.iter().any(|request| request.standby.is_none());
        let next_standby = self.pending.iter().find_map(|request| request.standby);
        let standby = next_standby.is_some();
        let standby_prefers_transactions =
            next_standby.is_some_and(|request| request.prefer_transactions);
        let optional_pending = refilling || probe.is_some();
        if !active && optional_pending && !standby_prefers_transactions {
            return None;
        }
        if !standby {
            self.active_leases_since_empty = 0;
        }
        let reserve_for_standby = active
            && standby
            && !optional_pending
            && self.active_leases_since_empty >= MAX_ACTIVE_LEASES_BEFORE_STANDBY;
        let request_transactions = (active && !reserve_for_standby) || standby_prefers_transactions;
        if !active
            && !request_transactions
            && !self.filler_due
            && self.leased_retry.clear()
            && let Some(started) = self.probe(height)
        {
            *probe = Some(started);
            return None;
        }
        if self.retry(request_transactions).waiting(Instant::now()) {
            return None;
        }
        Some(self.start_fetch(FetchSelection {
            request_transactions,
            reserve_for_standby,
            standby,
        }))
    }

    /// Another leased request while more miners wait for work than leased requests run.
    fn serve_waiting(&mut self) -> Option<OrdinaryFetch> {
        let waiting = self
            .pending
            .iter()
            .filter(|request| request.standby.is_none() && !request.reply.is_closed())
            .count();
        if waiting <= self.leased_fetches || self.leased_retry.waiting(Instant::now()) {
            return None;
        }
        let standby = self.pending.iter().any(|request| request.standby.is_some());
        Some(self.start_fetch(FetchSelection {
            request_transactions: true,
            reserve_for_standby: false,
            standby,
        }))
    }

    fn start_fetch(&mut self, selection: FetchSelection) -> OrdinaryFetch {
        self.leased_fetches += usize::from(selection.request_transactions);
        let pending = self.fetch(if selection.request_transactions {
            MAX_TRANSACTIONS
        } else {
            0
        });
        Box::pin(async move { (selection, pending.await) })
    }

    const fn retry(&self, transactions: bool) -> &Backoff {
        if transactions {
            &self.leased_retry
        } else {
            &self.empty_retry
        }
    }

    const fn retry_mut(&mut self, transactions: bool) -> &mut Backoff {
        if transactions {
            &mut self.leased_retry
        } else {
            &mut self.empty_retry
        }
    }

    fn finish_fetch(&mut self, selection: FetchSelection, result: Result<Arc<Work>>) {
        let FetchSelection {
            request_transactions,
            reserve_for_standby,
            standby,
        } = selection;
        self.leased_fetches = self
            .leased_fetches
            .saturating_sub(usize::from(request_transactions));
        match result {
            Ok(work) => {
                let height = work.template.height();
                if height < *self.heights.borrow() || work.fetched.elapsed() >= TEMPLATE_LEASE {
                    return;
                }
                self.retry_mut(request_transactions).succeeded();
                if let Some(failed) = self.outage.recovered() {
                    tracing::info!("miners get new work again after {}", waited(failed));
                }
                self.heights
                    .send_if_modified(|known| raise(known, work.template.height()));
                self.stats.set_network(|network| {
                    network.difficulty = work.template.network_difficulty();
                    network.work_at = Some(crate::db::now_millis());
                });
                if request_transactions {
                    self.note_answer(&work);
                }
                if work.template.transactions == 0 {
                    self.active_leases_since_empty = 0;
                    for _ in 0..self.pending.len() {
                        let Some(request) = self.pending.pop_front() else {
                            break;
                        };
                        if request.reply.is_closed() {
                            continue;
                        }
                        if (!reserve_for_standby || request.standby.is_some())
                            && request.accepts(&work, request_transactions)
                        {
                            let _ = request.reply.send(Ok(Arc::clone(&work)));
                        } else {
                            self.pending.push_back(request);
                        }
                    }
                    self.keep_filler(&work);
                    // Don't cache an empty reply as transaction work during a backlog.
                    let requested_transactions = request_transactions && !self.backlog.waiting();
                    self.shared = Some(SharedEmpty {
                        work,
                        height,
                        requested_transactions,
                    });
                } else if let Some(index) = self.pending.iter().position(|request| {
                    !request.reply.is_closed()
                        && (!reserve_for_standby || request.standby.is_some())
                        && request.accepts(&work, request_transactions)
                }) && let Some(request) = self.pending.remove(index)
                {
                    let needs_filler =
                        self.filler.borrow().as_ref().is_none_or(|filler| {
                            filler.template.height() != work.template.height()
                        });
                    let delivered = request.reply.send(Ok(work)).is_ok();
                    self.filler_due |= needs_filler;
                    if delivered && reserve_for_standby {
                        self.active_leases_since_empty = 0;
                    } else {
                        self.active_leases_since_empty = self
                            .active_leases_since_empty
                            .saturating_add(u8::from(delivered && standby))
                            .min(MAX_ACTIVE_LEASES_BEFORE_STANDBY);
                    }
                }
            }
            Err(error) => {
                let (pause, first) = self
                    .retry_mut(request_transactions)
                    .failed(&error, Instant::now());
                match self.outage.failed() {
                    Outage::Brief if first && !node_busy(&error) => tracing::info!(
                        "no {} template from the node, retrying that kind in {} ms: {error:#}",
                        if request_transactions {
                            "leased"
                        } else {
                            "empty"
                        },
                        pause.as_millis()
                    ),
                    Outage::Brief | Outage::Quiet => {
                        tracing::debug!("no work from the node: {error:#}");
                    }
                    Outage::Paused => {
                        self.shared = None;
                        tracing::warn!("no new work for miners: {}", self.why(&error));
                    }
                    Outage::Lasting(failed) => tracing::info!(
                        "still no new work for miners after {}: {}",
                        waited(failed),
                        self.why(&error)
                    ),
                }
            }
        }
    }

    fn probe(&mut self, height: u64) -> Option<LeaseProbe> {
        let (index, standby) = self
            .pending
            .iter()
            .enumerate()
            .find_map(|(index, request)| {
                let standby = request.standby?;
                (standby.with_transactions
                    && !standby.prefer_transactions
                    && standby.height == height)
                    .then_some((index, standby))
            })?;
        let hasher = self.hashers.get(standby.epoch)?;
        let started = Instant::now();
        let timeout = self.probe_timeout;
        if !self.optional_leases.start(started, timeout) {
            return None;
        }
        let request = self.pending.remove(index)?;
        let node = self.node.clone();
        let (address, lock) = self.payout.clone();
        let chain = self.chain_id;
        Some(Box::pin(async move {
            let deadline = tokio::time::Instant::from_std(started + timeout);
            let answer =
                tokio::time::timeout_at(deadline, node.template(&address, MAX_TRANSACTIONS)).await;
            let work = match answer {
                Ok(Ok(response)) if started.elapsed() < timeout => {
                    Template::parse(response, chain, &lock)
                        .ok()
                        .filter(|template| {
                            template.work_ref == standby.work_ref
                                && template.height() == standby.height
                                && template.epoch == standby.epoch
                                && template.target == standby.target
                        })
                        .map(|template| {
                            Arc::new(Work {
                                template,
                                hasher,
                                fetched: started,
                            })
                        })
                }
                _ => None,
            };
            (request, work)
        }))
    }

    fn finish_probe(&mut self, mut request: Request, work: Option<Arc<Work>>) {
        if let Some(work) = &work {
            self.note_answer(work);
        }
        if request.reply.is_closed() {
            return;
        }
        if let Some(work) = work
            && work.template.height() == *self.heights.borrow()
            && work.fetched.elapsed() < TEMPLATE_LEASE
            && request.matches(&work)
        {
            let _ = request.reply.send(Ok(work));
        } else {
            if let Some(standby) = &mut request.standby {
                standby.with_transactions = false;
            }
            self.take(request);
        }
    }

    /// Update the backlog only from requests that asked for transactions.
    fn note_answer(&self, work: &Work) {
        if work.template.transactions > 0 {
            self.backlog.noted_transactions();
        } else if work.template.mempool_empty {
            self.backlog.noted_empty_mempool();
        }
    }

    fn why(&self, error: &anyhow::Error) -> String {
        let reason = match error.downcast_ref::<NodeError>() {
            Some(NodeError::Status { message, .. }) => message.clone(),
            Some(NodeError::Transport(_)) => {
                format!("the node at {} does not answer", self.node.mining_url())
            }
            _ => format!("{error:#}"),
        };
        if let Some((observed, progress)) = &self.sync_progress
            && observed.elapsed() < 2 * SYNC_CHECK
        {
            return format!("{reason} ({progress})");
        }
        reason
    }

    fn start_refill(&mut self, last_refill_height: &mut Option<u64>) -> Option<EmptyRefill> {
        if !self.filler_due {
            return None;
        }
        self.filler_due = false;
        let height = *self.heights.borrow();
        if *last_refill_height == Some(height) {
            return None;
        }
        let refill = self.refill(height)?;
        *last_refill_height = Some(height);
        Some(refill)
    }

    /// Fetch one empty template per height while leasing transaction templates.
    fn refill(&self, height: u64) -> Option<EmptyRefill> {
        if self.outage.is_paused() || self.empty_retry.waiting(Instant::now()) {
            return None;
        }
        let epoch = epoch_for(height.checked_add(1)?)?;
        let hasher = self.hashers.get(epoch)?;
        let node = self.node.clone();
        let payout = self.payout.clone();
        let chain = self.chain_id;
        let heights = self.heights.subscribe();
        Some(Box::pin(async move {
            tokio::time::timeout(TEMPLATE_LEASE, async {
                let fetched = Instant::now();
                let template = fetch_template(&node, &payout, chain, 0).await?;
                if template.height() != height || *heights.borrow() != height {
                    return Ok(None);
                }
                Ok(Some(Arc::new(Work {
                    template,
                    hasher,
                    fetched,
                })))
            })
            .await?
        }))
    }

    fn finish_refill(&self, result: Result<Option<Arc<Work>>>) {
        match result {
            Ok(Some(work))
                if !self.outage.is_paused()
                    && work.template.height() == *self.heights.borrow()
                    && work.fetched.elapsed() < TEMPLATE_LEASE =>
            {
                let height = work.template.height();
                let published = self.filler.send_if_modified(|filler| {
                    if filler
                        .as_ref()
                        .is_some_and(|current| current.fetched > work.fetched)
                    {
                        return false;
                    }
                    *filler = Some(work);
                    true
                });
                if published {
                    self.hashers.advance(height);
                }
            }
            Ok(_) => {}
            Err(error) => tracing::debug!("no empty template: {error:#}"),
        }
    }

    fn keep_filler(&mut self, work: &Arc<Work>) {
        if work.template.transactions != 0 {
            return;
        }
        self.filler_due = false;
        self.filler.send_replace(Some(Arc::clone(work)));
    }

    fn fetch(&self, max_transactions: usize) -> impl Future<Output = Result<Arc<Work>>> + use<> {
        let node = self.node.clone();
        let payout = self.payout.clone();
        let chain = self.chain_id;
        let hashers = Arc::clone(&self.hashers);
        async move {
            let started = Instant::now();
            let response = fetch_template(&node, &payout, chain, max_transactions).await;
            let rpc_elapsed = started.elapsed();
            if rpc_elapsed >= NODE_RETRY {
                tracing::debug!(
                    max_transactions,
                    millis = rpc_elapsed.as_millis(),
                    result = ?response.as_ref().map(|template| template.height()),
                    "slow mining template request"
                );
            }
            let template = response?;
            let fetched = Instant::now();
            let hasher = hashers.ensure(template.epoch).await;
            let dataset_elapsed = fetched.elapsed();
            if dataset_elapsed >= NODE_RETRY {
                tracing::debug!(
                    epoch = template.epoch,
                    millis = dataset_elapsed.as_millis(),
                    ready = hasher.is_ok(),
                    "slow mining template hasher"
                );
            }
            let hasher = hasher?;
            hashers.advance(template.height());
            tracing::debug!(
                "template at height {} with {} transactions",
                template.height(),
                template.transactions
            );
            Ok(Arc::new(Work {
                template,
                hasher,
                fetched,
            }))
        }
    }

    /// Refresh sync status for the public statistics.
    fn finish_sync(
        &mut self,
        info: Result<NodeInfo, NodeError>,
        status: Result<SyncStatus, NodeError>,
    ) {
        self.sync_progress = None;
        match (info, status) {
            (Ok(info), Ok(status)) if info.chain_id == self.chain_id.to_hex() => {
                let height = status.finalized_height.min(info.finalized.height);
                self.heights.send_if_modified(|known| raise(known, height));
                self.stats.set_network(|network| {
                    network.synced = status.synced;
                    network.peers = status.peers;
                });
                if !status.synced {
                    self.sync_progress = Some((Instant::now(), progress(&status)));
                }
            }
            (Ok(_), Ok(_)) => {
                tracing::debug!("the work source now serves another chain; height is unchanged");
                self.stats.set_network(|network| network.synced = false);
            }
            (Err(error), _) | (_, Err(error)) => {
                tracing::debug!("cannot read the node's sync state: {error}");
                self.stats.set_network(|network| network.synced = false);
            }
        }
    }
}

async fn fetch_template(
    node: &NodeClient,
    payout: &(String, Lock),
    chain: Hash384,
    max_transactions: usize,
) -> Result<Template> {
    let response = node
        .template(&payout.0, max_transactions)
        .await
        .context("template request failed")?;
    let template = Template::parse(response, chain, &payout.1)?;
    if template.transactions as usize > max_transactions {
        return Err(anyhow!("node returned more transactions than requested"));
    }
    Ok(template)
}

fn progress(status: &SyncStatus) -> String {
    if status.peers == 0 {
        return format!("height {}, no peers", status.finalized_height);
    }
    let cuts = if status.behind_by == 1 { "cut" } else { "cuts" };
    let peers = if status.peers == 1 { "peer" } else { "peers" };
    format!(
        "height {}, {} {cuts} behind, {} {peers}",
        status.finalized_height, status.behind_by, status.peers
    )
}

fn node_busy(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<NodeError>(),
        Some(NodeError::Status { status: StatusCode::SERVICE_UNAVAILABLE, message })
            if message == "the node is busy; retry shortly"
    )
}

fn template_retry_delay(error: &anyhow::Error, short_retries: &mut u8) -> Duration {
    if *short_retries < MAX_SHORT_TEMPLATE_RETRIES && node_busy(error) {
        *short_retries += 1;
        NODE_BUSY_RETRY * u32::from(*short_retries)
    } else {
        *short_retries = MAX_SHORT_TEMPLATE_RETRIES;
        NODE_RETRY
    }
}

fn raise(known: &mut u64, height: u64) -> bool {
    if height > *known {
        *known = height;
        true
    } else {
        false
    }
}

/// TenQ hashers for adjacent epochs.
pub struct Hashers {
    profile: u32,
    chain: [u8; 48],
    mode: TenQMode,
    threads: usize,
    prefetch: bool,
    free: fn() -> Option<u64>,
    node_datasets: Option<std::path::PathBuf>,
    ready: Mutex<BTreeMap<u32, Arc<Hasher>>>,
    building: AsyncMutex<()>,
    lifetime: Arc<BuildLifetime>,
    reported: Mutex<BTreeSet<(u32, bool)>>,
    retried: Mutex<BTreeMap<u32, Instant>>,
}

/// Use fewer threads while more than half of the prefetch window remains.
fn early_threads(threads: usize, left: u64) -> usize {
    if left.saturating_mul(2) > PREFETCH_HEIGHTS {
        threads.div_ceil(4)
    } else {
        threads
    }
}

/// A missing memory estimate allows the build to proceed.
fn free_memory() -> Option<u64> {
    tenrai_platform::available_memory_bytes().ok()
}

impl Hashers {
    pub(crate) fn new(
        profile: u32,
        chain: Hash384,
        mode: TenQMode,
        threads: usize,
        prefetch: bool,
        owner: crate::db::ProcessLease,
    ) -> Self {
        Self::new_inner(profile, chain, mode, threads, prefetch, Some(owner))
    }

    #[cfg(test)]
    fn for_test(
        profile: u32,
        chain: Hash384,
        mode: TenQMode,
        threads: usize,
        prefetch: bool,
    ) -> Self {
        Self::new_inner(profile, chain, mode, threads, prefetch, None)
    }
    fn new_inner(
        profile: u32,
        chain: Hash384,
        mode: TenQMode,
        threads: usize,
        prefetch: bool,
        owner: Option<crate::db::ProcessLease>,
    ) -> Self {
        Self {
            profile,
            chain: chain.0,
            mode,
            threads: threads.max(1),
            prefetch,
            free: free_memory,
            node_datasets: None,
            ready: Mutex::new(BTreeMap::new()),
            building: AsyncMutex::new(()),
            lifetime: Arc::new(BuildLifetime::new(owner)),
            reported: Mutex::new(BTreeSet::new()),
            retried: Mutex::new(BTreeMap::new()),
        }
    }

    /// Reuse verified datasets from the local node.
    pub fn with_node_datasets(mut self, directory: std::path::PathBuf) -> Self {
        self.node_datasets = Some(directory);
        self
    }

    #[cfg(test)]
    pub fn with_free_memory(mut self, free: fn() -> Option<u64>) -> Self {
        self.free = free;
        self
    }

    pub fn get(&self, epoch: u32) -> Option<Arc<Hasher>> {
        self.ready.lock().ok()?.get(&epoch).cloned()
    }

    /// Loads the epoch's light cache on demand.
    pub async fn ensure(&self, epoch: u32) -> Result<Arc<Hasher>> {
        self.lifetime.ensure_open()?;
        if let Some(hasher) = self.get(epoch) {
            return Ok(hasher);
        }
        let _building = self.building.lock().await;
        if let Some(hasher) = self.get(epoch) {
            return Ok(hasher);
        }
        let (hasher, _) = self.build(epoch, None, None, self.threads).await?;
        self.lifetime.ensure_open()?;
        Ok(self.keep(hasher))
    }

    fn keep(&self, hasher: Hasher) -> Arc<Hasher> {
        let hasher = Arc::new(hasher);
        if let Ok(mut ready) = self.ready.lock() {
            ready.insert(hasher.epoch(), Arc::clone(&hasher));
        }
        hasher
    }

    /// Build the epoch cache and a full dataset if memory allows.
    async fn build(
        &self,
        epoch: u32,
        spare: Option<u64>,
        cached: Option<Arc<Hasher>>,
        threads: usize,
    ) -> Result<(Hasher, Option<Missing>)> {
        let (profile, chain, free) = (self.profile, self.chain, self.free);
        let saved = self.node_datasets.clone();
        let started = Instant::now();
        let lease = self.lifetime.begin().await?;
        let lifetime = Arc::clone(&self.lifetime);
        #[cfg(test)]
        let hook = self.lifetime.take_hook();
        let result = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(hook) = hook {
                hook.wait();
            }
            if lifetime.closed() {
                return None;
            }
            let mut hasher = match cached {
                Some(hasher) => hasher.reuse_cache(),
                None => Hasher::light(profile, chain, epoch)?,
            };
            hasher.bind_process_owner(lease.process_owner());
            let Some(spare) = spare else {
                return Some((hasher, None, lease));
            };
            let missing = match room(profile, spare, free()) {
                Ok(()) => {
                    tracing::info!("building the TenQ dataset for epoch {epoch}");
                    match hasher.add_dataset_until(threads, saved.as_deref(), || lifetime.closed())
                    {
                        Ok(true) => None,
                        Ok(false) => return None,
                        Err(missing) => Some(missing),
                    }
                }
                Err(missing) => Some(missing),
            };
            // Drop abandoned allocations before releasing the OS lease.
            Some((hasher, missing, lease))
        })
        .await?;
        self.lifetime.ensure_open()?;
        let (hasher, missing, _physical_lease) =
            result.ok_or_else(|| anyhow!("TenQ setup for epoch {epoch} failed"))?;
        if hasher.is_full() {
            tracing::info!(
                "TenQ dataset for epoch {epoch} ready after {} s",
                started.elapsed().as_secs()
            );
        }
        Ok((hasher, missing))
    }

    fn report(&self, epoch: u32, ahead: bool, missing: &Missing) {
        let first = self
            .reported
            .lock()
            .is_ok_and(|mut reported| reported.insert((epoch, ahead)));
        if !first {
            return;
        }
        if ahead {
            tracing::warn!(
                "the TenQ dataset for epoch {epoch} is not built ahead of time: {missing}; the epoch starts from the light cache and the dataset follows when there is room"
            );
        } else {
            tracing::warn!(
                "the TenQ dataset for epoch {epoch} cannot be built: {missing}; shares are checked from the light cache until there is room"
            );
        }
    }

    /// Retire old epochs and prefetch the next one.
    pub fn advance(self: &Arc<Self>, finalized_height: u64) {
        if self.lifetime.closed() {
            return;
        }
        let Some(height) = finalized_height.checked_add(1) else {
            return;
        };
        let Some(epoch) = epoch_for(height) else {
            return;
        };
        let changed = height.saturating_sub(epoch_start(epoch)) < PREVIOUS_EPOCH_HEIGHTS;
        if let Ok(mut ready) = self.ready.lock() {
            ready.retain(|known, _| *known >= epoch || (changed && *known + 1 == epoch));
        }
        if let Ok(mut reported) = self.reported.lock() {
            reported.retain(|(known, _)| *known >= epoch);
        }
        if let Ok(mut retried) = self.retried.lock() {
            retried.retain(|known, _| *known >= epoch);
        }
        // Check the chain and work version as well as the height.
        let Some(current) = self.get(epoch) else {
            return;
        };
        let current_lacks_dataset = self.lacks_dataset(&current);
        if current_lacks_dataset && self.retry_due(epoch) {
            self.in_background(epoch, false, self.threads);
            return;
        }
        let Some(next) = epoch.checked_add(1) else {
            return;
        };
        let left = epoch_start(next).saturating_sub(height);
        let near = left <= PREFETCH_HEIGHTS;
        // Give the node the first three quarters of the prefetch window.
        let awaits_node = self.node_datasets.as_deref().is_some_and(|directory| {
            left.saturating_mul(4) > PREFETCH_HEIGHTS
                && !Hasher::saved_by_node(directory, self.profile, next)
        });
        if self.prefetch
            && near
            && !awaits_node
            && self.get(next).is_none_or(|hasher| {
                !current_lacks_dataset && self.lacks_dataset(&hasher) && self.retry_due(next)
            })
        {
            self.in_background(next, true, early_threads(self.threads, left));
        }
    }

    fn lacks_dataset(&self, hasher: &Hasher) -> bool {
        self.mode == TenQMode::Full && !hasher.is_full()
    }

    fn retry_due(&self, epoch: u32) -> bool {
        self.retried.lock().is_ok_and(|retried| {
            retried
                .get(&epoch)
                .is_none_or(|at| at.elapsed() >= DATASET_RETRY)
        })
    }

    fn in_background(self: &Arc<Self>, epoch: u32, ahead: bool, threads: usize) {
        let hashers = Arc::clone(self);
        self.lifetime.spawn_prefetch(move |previous| async move {
            if let Some(previous) = previous
                && let Err(error) = previous.await
            {
                tracing::warn!("previous TenQ setup stopped: {error}");
            }
            if let Err(error) = hashers.prepare(epoch, ahead, threads).await
                && !hashers.lifetime.closed()
            {
                tracing::warn!("cannot prepare TenQ epoch {epoch}: {error:#}");
            }
        });
    }

    /// Keep a light cache when a prefetched dataset exceeds the memory budget.
    async fn prepare(&self, epoch: u32, ahead: bool, threads: usize) -> Result<()> {
        self.lifetime.ensure_open()?;
        let _building = self.building.lock().await;
        let cached = self.get(epoch);
        let build_dataset = self.mode == TenQMode::Full
            && (!ahead || self.get(epoch - 1).is_some_and(|current| current.is_full()));
        if cached
            .as_ref()
            .is_some_and(|hasher| !build_dataset || hasher.is_full() || !self.retry_due(epoch))
        {
            return Ok(());
        }
        if build_dataset && let Ok(mut retried) = self.retried.lock() {
            retried.insert(epoch, Instant::now());
        }
        let reuse_cache = cached.is_some();
        let (hasher, missing) = self
            .build(
                epoch,
                build_dataset.then_some(SPARE_MEMORY_BYTES),
                cached,
                threads,
            )
            .await?;
        match missing {
            Some(missing) => {
                self.report(epoch, ahead, &missing);
                if reuse_cache {
                    return Ok(());
                }
            }
            None if !ahead => tracing::info!(
                "the TenQ dataset for epoch {epoch} is ready; shares are checked with it again"
            ),
            None => {}
        }
        self.lifetime.ensure_open()?;
        self.keep(hasher);
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.lifetime.close().await?;
        self.ready
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
        Ok(())
    }

    pub fn epochs(&self) -> Vec<u32> {
        self.ready
            .lock()
            .map(|ready| ready.keys().copied().collect())
            .unwrap_or_default()
    }
}

#[cfg(test)]
#[path = "tests/hashers.rs"]
mod tests;
