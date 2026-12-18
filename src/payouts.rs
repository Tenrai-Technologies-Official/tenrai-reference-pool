//! Payout rounds with durable daemon request IDs.

use crate::{
    chain::{Hash384, Network, parse_address},
    cli::FeePayer,
    config::{PayoutSettings, format_trai},
    db::{Op, PayoutStatus, Reader, Writer, now_millis, read},
    node::TransactionStatus,
    wallet::{RequestScope, Status, Wallet, WalletError},
};
use anyhow::{Context, Result};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::watch,
    time::{MissedTickBehavior, interval, sleep},
};

/// Finalized cuts after expiry before reporting an unresolved payout.
const VALIDITY_GRACE: u64 = 4;
/// Fee reserve before an unsigned quote is available.
const FEE_RESERVE: u64 = 1_000_000;
/// No new compound starts this long before a round, at most a quarter of the interval.
const QUIET_BEFORE_ROUND: Duration = Duration::from_secs(180);
/// The largest outputs read to size what merging keeps for payouts.
const RESERVE_SCAN: usize = 256;
/// Since when miners are due is noted before every round and otherwise this often.
const PAYABLE_NOTE_EVERY: Duration = Duration::from_secs(60);

/// How a payout round ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Round {
    Done,
    /// A payout the wallet deferred before submission stopped it; the rest of the round waits for that payout.
    Deferred,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Sending {
    Sent,
    NeverSigned,
    Unknown,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Verdict {
    Paid(u64),
    Failed(String),
    /// Expired status with an unresolved original payment.
    Expired,
    Open,
}

/// Bounded review logs and a fair cursor. Keep reservations in SQLite.
#[derive(Default)]
pub struct ReviewState {
    seen: BTreeSet<i64>,
    order: VecDeque<i64>,
    after: i64,
    through: i64,
    compound_requested: bool,
    liquidity_goal: Option<LiquidityGoal>,
    /// The transactions of the wave toward the goal that the wallet daemon still waits for.
    goal_wave: BTreeSet<String>,
}

#[derive(Clone)]
struct LiquidityGoal {
    amount: u64,
    inputs: usize,
    scope: RequestScope,
}

const REVIEW_LOG_IDS: usize = 1024;
/// Compounds one wave toward a payout may take; merging the smallest outputs leaves them free.
const GOAL_WAVE: u64 = 64;
/// Open compounds that still leave the wallet's 4,096 reserved inputs room for payouts: 384
/// compounds of at most 8 inputs hold 3,072.
const COMPOUNDS_BESIDE_PAYOUTS: u64 = 384;

impl ReviewState {
    fn insert(&mut self, id: i64) -> bool {
        if self.seen.contains(&id) {
            return false;
        }
        if self.order.len() == REVIEW_LOG_IDS
            && let Some(oldest) = self.order.pop_front()
        {
            self.seen.remove(&oldest);
        }
        self.seen.insert(id);
        self.order.push_back(id);
        true
    }

    fn remove(&mut self, id: &i64) {
        self.seen.remove(id);
        self.order.retain(|known| known != id);
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

pub struct Payouts {
    pub wallet: Wallet,
    pub checked: bool,
    pub node: crate::node::NodeClient,
    pub reader: Reader,
    pub writer: Writer,
    pub settings: PayoutSettings,
    pub network: Network,
    pub chain_id: Hash384,
    pub pool_address: String,
    pub request_prefix: String,
    pub heights: watch::Receiver<u64>,
    pub shutdown: watch::Receiver<bool>,
    /// Suppress repeated review logs for the same payout.
    pub unresolved: Mutex<ReviewState>,
    /// Inputs one transaction may spend, read from the node once; every round refreshes it.
    pub inputs: AtomicUsize,
}

impl Payouts {
    pub async fn run(self) {
        let every = self.settings.check_every;
        let mut ticker = interval(every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut compounding = interval(self.settings.compound_every);
        compounding.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut shutdown = self.shutdown.clone();
        let mut next_round = Instant::now() + every;
        // A round a deferred payout stopped goes on once that payout has gone out.
        let mut deferred: Option<Instant> = None;
        let mut noted: Option<Instant> = None;
        let mut checked = self.checked;
        loop {
            let compound = tokio::select! {
                biased;
                _ = shutdown.changed() => return,
                _ = ticker.tick() => false,
                _ = compounding.tick() => true,
            };
            if compound {
                if checked && self.settings.compound_above > 0 {
                    let quiet = self.settings.enabled
                        && compound_quiet(
                            Instant::now(),
                            next_round,
                            deferred,
                            self.settings.interval,
                        );
                    self.compound(quiet).await;
                }
                continue;
            }
            if !checked {
                match self.check_wallet().await {
                    Ok(()) => {
                        tracing::info!(
                            "the wallet daemon answers for the pool address; payouts start"
                        );
                        checked = true;
                    }
                    Err(error) => {
                        tracing::warn!("payouts wait for the wallet daemon: {error:#}");
                        continue;
                    }
                }
            }
            if let Err(error) = self.settle().await {
                tracing::warn!("cannot check open payouts: {error:#}");
                continue;
            }
            let due = Instant::now() >= next_round;
            // The deferred payout has gone out, or was closed: the round goes on with the miners it left.
            let resume = deferred.is_some()
                && !self
                    .reader
                    .read(read::has_sendable_prepared_payouts)
                    .await
                    .unwrap_or(true);
            if self.settings.enabled
                && (due || resume || noted.is_none_or(|at| at.elapsed() >= PAYABLE_NOTE_EVERY))
            {
                let (minimum, at) = (self.settings.minimum, now_millis());
                match self
                    .writer
                    .call(|done| Op::PayableSince { minimum, at, done })
                    .await
                {
                    Ok(_) => noted = Some(Instant::now()),
                    Err(error) => {
                        tracing::debug!("cannot note since when miners are due: {error:#}")
                    }
                }
            }
            if self.settings.enabled && (due || resume) {
                if due {
                    next_round = Instant::now() + self.settings.interval;
                }
                match self.round().await {
                    Ok(Round::Done) => deferred = None,
                    Ok(Round::Deferred) => {
                        deferred.get_or_insert_with(Instant::now);
                    }
                    Err(error) => {
                        deferred = None;
                        tracing::warn!("payout round stopped: {error:#}");
                    }
                }
            }
        }
    }

    /// Verify the daemon's chain and payout address after a deferred startup check.
    async fn check_wallet(&self) -> Result<()> {
        let address = self
            .wallet
            .checked_address(self.network, self.chain_id)
            .await?;
        anyhow::ensure!(
            address == self.pool_address,
            "the wallet daemon receives at {address}, not at the pool address {}",
            self.pool_address
        );
        Ok(())
    }

    /// Check one page. Report whether any prepared payout remains.
    async fn settle(&self) -> Result<usize> {
        let (after, through) = {
            let state = self
                .unresolved
                .lock()
                .map_err(|_| anyhow::anyhow!("payout review state is unavailable"))?;
            (state.after, state.through)
        };
        let (start, through, open) = self
            .reader
            .read(move |connection| {
                // Freeze the scan bound so new rows cannot starve older payouts.
                let (mut start, mut through) = if through == 0 {
                    (0, read::maximum_open_payout_id(connection)?)
                } else {
                    (after, through)
                };
                let mut open = read::open_payout_page(
                    connection,
                    start,
                    through,
                    read::MAX_OPEN_PAYOUT_CHECKS,
                )?;
                if open.is_empty() && through > 0 {
                    start = 0;
                    through = read::maximum_open_payout_id(connection)?;
                    open = read::open_payout_page(
                        connection,
                        start,
                        through,
                        read::MAX_OPEN_PAYOUT_CHECKS,
                    )?;
                }
                Ok((start, through, open))
            })
            .await?;
        {
            let mut state = self
                .unresolved
                .lock()
                .map_err(|_| anyhow::anyhow!("payout review state is unavailable"))?;
            state.after = start;
            state.through = through;
        }
        let started = Instant::now();
        for payout in open {
            if *self.shutdown.borrow() {
                return Ok(1);
            }
            let id = payout.id;
            match payout.status {
                PayoutStatus::Prepared => {
                    let recipients: Vec<(String, u64)> = payout
                        .items
                        .iter()
                        .map(|(_, address, amount)| (address.clone(), *amount))
                        .collect();
                    let miners: Vec<u32> = payout.items.iter().map(|(miner, ..)| *miner).collect();
                    self.send(payout.id, &payout.request_id, &recipients, &miners)
                        .await;
                }
                PayoutStatus::Sent => {
                    if let Some(transaction) = &payout.transaction_id {
                        self.follow(payout.id, transaction, payout.valid_until)
                            .await;
                    }
                }
                PayoutStatus::Paid | PayoutStatus::Failed => {}
            }
            // Advance after the current operation completes.
            self.unresolved
                .lock()
                .map_err(|_| anyhow::anyhow!("payout review state is unavailable"))?
                .after = id;
            // Yield between RPCs while letting each request finish.
            if started.elapsed() >= std::time::Duration::from_secs(10) {
                break;
            }
        }
        let prepared = self.reader.read(read::has_prepared_payouts).await?;
        if !prepared && let Ok(mut review) = self.unresolved.lock() {
            review.compound_requested = false;
        }
        Ok(usize::from(prepared))
    }

    /// Pay the longest waiting balances within the available output budget.
    async fn round(&self) -> Result<Round> {
        if let Ok(mut review) = self.unresolved.lock() {
            review.liquidity_goal = None;
        }
        let limits = self
            .node
            .transaction_manifest()
            .await
            .context("cannot read the node's transaction limits")?
            .transaction_limits;
        let inputs = limits.max_inputs as usize;
        self.inputs.store(inputs, Ordering::Relaxed);
        let size = self
            .settings
            .batch_size
            .min((limits.max_outputs as usize).saturating_sub(1).max(1));
        let subtract = self.settings.fee_payer == FeePayer::Miners;
        let mut reserve = if subtract { 0 } else { FEE_RESERVE };
        let mut paid = BTreeSet::new();
        for sent in 0..self.settings.batches {
            // A stopping pool starts no new payout.
            if *self.shutdown.borrow() {
                return Ok(Round::Done);
            }
            let payable = self
                .reader
                .read({
                    let (minimum, limit) = (self.settings.minimum, size * self.settings.batches);
                    move |connection| read::payable(connection, minimum, limit)
                })
                .await?;
            let (mut payable, refused) = payable_to(payable, self.network, &self.pool_address);
            if sent == 0 && !refused.is_empty() {
                tracing::error!(
                    "{} balances have an address this pool cannot pay and stay unpaid: {}",
                    refused.len(),
                    refused.join(", ")
                );
            }
            if payable.is_empty() {
                return Ok(Round::Done);
            }
            payable.sort_by_key(|item| paid.contains(&item.0));
            let batch = &payable[..payable.len().min(size)];
            let (scope, _, durable_deferral) = self
                .wallet
                .payment_scope(self.network, self.chain_id)
                .await?;
            let available = self
                .available_before_payout()
                .await
                .context("cannot read the pool wallet")?;
            let mut admission = read::PayoutAdmission {
                scope,
                before: now_millis().saturating_sub(60_000),
                allow_parked: durable_deferral,
                available,
                policy: read::PayoutPolicy {
                    fee: self.settings.fee.clone(),
                    maximum_fee: 0,
                    subtract_fee: subtract,
                },
            };
            let Some(parked) = self
                .reader
                .read({
                    let admission = admission.clone();
                    move |connection| read::parked_payout_reserve(connection, &admission)
                })
                .await?
            else {
                return Ok(Round::Done);
            };
            let largest = self.wallet.largest_outputs(inputs).await.ok();
            let budget = available.saturating_sub(parked);
            if sent == 0 {
                self.remember_liquidity_goal(
                    payable
                        .iter()
                        .map(|(_, address, amount)| (address.as_str(), *amount)),
                    inputs,
                    budget,
                    largest,
                    &admission.scope,
                );
            }
            let coverable = largest.unwrap_or(budget).min(budget);
            let mut items = fit(
                batch,
                coverable.saturating_sub(reserve),
                self.settings.minimum,
            );
            if let Some(largest) = largest
                && (sent == 0 || items.is_empty())
            {
                tracing::info!(
                    "the pool wallet has {} TRAI available; its {inputs} largest spendable outputs total {} TRAI",
                    format_trai(available),
                    format_trai(largest)
                );
            }
            if items.is_empty() {
                if largest.is_none() {
                    tracing::info!(
                        "the pool wallet has {} TRAI available; the largest spendable outputs could not be read",
                        format_trai(available)
                    );
                }
                return Ok(Round::Done);
            }
            let fee = match self.quote(&items, subtract).await {
                Some(fee) => fee,
                None => return Ok(Round::Done),
            };
            if self.settings.fee_max.is_some_and(|max| fee > max) {
                tracing::warn!(
                    "a payout would cost {} TRAI, above --payout-fee-max; trying again next round",
                    format_trai(fee)
                );
                return Ok(Round::Done);
            }
            admission.policy.maximum_fee = self.settings.fee_max.unwrap_or(if durable_deferral {
                fee.max(FEE_RESERVE)
            } else {
                fee
            });
            reserve = admission.policy.extra_fee();
            if !subtract {
                items = fit(
                    &items,
                    coverable.saturating_sub(reserve),
                    self.settings.minimum,
                );
                if items.is_empty() {
                    return Ok(Round::Done);
                }
            }
            if self
                .wallet
                .payment_scope(self.network, self.chain_id)
                .await?
                .0
                != admission.scope
            {
                return Ok(Round::Done);
            }
            // A retry reads the items back in this order and must repeat the same intent.
            items.sort_by(|a, b| b.2.cmp(&a.2).then(a.0.cmp(&b.0)));
            let recipients: Vec<(String, u64)> = items
                .iter()
                .map(|(_, address, amount)| (address.clone(), *amount))
                .collect();
            let miners: Vec<u32> = items.iter().map(|(miner, ..)| *miner).collect();
            let prefix = self.request_prefix.clone();
            let entries: Vec<(u32, u64)> = items
                .iter()
                .map(|(miner, _, amount)| (*miner, *amount))
                .collect();
            let (id, request_id) = self
                .writer
                .call(|done| Op::PayoutCreate {
                    request_prefix: prefix,
                    items: entries,
                    admission: Some(admission),
                    at: now_millis(),
                    done,
                })
                .await?;
            if self.send(id, &request_id, &recipients, &miners).await != Sending::Sent {
                // A payout deferred before submission stays prepared; the round goes on once it has gone out.
                let deferred = self
                    .reader
                    .read(move |connection| read::preflight_deferred(connection, id))
                    .await
                    .unwrap_or(false);
                return Ok(if deferred {
                    Round::Deferred
                } else {
                    Round::Done
                });
            }
            paid.extend(miners);
        }
        Ok(Round::Done)
    }

    fn remember_liquidity_goal<'a>(
        &self,
        mut payable: impl Iterator<Item = (&'a str, u64)>,
        inputs: usize,
        budget: u64,
        largest: Option<u64>,
        scope: &RequestScope,
    ) {
        let Some(largest) = largest else { return };
        let fee = if self.settings.fee_payer == FeePayer::Miners {
            0
        } else {
            self.settings.fee_max.unwrap_or(FEE_RESERVE)
        };
        let amount = payable.find_map(|(address, amount)| {
            let goal = amount.checked_add(fee)?;
            (goal > largest
                && goal <= budget
                && valid_payout_address(address, self.network, &self.pool_address))
            .then_some(goal)
        });
        if let Ok(mut review) = self.unresolved.lock() {
            review.liquidity_goal = amount.map(|amount| LiquidityGoal {
                amount,
                inputs,
                scope: scope.clone(),
            });
        }
    }

    async fn available_before_payout(&self) -> Result<u64, WalletError> {
        let delay = Duration::from_millis(2_500);
        for _ in 0..2 {
            match self.wallet.balance().await {
                Err(WalletError::PublicCoinIndexBehind) => sleep(delay).await,
                result => return result.map(|balance| balance.available),
            }
        }
        Ok(self.wallet.balance().await?.available)
    }

    /// Quote the fee before the daemon signs.
    async fn quote(&self, items: &[(u32, String, u64)], subtract: bool) -> Option<u64> {
        let recipients: Vec<(String, u64)> = items
            .iter()
            .map(|(_, address, amount)| (address.clone(), *amount))
            .collect();
        match self
            .wallet
            .quote_send_many(&recipients, &self.settings.fee, subtract)
            .await
        {
            Ok(fee) => Some(fee),
            Err(error) => {
                tracing::warn!("the wallet daemon cannot plan a payout yet: {error}");
                self.compound(false).await;
                None
            }
        }
    }

    /// Preserve the reservation and request ID after any send error.
    async fn send(
        &self,
        id: i64,
        request_id: &str,
        recipients: &[(String, u64)],
        miners: &[u32],
    ) -> Sending {
        let Some(total) = recipients
            .iter()
            .try_fold(0_u64, |sum, (_, amount)| sum.checked_add(*amount))
        else {
            tracing::warn!("payout {id} remains prepared: its amount total overflows");
            return Sending::Unknown;
        };
        if i64::try_from(total).is_err() {
            tracing::warn!(
                "payout {id} remains prepared: its amount total exceeds exact storage capacity"
            );
            return Sending::Unknown;
        }
        let policy = match self
            .reader
            .read(move |connection| read::payout_policy(connection, id))
            .await
        {
            Ok(policy) => policy,
            Err(error) => {
                tracing::warn!(
                    "payout {id} remains prepared: cannot read its payment policy: {error:#}"
                );
                return Sending::Unknown;
            }
        };
        let (scope, supports_deferral, supports_durable_deferral) = match self
            .wallet
            .payment_scope(self.network, self.chain_id)
            .await
        {
            Ok(binding) => binding,
            Err(error) => {
                tracing::warn!(
                    "payout {id} remains prepared: cannot bind this attempt to a durable daemon archive: {error}"
                );
                return Sending::Unknown;
            }
        };
        let recovery_only = match self
            .writer
            .call(|done| Op::PayoutAttempt {
                id,
                request_id: request_id.to_owned(),
                scope: scope.clone(),
                done,
            })
            .await
        {
            Ok(recovery_only) => recovery_only,
            Err(error) => {
                tracing::warn!("payout {id} remains prepared for review: {error:#}");
                return Sending::Unknown;
            }
        };
        let (fee, subtract, maximum_fee) = match policy.as_ref() {
            Some(policy) => (
                policy.fee.as_str(),
                policy.subtract_fee,
                Some(policy.maximum_fee),
            ),
            None => (
                self.settings.fee.as_str(),
                self.settings.fee_payer == FeePayer::Miners,
                self.settings.fee_max,
            ),
        };
        match self
            .wallet
            .send_many_bound(
                recipients,
                fee,
                request_id,
                subtract,
                &scope,
                recovery_only,
                if recovery_only {
                    supports_durable_deferral
                } else {
                    supports_deferral
                },
                maximum_fee,
            )
            .await
        {
            Ok(receipt) => {
                let valid_until = Some(receipt.valid_until);
                let fee_shares = if subtract {
                    fee_shares(receipt.fee, miners)
                } else {
                    Vec::new()
                };
                let recorded = self
                    .writer
                    .call(|done| Op::PayoutSent {
                        id,
                        transaction: receipt.transaction.clone(),
                        fee: receipt.fee,
                        valid_until,
                        fee_shares,
                        at: now_millis(),
                        done,
                    })
                    .await;
                if let Err(error) = recorded {
                    tracing::error!("payout {id} was sent but not recorded: {error:#}");
                    return Sending::Unknown;
                }
                if let Ok(mut seen) = self.unresolved.lock() {
                    seen.remove(&id);
                }
                tracing::info!(
                    "payout {id}: {} TRAI to {} miners, fee {} TRAI, transaction {}{}",
                    format_trai(total),
                    recipients.len(),
                    format_trai(receipt.fee),
                    &receipt.transaction[..receipt.transaction.len().min(16)],
                    if receipt.duplicate {
                        " (sent before)"
                    } else {
                        ""
                    }
                );
                Sending::Sent
            }
            Err(WalletError::PreflightDeferred { compound_needed }) => {
                let recorded = self
                    .writer
                    .call(|done| Op::PayoutPreflightDeferred {
                        id,
                        request_id: request_id.to_owned(),
                        scope,
                        done,
                    })
                    .await;
                if let Err(error) = recorded {
                    tracing::warn!(
                        "payout {id} stays reserved: cannot record preflight deferral: {error:#}"
                    );
                } else {
                    if compound_needed
                        && self.settings.compound_above > 0
                        && let Ok(mut review) = self.unresolved.lock()
                    {
                        review.compound_requested = true;
                    }
                    tracing::info!("payout {id} deferred before submission");
                }
                Sending::Unknown
            }
            Err(WalletError::NeverSigned(receipt)) => {
                let recorded = self
                    .writer
                    .call(|done| Op::PayoutNeverSigned {
                        id,
                        request_id: receipt.request_id().to_owned(),
                        scope: receipt.scope().clone(),
                        at: now_millis(),
                        done,
                    })
                    .await;
                if let Err(error) = recorded {
                    tracing::warn!(
                        "payout {id} remains reserved: budget outcome was not durably recorded: {error:#}"
                    );
                    return Sending::Unknown;
                }
                tracing::info!(
                    "payout {id}: {receipt}; its unpaid amount is available for a later round"
                );
                Sending::NeverSigned
            }
            Err(error) => {
                let state = if error.outcome_unknown() {
                    "may have been sent"
                } else {
                    "was not confirmed"
                };
                // Asked again every pass; warn once per payout.
                if self.unresolved.lock().is_ok_and(|mut seen| seen.insert(id)) {
                    tracing::warn!(
                        "payout {id} {state}; asking again under the same request id: {error}"
                    );
                } else {
                    tracing::debug!(
                        "payout {id} {state}; asking again under the same request id: {error}"
                    );
                }
                Sending::Unknown
            }
        }
    }

    async fn follow(&self, id: i64, transaction: &str, valid_until: Option<u64>) {
        let before = match self.node.settlement_head().await {
            Ok(head) if head.chain_id == self.chain_id.to_hex() => head,
            _ => return,
        };
        let observed = match self.node.payout_status(transaction).await {
            Ok(observed) => observed,
            Err(error) => {
                tracing::debug!("cannot ask the node about payout {id}: {error}");
                // A pruned node no longer knows old transactions; the daemon's closure still decides.
                if valid_until
                    .is_some_and(|until| before.height > until.saturating_add(VALIDITY_GRACE))
                {
                    self.expired(id, transaction).await;
                } else {
                    self.review(id, transaction);
                }
                return;
            }
        };
        let after = match self.node.settlement_head().await {
            Ok(head) if head.chain_id == before.chain_id => head,
            _ => return,
        };
        let terminal_height = observed
            .status
            .as_ref()
            .and_then(|status| status.finalized_cut.map(|cut| cut.height));
        if after.height < before.height
            || (after.height == before.height && after != before)
            || observed
                .authenticated_height
                .is_some_and(|height| height < before.height)
            || terminal_height.is_some_and(|height| {
                height == 0
                    || height > after.height
                    || observed
                        .authenticated_height
                        .is_some_and(|served| height > served)
            })
        {
            self.review(id, transaction);
            return;
        }
        match verdict(observed.status, after.height, valid_until) {
            Verdict::Paid(cut) => {
                tracing::info!("payout {id} finalized at cut {cut}");
                self.close(id, true, None).await;
            }
            Verdict::Failed(reason) => {
                tracing::warn!("payout {id} failed ({reason}); its amounts return to the balances");
                self.close(id, false, Some(reason)).await;
            }
            Verdict::Expired => self.expired(id, transaction).await,
            Verdict::Open => {}
        }
    }

    /// Past its validity only the daemon's sealed closure releases a sent payout.
    async fn expired(&self, id: i64, transaction: &str) {
        match self.closure(id).await {
            Ok(Some(closed)) if closed == transaction => {
                tracing::warn!(
                    "payout {id} expired unused (transaction {}); its amounts return to the balances",
                    &transaction[..transaction.len().min(16)]
                );
                self.close(id, false, Some("expired unused".into())).await;
            }
            Ok(_) => self.review(id, transaction),
            Err(error) => {
                tracing::debug!("cannot ask the wallet daemon how payout {id} closed: {error:#}");
                self.review(id, transaction);
            }
        }
    }

    /// The transaction the daemon sealed as expired unused under this payout's request.
    async fn closure(&self, id: i64) -> Result<Option<String>> {
        let (payout, policy, recorded) = self
            .reader
            .read(move |connection| {
                Ok((
                    read::open_payout(connection, id)?,
                    read::payout_policy(connection, id)?,
                    read::attempt_scope(connection, id)?,
                ))
            })
            .await?;
        let (Some(payout), Some(recorded)) = (payout, recorded) else {
            return Ok(None);
        };
        if payout.status != PayoutStatus::Sent {
            return Ok(None);
        }
        let (scope, ..) = self
            .wallet
            .payment_scope(self.network, self.chain_id)
            .await?;
        if scope != recorded {
            return Ok(None);
        }
        let (fee, subtract, maximum_fee) = match policy.as_ref() {
            Some(policy) => (
                policy.fee.as_str(),
                policy.subtract_fee,
                Some(policy.maximum_fee),
            ),
            None => (
                self.settings.fee.as_str(),
                self.settings.fee_payer == FeePayer::Miners,
                self.settings.fee_max,
            ),
        };
        let recipients: Vec<(String, u64)> = payout
            .items
            .iter()
            .map(|(_, address, amount)| (address.clone(), *amount))
            .collect();
        match self
            .wallet
            .closure(
                &recipients,
                fee,
                &payout.request_id,
                subtract,
                &scope,
                maximum_fee,
            )
            .await
        {
            Err(WalletError::ExpiredUnused(transaction)) => Ok(Some(transaction)),
            Ok(_) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Keep unresolved sent payouts reserved after unknown status or expiry.
    fn review(&self, id: i64, transaction: &str) {
        if self.unresolved.lock().is_ok_and(|mut seen| seen.insert(id)) {
            tracing::warn!(
                "payout {id} remains reserved for review: retain its original request ID and transaction {transaction}; an unknown or inconsistent status cannot authorize another payment"
            );
        }
    }

    async fn close(&self, id: i64, paid: bool, error: Option<String>) {
        let closed = self
            .writer
            .call(|done| Op::PayoutClosed {
                id,
                paid,
                error,
                at: now_millis(),
                done,
            })
            .await;
        if let Err(error) = closed {
            tracing::error!("cannot close payout {id}: {error:#}");
        } else if let Ok(mut seen) = self.unresolved.lock() {
            seen.remove(&id);
        }
    }

    /// Prioritize payout liquidity within the open compound limit.
    async fn compound(&self, quiet: bool) {
        // Around a round only the compounding a deferred payout asked the wallet for goes ahead.
        let asked = self
            .unresolved
            .lock()
            .is_ok_and(|review| review.compound_requested);
        if quiet && !asked {
            return;
        }
        let status = match self.wallet.status().await {
            Ok(status) => status,
            Err(error) => {
                tracing::debug!("cannot read the wallet status: {error}");
                return;
            }
        };
        let outputs = status.outputs;
        let open = status
            .pending_executable_compounds
            .or(status.pending_compounds)
            .unwrap_or(status.pending_sends);
        // A payout waiting for recovery stays reserved but must not stop compounding.
        match self.reader.read(read::has_sendable_prepared_payouts).await {
            Ok(true) => {
                // Prepared payouts take priority over background merges.
                let tracks_wave = status.compound_smallest_first;
                let free = if tracks_wave {
                    open < self.compounds_open_limit()
                        && !self.goal_wave_open().await.unwrap_or(true)
                } else {
                    open == 0
                };
                if free
                    && status.compound_for_payout
                    && status.compound_open_limit
                    && let Err(error) = self.compound_for_payout(tracks_wave).await
                {
                    tracing::debug!("cannot plan payout liquidity: {error:#}");
                }
                return;
            }
            Ok(false) => {}
            Err(error) => {
                tracing::debug!("cannot check payout priority: {error:#}");
                return;
            }
        }
        if quiet {
            return;
        }
        let crowded = outputs > self.settings.compound_above;
        let smallest_first = crowded && status.compound_smallest_first;
        let (requested, goal) = self
            .unresolved
            .lock()
            .map(|review| (review.compound_requested, review.liquidity_goal.clone()))
            .unwrap_or_default();
        if let Some(goal) = goal
            && self.settings.enabled
            && status.compound_for_payout
            && status.compound_open_limit
        {
            let scope = &goal.scope;
            let same_scope = status.durable_request_ids
                && status.network == self.network.name()
                && status.chain_id == scope.chain_id
                && status.account == Some(scope.account)
                && status.request_archive_id.as_deref() == Some(scope.archive_id.as_str());
            let tracks_wave = status.compound_smallest_first;
            let result = if same_scope {
                if (open > 0 && !tracks_wave) || open >= self.compounds_open_limit() {
                    return;
                }
                self.compound_toward(goal, tracks_wave).await
            } else {
                Ok(false)
            };
            if matches!(result, Ok(true)) {
                if smallest_first {
                    self.merge_smallest(outputs, open, &status).await;
                }
                return;
            }
            if let Ok(mut review) = self.unresolved.lock() {
                review.liquidity_goal = None;
                review.goal_wave.clear();
            }
            if let Err(error) = result {
                tracing::debug!("cannot prepare liquidity for the next payout: {error:#}");
                return;
            }
        }
        if (!crowded && !requested) || open >= self.settings.compound_open {
            return;
        }
        if smallest_first && !requested {
            self.merge_smallest(outputs, open, &status).await;
            return;
        }
        let limit = if status.compound_smallest_first {
            self.compounds_open_limit()
        } else {
            self.settings.compound_open
        };
        let max_open = status.compound_open_limit.then_some(limit);
        match self
            .wallet
            .compound(&self.settings.fee, max_open, None, false)
            .await
            .map(|compounded| compounded.sent)
        {
            Ok(sent) => {
                if requested
                    && sent > 0
                    && let Ok(mut review) = self.unresolved.lock()
                {
                    review.compound_requested = false;
                }
                if sent > 0 {
                    tracing::info!(
                        "compounding {outputs} wallet outputs in {sent} more transactions, {open} were open"
                    );
                }
            }
            Err(WalletError::Rpc { message, .. }) => {
                tracing::debug!("the wallet daemon did not compound: {message}");
            }
            Err(error) => tracing::debug!("cannot compound: {error}"),
        }
    }

    /// Merges small outputs while reserving one wave for payouts and the largest outputs for what miners are owed.
    async fn merge_smallest(&self, outputs: u64, open: u64, status: &Status) {
        let limit = self.compounds_open_limit();
        let limit = limit - GOAL_WAVE.min(limit / 2);
        if !status.compound_open_limit || open >= limit {
            return;
        }
        let room = match self.merge_room(outputs, status).await {
            Ok(room) => room,
            Err(error) => {
                tracing::debug!("cannot size the outputs kept for payouts: {error:#}");
                return;
            }
        };
        if room == 0 {
            return;
        }
        let limit = limit.min(open.saturating_add(room));
        match self
            .wallet
            .compound(&self.settings.fee, Some(limit), None, true)
            .await
            .map(|compounded| compounded.sent)
        {
            Ok(sent) if sent > 0 => tracing::info!(
                "merging the smallest of {outputs} wallet outputs in {sent} more transactions, {open} were open"
            ),
            Ok(_) => {}
            Err(WalletError::Rpc { message, .. }) => {
                tracing::debug!("the wallet daemon did not compound: {message}");
            }
            Err(error) => tracing::debug!("cannot compound: {error}"),
        }
    }

    /// Compound transactions smallest-first merging may still add without reaching the largest outputs, which stay
    /// for everything miners are owed (twice over, for what they earn until the next round) and for one payout each.
    async fn merge_room(&self, outputs: u64, status: &Status) -> Result<u64> {
        let inputs = self.input_limit().await? as u64;
        let owed = self.reader.read(read::payout_reserve).await?;
        let largest = self.wallet.largest_amounts(RESERVE_SCAN).await?;
        let keep = reserve_count(&largest, owed.saturating_mul(2), self.settings.batches);
        Ok(merge_room(
            outputs,
            status.pending_sends,
            inputs,
            keep as u64,
        ))
    }

    /// Inputs one transaction may spend, read from the node once; every round refreshes it.
    async fn input_limit(&self) -> Result<usize> {
        let known = self.inputs.load(Ordering::Relaxed);
        if known > 0 {
            return Ok(known);
        }
        let inputs = self
            .node
            .transaction_manifest()
            .await
            .context("cannot read the node's transaction limits")?
            .transaction_limits
            .max_inputs as usize;
        self.inputs.store(inputs, Ordering::Relaxed);
        Ok(inputs)
    }

    /// Prepares payout liquidity once this goal's pending wave settles.
    async fn compound_toward(&self, goal: LiquidityGoal, tracks_wave: bool) -> Result<bool> {
        if tracks_wave && self.goal_wave_open().await? {
            return Ok(true);
        }
        if self.wallet.largest_outputs(goal.inputs).await? >= goal.amount {
            return Ok(true);
        }
        let limit = if tracks_wave {
            self.compounds_open_limit()
        } else {
            self.settings.compound_open
        };
        let compounded = self
            .wallet
            .compound(&self.settings.fee, Some(limit), Some(goal.amount), false)
            .await?;
        if tracks_wave && let Ok(mut review) = self.unresolved.lock() {
            review.goal_wave = compounded.transactions.into_iter().collect();
        }
        let count = compounded.sent;
        if count > 0 {
            tracing::info!(
                "prepared {count} compounds toward {} TRAI of payout liquidity",
                format_trai(goal.amount)
            );
        }
        Ok(count > 0)
    }

    /// Whether the wallet daemon still waits for a transaction of the wave toward the goal.
    async fn goal_wave_open(&self) -> Result<bool> {
        let wave = self
            .unresolved
            .lock()
            .map(|review| review.goal_wave.clone())
            .unwrap_or_default();
        if wave.is_empty() {
            return Ok(false);
        }
        let pending = self.wallet.pending_transactions().await?;
        let open = wave
            .intersection(&pending)
            .cloned()
            .collect::<BTreeSet<_>>();
        let waiting = !open.is_empty();
        if let Ok(mut review) = self.unresolved.lock() {
            review.goal_wave = open;
        }
        Ok(waiting)
    }

    /// `--compound-open`, at most as many as leave the wallet's reserved inputs room for payouts.
    fn compounds_open_limit(&self) -> u64 {
        self.settings.compound_open.min(COMPOUNDS_BESIDE_PAYOUTS)
    }

    async fn compound_for_payout(&self, tracks_wave: bool) -> Result<()> {
        let requested = self
            .unresolved
            .lock()
            .is_ok_and(|review| review.compound_requested);
        if !requested {
            return Ok(());
        }
        let (scope, _, _) = self
            .wallet
            .payment_scope(self.network, self.chain_id)
            .await?;
        let Some((amount, stored_fee)) = self
            .reader
            .read(move |connection| read::oldest_deferred_amount(connection, &scope))
            .await?
        else {
            return Ok(());
        };
        let fee = stored_fee.unwrap_or_else(|| {
            if self.settings.fee_payer == FeePayer::Miners {
                0
            } else {
                self.settings.fee_max.unwrap_or(FEE_RESERVE)
            }
        });
        let goal = amount
            .checked_add(fee)
            .context("payout liquidity total overflows")?;
        let limit = if tracks_wave {
            self.compounds_open_limit()
        } else {
            self.settings.compound_open
        };
        let compounded = self
            .wallet
            .compound(&self.settings.fee, Some(limit), Some(goal), false)
            .await?;
        if tracks_wave && let Ok(mut review) = self.unresolved.lock() {
            review.goal_wave = compounded.transactions.into_iter().collect();
        }
        let count = compounded.sent;
        if count > 0 {
            tracing::info!(
                "prepared {count} compounds toward {} TRAI of payout liquidity",
                format_trai(goal)
            );
        }
        Ok(())
    }
}

/// Require a terminal record before settling a sent payout.
pub fn verdict(
    status: Option<TransactionStatus>,
    height: u64,
    valid_until: Option<u64>,
) -> Verdict {
    match status {
        Some(status) if status.lifecycle == "finalized" => status
            .finalized_cut
            .filter(|cut| cut.height > 0)
            .map_or(Verdict::Open, |cut| Verdict::Paid(cut.height)),
        Some(status) if status.failed_for_good() => {
            Verdict::Failed(status.failure.unwrap_or_else(|| "failed".into()))
        }
        Some(status) if status.lifecycle != "failed" => Verdict::Open,
        _ if valid_until.is_some_and(|until| height > until.saturating_add(VALIDITY_GRACE)) => {
            Verdict::Expired
        }
        _ => Verdict::Open,
    }
}

fn valid_payout_address(address: &str, network: Network, pool_address: &str) -> bool {
    address != pool_address && parse_address(address, network).is_ok()
}

pub fn payable_to(
    payable: Vec<(u32, String, u64)>,
    network: Network,
    pool_address: &str,
) -> (Vec<(u32, String, u64)>, Vec<String>) {
    let mut refused = Vec::new();
    let payable = payable
        .into_iter()
        .filter(|(_, address, _)| {
            let valid = valid_payout_address(address, network, pool_address);
            if !valid {
                refused.push(format!("{address:?}"));
            }
            valid
        })
        .collect();
    (payable, refused)
}

/// No compound starts within three minutes or a quarter interval of `round`.
pub fn quiet(now: Instant, round: Instant, interval: Duration) -> bool {
    let window = QUIET_BEFORE_ROUND.min(interval / 4);
    now + window >= round && now <= round + window
}

/// Quiet before the next round, and after a round a deferred payout stopped while it waits for that payout, as long
/// as the same window: `next_round` moves on when a round starts, so its own window no longer covers that round.
pub fn compound_quiet(
    now: Instant,
    next_round: Instant,
    deferred: Option<Instant>,
    interval: Duration,
) -> bool {
    quiet(now, next_round, interval) || deferred.is_some_and(|since| quiet(now, since, interval))
}

/// How many of the largest outputs (`largest`, largest first) merging leaves alone: enough to cover `reserve`, and
/// at least one for each payout of a round, since a payout's change is spendable only once it is final.
pub fn reserve_count(largest: &[u64], reserve: u64, payouts: usize) -> usize {
    let mut kept = 0_u64;
    let mut count = 0;
    for amount in largest {
        if kept >= reserve && count >= payouts {
            break;
        }
        kept = kept.saturating_add(*amount);
        count += 1;
    }
    count
}

/// Compound transactions smallest-first merging may add: the outputs beyond the `keep` largest, counting every input
/// a pending send may hold as taken, `inputs` to a transaction.
pub fn merge_room(outputs: u64, pending_sends: u64, inputs: u64, keep: u64) -> u64 {
    outputs
        .saturating_sub(pending_sends.saturating_mul(inputs))
        .saturating_sub(keep)
        / inputs.max(1)
}

/// Fill the batch in the order given, the longest waiting first, allowing a partial last payment.
pub fn fit(batch: &[(u32, String, u64)], room: u64, minimum: u64) -> Vec<(u32, String, u64)> {
    let mut left = room;
    let mut items = Vec::new();
    for (miner, address, unpaid) in batch {
        let amount = (*unpaid).min(left);
        if amount < minimum || amount == 0 {
            break;
        }
        left -= amount;
        items.push((*miner, address.clone(), amount));
    }
    items
}

/// Split a deducted fee equally and assign the remainder to the first recipients.
pub fn fee_shares(fee: u64, miners: &[u32]) -> Vec<(u32, u64)> {
    let count = miners.len() as u64;
    if count == 0 {
        return Vec::new();
    }
    let (share, mut remainder) = (fee / count, fee % count);
    miners
        .iter()
        .map(|miner| {
            let extra = u64::from(remainder > 0);
            remainder = remainder.saturating_sub(1);
            (*miner, share + extra)
        })
        .collect()
}

#[cfg(test)]
#[path = "tests/payouts.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/payout_uncertain.rs"]
mod uncertain_tests;
