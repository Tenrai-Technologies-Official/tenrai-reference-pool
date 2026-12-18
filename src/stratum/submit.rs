use super::{
    jobs::Job,
    protocol::{RejectReason, ServerMessage},
    session::{Receipt, Session, ShareReceipt},
};
use crate::{
    chain::{Hash384, domain_hash},
    db::{
        accepted::{
            AcceptanceError, AcceptedReceipt, AcceptedWork, FoundWork, ReplayReceipt,
            pending::{Refused, WorkLease},
        },
        now_millis,
    },
    pow::{
        target::meets,
        template::{HEADER_BYTES, preimage},
    },
    stats::WorkerKey,
};
use anyhow::{Result, bail};
use serde_json::Value;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::timeout,
};

const VERIFY_WAIT: Duration = Duration::from_secs(2);

pub(super) struct Accepted {
    pub(super) job: Job,
    pub(super) header: [u8; HEADER_BYTES],
    pub(super) block: bool,
    share: bool,
    pub(super) pending: Arc<WorkLease>,
}

impl<S> Session<'_, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub(super) async fn submit(&mut self, id: Value, job_id: &str, nonce: &str) -> Result<()> {
        self.prefer_ready_burst_replacement().await?;
        let (checked, retargeted) = self.check(job_id, nonce).await;
        self.finish_single_submit(id, job_id, nonce, checked, retargeted)
            .await
    }

    /// Queues an accepted share for its commit; the answer follows once it is durable.
    pub(super) async fn finish_single_submit(
        &mut self,
        id: Value,
        job_id: &str,
        nonce: &str,
        checked: Result<Accepted, RejectReason>,
        retargeted: bool,
    ) -> Result<()> {
        let Some(key) = self.miner.as_ref().map(|miner| miner.key.clone()) else {
            return Ok(());
        };
        let accepted = match checked {
            Ok(accepted) => accepted,
            Err(reason) => {
                return self
                    .refuse_share(&key, id, job_id, nonce, reason, retargeted)
                    .await;
            }
        };
        if accepted.block {
            if self.is_empty_burst_job(accepted.job.id) {
                self.trace_hand_over(false, 1);
                // A burst's second block follows its durable first one.
                self.settle().await?;
                return self.record_empty_burst(id, accepted, retargeted).await;
            }
            return self.record_block(id, key, accepted, retargeted).await;
        }
        self.refill_standby(&accepted.job, retargeted);
        let request = self.accepted_work(&accepted, &key);
        let Accepted {
            job,
            header,
            block,
            pending,
            ..
        } = accepted;
        let committing = match self.hub.writer.admit_claimed(request, pending) {
            Ok(committing) => committing,
            Err(AcceptanceError::Busy) => return self.refuse_busy(id, job.id, &header).await,
            Err(AcceptanceError::Unknown(error)) => {
                bail!("share outcome unknown; reconnect and retry the same proof: {error}")
            }
        };
        let share = ShareReceipt {
            id,
            key,
            job,
            block,
            retargeted,
            probes: false,
        };
        self.receipts
            .push_back(Receipt::Share(committing, Box::new(share)));
        Ok(())
    }

    /// Sends the next job immediately. The reply and block relay wait for the durable commit.
    async fn record_block(
        &mut self,
        id: Value,
        key: WorkerKey,
        accepted: Accepted,
        retargeted: bool,
    ) -> Result<()> {
        let early = !retargeted && self.hands_over_early(&accepted.job, accepted.job.id, 0);
        self.trace_hand_over(early, 1);
        let delivered = if early || retargeted {
            None
        } else {
            self.take_delivered_standby(accepted.job.id)
        };
        let request = self.accepted_work(&accepted, &key);
        let Accepted {
            job,
            header,
            block,
            pending,
            ..
        } = accepted;
        let committing = match self.hub.writer.admit_claimed(request, pending) {
            Ok(committing) => committing,
            Err(AcceptanceError::Busy) => return self.refuse_busy(id, job.id, &header).await,
            Err(AcceptanceError::Unknown(error)) => {
                bail!("share outcome unknown; reconnect and retry the same proof: {error}")
            }
        };
        let (notice, probes) = self.hand_over_early(&job, delivered, retargeted);
        let share = ShareReceipt {
            id,
            key,
            job,
            block,
            retargeted: false,
            probes,
        };
        self.receipts
            .push_back(Receipt::Share(committing, Box::new(share)));
        match notice {
            Some(notice) => self.send(ServerMessage::Notify(notice)).await,
            None => self.fill().await,
        }
    }

    async fn refuse_busy(
        &mut self,
        id: Value,
        job: Hash384,
        header: &[u8; HEADER_BYTES],
    ) -> Result<()> {
        self.settle().await?;
        let nonce = header[248..280].try_into().expect("fixed work header");
        self.jobs.release(job, nonce);
        self.send(ServerMessage::reject(id, RejectReason::RateLimited))
            .await?;
        self.reissue_after_standby_failure(job).await
    }

    async fn refuse_share(
        &mut self,
        key: &WorkerKey,
        id: Value,
        job_id: &str,
        nonce: &str,
        reason: RejectReason,
        retargeted: bool,
    ) -> Result<()> {
        self.settle().await?;
        // Look up receipts for previously seen nonces or jobs from another connection.
        if let (Some(job), Ok(bytes)) = (Hash384::from_hex(job_id), hex::decode(nonce))
            && let Ok(nonce) = <[u8; 32]>::try_from(bytes.as_slice())
            && match reason {
                RejectReason::StaleJob => self.jobs.may_be_credited(job, nonce),
                RejectReason::Duplicate | RejectReason::Malformed => true,
                _ => false,
            }
        {
            match self
                .hub
                .writer
                .replay_work(job, nonce, key.address.clone())
                .await
            {
                Ok(ReplayReceipt::Committed(_)) => {
                    return self.send(ServerMessage::reply(id, Value::Bool(true))).await;
                }
                Ok(ReplayReceipt::Absent) => {}
                Ok(ReplayReceipt::UnknownPending) => {
                    bail!("the original proof is still physically pending; share outcome unknown")
                }
                Err(error) => {
                    bail!("receipt lookup unavailable; share outcome unknown: {error:#}")
                }
            }
        }
        self.respond_rejected(key, id, job_id, reason).await?;
        if let Some(job_id) = Hash384::from_hex(job_id) {
            self.reissue_after_standby_failure(job_id).await?;
        }
        if retargeted {
            self.reissue().await?;
        }
        Ok(())
    }

    /// Answers a share once its commit succeeded; a block's successor went out before it.
    pub(super) async fn finish_share(
        &mut self,
        share: ShareReceipt,
        receipt: AcceptedReceipt,
    ) -> Result<()> {
        let ShareReceipt {
            id,
            job,
            block,
            retargeted,
            probes,
            ..
        } = share;
        self.note_receipt(&receipt);
        self.hub.stats.protocol_share(self.protocol, None);
        self.send(ServerMessage::reply(id, Value::Bool(true)))
            .await?;
        if block {
            // Only a durable win leases a transaction successor.
            if receipt.fresh && probes {
                self.arm_transaction_standby();
            }
            return Ok(());
        }
        if receipt.fresh && !retargeted {
            self.arm_standby(&job);
        }
        if retargeted {
            self.reissue().await?;
        }
        Ok(())
    }

    pub(super) async fn respond_rejected(
        &mut self,
        key: &WorkerKey,
        id: Value,
        job_id: &str,
        reason: RejectReason,
    ) -> Result<()> {
        let stale = reason == RejectReason::StaleJob;
        let detail = stale.then(|| {
            Hash384::from_hex(job_id).map_or("invalid_job_id", |id| self.jobs.stale_reason(id))
        });
        self.hub
            .stats
            .rejected(Some(key), self.mode, reason.name(), detail);
        self.hub.stats.protocol_share(self.protocol, Some(stale));
        tracing::debug!(
            "share from {}.{} rejected: {}",
            key.address,
            key.name,
            reason.message()
        );
        let judged = !matches!(reason, RejectReason::StaleJob | RejectReason::RateLimited);
        if judged
            && self.hub.admission.bans_enabled()
            && self.judge.record(false)
            && self.hub.admission.ban(self.peer.ip())
        {
            self.send(ServerMessage::reject(id, RejectReason::Banned))
                .await?;
            bail!("banned for invalid shares");
        }
        self.send(ServerMessage::reject(id, reason)).await
    }

    pub(super) fn note_receipt(&mut self, receipt: &AcceptedReceipt) {
        // A duplicate proof stays assigned to its original receipt.
        if receipt.fresh
            && let Some(miner) = &mut self.miner
        {
            miner.ids = Some((receipt.miner, receipt.worker));
        }
    }

    pub(super) fn accepted_work(&self, accepted: &Accepted, key: &WorkerKey) -> AcceptedWork {
        let template = &accepted.job.work.template;
        let found = accepted.block.then(|| FoundWork {
            header: accepted.header,
            body_hex: template.body_hex.clone(),
            height: template.height(),
            window_end: template.registration_window_end,
            network_difficulty: template.network_difficulty(),
            window_work: self
                .hub
                .config
                .pplns
                .window_work(template.network_difficulty()),
            fee_bps: self.hub.config.fees.bps(key.mode),
        });
        // Above-network jobs submit every block hit. Weight those hits at the block rate.
        let weight = found.as_ref().map_or(accepted.job.weight, |block| {
            block
                .network_difficulty
                .min(u128::from(accepted.job.weight)) as u64
        });
        AcceptedWork {
            fingerprint: domain_hash(b"TRAI_POOL_ACCEPTED_WORK_V1", &[&accepted.header]),
            header: accepted.header,
            job_id: accepted.job.id,
            window_end: template.registration_window_end,
            key: key.clone(),
            time: now_millis(),
            weight,
            lookback_millis: u64::try_from(self.hub.config.pplns.lookback.as_millis())
                .unwrap_or(u64::MAX),
            source: None,
            found,
        }
    }

    pub(super) async fn check(
        &mut self,
        job_id: &str,
        nonce: &str,
    ) -> (Result<Accepted, RejectReason>, bool) {
        let Some(nonce) = parse_nonce(nonce, &self.prefix) else {
            return (Err(RejectReason::Malformed), false);
        };
        let Some(job_id) = Hash384::from_hex(job_id) else {
            return (Err(RejectReason::StaleJob), false);
        };
        let pending = match self.hub.writer.claim_work(job_id, nonce) {
            Ok(pending) => pending,
            Err(Refused::Busy) => return (Err(RejectReason::RateLimited), false),
            Err(Refused::Pending) => return (Err(RejectReason::Duplicate), false),
        };
        let job = match self
            .jobs
            .claim(job_id, nonce, self.hub.registration_height())
        {
            Ok(job) => job,
            Err(reason) => return (Err(reason), false),
        };
        self.check_claimed(job, nonce, pending).await
    }

    pub(super) async fn check_prepared(
        &mut self,
        job: Job,
        nonce: &str,
    ) -> (Result<Accepted, RejectReason>, bool) {
        let Some(nonce) = parse_nonce(nonce, &self.prefix) else {
            return (Err(RejectReason::Malformed), false);
        };
        let pending = match self.hub.writer.claim_work(job.id, nonce) {
            Ok(pending) => pending,
            Err(Refused::Busy) => return (Err(RejectReason::RateLimited), false),
            Err(Refused::Pending) => return (Err(RejectReason::Duplicate), false),
        };
        self.jobs.took(job.id, nonce);
        self.check_claimed(job, nonce, pending).await
    }

    async fn check_claimed(
        &mut self,
        job: Job,
        nonce: [u8; 32],
        pending: Arc<WorkLease>,
    ) -> (Result<Accepted, RejectReason>, bool) {
        let job_id = job.id;
        let weight = job.weight;
        let submitted_at = Instant::now();
        let verified = self.verify(job, nonce, pending).await;
        let retargeted = if verified.as_ref().is_ok_and(|accepted| !accepted.share) {
            false
        } else {
            self.vardiff.record(submitted_at, weight)
        };
        if verified.is_ok() {
            self.pace.record(submitted_at, weight);
        }
        match &verified {
            Ok(_) if self.hub.admission.bans_enabled() => {
                self.judge.record(true);
            }
            Err(RejectReason::RateLimited) => self.jobs.release(job_id, nonce),
            _ => {}
        }
        (verified, retargeted)
    }

    /// Verify on worker threads and refund budget for valid shares.
    async fn verify(
        &mut self,
        job: Job,
        nonce: [u8; 32],
        pending: Arc<WorkLease>,
    ) -> Result<Accepted, RejectReason> {
        let shared = !self.proven;
        if !self.take_budget(shared) {
            return Err(RejectReason::RateLimited);
        }
        let permit = match timeout(VERIFY_WAIT, Arc::clone(&self.hub.verify).acquire_owned()).await
        {
            Ok(Ok(permit)) => permit,
            _ => {
                self.refund_budget(shared);
                return Err(RejectReason::RateLimited);
            }
        };
        let physical_pending = Arc::clone(&pending);
        let owner = self
            .hub
            .writer
            .process_lease()
            .map_err(|_| RejectReason::RateLimited)?;
        let evaluated = tokio::task::spawn_blocking(move || {
            let _pending = physical_pending;
            let _permit = permit;
            let header = job.work.template.header(&job.extranonce, &nonce);
            let started = Instant::now();
            let value = job.work.hasher.evaluate(&preimage(&header));
            (job, header, value, started.elapsed(), owner)
        })
        .await;
        self.proven = false;
        let Ok((job, header, Some(value), took, _physical_owner)) = evaluated else {
            return Err(RejectReason::Malformed);
        };
        self.hub.budget.checked(took);
        let share = meets(&value, &job.share_target);
        let block = meets(&value, &job.work.template.target);
        if !share && !block {
            return Err(RejectReason::LowDifficulty);
        }
        self.refund_budget(shared);
        if self.hub.registration_height() > job.work.template.registration_window_end {
            return Err(RejectReason::StaleJob);
        }
        self.proven = true;
        Ok(Accepted {
            job,
            header,
            block,
            share,
            pending,
        })
    }

    /// Apply the shared budget until the session proves valid work.
    fn take_budget(&mut self, shared: bool) -> bool {
        let ip = self.peer.ip();
        if !self.shares.allow() {
            return false;
        }
        if !shared {
            return true;
        }
        if !self.hub.admission.take_verification(ip) {
            self.shares.refund();
            return false;
        }
        if !self.hub.budget.take() {
            self.shares.refund();
            self.hub.admission.refund_verification(ip);
            return false;
        }
        true
    }

    fn refund_budget(&mut self, shared: bool) {
        self.shares.refund();
        if shared {
            self.hub.admission.refund_verification(self.peer.ip());
            self.hub.budget.refund();
        }
    }
}

/// Decode a 32-byte nonce ending in the session prefix.
fn parse_nonce(text: &str, prefix: &[u8]) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let nonce: [u8; 32] = hex::decode(text).ok()?.try_into().ok()?;
    nonce.ends_with(prefix).then_some(nonce)
}
