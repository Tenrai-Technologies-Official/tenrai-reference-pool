use super::{
    AsyncRead, AsyncWrite, Hash384, Job, JobNotice, MAX_STANDBY_WINDOW, Mode, PendingWork, Result,
    ServerMessage, Session, TEMPLATE_LEASE, TokioInstant, WORK_WAIT, Wire, Work, next_work,
    target_for,
};
use crate::{db::accepted::AcceptanceError, work::FillerUpdates};
use std::{
    collections::{BTreeSet, VecDeque},
    future::{Future, pending},
    sync::Arc,
};

mod batch;

const MAX_TEMPLATES: usize = 256;

#[derive(Default)]
pub(super) struct Standby {
    window: usize,
    batch: bool,
    armed: bool,
    transaction_candidate: bool,
    pub(super) pending: Option<PendingWork>,
    ready: VecDeque<PreparedJob>,
    anchor: Option<Hash384>,
    pub(super) issued: BTreeSet<Hash384>,
}

pub(in crate::stratum) enum BurstStandby {
    Ready(Arc<Work>),
    PendingReplacement,
}

struct PreparedJob {
    replaces: Hash384,
    job: Job,
    notice: JobNotice,
}

impl Standby {
    pub(super) fn enable(&mut self, width: u64, batch: bool) -> bool {
        if !(1..=MAX_STANDBY_WINDOW).contains(&width) || (batch && width < 2) {
            return false;
        }
        let width = width as usize;
        if self.window != 0 && (self.window != width || self.batch != batch) {
            return false;
        }
        self.window = width;
        self.batch = batch;
        true
    }

    pub(super) const fn batches(&self) -> bool {
        self.batch
    }

    pub(super) fn has_prepared(&self) -> bool {
        !self.ready.is_empty()
    }

    pub(super) fn discard(&mut self) {
        self.pending = None;
        self.ready.clear();
        self.transaction_candidate = false;
    }

    fn take_delivered(&mut self) -> Option<Arc<Work>> {
        let (answer, deadline) = self.pending.as_mut()?;
        if TokioInstant::now() >= *deadline {
            return None;
        }
        let work = answer.try_recv().ok()?;
        self.pending = None;
        work.ok()
    }

    pub(super) fn track(&mut self, work: &Work) {
        if !self.armed {
            return;
        }
        if self.anchor != Some(work.template.work_ref) {
            self.anchor = Some(work.template.work_ref);
            self.issued.clear();
        }
        if self.issued.len() < MAX_TEMPLATES {
            self.issued.insert(work.template.id);
        }
    }

    fn arm(&mut self, work: &Work) {
        self.armed = true;
        self.track(work);
    }
}

impl<S> Session<'_, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub(super) fn request_standby(&mut self) {
        if self.empty_burst.is_some()
            || !self.standby.armed
            || self.pending_work.is_some()
            || self.standby.pending.is_some()
            || self.standby.ready.len() >= self.standby.window
            || self.standby.issued.len() >= MAX_TEMPLATES
            // A batching miner gets transaction successors up to its window, so it keeps
            // mining while each block waits for its durable commit.
            || self.standby.ready.back().is_some_and(|tail| {
                tail.job.work.template.transactions > 0
                    && (!self.standby.batches()
                        || self
                            .work
                            .as_ref()
                            .is_none_or(|active| active.template.transactions == 0))
            })
        {
            return;
        }
        let Some((_, tail, _)) = self.standby_parent() else {
            return;
        };
        if tail.template.registration_height != self.hub.registration_height() {
            return;
        }
        let probe_transactions = self.standby.transaction_candidate
            && self.standby.ready.len() >= 2
            && self
                .work
                .as_ref()
                .is_some_and(|work| work.template.transactions == 0);
        let with_transactions = self.transaction_standby_enabled()
            && (tail.template.transactions > 0 || probe_transactions);
        if let Some(answer) = self.hub.work.request_standby(
            tail,
            self.spent_empty,
            self.standby.issued.clone(),
            with_transactions,
        ) {
            self.standby.transaction_candidate &= !with_transactions;
            self.standby.pending = Some((answer, TokioInstant::now() + WORK_WAIT));
        }
    }

    pub(in crate::stratum) fn arm_transaction_standby(&mut self) {
        if self.transaction_standby_enabled() {
            self.standby.transaction_candidate = true;
        }
    }

    pub(in crate::stratum) fn arm_standby(&mut self, job: &Job) {
        if self.standby.window > 0
            && !self.standby.armed
            && self.current_job == Some(job.id)
            && job.work.template.registration_height == self.hub.registration_height()
        {
            self.standby.arm(&job.work);
            self.request_standby();
        }
    }

    fn transaction_standby_enabled(&self) -> bool {
        self.standby.window >= 3
            && self.mode == Mode::Pplns
            && matches!(&self.wire, Wire::V1(_) | Wire::V2(_))
    }

    pub(in crate::stratum) fn refill_while_recording(
        &mut self,
        job: &Job,
        block: bool,
        retargeted: bool,
    ) -> (bool, bool) {
        if self.standby.window <= 1
            || retargeted
            || self.current_job != Some(job.id)
            || job.work.template.registration_height != self.hub.registration_height()
        {
            return (false, false);
        }
        let armed_for_block = block && !self.standby.armed;
        if armed_for_block {
            self.arm_standby(job);
        } else {
            self.request_standby();
        }
        (self.standby.pending.is_some(), armed_for_block)
    }

    pub(in crate::stratum) fn filler_while_recording(
        &self,
        job: &Job,
        block: bool,
        retargeted: bool,
    ) -> Option<FillerUpdates> {
        (block
            && !retargeted
            && self.current_job == Some(job.id)
            && (job.work.template.transactions == 0 || self.transaction_standby_enabled())
            && (self.is_empty_burst_job(job.id)
                || (self.standby.batches() && self.pending_work.is_none())))
        .then(|| self.hub.work.filler_updates())
    }

    pub(in crate::stratum) async fn record_with_standby<T>(
        &mut self,
        recorded: impl Future<Output = Result<T, AcceptanceError>>,
        mut updates: Option<FillerUpdates>,
        burst: Option<BurstStandby>,
    ) -> Result<Result<T, AcceptanceError>> {
        tokio::pin!(recorded);
        let mut poll_replacement = matches!(burst, Some(BurstStandby::PendingReplacement));
        let mut ready = match burst {
            Some(BurstStandby::Ready(work)) => Some(work),
            _ => None,
        };
        let mut switched = false;
        let receipt = loop {
            let sent = tokio::select! {
                biased;
                receipt = &mut recorded => break receipt,
                Some(work) = async { ready.take() }, if ready.is_some() => {
                    self.assign_standby(Ok(work)).await
                }
                work = next_work(&mut self.pending_work), if poll_replacement && !switched => {
                    poll_replacement = false;
                    self.offer_late_burst_replacement(work).await
                }
                work = next_work(&mut self.standby.pending), if self.standby.pending.is_some() => {
                    self.assign_standby(work).await
                }
                changed = filler_changed(&mut updates), if updates.is_some() => {
                    if !changed {
                        updates = None;
                        continue;
                    }
                    let Some(filler) = self.next_cut_filler() else {
                        continue;
                    };
                    updates = None;
                    switched = true;
                    let sent = self.issue(&filler, false).await;
                    self.work_since = filler.fetched;
                    self.work = Some(filler);
                    sent
                }
            };
            if let Err(error) = sent {
                // Resolve the writer's physical outcome even if the socket closes.
                let _ = recorded.await;
                return Err(error);
            }
        };
        if switched && receipt.is_ok() {
            self.request_standby();
        }
        Ok(receipt)
    }

    async fn offer_late_burst_replacement(
        &mut self,
        work: Result<Arc<Work>, String>,
    ) -> Result<()> {
        let (_, deadline) = self
            .pending_work
            .take()
            .expect("polled a replacement request");
        if work.as_ref().is_ok_and(|work| {
            self.is_current_idle_work(work)
                && self.standby.issued.len() < MAX_TEMPLATES
                && !self.standby.has_prepared()
                && self.standby_eligible(work)
                && self
                    .work
                    .as_ref()
                    .is_some_and(|active| work.fetched > active.fetched)
        }) {
            return self.assign_standby(work).await;
        }
        // The ordinary work handler still owns newer cuts, leased work and fetch errors.
        let (reply, answer) = tokio::sync::oneshot::channel();
        let _ = reply.send(work);
        self.pending_work = Some((answer, deadline));
        Ok(())
    }

    fn next_cut_filler(&self) -> Option<Arc<Work>> {
        let active = self.work.as_ref()?;
        let filler = self.hub.work.filler()?;
        (filler.template.transactions == 0
            && filler.template.registration_height > active.template.registration_height
            && filler.template.registration_height == self.hub.registration_height()
            && filler.fetched.elapsed() < TEMPLATE_LEASE
            && filler.template.id != active.template.id
            && self.spent_empty != Some(filler.template.id)
            && !self.standby.issued.contains(&filler.template.id))
        .then_some(filler)
    }

    pub(super) async fn assign_standby(&mut self, work: Result<Arc<Work>, String>) -> Result<()> {
        self.standby.pending = None;
        let burst = self.empty_burst.is_some();
        if burst && self.standby.issued.len() >= MAX_TEMPLATES {
            return Ok(());
        }
        let Some(prepared) = work.ok().and_then(|work| self.prepare_standby(&work)) else {
            return Ok(());
        };
        if burst
            && !self.standby.armed
            && let Some(active) = self.work.as_ref()
        {
            self.standby.arm(active);
        }
        self.standby.track(&prepared.job.work);
        let offer = ServerMessage::Standby {
            replaces: prepared.replaces.to_hex(),
            job: prepared.notice.clone(),
            batchable: self.standby.batch && !burst,
        };
        self.standby.ready.push_back(prepared);
        self.send(offer).await?;
        if !burst {
            self.request_standby();
        }
        Ok(())
    }

    pub(in crate::stratum) fn take_delivered_standby(
        &mut self,
        job_id: Hash384,
    ) -> Option<Arc<Work>> {
        if self.current_job != Some(job_id)
            || self.pending_work.is_some()
            || self.standby.has_prepared()
        {
            return None;
        }
        let work = self.standby.take_delivered()?;
        self.standby_eligible(&work).then_some(work)
    }

    fn standby_parent(&self) -> Option<(Hash384, &Work, [u8; 32])> {
        if let Some(tail) = self.standby.ready.back() {
            return Some((tail.job.id, &tail.job.work, tail.job.share_target));
        }
        let replaces = self.current_job?;
        Some((
            replaces,
            self.work.as_deref()?,
            self.jobs.share_target(replaces)?,
        ))
    }

    fn prepare_standby(&mut self, work: &Arc<Work>) -> Option<PreparedJob> {
        let (replaces, tail, share_target) = self.standby_parent()?;
        if work.fetched <= tail.fetched || !self.standby_eligible(work) {
            return None;
        }
        let (job, notice) = self.make_job(work, share_target);
        Some(PreparedJob {
            replaces,
            job,
            notice,
        })
    }

    fn standby_eligible(&self, work: &Work) -> bool {
        self.standby_usable(work) && !self.standby.issued.contains(&work.template.id)
    }

    fn standby_usable(&self, work: &Work) -> bool {
        (work.template.transactions == 0 || self.transaction_standby_enabled())
            && work.template.registration_height == self.hub.registration_height()
            && work.fetched.elapsed() < TEMPLATE_LEASE
            && self.spent_empty != Some(work.template.id)
            && self.work.as_ref().is_some_and(|active| {
                active.template.id != work.template.id
                    && active.template.registration_height == work.template.registration_height
                    && active.template.work_ref == work.template.work_ref
                    && active.template.epoch == work.template.epoch
                    && active.template.target == work.template.target
            })
    }

    pub(in crate::stratum) fn promote_standby(
        &mut self,
        template: Hash384,
        block_job: Hash384,
        delivered: Option<Arc<Work>>,
        already_committed: bool,
    ) -> Option<JobNotice> {
        if self.standby.window == 0 {
            return None;
        }
        self.standby.armed = true;
        let active = self
            .work
            .as_ref()
            .filter(|work| work.template.id == template)?;
        self.standby.track(active);
        let PreparedJob {
            replaces,
            job,
            notice,
        } = self
            .standby
            .ready
            .pop_front()
            .or_else(|| self.prepare_standby(&delivered?))?;
        if replaces != block_job
            || Some(replaces) != self.current_job
            || !self.standby_usable(&job.work)
            || !already_committed
                && self.standby.window > 1
                && job.share_target
                    != target_for(u128::from(self.vardiff.difficulty()))
                        .max(job.work.template.target)
        {
            return None;
        }
        self.standby.track(&job.work);
        self.jobs.retire_template(template);
        self.work_since = job.work.fetched;
        self.work = Some(Arc::clone(&job.work));
        self.activate(job);
        self.request_standby();
        Some(notice)
    }

    pub(in crate::stratum) async fn reissue_after_standby_failure(
        &mut self,
        job_id: Hash384,
    ) -> Result<()> {
        if self
            .standby
            .ready
            .front()
            .is_some_and(|prepared| prepared.replaces == job_id)
        {
            self.reissue().await?;
        }
        Ok(())
    }
}

async fn filler_changed(updates: &mut Option<FillerUpdates>) -> bool {
    match updates {
        Some(updates) => updates.changed().await.is_ok(),
        None => pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::work;
    use tokio::sync::oneshot;

    #[test]
    fn work_delivered_during_verification_can_be_taken_without_waiting() {
        let (sender, receiver) = oneshot::channel();
        let mut standby = Standby {
            pending: Some((receiver, TokioInstant::now() + WORK_WAIT)),
            ..Standby::default()
        };
        assert!(standby.take_delivered().is_none());
        let next = work([0xff; 32], 6);
        assert!(sender.send(Ok(Arc::clone(&next))).is_ok());
        let delivered = standby.take_delivered().unwrap();
        assert!(Arc::ptr_eq(&delivered, &next));
        assert!(standby.pending.is_none());
        assert!(!standby.has_prepared());
    }
}
