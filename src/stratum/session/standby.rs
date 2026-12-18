use super::{
    AsyncRead, AsyncWrite, Hash384, Job, JobBook, JobNotice, MAX_STANDBY_WINDOW, PendingWork,
    Result, ServerMessage, Session, TEMPLATE_LEASE, TokioInstant, WORK_WAIT, Wire, Work,
};
use crate::work::FillerUpdates;
use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
    time::Instant,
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

    /// Preserve the winner's priority while transactions are waiting.
    pub(super) fn discard(&mut self, jobs: &mut JobBook, backlog: bool) {
        self.pending = None;
        for prepared in self.ready.drain(..) {
            jobs.note_removal(prepared.job.id, "standby_discarded");
        }
        self.transaction_candidate &= backlog;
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
        // Prioritize transaction work during a backlog. Otherwise buffer up to two empty jobs.
        let probe_transactions = self.standby.transaction_candidate
            && (self.hub.work.backlog()
                || self.standby.ready.len() >= self.standby.window.saturating_sub(1).min(2))
            && self
                .work
                .as_ref()
                .is_some_and(|work| work.template.transactions == 0);
        let with_transactions = self.transaction_standby_enabled()
            && (tail.template.transactions > 0 || probe_transactions)
            && self.reaches_successor(tail);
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

    /// A leased successor pays off only if the miner finds a block before it and one on it
    /// while the lease runs; otherwise the lease is better spent on another session's job.
    fn reaches_successor(&self, tail: &Work) -> bool {
        let position = self.standby.ready.len() + 1;
        let network = tail.template.network_difficulty();
        self.pace
            .expected_blocks(Instant::now(), TEMPLATE_LEASE, network)
            >= (position + 1) as f64
    }

    /// Lease transaction work for native miners. Browser sessions keep empty successors.
    fn transaction_standby_enabled(&self) -> bool {
        self.standby.window >= 1 && matches!(&self.wire, Wire::V1(_) | Wire::V2(_))
    }

    /// A share on the current job keeps a wide standby window filled.
    pub(in crate::stratum) fn refill_standby(&mut self, job: &Job, retargeted: bool) {
        if self.standby.window > 1
            && !retargeted
            && self.current_job == Some(job.id)
            && job.work.template.registration_height == self.hub.registration_height()
        {
            self.request_standby();
        }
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

    pub(super) async fn offer_late_burst_replacement(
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

    pub(super) fn next_cut_filler(&self) -> Option<Arc<Work>> {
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

    /// Checks that the current job or batch has a usable successor before committing.
    pub(in crate::stratum) fn hands_over_early(
        &self,
        first: &Job,
        last: Hash384,
        ahead: usize,
    ) -> bool {
        self.recording.is_none()
            && self.empty_burst.is_none()
            && self.current_job == Some(first.id)
            && self
                .work
                .as_ref()
                .is_some_and(|work| work.template.id == first.work.template.id)
            && self.standby.window > 0
            && self.standby.ready.get(ahead).is_some_and(|next| {
                next.replaces == last
                    && self.standby_usable(&next.job.work)
                    && next.job.share_target
                        == self.vardiff.share_target(next.job.work.template.target)
            })
    }

    /// Logs whether the prepared successor can take over immediately.
    pub(in crate::stratum) fn trace_hand_over(&self, early: bool, blocks: usize) {
        tracing::debug!(
            target: "tenrai_pool::job_timing",
            early,
            blocks,
            prepared = self.standby.ready.len(),
            recording = self.recording.is_some(),
            receipts = self.receipts.len(),
            "pool block hand-over"
        );
    }

    /// Advances the job and reports whether the commit can arm a transaction probe.
    pub(in crate::stratum) fn hand_over_early(
        &mut self,
        job: &Job,
        delivered: Option<Arc<Work>>,
        retargeted: bool,
    ) -> (Option<JobNotice>, bool) {
        let armed = self.standby.armed;
        let template = &job.work.template;
        if template.transactions == 0 {
            self.spent_empty = Some(template.id);
        }
        // A new share target makes the prepared successors' targets stale.
        let notice = if retargeted {
            None
        } else {
            self.promote_standby(template.id, job.id, delivered, false)
        };
        if notice.is_none() {
            self.retire(template.id);
        }
        let probes = armed && notice.is_some();
        (notice, probes)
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
        let offered = !self.standby.ready.is_empty();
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
                && job.share_target != self.vardiff.share_target(job.work.template.target)
        {
            if offered {
                self.jobs.note_removal(job.id, "standby_discarded");
            }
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
