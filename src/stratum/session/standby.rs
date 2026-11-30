use super::{
    AsyncRead, AsyncWrite, Hash384, Job, JobNotice, PendingWork, Result, ServerMessage, Session,
    TEMPLATE_LEASE, TokioInstant, WORK_WAIT, Work,
};
use std::{collections::BTreeSet, sync::Arc};

const MAX_TEMPLATES: usize = 256;

#[derive(Default)]
pub(super) struct Standby {
    pub(super) enabled: bool,
    armed: bool,
    pub(super) pending: Option<PendingWork>,
    pub(super) ready: Option<(Hash384, Job, JobNotice)>,
    anchor: Option<Hash384>,
    pub(super) issued: BTreeSet<Hash384>,
}

impl Standby {
    pub(super) fn discard(&mut self) {
        self.pending = None;
        self.ready = None;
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
}

impl<S> Session<'_, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub(super) fn request_standby(&mut self) {
        if !self.standby.armed
            || self.pending_work.is_some()
            || self.standby.pending.is_some()
            || self.standby.ready.is_some()
            || self.standby.issued.len() >= MAX_TEMPLATES
        {
            return;
        }
        let (Some(active), Some(_)) = (&self.work, self.current_job) else {
            return;
        };
        if active.template.registration_height != self.hub.registration_height() {
            return;
        }
        if let Some(answer) =
            self.hub
                .work
                .request_standby(active, self.spent_empty, self.standby.issued.clone())
        {
            self.standby.pending = Some((answer, TokioInstant::now() + WORK_WAIT));
        }
    }

    pub(super) async fn assign_standby(&mut self, work: Result<Arc<Work>, String>) -> Result<()> {
        self.standby.pending = None;
        let Some((replaces, job, notice)) = work.ok().and_then(|work| self.prepare_standby(&work))
        else {
            return Ok(());
        };
        self.standby.track(&job.work);
        self.standby.ready = Some((replaces, job, notice.clone()));
        self.send(ServerMessage::Standby {
            replaces: replaces.to_hex(),
            job: notice,
        })
        .await
    }

    pub(in crate::stratum) fn take_delivered_standby(
        &mut self,
        job_id: Hash384,
    ) -> Option<Arc<Work>> {
        if self.current_job != Some(job_id)
            || self.pending_work.is_some()
            || self.standby.ready.is_some()
        {
            return None;
        }
        let work = self.standby.take_delivered()?;
        self.standby_eligible(&work).then_some(work)
    }

    fn prepare_standby(&mut self, work: &Arc<Work>) -> Option<(Hash384, Job, JobNotice)> {
        let replaces = self.current_job?;
        let share_target = self.jobs.share_target(replaces)?;
        if !self.standby_eligible(work) {
            return None;
        }
        let (job, notice) = self.make_job(work, share_target);
        Some((replaces, job, notice))
    }

    fn standby_eligible(&self, work: &Work) -> bool {
        self.standby_usable(work) && !self.standby.issued.contains(&work.template.id)
    }

    fn standby_usable(&self, work: &Work) -> bool {
        work.template.transactions == 0
            && work.template.registration_height == self.hub.registration_height()
            && work.fetched.elapsed() < TEMPLATE_LEASE
            && self.spent_empty != Some(work.template.id)
            && self.work.as_ref().is_some_and(|active| {
                active.template.id != work.template.id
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
    ) -> Option<JobNotice> {
        if !self.standby.enabled {
            return None;
        }
        self.standby.armed = true;
        let active = self
            .work
            .as_ref()
            .filter(|work| work.template.id == template)?;
        self.standby.track(active);
        let (replaces, job, notice) = self
            .standby
            .ready
            .take()
            .or_else(|| self.prepare_standby(&delivered?))?;
        if replaces != block_job
            || Some(replaces) != self.current_job
            || !self.standby_usable(&job.work)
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
            .as_ref()
            .is_some_and(|(replaces, _, _)| *replaces == job_id)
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
        assert!(standby.ready.is_none());
    }
}
