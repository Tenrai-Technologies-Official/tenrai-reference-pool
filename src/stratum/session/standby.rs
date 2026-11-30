use super::{
    AsyncRead, AsyncWrite, Hash384, Job, PendingWork, Result, ServerMessage, Session,
    TEMPLATE_LEASE, TokioInstant, WORK_WAIT, Work,
};
use std::{collections::BTreeSet, sync::Arc};

const MAX_TEMPLATES: usize = 256;

#[derive(Default)]
pub(super) struct Standby {
    pub(super) enabled: bool,
    armed: bool,
    pub(super) pending: Option<PendingWork>,
    pub(super) ready: Option<(Hash384, Job)>,
    anchor: Option<Hash384>,
    pub(super) issued: BTreeSet<Hash384>,
}

impl Standby {
    pub(super) fn discard(&mut self) {
        self.pending = None;
        self.ready = None;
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
        let (Ok(work), Some(replaces)) = (work, self.current_job) else {
            return Ok(());
        };
        let Some(share_target) = self.jobs.share_target(replaces) else {
            return Ok(());
        };
        if !self.standby_usable(&work) || self.standby.issued.contains(&work.template.id) {
            return Ok(());
        }
        let (job, notice) = self.make_job(&work, share_target);
        self.standby.track(&work);
        self.standby.ready = Some((replaces, job));
        self.send(ServerMessage::Standby {
            replaces: replaces.to_hex(),
            job: notice,
        })
        .await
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
    ) -> bool {
        if !self.standby.enabled {
            return false;
        }
        self.standby.armed = true;
        let Some(active) = self
            .work
            .as_ref()
            .filter(|work| work.template.id == template)
        else {
            return false;
        };
        self.standby.track(active);
        let Some((replaces, job)) = self.standby.ready.take() else {
            return false;
        };
        if replaces != block_job
            || Some(replaces) != self.current_job
            || !self.standby_usable(&job.work)
        {
            return false;
        }
        self.jobs.retire_template(template);
        self.work_since = job.work.fetched;
        self.work = Some(Arc::clone(&job.work));
        self.activate(job);
        self.request_standby();
        true
    }

    pub(in crate::stratum) async fn reissue_after_standby_failure(
        &mut self,
        job_id: Hash384,
    ) -> Result<()> {
        if self
            .standby
            .ready
            .as_ref()
            .is_some_and(|(replaces, _)| *replaces == job_id)
        {
            self.reissue().await?;
        }
        Ok(())
    }
}
