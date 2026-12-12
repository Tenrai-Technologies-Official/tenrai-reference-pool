use super::{Job, Receipt, Recording, Session, TokioInstant, Work, receipts::BurstReceipt};
use crate::{
    chain::Hash384,
    db::accepted::{AcceptanceError, AcceptedReceipt},
    stratum::{
        protocol::{RejectReason, ServerMessage},
        submit::Accepted,
    },
    work::TEMPLATE_LEASE,
};
use anyhow::{Result, bail};
use serde_json::Value;
use std::{future::pending, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::sleep_until,
};

const SECOND_BLOCK_WINDOW: Duration = Duration::from_millis(50);

pub(super) struct EmptyBurst {
    job: Hash384,
    template: Hash384,
    deadline: TokioInstant,
    first_committed: bool,
    replacement: Option<Arc<Work>>,
}

pub(super) async fn wait_for_burst_end(burst: Option<&EmptyBurst>) {
    match burst {
        Some(burst) => sleep_until(burst.deadline).await,
        None => pending().await,
    }
}

impl<S> Session<'_, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub(super) fn try_grant_empty_burst(&mut self, job: &Job) -> bool {
        if !self.empty_burst_enabled || !self.is_current_idle_work(&job.work) {
            return false;
        }
        self.jobs.retire_template(job.work.template.id);
        self.empty_burst = Some(EmptyBurst {
            job: job.id,
            template: job.work.template.id,
            deadline: TokioInstant::from_std(job.work.fetched + TEMPLATE_LEASE),
            first_committed: false,
            replacement: None,
        });
        true
    }

    pub(super) fn is_current_idle_work(&self, work: &Work) -> bool {
        work.template.mempool_empty
            && work.template.transactions == 0
            && work.template.registration_height == self.hub.registration_height()
            && work.fetched.elapsed() < TEMPLATE_LEASE
    }

    pub(super) fn defer_idle_replacement(&mut self, work: &Arc<Work>) -> bool {
        if !self.is_current_idle_work(work)
            || self.work.as_ref().is_none_or(|active| {
                active.template.registration_height != work.template.registration_height
                    || active.template.work_ref != work.template.work_ref
                    || active.template.target != work.template.target
            })
        {
            return false;
        }
        let Some(burst) = self.empty_burst.as_mut() else {
            return false;
        };
        if !burst.first_committed || TokioInstant::now() >= burst.deadline {
            return false;
        }
        burst.replacement = Some(Arc::clone(work));
        true
    }

    pub(super) fn empty_burst_is_template(&self, template: Hash384) -> bool {
        self.empty_burst
            .as_ref()
            .is_some_and(|burst| burst.template == template)
    }

    pub(in crate::stratum) fn is_empty_burst_job(&self, job: Hash384) -> bool {
        self.empty_burst
            .as_ref()
            .is_some_and(|burst| burst.job == job)
    }

    pub(super) fn empty_burst_has_block(&self) -> bool {
        self.empty_burst
            .as_ref()
            .is_some_and(|burst| burst.first_committed)
    }

    pub(super) fn close_empty_burst(&mut self) {
        if let Some(burst) = self.empty_burst.take() {
            self.jobs.retire_template(burst.template);
        }
    }

    pub(super) async fn finish_empty_burst(&mut self) -> Result<()> {
        let Some(burst) = self.empty_burst.as_ref() else {
            return Ok(());
        };
        if !burst.first_committed {
            self.empty_burst = None;
            self.request_standby();
            return Ok(());
        }
        if self
            .publish_burst_standby(burst.template, burst.job)
            .await?
        {
            return Ok(());
        }
        let replacement = self
            .empty_burst
            .as_mut()
            .and_then(|burst| burst.replacement.take());
        self.close_empty_burst();
        self.work = None;
        self.current_job = None;
        if let Some(work) = replacement.filter(|work| self.is_current_idle_work(work)) {
            return self.assign(Ok(work)).await;
        }
        self.request_work();
        self.fill().await
    }

    async fn publish_burst_standby(&mut self, template: Hash384, job: Hash384) -> Result<bool> {
        if !self.standby.has_prepared() {
            return Ok(false);
        }
        let Some(notice) = self.promote_standby(template, job, None, false) else {
            return Ok(false);
        };
        self.empty_burst = None;
        self.send(ServerMessage::Notify(notice)).await?;
        self.request_standby();
        Ok(true)
    }

    pub(in crate::stratum) async fn prefer_ready_burst_replacement(&mut self) -> Result<()> {
        if self.empty_burst_has_block()
            && let Some((answer, _)) = self.pending_work.as_mut()
            && let Ok(work) = answer.try_recv()
        {
            self.assign(work).await?;
        }
        Ok(())
    }

    pub(in crate::stratum) async fn record_empty_burst(
        &mut self,
        id: Value,
        accepted: Accepted,
        retargeted: bool,
    ) -> Result<()> {
        let Some(key) = self.miner.as_ref().map(|miner| miner.key.clone()) else {
            return Ok(());
        };
        let first = !self.empty_burst_has_block();
        if !first {
            self.prefer_ready_burst_replacement().await?;
        }
        let fresh = self.burst_is_current(&accepted.job);
        if !first && !fresh {
            self.respond_rejected(&key, id, &accepted.job.id.to_hex(), RejectReason::StaleJob)
                .await?;
            if self.is_empty_burst_job(accepted.job.id) {
                self.finish_empty_burst().await?;
            }
            return Ok(());
        }
        let template = accepted.job.work.template.id;
        let prefetched = first && fresh && !retargeted && self.request_replacement(template);
        let offered = self.empty_burst.as_ref().filter(|_| {
            !first && !retargeted && self.standby.batches() && !self.standby.has_prepared()
        });
        let ready = offered.and_then(|burst| burst.replacement.clone());
        let late = offered.is_some() && ready.is_none() && self.pending_work.is_some();
        let updates = self.filler_while_recording(&accepted.job, true, retargeted);
        let request = self.accepted_work(&accepted, &key);
        let Accepted {
            job,
            header,
            pending,
            ..
        } = accepted;
        let committing = match self.hub.writer.admit_claimed(request, pending) {
            Ok(committing) => committing,
            Err(AcceptanceError::Busy) => {
                let switched_cut = self.current_job != Some(job.id);
                if switched_cut || prefetched {
                    self.cancel_replacement();
                }
                if !first && self.standby.has_prepared() {
                    self.standby
                        .discard(&mut self.jobs, self.hub.work.backlog());
                }
                if switched_cut {
                    if first {
                        self.empty_burst = None;
                    } else {
                        self.close_empty_burst();
                    }
                    self.request_standby();
                }
                let nonce = header[248..280].try_into().expect("fixed work header");
                self.jobs.release(job.id, nonce);
                return self
                    .send(ServerMessage::reject(id, RejectReason::RateLimited))
                    .await;
            }
            Err(AcceptanceError::Unknown(error)) => {
                bail!("share outcome unknown; reconnect and retry the same proof: {error}");
            }
        };
        self.recording = Some(Recording::new(updates, late));
        let burst = BurstReceipt {
            id,
            key,
            job,
            first,
            prefetched,
            retargeted,
        };
        self.receipts
            .push_back(Receipt::Burst(committing, Box::new(burst)));
        if let Some(work) = ready {
            self.assign_standby(Ok(work)).await?;
        }
        Ok(())
    }

    pub(super) async fn finish_burst(
        &mut self,
        burst: BurstReceipt,
        receipt: AcceptedReceipt,
    ) -> Result<()> {
        let BurstReceipt {
            id,
            job,
            first,
            prefetched,
            retargeted,
            ..
        } = burst;
        let switched_cut = self.current_job != Some(job.id);
        if switched_cut {
            self.cancel_replacement();
        }
        self.note_receipt(&receipt);
        self.hub.stats.protocol_share(self.protocol, None);
        self.spent_empty = Some(job.work.template.id);
        self.send(ServerMessage::reply(id, Value::Bool(true)))
            .await?;
        if switched_cut {
            self.close_empty_burst();
            self.request_standby();
            return Ok(());
        }
        if !first && retargeted && self.standby.has_prepared() {
            self.standby
                .discard(&mut self.jobs, self.hub.work.backlog());
        }
        let keep = prefetched && receipt.fresh && self.burst_is_current(&job);
        let window = self.second_block_window();
        let Some(burst) = self.empty_burst.as_mut() else {
            return Ok(());
        };
        burst.first_committed = true;
        if keep {
            burst.deadline = burst.deadline.min(TokioInstant::now() + window);
            Ok(())
        } else {
            self.finish_empty_burst().await
        }
    }

    fn second_block_window(&self) -> Duration {
        #[cfg(test)]
        if let Some(window) = self.hub.config.second_block_window {
            return window;
        }
        SECOND_BLOCK_WINDOW
    }

    fn burst_is_current(&self, job: &Job) -> bool {
        self.current_job == Some(job.id)
            && self.is_current_idle_work(&job.work)
            && self
                .empty_burst
                .as_ref()
                .is_some_and(|burst| burst.job == job.id && TokioInstant::now() < burst.deadline)
    }
}
