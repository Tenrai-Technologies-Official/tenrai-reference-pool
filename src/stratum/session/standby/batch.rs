use super::{Job, JobNotice, PreparedJob, Session, Wire};
use crate::{
    chain::Hash384,
    db::accepted::{AcceptanceError, AcceptedReceipt},
    stats::WorkerKey,
    stratum::{
        protocol::{BlockSubmission, RejectReason, ServerMessage},
        session::{Receipt, Recording, receipts::BatchReceipt},
        submit::Accepted,
    },
};
use anyhow::{Result, bail};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};

struct CheckedProof {
    submission: BlockSubmission,
    accepted: Accepted,
}

impl<S> Session<'_, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub(in crate::stratum) async fn submit_batch(
        &mut self,
        mut submissions: Vec<BlockSubmission>,
    ) -> Result<()> {
        let Some(key) = self.miner.as_ref().map(|miner| miner.key.clone()) else {
            return self
                .reject_batch(submissions, RejectReason::Unauthorized)
                .await;
        };
        if !self.ready()
            || !matches!(&self.wire, Wire::V1(_) | Wire::V2(_))
            || !self.standby.batches()
            || submissions.len() > self.standby.window
        {
            self.settle().await?;
            return self
                .reject_batch(submissions, RejectReason::Unsupported)
                .await;
        }
        let allowed = 1
            + (1..submissions.len())
                .take_while(|_| self.requests.allow())
                .count();
        let overflow = submissions.split_off(allowed);
        self.verify_batch(&key, submissions).await?;
        if overflow.is_empty() {
            return Ok(());
        }
        self.settle().await?;
        self.reject_batch(overflow, RejectReason::RateLimited)
            .await?;
        Err(self.junk("sent requests too fast"))
    }

    async fn verify_batch(
        &mut self,
        key: &WorkerKey,
        submissions: Vec<BlockSubmission>,
    ) -> Result<()> {
        let mut submissions = submissions.into_iter();
        let first = submissions.next().expect("batch has a first proof");
        let first_id = Hash384::from_hex(&first.job_id);
        if submissions.len() == 0
            || first_id != self.current_job
            || self.work.as_ref().is_none_or(|work| {
                work.template.registration_height != self.hub.registration_height()
            })
        {
            return self.submit_individually(first, submissions).await;
        }
        let (first_result, mut retargeted) = self.check(&first.job_id, &first.nonce).await;
        let first = match first_result {
            Ok(accepted) if accepted.block && !retargeted => CheckedProof {
                submission: first,
                accepted,
            },
            result => {
                self.finish_single_submit(
                    first.id,
                    &first.job_id,
                    &first.nonce,
                    result,
                    retargeted,
                )
                .await?;
                return self.submit_in_order(submissions).await;
            }
        };
        let mut checked = vec![first];
        let mut failed = None;
        for proof in submissions.by_ref() {
            let parent = &checked.last().expect("first proof").accepted.job;
            let next = self
                .standby
                .ready
                .get(checked.len() - 1)
                .filter(|next| self.batch_successor(next, parent.id, &proof.job_id))
                .map(|next| next.job.clone());
            let Some(job) = next else {
                failed = Some((proof, RejectReason::StaleJob));
                break;
            };
            let (result, changed) = self.check_prepared(job, &proof.nonce).await;
            retargeted = changed;
            match result {
                Ok(accepted) if accepted.block => {
                    if !self.standby_usable(&accepted.job.work) {
                        failed = Some((proof, RejectReason::StaleJob));
                        break;
                    }
                    checked.push(CheckedProof {
                        submission: proof,
                        accepted,
                    });
                }
                Ok(_) => {
                    failed = Some((proof, RejectReason::LowDifficulty));
                    break;
                }
                Err(reason) => {
                    failed = Some((proof, reason));
                    break;
                }
            }
            if retargeted {
                break;
            }
        }
        let superseded = if checked.len() > 1
            && !checked[1..]
                .iter()
                .all(|proof| self.standby_usable(&proof.accepted.job.work))
        {
            checked.split_off(1)
        } else {
            Vec::new()
        };
        if checked.len() == 1 {
            let first = checked.pop().expect("one checked proof");
            self.finish_single_submit(
                first.submission.id,
                &first.submission.job_id,
                &first.submission.nonce,
                Ok(first.accepted),
                retargeted,
            )
            .await?;
        } else {
            self.record_batch(key, checked, retargeted).await?;
        }
        let remaining: Vec<_> = submissions.collect();
        if !superseded.is_empty() || failed.is_some() || !remaining.is_empty() {
            self.settle().await?;
        }
        self.reject_batch(
            superseded.into_iter().map(|proof| proof.submission),
            RejectReason::StaleJob,
        )
        .await?;
        if let Some((proof, reason)) = failed {
            self.finish_single_submit(proof.id, &proof.job_id, &proof.nonce, Err(reason), false)
                .await?;
        }
        self.reject_batch(remaining, RejectReason::StaleJob).await
    }

    fn batch_successor(&self, next: &PreparedJob, parent: Hash384, job_id: &str) -> bool {
        next.replaces == parent
            && Hash384::from_hex(job_id) == Some(next.job.id)
            && self.standby_usable(&next.job.work)
    }

    async fn submit_individually(
        &mut self,
        first: BlockSubmission,
        remaining: impl IntoIterator<Item = BlockSubmission>,
    ) -> Result<()> {
        self.submit_in_order(std::iter::once(first).chain(remaining))
            .await
    }

    /// Each proof is checked after the previous one is answered, so a successor is promoted first.
    async fn submit_in_order(
        &mut self,
        proofs: impl IntoIterator<Item = BlockSubmission>,
    ) -> Result<()> {
        for proof in proofs {
            self.settle().await?;
            self.submit(proof.id, &proof.job_id, &proof.nonce).await?;
        }
        Ok(())
    }

    async fn record_batch(
        &mut self,
        key: &WorkerKey,
        checked: Vec<CheckedProof>,
        retargeted: bool,
    ) -> Result<()> {
        let count = checked.len();
        let last = checked[count - 1].accepted.job.id;
        let early = !retargeted && self.hands_over_early(&checked[0].accepted.job, last, count - 1);
        if !early {
            // Settle earlier replies before selecting a successor.
            self.settle().await?;
        }
        let first = &checked[0].accepted;
        let first_job = first.job.id;
        let updates = if early {
            None
        } else {
            self.filler_while_recording(&first.job, first.block, retargeted)
        };
        let first_nonce = first.header[248..280]
            .try_into()
            .expect("fixed work header");
        let (work, jobs): (Vec<_>, Vec<_>) = checked
            .into_iter()
            .map(|proof| {
                let request = self.accepted_work(&proof.accepted, key);
                (
                    (request, proof.accepted.pending),
                    (proof.submission, proof.accepted.job),
                )
            })
            .unzip();
        let committing = match self.hub.writer.admit_batch(work) {
            Ok(committing) => committing,
            Err(AcceptanceError::Busy) => {
                self.jobs.release(first_job, first_nonce);
                let mut proofs = jobs.into_iter().map(|(proof, _)| proof);
                let first = proofs.next().expect("batch has a first proof");
                return self.submit_individually(first, proofs).await;
            }
            Err(AcceptanceError::Unknown(error)) => {
                bail!("batch outcome unknown; reconnect and retry the same proofs: {error}");
            }
        };
        if !early {
            self.recording = Some(Recording::new(updates, false));
            let batch = BatchReceipt {
                key: key.clone(),
                jobs,
                retargeted,
                early: None,
            };
            self.receipts
                .push_back(Receipt::Batch(committing, Box::new(batch)));
            return Ok(());
        }
        let notices = self.hand_over_batch(&jobs);
        let batch = BatchReceipt {
            key: key.clone(),
            jobs,
            retargeted,
            early: Some(notices.len() == count),
        };
        self.receipts
            .push_back(Receipt::Batch(committing, Box::new(batch)));
        for notice in notices {
            self.send(ServerMessage::Notify(notice)).await?;
        }
        if self.work.is_none() {
            self.fill().await?;
        }
        Ok(())
    }

    /// Promotes the batch's prepared successors in order.
    fn hand_over_batch(&mut self, jobs: &[(BlockSubmission, Job)]) -> Vec<JobNotice> {
        let count = jobs.len();
        let mut notices = Vec::with_capacity(count);
        for (index, (_, job)) in jobs.iter().enumerate() {
            let template = &job.work.template;
            if template.transactions == 0 {
                self.spent_empty = Some(template.id);
            }
            match self.promote_standby(template.id, job.id, None, index + 1 < count) {
                Some(notice) => notices.push(notice),
                None => {
                    self.retire(template.id);
                }
            }
        }
        notices
    }

    pub(in crate::stratum::session) async fn finish_batch(
        &mut self,
        batch: BatchReceipt,
        receipts: Vec<AcceptedReceipt>,
    ) -> Result<()> {
        let BatchReceipt {
            jobs,
            retargeted,
            early,
            ..
        } = batch;
        if let Some(probes) = early {
            return self.answer_early_batch(jobs, receipts, probes).await;
        }
        let count = receipts.len();
        let mut jobs = jobs.into_iter();
        for (index, receipt) in receipts.into_iter().enumerate() {
            let (proof, job) = jobs.next().expect("each receipt has a checked proof");
            let template = &job.work.template;
            self.note_receipt(&receipt);
            if template.transactions == 0 {
                self.spent_empty = Some(template.id);
            }
            let notice = self.promote_standby(template.id, job.id, None, index + 1 < count);
            if notice.is_none() {
                self.retire(template.id);
            }
            self.hub.stats.protocol_share(self.protocol, None);
            self.send(ServerMessage::reply(proof.id, Value::Bool(true)))
                .await?;
            if let Some(notice) = notice {
                self.send(ServerMessage::Notify(notice)).await?;
                if receipt.fresh && index + 1 == count && !retargeted {
                    self.arm_transaction_standby();
                }
            }
        }
        let refused = jobs.as_slice().first().map(|(_, job)| job.id);
        self.reject_batch(jobs.map(|(proof, _)| proof), RejectReason::RateLimited)
            .await?;
        if (retargeted || refused.is_some_and(|job| self.current_job == Some(job)))
            && let Some(work) = &self.work
        {
            if work.template.registration_height == self.hub.registration_height() {
                self.reissue().await?;
            } else {
                self.retire(work.template.id);
            }
        }
        if self.work.is_none() {
            self.fill().await?;
        }
        self.request_standby();
        Ok(())
    }

    async fn answer_early_batch(
        &mut self,
        jobs: Vec<(BlockSubmission, Job)>,
        receipts: Vec<AcceptedReceipt>,
        probes: bool,
    ) -> Result<()> {
        let count = receipts.len();
        let mut proofs = jobs.into_iter().map(|(proof, _)| proof);
        for (index, receipt) in receipts.into_iter().enumerate() {
            let proof = proofs.next().expect("each receipt has a checked proof");
            self.note_receipt(&receipt);
            self.hub.stats.protocol_share(self.protocol, None);
            self.send(ServerMessage::reply(proof.id, Value::Bool(true)))
                .await?;
            if probes && receipt.fresh && index + 1 == count {
                self.arm_transaction_standby();
            }
        }
        self.reject_batch(proofs, RejectReason::RateLimited).await?;
        if self.work.is_none() {
            self.fill().await?;
        }
        self.request_standby();
        Ok(())
    }

    async fn reject_batch(
        &mut self,
        proofs: impl IntoIterator<Item = BlockSubmission>,
        reason: RejectReason,
    ) -> Result<()> {
        let key = self.miner.as_ref().map(|miner| miner.key.clone());
        for proof in proofs {
            if let Some(key) = &key
                && matches!(reason, RejectReason::StaleJob | RejectReason::RateLimited)
            {
                self.respond_rejected(key, proof.id, &proof.job_id, reason)
                    .await?;
            } else {
                self.send(ServerMessage::reject(proof.id, reason)).await?;
            }
        }
        Ok(())
    }
}
