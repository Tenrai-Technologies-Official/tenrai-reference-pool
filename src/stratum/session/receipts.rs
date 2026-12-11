use super::{AsyncRead, AsyncWrite, ClientMessage, Job, Result, Session, Work};
use crate::{
    db::accepted::{AcceptedReceipt, Committing},
    hub::Hub,
    stats::WorkerKey,
    stratum::protocol::BlockSubmission,
    work::FillerUpdates,
};
use anyhow::anyhow;
use serde_json::Value;
use std::{collections::VecDeque, future::pending, sync::Arc};

/// Accepted work a session keeps waiting for its commit; a full queue stops reading.
pub(super) const MAX_RECEIPTS: usize = 16;

/// An answer that waits for the durable commit of its work. Only the last one may carry blocks.
pub(in crate::stratum) enum Receipt {
    Share(Committing<AcceptedReceipt>, Box<ShareReceipt>),
    Burst(Committing<AcceptedReceipt>, Box<BurstReceipt>),
    Batch(Committing<Vec<AcceptedReceipt>>, Box<BatchReceipt>),
}

pub(in crate::stratum) struct ShareReceipt {
    pub(in crate::stratum) id: Value,
    pub(in crate::stratum) key: WorkerKey,
    pub(in crate::stratum) job: Job,
    pub(in crate::stratum) block: bool,
    pub(in crate::stratum) retargeted: bool,
    pub(in crate::stratum) refill: bool,
    pub(in crate::stratum) armed_for_block: bool,
    pub(in crate::stratum) delivered: Option<Arc<Work>>,
    /// The successor was sent before the commit.
    pub(in crate::stratum) early: bool,
}

pub(in crate::stratum) struct BurstReceipt {
    pub(super) id: Value,
    pub(super) key: WorkerKey,
    pub(super) job: Job,
    pub(super) first: bool,
    pub(super) prefetched: bool,
    pub(super) retargeted: bool,
}

pub(in crate::stratum) struct BatchReceipt {
    pub(super) key: WorkerKey,
    pub(super) jobs: Vec<(BlockSubmission, Job)>,
    pub(super) retargeted: bool,
    /// Early promotion status. `Some(true)` lets the commit arm a probe.
    pub(super) early: Option<bool>,
}

/// While a block waits for its commit: the next-cut filler to switch to and a late burst offer.
pub(in crate::stratum) struct Recording {
    updates: Option<FillerUpdates>,
    late_burst: bool,
    switched: bool,
}

impl Recording {
    pub(in crate::stratum) const fn new(updates: Option<FillerUpdates>, late_burst: bool) -> Self {
        Self {
            updates,
            late_burst,
            switched: false,
        }
    }

    pub(super) fn updates(&mut self) -> Option<&mut FillerUpdates> {
        self.updates.as_mut()
    }
}

impl Receipt {
    async fn outcome(&mut self) -> Result<Vec<AcceptedReceipt>, String> {
        match self {
            Self::Share(committing, _) | Self::Burst(committing, _) => {
                committing.await.map(|receipt| vec![receipt])
            }
            Self::Batch(committing, _) => committing.await,
        }
    }

    const fn carries_block(&self) -> bool {
        match self {
            Self::Share(_, share) => share.block,
            Self::Burst(..) | Self::Batch(..) => true,
        }
    }

    const fn reissues(&self) -> bool {
        match self {
            Self::Share(_, share) => share.retargeted,
            Self::Burst(_, burst) => burst.retargeted,
            Self::Batch(_, batch) => batch.retargeted,
        }
    }

    fn record(&self, hub: &Hub, receipts: &[AcceptedReceipt]) {
        let (key, jobs) = match self {
            Self::Share(_, share) => (&share.key, std::slice::from_ref(&share.job)),
            Self::Burst(_, burst) => (&burst.key, std::slice::from_ref(&burst.job)),
            Self::Batch(_, batch) => {
                for ((_, job), receipt) in batch.jobs.iter().zip(receipts) {
                    let network = job.work.template.network_difficulty();
                    hub.record_committed(&batch.key, Some(network), receipt);
                }
                return;
            }
        };
        let block = self.carries_block();
        for (job, receipt) in jobs.iter().zip(receipts) {
            let network = block.then(|| job.work.template.network_difficulty());
            hub.record_committed(key, network, receipt);
        }
    }

    fn unknown(&self, error: &str) -> anyhow::Error {
        match self {
            Self::Batch(..) => {
                anyhow!("batch outcome unknown; reconnect and retry the same proofs: {error}")
            }
            Self::Share(..) | Self::Burst(..) => {
                anyhow!("share outcome unknown; reconnect and retry the same proof: {error}")
            }
        }
    }
}

pub(super) async fn next_receipt(
    receipts: &mut VecDeque<Receipt>,
) -> Result<Vec<AcceptedReceipt>, String> {
    match receipts.front_mut() {
        Some(receipt) => receipt.outcome().await,
        None => pending().await,
    }
}

pub(super) async fn filler_changed(updates: Option<&mut FillerUpdates>) -> bool {
    match updates {
        Some(updates) => updates.changed().await.is_ok(),
        None => pending().await,
    }
}

impl<S> Session<'_, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub(super) fn reading(&self) -> bool {
        self.deferred.is_none() && self.receipts.len() < MAX_RECEIPTS
    }

    /// Pipelines shares and eligible batches while preserving job reissue order.
    pub(super) fn waits(&self, message: &ClientMessage) -> bool {
        !self.receipts.is_empty()
            && (self.recording.is_some()
                || !self.ready()
                || match message {
                    ClientMessage::Submit { .. } => false,
                    ClientMessage::SubmitBatch(_) => self.receipts.iter().any(Receipt::reissues),
                    _ => true,
                })
    }

    /// Holds job updates for a block without an early successor.
    pub(super) fn takes_work(&self) -> bool {
        self.recording
            .as_ref()
            .is_none_or(|recording| recording.late_burst)
    }

    pub(super) async fn take_work(&mut self, work: Result<Arc<Work>, String>) -> Result<()> {
        match self.recording.as_mut() {
            Some(recording) => {
                recording.late_burst = false;
                self.offer_late_burst_replacement(work).await
            }
            None => self.assign(work).await,
        }
    }

    pub(super) fn switches_cut(&self) -> bool {
        self.recording
            .as_ref()
            .is_some_and(|recording| recording.updates.is_some())
    }

    pub(super) async fn switch_cut(&mut self, changed: bool) -> Result<()> {
        if !changed {
            if let Some(recording) = self.recording.as_mut() {
                recording.updates = None;
            }
            return Ok(());
        }
        let Some(filler) = self.next_cut_filler() else {
            return Ok(());
        };
        if let Some(recording) = self.recording.as_mut() {
            recording.updates = None;
            recording.late_burst = false;
            recording.switched = true;
        }
        let sent = self.issue(&filler, false).await;
        self.work_since = filler.fetched;
        self.work = Some(filler);
        sent
    }

    /// Sends every queued answer in order; a reply to a later request must follow them.
    pub(in crate::stratum) async fn settle(&mut self) -> Result<()> {
        while !self.receipts.is_empty() {
            let outcome = next_receipt(&mut self.receipts).await;
            self.complete(outcome).await?;
        }
        Ok(())
    }

    pub(super) async fn complete(
        &mut self,
        outcome: Result<Vec<AcceptedReceipt>, String>,
    ) -> Result<()> {
        let receipt = self
            .receipts
            .pop_front()
            .expect("a completed receipt is queued");
        let recording = receipt
            .carries_block()
            .then(|| self.recording.take())
            .flatten();
        let mut receipts = outcome.map_err(|error| receipt.unknown(&error))?;
        receipt.record(self.hub, &receipts);
        if recording.is_some_and(|recording| recording.switched) {
            self.request_standby();
        }
        match receipt {
            Receipt::Share(_, share) => {
                let receipt = receipts.pop().expect("one receipt per proof");
                self.finish_share(*share, receipt).await
            }
            Receipt::Burst(_, burst) => {
                let receipt = receipts.pop().expect("one receipt per proof");
                self.finish_burst(*burst, receipt).await
            }
            Receipt::Batch(_, batch) => self.finish_batch(*batch, receipts).await,
        }
    }

    /// The writer still decides work admitted before the session ended; committed work counts.
    pub(super) async fn release(&mut self) {
        while let Some(mut receipt) = self.receipts.pop_front() {
            if let Ok(receipts) = receipt.outcome().await {
                receipt.record(self.hub, &receipts);
                for receipt in &receipts {
                    self.note_receipt(receipt);
                }
            }
        }
        self.recording = None;
    }
}
