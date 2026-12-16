use super::*;
use crate::db::accepted::{AcceptanceError, AcceptedReceipt, AcceptedWork, Committing};
use std::sync::Arc;

impl Writer {
    /// Refusal is allowed only before admission. Once queued, lost replies or SQL/commit errors
    /// are an unknown outcome: the caller disconnects and retries the same canonical proof.
    pub async fn accept(
        &self,
        request: AcceptedWork,
    ) -> std::result::Result<AcceptedReceipt, AcceptanceError> {
        self.admit(request, None)?
            .await
            .map_err(AcceptanceError::Unknown)
    }
    /// Queues verified work without waiting for its commit; `Busy` is decided here.
    pub(crate) fn admit_claimed(
        &self,
        request: AcceptedWork,
        pending: Arc<crate::db::accepted::pending::WorkLease>,
    ) -> std::result::Result<Committing<AcceptedReceipt>, AcceptanceError> {
        let nonce = request.header[248..280]
            .try_into()
            .map_err(|_| AcceptanceError::Unknown("invalid canonical header".into()))?;
        if !pending.matches(&self.pending, request.job_id, nonce) {
            return Err(AcceptanceError::Unknown(
                "the proof intake lease changed its identity".into(),
            ));
        }
        self.admit(request, Some(pending))
    }
    fn admit(
        &self,
        request: AcceptedWork,
        pending: Option<Arc<crate::db::accepted::pending::WorkLease>>,
    ) -> std::result::Result<Committing<AcceptedReceipt>, AcceptanceError> {
        let permit = Arc::new(
            Arc::clone(&self.accepting)
                .try_acquire_owned()
                .map_err(|_| AcceptanceError::Busy)?,
        );
        let (done, answer) = oneshot::channel();
        self.sender
            .try_send(Op::AcceptWork {
                request: Box::new(request),
                permit,
                pending,
                done,
            })
            .map_err(|_| AcceptanceError::Busy)?;
        Ok(Committing(answer))
    }

    pub(crate) fn admit_batch(
        &self,
        requests: Vec<(AcceptedWork, Arc<crate::db::accepted::pending::WorkLease>)>,
    ) -> std::result::Result<Committing<Vec<AcceptedReceipt>>, AcceptanceError> {
        if !(1..=MAX_ACCEPT_BATCH).contains(&requests.len()) {
            return Err(AcceptanceError::Busy);
        }
        for (request, pending) in &requests {
            let nonce = request.header[248..280]
                .try_into()
                .map_err(|_| AcceptanceError::Unknown("invalid canonical header".into()))?;
            if request.found.is_none() || !pending.matches(&self.pending, request.job_id, nonce) {
                return Err(AcceptanceError::Unknown(
                    "the block proof batch lacks a matching intake lease".into(),
                ));
            }
        }
        let permit = Arc::new(
            Arc::clone(&self.accepting)
                .try_acquire_many_owned(requests.len() as u32)
                .map_err(|_| AcceptanceError::Busy)?,
        );
        let (done, answer) = oneshot::channel();
        self.sender
            .try_send(Op::AcceptBatch {
                requests,
                permit,
                done,
            })
            .map_err(|_| AcceptanceError::Busy)?;
        Ok(Committing(answer))
    }
    pub(crate) fn claim_work(
        &self,
        job: Hash384,
        nonce: [u8; 32],
    ) -> std::result::Result<
        Arc<crate::db::accepted::pending::WorkLease>,
        crate::db::accepted::pending::Refused,
    > {
        self.pending.claim(job, nonce)
    }
    #[cfg(test)]
    pub(crate) fn acceptance_writes_in_flight(&self) -> usize {
        crate::db::accepted::MAX_ACCEPTING - self.accepting.available_permits()
    }

    pub fn pending_work(&self) -> usize {
        self.pending.len()
    }
    pub fn replaying_work(&self) -> usize {
        crate::db::accepted::pending::MAX_REPLAYING - self.replaying.available_permits()
    }
    pub async fn replay_work(
        &self,
        job: Hash384,
        nonce: [u8; 32],
        address: String,
    ) -> std::result::Result<crate::db::accepted::ReplayReceipt, AcceptanceError> {
        if address.is_empty() || address.len() > 256 {
            return Err(AcceptanceError::Busy);
        }
        let permit = Arc::new(
            Arc::clone(&self.replaying)
                .try_acquire_owned()
                .map_err(|_| AcceptanceError::Busy)?,
        );
        let (done, answer) = oneshot::channel();
        self.sender
            .try_send(Op::ReplayWork {
                job,
                nonce,
                address,
                pending: Arc::clone(&self.pending),
                permit,
                done,
            })
            .map_err(|_| AcceptanceError::Busy)?;
        answer
            .await
            .map_err(|_| AcceptanceError::Unknown("replay writer reply unavailable".into()))?
            .map_err(AcceptanceError::Unknown)
    }
    pub async fn shutdown(&self) -> Result<()> {
        let (done, answer) = oneshot::channel();
        self.sender
            .send(Op::Shutdown(done))
            .await
            .map_err(|_| anyhow!("database writer already stopped"))?;
        answer
            .await
            .map_err(|_| anyhow!("database shutdown reply unavailable"))
    }
    pub async fn ensure_miner(&self, address: String, at: u64) -> Result<u32> {
        self.call(|done| Op::EnsureMiner { address, at, done })
            .await
    }
}

/// A capacity refusal cannot roll back unrelated miners' work in the same writer batch.
pub(super) fn apply(
    transaction: &Transaction<'_>,
    request: AcceptedWork,
    done: oneshot::Sender<Result<AcceptedReceipt, String>>,
    replies: &mut Vec<Reply>,
    rows: &mut BlockRows,
    open: &mut OpenBound,
) -> Result<()> {
    match apply_one(transaction, request, open)? {
        Ok(receipt) => {
            note_block(rows, &receipt);
            replies.push(answer(done, receipt));
        }
        Err(error) => reject_after_commit(replies, done, error),
    }
    Ok(())
}

pub(super) fn apply_batch(
    transaction: &Transaction<'_>,
    requests: Vec<(AcceptedWork, Arc<crate::db::accepted::pending::WorkLease>)>,
    done: oneshot::Sender<Result<Vec<AcceptedReceipt>, String>>,
    replies: &mut Vec<Reply>,
    rows: &mut BlockRows,
    open: &mut OpenBound,
) -> Result<()> {
    let mut receipts = Vec::with_capacity(requests.len());
    for (request, _) in requests {
        match apply_one(transaction, request, open)? {
            Ok(receipt) => {
                note_block(rows, &receipt);
                receipts.push(receipt);
            }
            Err(error) if receipts.is_empty() => {
                reject_after_commit(replies, done, error);
                return Ok(());
            }
            Err(_) => break,
        }
    }
    replies.push(answer(done, receipts));
    Ok(())
}

fn apply_one(
    transaction: &Transaction<'_>,
    request: AcceptedWork,
    open: &mut OpenBound,
) -> Result<Result<AcceptedReceipt, String>> {
    transaction.execute_batch("SAVEPOINT accept_one_work")?;
    match crate::db::accepted::apply_bounded(transaction, request, open) {
        Ok(receipt) => {
            transaction.execute_batch("RELEASE accept_one_work")?;
            Ok(Ok(receipt))
        }
        Err(error) => {
            transaction.execute_batch("ROLLBACK TO accept_one_work; RELEASE accept_one_work")?;
            Ok(Err(format!("{error:#}")))
        }
    }
}

fn note_block(rows: &mut BlockRows, receipt: &AcceptedReceipt) {
    if receipt.fresh
        && let Some(block) = &receipt.block
    {
        rows.added.push((block.hash, block.id));
    }
}

fn reject_after_commit<T: 'static>(
    replies: &mut Vec<Reply>,
    done: oneshot::Sender<Result<T, String>>,
    error: String,
) {
    replies.push(Box::new(move |failed| {
        let _ = done.send(Err(failed.unwrap_or(error)));
    }));
}

pub(super) fn record_block(
    transaction: &Transaction<'_>,
    block: NewBlock,
    done: oneshot::Sender<Result<i64, String>>,
    replies: &mut Vec<Reply>,
    rows: &mut BlockRows,
    open: &mut OpenBound,
) -> Result<()> {
    open.added();
    transaction
        .prepare_cached(
            "INSERT INTO blocks (hash, mode, status, miner_id, worker_id, height, window_end,
                 found_at, network_difficulty, round_work, fee_bps, share_id, window_work,
                 window_shares, split)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        )?
        .execute(params![
            block.hash,
            block.mode.code(),
            BlockStatus::Found.code(),
            block.miner,
            block.worker,
            int(block.height.into()),
            int(block.window_end.into()),
            int(block.found_at.into()),
            int(block.network_difficulty),
            int(block.round_work),
            block.fee_bps,
            block.share_id.map(|id| int(id.into())),
            block.window_work.map(int),
            block.window_shares,
            block.split,
        ])?;
    let id = transaction.last_insert_rowid();
    if let Some(hash) = Hash384::from_hex(&block.hash) {
        rows.added.push((hash, id));
    }
    replies.push(answer(done, id));

    Ok(())
}

pub(super) fn progress(
    transaction: &Transaction<'_>,
    rows: &[(Hash384, crate::blocks::Stage)],
) -> Result<()> {
    anyhow::ensure!(
        rows.len() <= 256,
        "block progress batch exceeds admission bound"
    );
    let mut update = transaction.prepare_cached(
        "UPDATE blocks SET progress=?2 WHERE hash=?1 AND status<2 AND progress<?2",
    )?;
    for (hash, stage) in rows {
        let code = match stage {
            crate::blocks::Stage::Registered => 1,
            crate::blocks::Stage::Executed => 2,
        };
        update.execute(params![hash.to_hex(), code])?;
    }
    Ok(())
}

pub(super) fn block_attempts(
    transaction: &Transaction<'_>,
    rows: &[(i64, bool)],
    retry_height: u64,
    at: u64,
) -> Result<()> {
    use crate::db::accepted::read::{PAYLOAD_PAGE, PAYLOAD_RETRY_MILLIS};
    anyhow::ensure!(rows.len() <= PAYLOAD_PAGE, "too many found-work attempts");
    let retry_at = int(at.saturating_add(PAYLOAD_RETRY_MILLIS).into());
    let retry_height = i64::try_from(retry_height)?;
    let mut schedule = transaction.prepare_cached(
        "UPDATE found_payload SET retry_height=MAX(retry_height,?2),retry_at=?3 WHERE block_id=?1
         AND EXISTS (SELECT 1 FROM blocks WHERE id=?1 AND status<2 AND progress=0)",
    )?;
    let mut pending = transaction
        .prepare_cached("UPDATE blocks SET status=1 WHERE id=?1 AND status=0 AND progress=0")?;
    for &(id, acknowledged) in rows {
        if schedule.execute(params![id, retry_height, retry_at])? == 1 && acknowledged {
            pending.execute([id])?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn outcome(
    transaction: &Transaction<'_>,
    id: i64,
    retry_height: u64,
    status: BlockStatus,
    reason: Option<String>,
    at: u64,
    done: oneshot::Sender<Result<bool, String>>,
    replies: &mut Vec<Reply>,
) -> Result<()> {
    let done_at =
        matches!(status, BlockStatus::Expired | BlockStatus::Rejected).then(|| int(at.into()));
    let changed = transaction.execute(
        "UPDATE blocks SET status=?2,reason=COALESCE(?3,reason),done_at=COALESCE(?4,done_at)
         WHERE id=?1 AND status<2 AND (NOT ?5 OR progress=0)",
        params![
            id,
            status.code(),
            reason,
            done_at,
            matches!(status, BlockStatus::Pending | BlockStatus::Expired)
        ],
    )?;
    if changed == 1 {
        if matches!(
            status,
            BlockStatus::Expired | BlockStatus::Rejected | BlockStatus::Confirmed
        ) {
            transaction.execute("DELETE FROM found_payload WHERE block_id=?1", [id])?;
        } else {
            transaction.execute("UPDATE found_payload SET retry_height=MAX(retry_height,?2),retry_at=?3 WHERE block_id=?1",params![id,i64::try_from(retry_height)?,int(at.saturating_add(5000).into())])?;
        }
    }
    replies.push(answer(done, changed == 1));

    Ok(())
}

/// Every row binds the identity and window it was checked with, and only unprogressed open work.
pub(super) fn expire(
    transaction: &Transaction<'_>,
    rows: &[ExpiredBlock],
    at: u64,
) -> Result<Vec<i64>> {
    anyhow::ensure!(
        rows.len() <= crate::db::accepted::read::EXPIRY_PAGE,
        "expired block batch exceeds its page"
    );
    let mut close = transaction.prepare_cached(
        "UPDATE blocks SET status=?5,reason=?6,done_at=?7
         WHERE id=?1 AND hash=?2 AND height=?3 AND window_end=?4 AND status<2 AND progress=0",
    )?;
    let mut payload = transaction.prepare_cached("DELETE FROM found_payload WHERE block_id=?1")?;
    let done_at = int(at.into());
    let mut closed = Vec::new();
    for row in rows {
        let changed = close.execute(params![
            row.id,
            row.hash.to_hex(),
            i64::try_from(row.height)?,
            i64::try_from(row.window_end)?,
            BlockStatus::Expired.code(),
            row.reason,
            done_at
        ])?;
        if changed == 1 {
            payload.execute([row.id])?;
            closed.push(row.id);
        }
    }
    Ok(closed)
}

pub(super) fn replay(
    transaction: &Transaction<'_>,
    job: Hash384,
    nonce: [u8; 32],
    address: &str,
    pending: &crate::db::accepted::pending::PendingWork,
) -> Result<crate::db::accepted::ReplayReceipt> {
    use crate::db::accepted::ReplayReceipt;
    Ok(
        match crate::db::accepted::read::replay(transaction, job, nonce, address)? {
            Some(receipt) => ReplayReceipt::Committed(receipt),
            None if pending.contains(job, nonce) => ReplayReceipt::UnknownPending,
            None => ReplayReceipt::Absent,
        },
    )
}
