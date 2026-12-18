use super::*;
use crate::{
    chain::domain_hash,
    db::{put_setting, setting},
    pow::template::{block_id, receipt_anchor},
    pplns::encode_split,
};

#[cfg(test)]
pub(in crate::db) fn apply(
    transaction: &Transaction<'_>,
    request: AcceptedWork,
) -> Result<AcceptedReceipt> {
    apply_bounded(transaction, request, &mut OpenBound::default())
}

pub(in crate::db) fn apply_bounded(
    transaction: &Transaction<'_>,
    request: AcceptedWork,
    open: &mut OpenBound,
) -> Result<AcceptedReceipt> {
    ensure!(
        domain_hash(b"TRAI_POOL_ACCEPTED_WORK_V1", &[&request.header]) == request.fingerprint,
        "accepted-work fingerprint differs from its canonical proof"
    );
    let anchor = receipt_anchor(&request.header);
    if let Some(receipt) = super::receipt(transaction, anchor, request.fingerprint)? {
        return Ok(receipt);
    }
    ensure!(
        request.window_end > 0 && request.window_end <= i64::MAX as u64,
        "invalid accepted work window"
    );
    // A queued proof may finish after its window closes.
    ensure!(
        request.window_end >= super::closed_windows_before(transaction)?,
        "the accepted-work registration window is durably closed"
    );
    ensure!(
        !super::older_replay_holds(transaction, request.job_id, &request.header[248..280])?,
        "an older accepted-work receipt holds this job and nonce"
    );
    ensure!(
        request.weight > 0 && request.weight <= i64::MAX as u64,
        "accepted share weight exceeds exact SQLite capacity"
    );
    let previous = setting(transaction, "accepted_work_sequence")?
        .map(|text| text.parse::<u64>())
        .transpose()?
        .unwrap_or(0);
    let id = previous
        .checked_add(1)
        .filter(|id| *id <= i64::MAX as u64)
        .ok_or_else(|| anyhow!("accepted-work sequence exhausted"))?;
    let last_time = setting(transaction, "accepted_work_time")?
        .map(|text| text.parse::<u64>())
        .transpose()?
        .unwrap_or(0);
    let at = request.time.max(last_time);
    i64::try_from(at)?;
    let miner = super::miner(transaction, &request.key.address, at)?;
    let since = at.saturating_sub(request.lookback_millis.max(ACTIVE_KEPT_MILLIS));
    let active = transaction
        .prepare_cached("SELECT last_seen FROM accepted_participants WHERE miner_id=?1")?
        .query_row([miner], |row| row.get::<_, u64>(0))
        .optional()?;
    if active.is_none_or(|seen| seen < since) {
        transaction.execute(
            "DELETE FROM accepted_participants WHERE last_seen<?1",
            [i64::try_from(since)?],
        )?;
        let count: u64 =
            transaction.query_row("SELECT COUNT(*) FROM accepted_participants", [], |row| {
                row.get(0)
            })?;
        ensure!(
            count < MAX_ACTIVE_PARTICIPANTS as u64,
            "the pool's active participant capacity is full"
        );
    }
    let worker = super::worker(transaction, miner, &request.key.name, at)?;
    let updated = transaction
        .prepare_cached(
            "UPDATE workers SET accepted=accepted+1,last_seen=MAX(last_seen,?2)
             WHERE id=?1 AND typeof(accepted)='integer' AND accepted>=0 AND accepted<?3",
        )?
        .execute(params![worker, i64::try_from(at)?, i64::MAX])?;
    ensure!(updated == 1, "invalid or exhausted worker accepted counter");
    if active.is_none_or(|seen| seen.saturating_add(SEEN_STEP_MILLIS) <= at) {
        transaction
            .prepare_cached(
                "INSERT INTO accepted_participants(miner_id,last_seen) VALUES(?1,?2)
                 ON CONFLICT(miner_id) DO UPDATE SET last_seen=MAX(last_seen,excluded.last_seen)",
            )?
            .execute(params![miner, i64::try_from(at)?])?;
    }
    if let Some(source) = request.source {
        let seen = transaction
            .prepare_cached("SELECT last_seen FROM share_sources WHERE miner_id=?1 AND source=?2")?
            .query_row(params![miner, source.as_slice()], |row| {
                row.get::<_, u64>(0)
            })
            .optional()?;
        if seen.is_none_or(|seen| seen.saturating_add(SEEN_STEP_MILLIS) <= at) {
            transaction
                .prepare_cached(
                    "INSERT INTO share_sources(miner_id,source,last_seen) VALUES(?1,?2,?3)
                     ON CONFLICT(miner_id,source) DO UPDATE SET last_seen=MAX(last_seen,excluded.last_seen)",
                )?
                .execute(params![miner, source.as_slice(), i64::try_from(at)?])?;
        }
        // Only a new source can push one beyond the sixteen kept.
        if seen.is_none() {
            transaction
                .prepare_cached(
                    "DELETE FROM share_sources WHERE miner_id=?1 AND source NOT IN (
                     SELECT source FROM share_sources WHERE miner_id=?1 ORDER BY last_seen DESC,source DESC LIMIT 16)",
                )?
                .execute([miner])?;
        }
    }
    if request.key.mode == Mode::Pplns {
        transaction
            .prepare_cached(
                "INSERT INTO shares(id,time,miner_id,worker_id,weight) VALUES(?1,?2,?3,?4,?5)",
            )?
            .execute(params![
                id,
                i64::try_from(at)?,
                miner,
                worker,
                request.weight
            ])?;
    }
    let round_key = match request.key.mode {
        Mode::Pplns => "accepted_round_pplns",
        Mode::Solo => "accepted_round_solo",
    };
    let round = setting(transaction, round_key)?
        .map(|text| text.parse::<u128>())
        .transpose()?
        .unwrap_or(0)
        .checked_add(u128::from(request.weight))
        .ok_or_else(|| anyhow!("accepted round work exhausted"))?;
    let found = request
        .found
        .map(|found| -> Result<CommittedBlock> {
            let body = (found.body_hex.len() <= MAX_BODY_HEX)
                .then(|| hex::decode(&found.body_hex).ok())
                .flatten()
                .filter(|_| found.window_end >= found.height)
                .ok_or_else(|| anyhow!("invalid bounded found-block intent"))?;
            ensure!(
                found.header == request.header && found.window_end == request.window_end,
                "found-block intent differs from accepted proof"
            );
            open.admit(transaction)?;
            let hash = block_id(&found.header);
            let window = if request.key.mode == Mode::Pplns {
                Some(super::window(
                    transaction,
                    id,
                    found.window_work,
                    at.saturating_sub(request.lookback_millis),
                )?)
            } else {
                None
            };
            transaction.execute(
                "INSERT INTO blocks(hash,mode,status,miner_id,worker_id,height,window_end,
            found_at,network_difficulty,round_work,fee_bps,share_id,window_work,window_shares,split)
            VALUES(?1,?2,0,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
                params![
                    hash.to_hex(),
                    request.key.mode.code(),
                    miner,
                    worker,
                    i64::try_from(found.height)?,
                    i64::try_from(found.window_end)?,
                    i64::try_from(at)?,
                    super::super::int(found.network_difficulty),
                    super::super::int(round),
                    found.fee_bps,
                    (request.key.mode == Mode::Pplns).then_some(id),
                    window.as_ref().map(|w| super::super::int(w.total)),
                    window.as_ref().map(|w| w.shares),
                    window.as_ref().map(|w| encode_split(&w.weights))
                ],
            )?;
            let block_id = transaction.last_insert_rowid();
            transaction.execute(
                "INSERT INTO found_payload(block_id,header,body) VALUES(?1,?2,?3)",
                params![block_id, found.header.as_slice(), body],
            )?;
            Ok(CommittedBlock {
                id: block_id,
                hash,
                mode: request.key.mode,
                miner,
                worker,
                height: found.height,
                window_end: found.window_end,
                found_at: at,
                fee_bps: found.fee_bps,
            })
        })
        .transpose()?;
    transaction
        .prepare_cached(
            "INSERT INTO accepted_receipts(fingerprint,id,time,miner_id,worker_id,mode,weight,window_end,block_id,job_id,nonce,anchor)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
        )?
        .execute(params![
            request.fingerprint.0.as_slice(),
            id,
            i64::try_from(at)?,
            miner,
            worker,
            request.key.mode.code(),
            request.weight,
            i64::try_from(request.window_end)?,
            found.as_ref().map(|block| block.id),
            request.job_id.0.as_slice(),
            &request.header[248..280],
            anchor.as_slice(),
        ])?;
    put_setting(transaction, "accepted_work_sequence", &id.to_string())?;
    put_setting(transaction, "accepted_work_time", &at.to_string())?;
    put_setting(
        transaction,
        round_key,
        &if found.is_some() { 0 } else { round }.to_string(),
    )?;
    if found.is_some() {
        open.added();
    }
    Ok(AcceptedReceipt {
        id,
        time: at,
        miner,
        worker,
        mode: request.key.mode,
        weight: request.weight,
        fresh: true,
        block: found,
    })
}
