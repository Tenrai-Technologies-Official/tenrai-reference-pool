use super::{AcceptedReceipt, CommittedBlock};
use crate::{blocks::OpenBlock, chain::Hash384};
use rusqlite::{Connection, OptionalExtension, params};

pub const OPEN_PAGE: usize = 256;
pub const EXPIRY_PAGE: usize = 256;
pub const PAYLOAD_PAGE: usize = 16;
pub(crate) const PAYLOAD_RETRY_MILLIS: u64 = 5_000;
const RECENT_ID_WINDOW: i64 = 512;
const FRESH_ANCHOR_LOOKBACK: i64 = 2;
const RECENT_RETRY_PAGE: i64 = 2;
const REPLAY_SCAN: i64 = 256;

pub fn open_page(
    connection: &Connection,
    after: i64,
) -> rusqlite::Result<Vec<(Hash384, OpenBlock)>> {
    let mut query = connection.prepare(
        "SELECT id,hash,mode,miner_id,height,window_end,found_at,fee_bps FROM blocks
         INDEXED BY blocks_open_id WHERE status<2 AND id>?1 ORDER BY id LIMIT ?2",
    )?;
    query
        .query_map(params![after, OPEN_PAGE as i64], open_row)?
        .collect()
}

fn open_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<(Hash384, OpenBlock)> {
    let text: String = row.get(1)?;
    let hash = Hash384::from_hex(&text).ok_or_else(|| invalid("invalid open block hash"))?;
    let mode: i64 = row.get(2)?;
    if !matches!(mode, 0 | 1) {
        return Err(invalid("invalid open block mode"));
    }
    Ok((
        hash,
        OpenBlock {
            id: row.get(0)?,
            mode: crate::config::Mode::from_code(mode),
            miner: row.get(3)?,
            height: row.get(4)?,
            window_end: row.get(5)?,
            found_at: row.get(6)?,
            fee_bps: row.get(7)?,
        },
    ))
}

pub(super) const EXPIRY_QUERY: &str =
    "SELECT id,hash,mode,miner_id,height,window_end,found_at,fee_bps,progress FROM blocks
     INDEXED BY blocks_submission WHERE status<2 AND window_end<?1 AND (window_end,id)>(?2,?3)
     ORDER BY window_end,id LIMIT ?4";

/// Rows with progress come back too, so a page never scans past its limit.
pub fn expiry_page(
    connection: &Connection,
    before: u64,
    after: (u64, i64),
) -> rusqlite::Result<Vec<(Hash384, OpenBlock, bool)>> {
    let before = i64::try_from(before).map_err(|_| invalid("invalid expiry height"))?;
    let window = i64::try_from(after.0).map_err(|_| invalid("invalid expiry cursor"))?;
    let mut query = connection.prepare_cached(EXPIRY_QUERY)?;
    query
        .query_map(
            params![before, window, after.1, EXPIRY_PAGE as i64],
            |row| {
                let (hash, block) = open_row(row)?;
                Ok((hash, block, row.get::<_, i64>(8)? == 0))
            },
        )?
        .collect()
}

/// Which of `ids` the expiry written at `at` closed, for an unclear writer answer.
pub fn expired_at(connection: &Connection, ids: &[i64], at: u64) -> rusqlite::Result<Vec<i64>> {
    let mut query = connection.prepare_cached(
        "SELECT id FROM blocks WHERE id IN (SELECT value FROM json_each(?1)) AND status=3
         AND done_at=?2 ORDER BY id",
    )?;
    query
        .query_map(params![id_list(ids), crate::db::int(at.into())], |row| {
            row.get(0)
        })?
        .collect()
}

pub fn open(connection: &Connection, hash: Hash384) -> rusqlite::Result<Option<OpenBlock>> {
    connection
        .query_row(
            "SELECT id,mode,miner_id,height,window_end,found_at,fee_bps FROM blocks
         WHERE hash=?1 AND status<2",
            [hash.to_hex()],
            |row| {
                let mode: i64 = row.get(1)?;
                if !matches!(mode, 0 | 1) {
                    return Err(invalid("invalid open block mode"));
                }
                Ok(OpenBlock {
                    id: row.get(0)?,
                    mode: crate::config::Mode::from_code(mode),
                    miner: row.get(2)?,
                    height: row.get(3)?,
                    window_end: row.get(4)?,
                    found_at: row.get(5)?,
                    fee_bps: row.get(6)?,
                })
            },
        )
        .optional()
}

pub fn split(connection: &Connection, id: i64) -> rusqlite::Result<Option<Vec<u8>>> {
    connection
        .query_row(
            "SELECT split FROM blocks WHERE id=?1 AND status<2",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map(Option::flatten)
}

pub struct Payload {
    pub block: CommittedBlock,
    pub header: [u8; 312],
    pub body_hex: String,
}

#[cfg(test)]
pub fn payloads(connection: &Connection, after: i64) -> rusqlite::Result<Vec<Payload>> {
    let mut query = connection.prepare_cached(
        "SELECT p.block_id,p.header,p.body FROM found_payload p JOIN blocks b ON b.id=p.block_id
         WHERE b.status<2 AND p.block_id>?1 ORDER BY p.block_id LIMIT ?2",
    )?;
    query
        .query_map(params![after, PAYLOAD_PAGE as i64], |row| {
            payload(connection, row)
        })?
        .collect()
}

/// `skip` holds blocks whose last attempt is still being recorded.
pub fn fresh_payloads(
    connection: &Connection,
    slot: usize,
    slots: usize,
    height: u64,
    skip: &[i64],
) -> rusqlite::Result<Vec<Payload>> {
    let (slot, slots) = partition(slot, slots)?;
    let height = i64::try_from(height).map_err(|_| invalid("invalid registration height"))?;
    let anchor = (height - 1).max(0);
    let mut query = connection.prepare_cached(
        "SELECT p.block_id,p.header,p.body
         FROM found_payload p INDEXED BY found_payload_retry CROSS JOIN blocks b ON b.id=p.block_id
         WHERE p.retry_at=0 AND p.block_id > (SELECT MAX(block_id) FROM found_payload)-?1
           AND p.block_id % ?2 = ?3 AND b.status<2 AND b.progress=0 AND b.window_end>=?4
           AND b.height BETWEEN ?5 AND ?6
           AND p.block_id NOT IN (SELECT value FROM json_each(?8))
           ORDER BY p.block_id DESC LIMIT ?7",
    )?;
    query
        .query_map(
            params![
                RECENT_ID_WINDOW,
                slots,
                slot,
                height,
                (anchor - FRESH_ANCHOR_LOOKBACK).max(0),
                anchor,
                PAYLOAD_PAGE as i64,
                id_list(skip),
            ],
            |row| payload(connection, row),
        )?
        .collect()
}

pub fn recent_retries(
    connection: &Connection,
    slot: usize,
    slots: usize,
    height: u64,
    now: u64,
    skip: &[i64],
) -> rusqlite::Result<Vec<Payload>> {
    let (slot, slots) = partition(slot, slots)?;
    let height = i64::try_from(height).map_err(|_| invalid("invalid registration height"))?;
    let mut query = connection.prepare_cached(
        "WITH due AS MATERIALIZED (
           SELECT p.block_id,p.retry_at FROM found_payload p NOT INDEXED
           CROSS JOIN blocks b ON b.id=p.block_id
           WHERE p.block_id > (SELECT MAX(block_id) FROM found_payload)-?1
             AND p.block_id % ?2 = ?3 AND b.status=0 AND b.progress=0
             AND b.height<?4 AND b.window_end>=?4
             AND p.retry_at>0 AND (p.retry_at<=?5 OR p.retry_at>?6)
             AND p.block_id NOT IN (SELECT value FROM json_each(?8))
           ORDER BY p.retry_at,p.block_id LIMIT ?7
         )
         SELECT p.block_id,p.header,p.body FROM due
         CROSS JOIN found_payload p ON p.block_id=due.block_id
         ORDER BY due.retry_at,due.block_id",
    )?;
    query
        .query_map(
            params![
                RECENT_ID_WINDOW,
                slots,
                slot,
                height,
                crate::db::int(now.into()),
                crate::db::int(now.saturating_add(PAYLOAD_RETRY_MILLIS).into()),
                RECENT_RETRY_PAGE,
                id_list(skip),
            ],
            |row| payload(connection, row),
        )?
        .collect()
}

fn id_list(ids: &[i64]) -> String {
    serde_json::to_string(ids).unwrap_or_else(|_| "[]".into())
}

#[derive(Clone, Copy, Default)]
pub struct ReplayCursor {
    after: i64,
    through: i64,
}

pub fn replay_payload(
    connection: &Connection,
    mut cursor: ReplayCursor,
    slot: usize,
    slots: usize,
    height: u64,
    now: u64,
) -> rusqlite::Result<(ReplayCursor, Option<Payload>)> {
    let (slot, slots) = partition(slot, slots)?;
    let height = i64::try_from(height).map_err(|_| invalid("invalid registration height"))?;
    if cursor.after == cursor.through {
        cursor.after = 0;
        cursor.through = connection.query_row(
            "SELECT COALESCE(MAX(block_id),0) FROM found_payload",
            [],
            |row| row.get(0),
        )?;
    }
    let mut query = connection.prepare_cached(
        "WITH page AS MATERIALIZED (
           SELECT block_id,retry_at FROM found_payload WHERE block_id>?1 AND block_id<=?2
           ORDER BY block_id LIMIT ?3
         )
         SELECT p.block_id,b.id IS NOT NULL FROM page p LEFT JOIN blocks b ON b.id=p.block_id
           AND p.block_id % ?4 = ?5 AND b.status<2 AND b.progress=0 AND b.height<?6 AND b.window_end>=?6
           AND (p.retry_at<=?7 OR p.retry_at>?8) ORDER BY p.block_id",
    )?;
    let mut rows = query.query(params![
        cursor.after,
        cursor.through,
        REPLAY_SCAN,
        slots,
        slot,
        height,
        crate::db::int(now.into()),
        crate::db::int(now.saturating_add(PAYLOAD_RETRY_MILLIS).into()),
    ])?;
    let start = cursor.after;
    while let Some(row) = rows.next()? {
        cursor.after = row.get(0)?;
        if row.get::<_, bool>(1)? {
            let selected = connection.query_row(
                "SELECT block_id,header,body FROM found_payload WHERE block_id=?1",
                [cursor.after],
                |row| payload(connection, row),
            )?;
            return Ok((cursor, Some(selected)));
        }
    }
    if cursor.after == start {
        cursor.after = cursor.through;
    }
    Ok((cursor, None))
}

fn partition(slot: usize, slots: usize) -> rusqlite::Result<(i64, i64)> {
    if slots == 0 || slots > 64 || slot >= slots {
        return Err(invalid("invalid outbox partition"));
    }
    Ok((slot as i64, slots as i64))
}

fn payload(connection: &Connection, row: &rusqlite::Row<'_>) -> rusqlite::Result<Payload> {
    let id: i64 = row.get(0)?;
    let header: Vec<u8> = row.get(1)?;
    let body: Vec<u8> = row.get(2)?;
    if body.len() * 2 > super::MAX_BODY_HEX {
        return Err(invalid("oversized durable work body"));
    }
    Ok(Payload {
        block: super::read_block(connection, id).map_err(|e| invalid(e.to_string()))?,
        header: header
            .try_into()
            .map_err(|_| invalid("malformed durable work header"))?,
        body_hex: hex::encode(body),
    })
}

/// Reconnect lookup only acknowledges the original authenticated address. It never creates work.
pub fn replay(
    connection: &Connection,
    job: Hash384,
    nonce: [u8; 32],
    address: &str,
) -> rusqlite::Result<Option<AcceptedReceipt>> {
    let mut row = None;
    for query in [
        "SELECT a.id,a.time,a.miner_id,a.worker_id,a.mode,a.weight,a.block_id
         FROM accepted_receipts a JOIN miners m ON m.id=a.miner_id
         WHERE a.job_id=?1 AND a.nonce=?2 AND m.address=?3 LIMIT 1",
        "SELECT a.id,a.time,a.miner_id,a.worker_id,a.mode,a.weight,a.block_id
         FROM accepted_work a JOIN miners m ON m.id=a.miner_id
         WHERE a.job_id=?1 AND a.nonce=?2 AND m.address=?3 LIMIT 1",
    ] {
        row = connection
            .prepare_cached(query)?
            .query_row(
                params![job.0.as_slice(), nonce.as_slice(), address],
                super::accepted_row,
            )
            .optional()?;
        if row.is_some() {
            break;
        }
    }
    row.map(|row| super::committed(connection, row).map_err(|e| invalid(e.to_string())))
        .transpose()
}

pub(super) fn invalid(message: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(message.into())
}
