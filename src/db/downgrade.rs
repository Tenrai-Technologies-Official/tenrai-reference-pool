//! Transactional rollback to the previous pool schema.
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, TransactionBehavior};
use std::path::Path;

/// Downgrade one schema version and return the new version.
pub fn downgrade(path: &Path) -> Result<i64> {
    ensure!(
        path.is_file(),
        "there is no pool database at {}",
        path.display()
    );
    let (path, _owner) = super::process_owner::ProcessOwner::acquire(path)?;
    let mut connection = super::connect(&path, false)?;
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let back = match version {
        super::SCHEMA_VERSION => {
            receipts_to_older_table(&transaction)?;
            super::PREVIOUS_SCHEMA_VERSION
        }
        super::PREVIOUS_SCHEMA_VERSION => {
            super::payload_layout::to_hex(&transaction)?;
            super::HEX_PAYLOAD_SCHEMA_VERSION
        }
        _ => bail!(
            "the database has schema version {version}; only versions {} and {} go back one step",
            super::SCHEMA_VERSION,
            super::PREVIOUS_SCHEMA_VERSION
        ),
    };
    transaction.pragma_update(None, "user_version", back)?;
    transaction.commit()?;
    Ok(back)
}

/// Move and verify receipts before dropping the newer table.
fn receipts_to_older_table(connection: &Connection) -> Result<()> {
    let moved = connection
        .execute(
            "INSERT INTO accepted_work(job_id,nonce,fingerprint,id,time,miner_id,worker_id,mode,weight,window_end,block_id)
             SELECT job_id,nonce,fingerprint,id,time,miner_id,worker_id,mode,weight,window_end,block_id
             FROM accepted_receipts",
            [],
        )
        .context("a receipt cannot move to accepted_work")?;
    let rows: usize =
        connection.query_row("SELECT COUNT(*) FROM accepted_receipts", [], |row| {
            row.get(0)
        })?;
    ensure!(
        moved == rows,
        "the receipt move copied {moved} of {rows} receipts"
    );
    let differing: i64 = connection.query_row(
        "SELECT COUNT(*) FROM accepted_receipts r LEFT JOIN accepted_work a ON a.fingerprint=r.fingerprint
         WHERE a.fingerprint IS NULL OR a.job_id IS NOT r.job_id OR a.nonce IS NOT r.nonce
            OR a.id IS NOT r.id OR a.time IS NOT r.time OR a.miner_id IS NOT r.miner_id
            OR a.worker_id IS NOT r.worker_id OR a.mode IS NOT r.mode OR a.weight IS NOT r.weight
            OR a.window_end IS NOT r.window_end OR a.block_id IS NOT r.block_id",
        [],
        |row| row.get(0),
    )?;
    ensure!(differing == 0, "{differing} receipts differ after the move");
    connection.execute_batch("DROP TABLE accepted_receipts")?;
    Ok(())
}
