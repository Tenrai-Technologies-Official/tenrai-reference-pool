//! Since when each miner has been due a payout, so that payout rounds take the longest waiting first.

use anyhow::Result;
use rusqlite::{Transaction, params};

/// Notes the miners whose unpaid balance reached the payout minimum and forgets those whose balance no longer does;
/// a noted miner keeps the time of the first look that found them due. Returns the rows it changed.
pub(super) fn note(transaction: &Transaction<'_>, minimum: u64, at: u64) -> Result<u64> {
    let minimum = i64::try_from(minimum)?;
    let forgotten = transaction
        .prepare_cached(
            "DELETE FROM payable_since WHERE miner_id NOT IN
             (SELECT miner_id FROM balances WHERE unpaid > 0 AND unpaid >= ?1)",
        )?
        .execute([minimum])?;
    let noted = transaction
        .prepare_cached(
            "INSERT OR IGNORE INTO payable_since (miner_id, since)
             SELECT miner_id, ?2 FROM balances WHERE unpaid > 0 AND unpaid >= ?1",
        )?
        .execute(params![minimum, i64::try_from(at)?])?;
    Ok(u64::try_from(forgotten + noted)?)
}

/// The miners a new payout covers no longer wait; one still due after it waits anew from the next look.
pub(super) fn forget(
    transaction: &Transaction<'_>,
    miners: impl IntoIterator<Item = u32>,
) -> Result<()> {
    let mut statement =
        transaction.prepare_cached("DELETE FROM payable_since WHERE miner_id = ?1")?;
    for miner in miners {
        statement.execute([miner])?;
    }
    Ok(())
}
