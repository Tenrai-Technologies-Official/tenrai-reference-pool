use super::*;

const HISTORY_ROWS: usize = 128;

pub(super) enum BlockTrim {
    Age(u64),
    Count(u64),
}

pub(super) fn block_candidates(
    connection: &Connection,
    rule: BlockTrim,
) -> rusqlite::Result<Vec<(i64, String)>> {
    let (query, bound) = match rule {
        BlockTrim::Age(before) => (
            "SELECT id,hash FROM blocks WHERE found_at < ?1 AND status >= 2
             AND NOT EXISTS(SELECT 1 FROM accepted_work a WHERE a.block_id=blocks.id)
             AND NOT EXISTS(SELECT 1 FROM accepted_receipts r WHERE r.block_id=blocks.id) LIMIT ?2",
            before,
        ),
        // Blocks newer than the oldest receipt still have theirs, so the scan starts below it.
        BlockTrim::Count(keep) => (
            "SELECT id,hash FROM blocks INDEXED BY blocks_found
             WHERE found_at < (SELECT COALESCE(MIN(oldest), 9223372036854775807) FROM (
                SELECT MIN(time) AS oldest FROM accepted_work
                UNION ALL SELECT MIN(time) FROM accepted_receipts))
             AND status >= 2
             AND NOT EXISTS(SELECT 1 FROM accepted_work a WHERE a.block_id=blocks.id)
             AND NOT EXISTS(SELECT 1 FROM accepted_receipts r WHERE r.block_id=blocks.id)
             AND id < (SELECT id FROM blocks WHERE status >= 2 ORDER BY id DESC LIMIT 1 OFFSET ?1)
             LIMIT ?2",
            keep.saturating_sub(1),
        ),
    };
    connection
        .prepare_cached(query)?
        .query_map(params![int(bound.into()), TRIM_ROWS as i64], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect()
}

pub(super) fn delete_blocks(
    transaction: &Transaction<'_>,
    candidates: &[(i64, String)],
    hashes: &mut Vec<Hash384>,
) -> Result<usize> {
    anyhow::ensure!(
        candidates.len() <= TRIM_ROWS,
        "too many block trim candidates"
    );
    let mut statement = transaction.prepare_cached(
        "DELETE FROM blocks WHERE id=?1 AND hash=?2 AND status>=2
         AND NOT EXISTS(SELECT 1 FROM accepted_work a WHERE a.block_id=blocks.id)
         AND NOT EXISTS(SELECT 1 FROM accepted_receipts r WHERE r.block_id=blocks.id)",
    )?;
    let mut removed = 0;
    for (id, hash) in candidates {
        if statement.execute(params![id, hash])? != 0 {
            removed += 1;
            hashes.extend(Hash384::from_hex(hash));
        }
    }
    Ok(removed)
}

pub(super) fn prune(
    transaction: &Transaction<'_>,
    shares: u64,
    hashrate: u64,
    splits: u64,
    sources: u64,
    receipts: u64,
    height: u64,
) -> Result<bool> {
    let mut more = prune_shares(transaction, shares)?;
    for (sql, cutoff) in [
        (
            "DELETE FROM share_sources WHERE (miner_id,source) IN (SELECT miner_id,source FROM share_sources WHERE last_seen<?1 LIMIT ?2)",
            sources,
        ),
        (
            "DELETE FROM hashrate WHERE (miner_id,bucket,mode) IN (SELECT miner_id,bucket,mode FROM hashrate WHERE bucket<?1 LIMIT ?2)",
            hashrate,
        ),
        (
            "UPDATE blocks SET split=NULL WHERE id IN (SELECT id FROM blocks WHERE status>=2 AND split IS NOT NULL AND COALESCE(done_at,found_at)<?1 LIMIT ?2)",
            splits,
        ),
    ] {
        more |= transaction.execute(sql, params![int(cutoff.into()), HISTORY_ROWS as i64])?
            == HISTORY_ROWS;
    }
    // Age alone is insufficient: if the node stops advancing, the same proof remains valid.
    // Never retire a receipt before its actual registration window has closed.
    // Publish closure in the same transaction as receipt deletion. Async verification or
    // a preverified writer queue item must not resurrect a just-forgotten canonical proof.
    super::super::accepted::close_windows_before(transaction, height)?;
    for sql in [
        "DELETE FROM accepted_work WHERE fingerprint IN (SELECT fingerprint FROM accepted_work
         WHERE time<?1 AND window_end<?2 LIMIT ?3)",
        "DELETE FROM accepted_receipts WHERE (anchor,fingerprint) IN (
         SELECT anchor,fingerprint FROM accepted_receipts WHERE time<?1 AND window_end<?2 LIMIT ?3)",
    ] {
        more |= transaction.prepare_cached(sql)?.execute(params![
            int(receipts.into()),
            int(height.into()),
            HISTORY_ROWS as i64
        ])? == HISTORY_ROWS;
    }
    Ok(more)
}

fn prune_shares(transaction: &Transaction<'_>, before: u64) -> Result<bool> {
    let cutoff = int(before.into());
    let eligible: usize = transaction
        .prepare_cached(
            "SELECT count(*) FROM (
                SELECT id FROM shares INDEXED BY shares_time WHERE time<?1 LIMIT ?2
             )",
        )?
        .query_row(params![cutoff, HISTORY_ROWS as i64 + 1], |row| row.get(0))?;
    let sql = match eligible {
        0 => return Ok(false),
        1..=HISTORY_ROWS => {
            "DELETE FROM shares WHERE id IN (
                SELECT id FROM shares INDEXED BY shares_time WHERE time<?1 LIMIT ?2
             ) RETURNING time"
        }
        _ => {
            "DELETE FROM shares WHERE id IN (
                SELECT id FROM shares WHERE time<?1 ORDER BY id LIMIT ?2
             ) RETURNING time"
        }
    };
    let mut statement = transaction.prepare_cached(sql)?;
    let mut retired = None;
    let mut count = 0;
    for time in statement.query_map(params![cutoff, HISTORY_ROWS as i64], |row| {
        row.get::<_, i64>(0)
    })? {
        let time = time?;
        retired = Some(retired.map_or(time, |last: i64| last.max(time)));
        count += 1;
    }
    if let Some(retired) = retired {
        let known = crate::db::setting(transaction, "shares_pruned_through")?
            .map(|v| v.parse::<u64>())
            .transpose()?
            .unwrap_or(0);
        crate::db::put_setting(
            transaction,
            "shares_pruned_through",
            &u64::try_from(retired)?.max(known).to_string(),
        )?;
    }
    Ok(count == HISTORY_ROWS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn work_history_retires_bounded_rows_without_advancing_past_open_receipts() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(crate::db::SCHEMA).unwrap();
        let end = HISTORY_ROWS as i64 + 2;
        connection
            .execute(
                "WITH RECURSIVE seq(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM seq WHERE id<?1)
                 INSERT INTO shares SELECT id,CASE WHEN id=?1-1 THEN 1 ELSE 200+id END,1,1,42 FROM seq",
                [end],
            )
            .unwrap();
        connection
            .execute(
                "WITH RECURSIVE seq(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM seq WHERE id<?1)
                 INSERT INTO accepted_work(job_id,nonce,fingerprint,id,time,miner_id,worker_id,mode,weight,window_end)
                 SELECT CAST(printf('%048d',id) AS BLOB),zeroblob(32),CAST(printf('%048d',id) AS BLOB),
                        id,500,1,1,0,42,CASE WHEN id=?1 THEN 10 ELSE 9 END FROM seq",
                [end],
            )
            .unwrap();
        let remaining = |connection: &Connection| {
            connection
                .query_row(
                    "SELECT (SELECT MIN(id) FROM shares), (SELECT COUNT(*) FROM accepted_work)",
                    [],
                    |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, u64>(1)?)),
                )
                .unwrap()
        };
        let transaction = connection.transaction().unwrap();
        assert!(prune(&transaction, 1_000, 0, 0, 0, 1_000, 10).unwrap());
        transaction.commit().unwrap();
        assert_eq!(remaining(&connection), (Some(end - 1), 2));
        assert_eq!(
            crate::db::setting(&connection, "shares_pruned_through").unwrap(),
            Some((200 + end - 2).to_string())
        );
        assert_eq!(
            crate::db::accepted::closed_windows_before(&connection).unwrap(),
            10
        );
        let transaction = connection.transaction().unwrap();
        assert!(!prune(&transaction, 1_000, 0, 0, 0, 1_000, 10).unwrap());
        transaction.commit().unwrap();
        assert_eq!(remaining(&connection), (None, 1));
    }

    #[test]
    fn sparse_share_retirement_keeps_newer_rows_and_monotone_horizon() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(crate::db::SCHEMA).unwrap();
        connection
            .execute_batch(
                "INSERT INTO shares VALUES
                 (1, 200, 1, 1, 42), (2, 60, 1, 1, 42),
                 (3, 80, 1, 1, 42), (4, 201, 1, 1, 42);",
            )
            .unwrap();
        crate::db::put_setting(&connection, "shares_pruned_through", "90").unwrap();

        let transaction = connection.transaction().unwrap();
        assert!(!prune_shares(&transaction, 100).unwrap());
        transaction.commit().unwrap();
        let shares: Vec<i64> = connection
            .prepare("SELECT id FROM shares ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(shares, vec![1, 4]);
        assert_eq!(
            crate::db::setting(&connection, "shares_pruned_through").unwrap(),
            Some("90".to_string())
        );
    }

    #[test]
    fn a_trim_plan_preserves_restored_ids_and_new_receipt_references() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(crate::db::SCHEMA).unwrap();
        connection
            .execute_batch(
                "INSERT INTO blocks(id,hash,mode,status,miner_id,worker_id,height,window_end,
                 found_at,network_difficulty,round_work,fee_bps)
                 VALUES (1,printf('%096x',1),0,2,1,1,1,10,1,10,10,0),
                        (2,printf('%096x',2),0,2,1,1,1,10,1,10,10,0),
                        (3,printf('%096x',3),0,2,1,1,1,10,1,10,10,0);",
            )
            .unwrap();
        let candidates = block_candidates(&connection, BlockTrim::Age(2)).unwrap();
        assert_eq!(candidates.len(), 3);

        let transaction = connection.transaction().unwrap();
        transaction
            .execute_batch(
                "UPDATE blocks SET hash=printf('%096x',4) WHERE id=1;
                 INSERT INTO accepted_work(job_id,nonce,fingerprint,id,time,miner_id,worker_id,
                    mode,weight,window_end,block_id)
                 VALUES(zeroblob(48),zeroblob(32),zeroblob(48),1,1,1,1,0,1,10,2);",
            )
            .unwrap();
        let mut removed = Vec::new();
        assert_eq!(
            delete_blocks(&transaction, &candidates, &mut removed).unwrap(),
            1
        );
        assert_eq!(
            removed,
            [Hash384::from_hex(&format!("{:096x}", 3)).unwrap()]
        );
        transaction.commit().unwrap();
        assert_eq!(
            connection
                .query_row(
                    "SELECT group_concat(id) FROM (SELECT id FROM blocks ORDER BY id)",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .unwrap(),
            "1,2"
        );
    }

    fn receipts(
        connection: &Connection,
        table: &str,
        from: i64,
        to: i64,
        time: i64,
        window_end: i64,
    ) {
        let columns = if table == "accepted_receipts" {
            "anchor,fingerprint,job_id,nonce,id,time,miner_id,worker_id,mode,weight,window_end"
        } else {
            "fingerprint,job_id,nonce,id,time,miner_id,worker_id,mode,weight,window_end"
        };
        let anchor = if table == "accepted_receipts" {
            "zeroblob(8),"
        } else {
            ""
        };
        connection
            .execute(
                &format!(
                    "WITH RECURSIVE seq(id) AS (SELECT ?1 UNION ALL SELECT id+1 FROM seq WHERE id<?2)
                     INSERT INTO {table}({columns})
                     SELECT {anchor}CAST(printf('%048d',id) AS BLOB),CAST(printf('%048d',id) AS BLOB),
                            zeroblob(32),id,?3,1,1,0,42,?4 FROM seq"
                ),
                params![from, to, time, window_end],
            )
            .unwrap();
    }

    fn counts(connection: &Connection) -> (u64, u64) {
        connection
            .query_row(
                "SELECT (SELECT COUNT(*) FROM accepted_work),(SELECT COUNT(*) FROM accepted_receipts)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    }

    #[test]
    fn receipts_of_both_tables_retire_in_bounded_steps_only_after_their_window_closed() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(crate::db::SCHEMA).unwrap();
        let rows = HISTORY_ROWS as i64;
        receipts(&connection, "accepted_work", 1, rows + 1, 500, 9);
        receipts(
            &connection,
            "accepted_receipts",
            rows + 2,
            2 * rows + 2,
            500,
            9,
        );
        receipts(
            &connection,
            "accepted_receipts",
            2 * rows + 3,
            2 * rows + 3,
            500,
            10,
        );
        receipts(
            &connection,
            "accepted_receipts",
            2 * rows + 4,
            2 * rows + 4,
            2_000,
            9,
        );
        let transaction = connection.transaction().unwrap();
        assert!(prune(&transaction, 0, 0, 0, 0, 1_000, 10).unwrap());
        transaction.commit().unwrap();
        assert_eq!(counts(&connection), (1, 3));
        let transaction = connection.transaction().unwrap();
        assert!(!prune(&transaction, 0, 0, 0, 0, 1_000, 10).unwrap());
        transaction.commit().unwrap();
        assert_eq!(
            counts(&connection),
            (0, 2),
            "an open window and a recent receipt stay"
        );
        assert_eq!(
            crate::db::accepted::closed_windows_before(&connection).unwrap(),
            10
        );
    }

    #[test]
    fn a_block_with_a_receipt_in_either_table_is_never_trimmed() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(crate::db::SCHEMA).unwrap();
        connection
            .execute_batch(
                "INSERT INTO blocks(id,hash,mode,status,miner_id,worker_id,height,window_end,
                 found_at,network_difficulty,round_work,fee_bps)
                 VALUES (1,printf('%096x',1),0,2,1,1,1,10,1,10,10,0),
                        (2,printf('%096x',2),0,2,1,1,1,10,1,10,10,0),
                        (3,printf('%096x',3),0,2,1,1,1,10,1,10,10,0),
                        (4,printf('%096x',4),0,2,1,1,1,10,9,10,10,0);
                 INSERT INTO accepted_work(job_id,nonce,fingerprint,id,time,miner_id,worker_id,
                    mode,weight,window_end,block_id)
                 VALUES(zeroblob(48),zeroblob(32),zeroblob(48),1,5,1,1,0,1,10,1);
                 INSERT INTO accepted_receipts(anchor,fingerprint,job_id,nonce,id,time,miner_id,
                    worker_id,mode,weight,window_end,block_id)
                 VALUES(zeroblob(8),zeroblob(48),zeroblob(48),zeroblob(32),2,3,1,1,0,1,10,2);",
            )
            .unwrap();
        let ids = |candidates: Vec<(i64, String)>| {
            candidates.into_iter().map(|(id, _)| id).collect::<Vec<_>>()
        };
        assert_eq!(
            ids(block_candidates(&connection, BlockTrim::Age(10)).unwrap()),
            [3, 4]
        );
        assert_eq!(
            ids(block_candidates(&connection, BlockTrim::Count(1)).unwrap()),
            [3],
            "blocks found after the oldest receipt of either table keep theirs"
        );
        let candidates = [1, 2, 3].map(|id| (id, format!("{id:096x}")));
        let transaction = connection.transaction().unwrap();
        let mut removed = Vec::new();
        assert_eq!(
            delete_blocks(&transaction, &candidates, &mut removed).unwrap(),
            1
        );
        transaction.commit().unwrap();
        assert_eq!(
            removed,
            [Hash384::from_hex(&format!("{:096x}", 3)).unwrap()]
        );
    }
}
