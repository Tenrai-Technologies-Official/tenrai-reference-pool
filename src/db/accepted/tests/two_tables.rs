use super::*;

const TO_OLDER_TABLE: &str = "INSERT INTO accepted_work(job_id,nonce,fingerprint,id,time,miner_id,worker_id,mode,weight,window_end,block_id)
     SELECT job_id,nonce,fingerprint,id,time,miner_id,worker_id,mode,weight,window_end,block_id FROM accepted_receipts;
     DELETE FROM accepted_receipts;";

fn totals(c: &Connection) -> (u64, u64, u64, u64, u64, u64) {
    c.query_row(
        "SELECT (SELECT COUNT(*) FROM accepted_work),(SELECT COUNT(*) FROM accepted_receipts),
         (SELECT COUNT(*) FROM shares),(SELECT COUNT(*) FROM blocks),(SELECT COUNT(*) FROM found_payload),
         (SELECT COALESCE(SUM(accepted),0) FROM workers)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
    )
    .unwrap()
}

fn sequence(c: &Connection) -> Option<String> {
    db::setting(c, "accepted_work_sequence").unwrap()
}

fn same_nonce_other_header(number: u64, nonce_of: u64) -> AcceptedWork {
    let mut work = request(number, Mode::Pplns, "first");
    work.header[248..256].copy_from_slice(&nonce_of.to_le_bytes());
    work.fingerprint = domain_hash(b"TRAI_POOL_ACCEPTED_WORK_V1", &[&work.header]);
    work
}

#[test]
fn a_proof_with_an_older_receipt_gets_that_receipt_back_and_no_second_credit() {
    let mut c = memory();
    let first = {
        let tx = c.transaction().unwrap();
        let mut work = request(1, Mode::Pplns, "first");
        found(&mut work);
        let receipt = apply(&tx, work).unwrap();
        tx.execute_batch(TO_OLDER_TABLE).unwrap();
        tx.commit().unwrap();
        receipt
    };
    let before = (totals(&c), sequence(&c));
    assert_eq!(before.0, (1, 0, 1, 1, 1, 1));
    for (mode, login) in [(Mode::Pplns, "first"), (Mode::Solo, "thief")] {
        let tx = c.transaction().unwrap();
        let mut work = request(1, mode, login);
        work.source = Some([99; 16]);
        work.window_end = 101;
        let again = apply(&tx, work).unwrap();
        tx.commit().unwrap();
        assert!(!again.fresh);
        assert_eq!(
            (again.id, again.miner, again.worker, again.mode, again.block),
            (
                first.id,
                first.miner,
                first.worker,
                first.mode,
                first.block.clone()
            )
        );
    }
    assert_eq!((totals(&c), sequence(&c)), before);
    assert_eq!(
        read::replay(&c, Hash384([7; 48]), first_nonce(1), "first")
            .unwrap()
            .map(|receipt| receipt.id),
        Some(first.id)
    );
    assert!(
        read::replay(&c, Hash384([7; 48]), first_nonce(1), "thief")
            .unwrap()
            .is_none()
    );
}

#[test]
fn a_job_and_nonce_stay_unique_across_both_tables() {
    let mut c = memory();
    {
        let tx = c.transaction().unwrap();
        apply(&tx, request(1, Mode::Pplns, "first")).unwrap();
        tx.commit().unwrap();
    }
    let before = (totals(&c), sequence(&c));
    {
        let tx = c.transaction().unwrap();
        assert!(apply(&tx, same_nonce_other_header(2, 1)).is_err());
    }
    assert_eq!((totals(&c), sequence(&c)), before);
    c.execute_batch(TO_OLDER_TABLE).unwrap();
    let before = (totals(&c), sequence(&c));
    {
        let tx = c.transaction().unwrap();
        let error = apply(&tx, same_nonce_other_header(3, 1)).unwrap_err();
        assert!(
            error.to_string().contains("older accepted-work receipt"),
            "{error:#}"
        );
    }
    assert_eq!((totals(&c), sequence(&c)), before);
    let tx = c.transaction().unwrap();
    assert!(apply(&tx, same_nonce_other_header(4, 4)).unwrap().fresh);
    tx.commit().unwrap();
    assert_eq!(totals(&c).1, 1);
}

#[test]
fn a_new_receipt_is_kept_under_its_header_anchor_and_found_again_through_it() {
    let mut c = memory();
    let mut work = request(1, Mode::Solo, "first");
    work.header[51..59].copy_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
    work.header[59..99].fill(9);
    work.fingerprint = domain_hash(b"TRAI_POOL_ACCEPTED_WORK_V1", &[&work.header]);
    let (header, fingerprint) = (work.header, work.fingerprint);
    {
        let tx = c.transaction().unwrap();
        assert!(apply(&tx, work).unwrap().fresh);
        tx.commit().unwrap();
    }
    let anchor: Vec<u8> = c
        .query_row("SELECT anchor FROM accepted_receipts", [], |r| r.get(0))
        .unwrap();
    assert_eq!(anchor, [1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(receipt_anchor(&header), [1, 2, 3, 4, 5, 6, 7, 8]);
    assert!(
        super::super::receipt(&c, receipt_anchor(&header), fingerprint)
            .unwrap()
            .is_some()
    );
    assert!(
        super::super::receipt(&c, [0; 8], fingerprint)
            .unwrap()
            .is_none()
    );
}

#[test]
fn an_older_database_gains_the_new_table_and_keeps_its_receipts_binding() {
    let path = temp_path("accepted-two-tables").with_extension("sqlite");
    let first = {
        let mut c = db::connect(&path, false).unwrap();
        db::migrate(&mut c).unwrap();
        let tx = c.transaction().unwrap();
        let mut work = request(1, Mode::Pplns, "first");
        found(&mut work);
        let receipt = apply(&tx, work).unwrap();
        tx.execute_batch(TO_OLDER_TABLE).unwrap();
        tx.execute_batch(
            "DROP INDEX accepted_receipts_retirement; DROP INDEX accepted_receipts_replay;
             DROP INDEX accepted_receipts_block; DROP TABLE accepted_receipts;",
        )
        .unwrap();
        tx.pragma_update(None, "user_version", db::PREVIOUS_SCHEMA_VERSION)
            .unwrap();
        tx.commit().unwrap();
        receipt
    };
    for _ in 0..2 {
        let mut c = db::connect(&path, false).unwrap();
        db::migrate(&mut c).unwrap();
        let tables: u64 = c
            .query_row(
                "SELECT COUNT(*) FROM sqlite_schema WHERE name IN
                 ('accepted_receipts','accepted_receipts_retirement','accepted_receipts_replay','accepted_receipts_block')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tables, 4);
        let tx = c.transaction().unwrap();
        let again = apply(&tx, request(1, Mode::Solo, "thief")).unwrap();
        tx.commit().unwrap();
        assert!(!again.fresh);
        assert_eq!(again.id, first.id);
        assert_eq!(totals(&c), (1, 0, 1, 1, 1, 1));
    }
    remove(&path);
}

const RECEIPT_ROWS: &str = "SELECT fingerprint,job_id,nonce,id,time,miner_id,worker_id,mode,weight,window_end,block_id FROM ";

type ReceiptRow = (
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    Option<i64>,
);

fn receipt_rows(c: &Connection, table: &str) -> Vec<ReceiptRow> {
    c.prepare(&format!("{RECEIPT_ROWS}{table} ORDER BY id"))
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
                r.get(9)?,
                r.get(10)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn schema_version(c: &Connection) -> i64 {
    c.pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap()
}

fn has_table(c: &Connection, name: &str) -> bool {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1)",
        [name],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn the_downgrade_hands_every_receipt_to_the_older_table_before_it_sets_schema_6() {
    let path = temp_path("accepted-downgrade").with_extension("sqlite");
    let (expected, first) = {
        let mut c = db::connect(&path, false).unwrap();
        db::migrate(&mut c).unwrap();
        assert_eq!(schema_version(&c), db::SCHEMA_VERSION);
        let tx = c.transaction().unwrap();
        let mut work = request(1, Mode::Pplns, "first");
        found(&mut work);
        apply(&tx, work).unwrap();
        tx.execute_batch(TO_OLDER_TABLE).unwrap();
        let first = apply(&tx, request(2, Mode::Solo, "second")).unwrap();
        apply(&tx, request(3, Mode::Pplns, "first")).unwrap();
        tx.commit().unwrap();
        let mut expected = receipt_rows(&c, "accepted_work");
        expected.extend(receipt_rows(&c, "accepted_receipts"));
        expected.sort_by_key(|row| row.3);
        assert_eq!((expected.len(), totals(&c).1), (3, 2));
        (expected, first)
    };
    assert_eq!(db::downgrade(&path).unwrap(), db::PREVIOUS_SCHEMA_VERSION);
    {
        let c = db::connect(&path, false).unwrap();
        assert_eq!(schema_version(&c), db::PREVIOUS_SCHEMA_VERSION);
        assert!(!has_table(&c, "accepted_receipts"));
        assert_eq!(receipt_rows(&c, "accepted_work"), expected);
    }
    let mut c = db::connect(&path, false).unwrap();
    db::migrate(&mut c).unwrap();
    assert_eq!(schema_version(&c), db::SCHEMA_VERSION);
    let before = (totals(&c), sequence(&c));
    let tx = c.transaction().unwrap();
    let again = apply(&tx, request(2, Mode::Pplns, "thief")).unwrap();
    tx.commit().unwrap();
    assert!(!again.fresh);
    assert_eq!(again.id, first.id);
    assert_eq!((totals(&c), sequence(&c)), before);
    drop(c);
    remove(&path);
}

#[test]
fn a_downgrade_that_cannot_hand_over_every_receipt_leaves_schema_7_whole() {
    let path = temp_path("accepted-downgrade-refused").with_extension("sqlite");
    {
        let mut c = db::connect(&path, false).unwrap();
        db::migrate(&mut c).unwrap();
        let tx = c.transaction().unwrap();
        apply(&tx, request(1, Mode::Pplns, "first")).unwrap();
        tx.execute_batch(
            "INSERT INTO accepted_work(job_id,nonce,fingerprint,id,time,miner_id,worker_id,mode,weight,window_end,block_id)
             SELECT job_id,nonce,fingerprint,id,time,miner_id,worker_id,mode,weight,window_end,block_id FROM accepted_receipts",
        )
        .unwrap();
        tx.commit().unwrap();
    }
    assert!(db::downgrade(&path).is_err());
    let c = db::connect(&path, false).unwrap();
    assert_eq!(schema_version(&c), db::SCHEMA_VERSION);
    assert_eq!(
        (
            receipt_rows(&c, "accepted_work").len(),
            receipt_rows(&c, "accepted_receipts").len()
        ),
        (1, 1)
    );
    drop(c);
    remove(&path);
}

struct WalPages {
    frames: usize,
    distinct: usize,
}

fn wal_pages(path: &std::path::Path) -> WalPages {
    let mut name = path.as_os_str().to_owned();
    name.push("-wal");
    let wal = std::fs::read(std::path::PathBuf::from(name)).unwrap();
    let page = u32::from_be_bytes(wal[8..12].try_into().unwrap()) as usize;
    let salt = &wal[16..24];
    let (mut frames, mut pages) = (0, std::collections::BTreeSet::new());
    let mut at = 32;
    while at + 24 + page <= wal.len() && &wal[at + 8..at + 16] == salt {
        frames += 1;
        pages.insert(u32::from_be_bytes(wal[at..at + 4].try_into().unwrap()));
        at += 24 + page;
    }
    WalPages {
        frames,
        distinct: pages.len(),
    }
}

fn bench_bytes(domain: &[u8], number: u64) -> [u8; 48] {
    domain_hash(domain, &[&number.to_be_bytes()]).0
}

/// One receipt in the older layout, or in the new one with its cut anchor and timed job id.
fn bench_receipt(c: &Connection, newer: bool, number: u64) {
    let fingerprint = bench_bytes(b"bench-fingerprint", number);
    let mut nonce = [0; 32];
    nonce[..8].copy_from_slice(&number.to_be_bytes());
    let time = i64::try_from(number * 13).unwrap();
    // Fifty sessions each get a job every 200 receipts, issued at the same moment.
    let job_number = number / 200 * 50 + number % 50;
    if newer {
        let mut job = bench_bytes(b"bench-job", job_number);
        job[..8].copy_from_slice(&(number / 200 * 200 * 13).to_be_bytes());
        let anchor = &bench_bytes(b"bench-anchor", number / 185)[..8];
        c.prepare_cached(
            "INSERT INTO accepted_receipts(anchor,fingerprint,job_id,nonce,id,time,miner_id,worker_id,mode,weight,window_end)
             VALUES(?1,?2,?3,?4,?5,?6,1,1,0,1,1)",
        )
        .unwrap()
        .execute(rusqlite::params![
            anchor,
            fingerprint.as_slice(),
            job.as_slice(),
            nonce.as_slice(),
            number,
            time
        ])
        .unwrap();
    } else {
        let job = bench_bytes(b"bench-job", job_number);
        c.prepare_cached(
            "INSERT INTO accepted_work(fingerprint,job_id,nonce,id,time,miner_id,worker_id,mode,weight,window_end)
             VALUES(?1,?2,?3,?4,?5,1,1,0,1,1)",
        )
        .unwrap()
        .execute(rusqlite::params![
            fingerprint.as_slice(),
            job.as_slice(),
            nonce.as_slice(),
            number,
            time
        ])
        .unwrap();
    }
}

#[test]
#[ignore = "receipt layout write benchmark"]
fn receipt_layout_wal_benchmark() {
    const KEPT: u64 = 400_000;
    const COMMITS: u64 = 450;
    const PER_COMMIT: u64 = 3;
    const PRUNE_EVERY: u64 = 37;
    let path = temp_path("receipt-layout-bench").with_extension("sqlite");
    let mut c = db::connect(&path, false).unwrap();
    db::migrate(&mut c).unwrap();
    for newer in [false, true] {
        let started = std::time::Instant::now();
        for chunk in (1..=KEPT).collect::<Vec<_>>().chunks(50_000) {
            let tx = c.transaction().unwrap();
            for &number in chunk {
                bench_receipt(&tx, newer, number);
            }
            tx.commit().unwrap();
        }
        let filled = started.elapsed();
        c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();
        let (table, key) = if newer {
            ("accepted_receipts", "anchor,fingerprint")
        } else {
            ("accepted_work", "fingerprint")
        };
        let prune = format!(
            "DELETE FROM {table} WHERE ({key}) IN (SELECT {key} FROM {table} WHERE time<?1 AND window_end<2 LIMIT 128)"
        );
        let started = std::time::Instant::now();
        let mut number = KEPT;
        for commit in 1..=COMMITS {
            let tx = c.transaction().unwrap();
            for _ in 0..PER_COMMIT {
                number += 1;
                bench_receipt(&tx, newer, number);
            }
            tx.commit().unwrap();
            if commit % PRUNE_EVERY == 0 {
                c.execute(&prune, [i64::MAX]).unwrap();
            }
        }
        let written = started.elapsed();
        let pages = wal_pages(&path);
        println!(
            "{table}: fill {filled:?}, {COMMITS} commits of {PER_COMMIT} receipts with pruning in {written:?}: \
             {} WAL frames, {} distinct pages ({:.1} frames and {:.2} distinct pages per receipt)",
            pages.frames,
            pages.distinct,
            pages.frames as f64 / (COMMITS * PER_COMMIT) as f64,
            pages.distinct as f64 / (COMMITS * PER_COMMIT) as f64,
        );
        c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();
        c.execute_batch(&format!("DELETE FROM {table}")).unwrap();
        c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();
    }
    drop(c);
    remove(&path);
}
