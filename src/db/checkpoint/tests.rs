use super::*;
use crate::db::{self, Op, READERS};

#[test]
fn schedule_reacts_to_wal_growth_and_writer_reuse() {
    let mut schedule = Schedule::default();
    let frame_bytes = 4_120;
    assert!(!schedule.due(WAL_POLL, WAL_GROWTH_BYTES - 1));
    assert!(schedule.due(WAL_POLL, WAL_GROWTH_BYTES));
    schedule.record(WAL_GROWTH_BYTES, frame_bytes, Some((false, 2_100, 1_000)));
    assert!(schedule.due(WAL_POLL, WAL_GROWTH_BYTES));
    schedule.record(WAL_GROWTH_BYTES, frame_bytes, Some((false, 2_100, 2_100)));
    assert!(schedule.due(WAL_POLL, WAL_GROWTH_BYTES));
    schedule.record(WAL_GROWTH_BYTES, frame_bytes, Some((false, 4, 4)));
    assert!(!schedule.due(WAL_POLL, WAL_GROWTH_BYTES));
    assert!(schedule.due(CHECKPOINT_EVERY, WAL_GROWTH_BYTES));
    assert!(schedule.due(WAL_POLL, 2 * WAL_GROWTH_BYTES));
    schedule.record(
        2 * WAL_GROWTH_BYTES,
        frame_bytes,
        Some((false, 2_200, 1_000)),
    );
    assert!(!schedule.due(WAL_POLL, WAL_GROWTH_BYTES));
    assert!(schedule.due(CHECKPOINT_EVERY, WAL_GROWTH_BYTES));
}

#[test]
fn schedule_backs_off_blocked_stalled_and_failed_checkpoints() {
    let mut schedule = Schedule::default();
    let bytes = WAL_GROWTH_BYTES;
    let frame_bytes = 4_120;
    schedule.record(bytes, frame_bytes, Some((true, -1, -1)));
    assert!(!schedule.due(WAL_POLL, 2 * bytes));
    assert!(schedule.due(WAL_POLL * 2, bytes));

    schedule.record(bytes, frame_bytes, None);
    assert!(!schedule.due(WAL_POLL * 2, 2 * bytes));
    assert!(schedule.due(WAL_POLL * 4, bytes));

    for _ in 0..10 {
        schedule.record(bytes, frame_bytes, Some((false, 2_100, 0)));
    }
    assert!(!schedule.due(MAX_BACKOFF - WAL_POLL, 2 * bytes));
    assert!(schedule.due(MAX_BACKOFF, bytes));
    schedule.record(bytes, frame_bytes, Some((false, 2_100, 1_000)));
    assert!(schedule.due(WAL_POLL, bytes));
    schedule.record(bytes, frame_bytes, Some((false, 2_100, 2_100)));
    schedule.record(bytes, frame_bytes, Some((false, 2_100, 2_100)));
    assert!(!schedule.due(WAL_POLL, bytes));
    assert!(schedule.due(CHECKPOINT_EVERY, bytes));
}

#[test]
fn checkpoint_backfills_without_truncating_the_wal() {
    let path = crate::test_support::temp_path("checkpoint-active-reader").with_extension("sqlite");
    let wal = path.with_extension("sqlite-wal");
    let writer = db::connect(&path, false).unwrap();
    let checkpoint = db::connect(&path, false).unwrap();
    checkpoint.busy_timeout(Duration::ZERO).unwrap();
    let reader = db::connect(&path, true).unwrap();
    writer
        .pragma_update(None, "journal_size_limit", 16_384)
        .unwrap();
    writer
        .execute_batch(
            "CREATE TABLE work (id INTEGER PRIMARY KEY, payload BLOB);
         INSERT INTO work VALUES(1,zeroblob(65536));",
        )
        .unwrap();
    let count = || {
        reader
            .query_row("SELECT COUNT(*) FROM work", [], |row| row.get::<_, u64>(0))
            .unwrap()
    };
    reader.execute_batch("BEGIN").unwrap();
    assert_eq!(count(), 1);
    writer
        .execute("INSERT INTO work VALUES(2,zeroblob(65536))", [])
        .unwrap();

    let (_, frames, copied) = checkpoint_once(&checkpoint).unwrap();
    assert!(frames > copied);
    assert_eq!(count(), 1);
    reader.execute_batch("ROLLBACK").unwrap();
    let allocated = std::fs::metadata(&wal).unwrap().len();
    assert!(allocated > 16_384);
    let (busy, frames, copied) = checkpoint_once(&checkpoint).unwrap();
    assert!(!busy && frames > 0);
    assert_eq!(frames, copied);
    assert_eq!(std::fs::metadata(&wal).unwrap().len(), allocated);

    writer
        .execute("INSERT INTO work VALUES(3,zeroblob(0))", [])
        .unwrap();
    assert_eq!(count(), 3);
    assert!(std::fs::metadata(&wal).unwrap().len() < allocated);
    drop((reader, checkpoint, writer));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn checkpoint_worker_and_connection_are_physically_drained_by_the_last_owner() {
    let connection = Connection::open_in_memory().unwrap();
    let owner = Owner::start(connection, Path::new(":memory:"), None).unwrap();
    let finished = Arc::downgrade(&owner.stop);
    let held = Arc::clone(&owner);
    drop(owner);
    assert!(finished.upgrade().is_some());
    drop(held); // Joins the actual worker; this is not a logical stopped flag.
    assert!(finished.upgrade().is_none());
}

#[tokio::test]
async fn repeated_database_open_drop_reopen_releases_each_checkpoint_and_keeps_committed_rows() {
    let path = crate::test_support::temp_path("checkpoint-lifetime").with_extension("sqlite");
    for round in 0..8 {
        let (writer, reader, worker) = db::open(&path).unwrap();
        let finished = Arc::downgrade(&reader.inner._checkpoint.stop);
        writer.send(Op::Setting {
            key: "resource-round",
            value: round.to_string(),
        });
        writer.flush().await;
        assert_eq!(
            reader
                .read(|connection| db::setting(connection, "resource-round"))
                .await
                .unwrap(),
            Some(round.to_string())
        );
        drop(writer);
        drop(reader);
        worker.join().unwrap();
        assert!(
            finished.upgrade().is_none(),
            "no checkpoint thread may retain the database after close"
        );
    }
    // No owned writer/read/checkpoint connection remains. Exercise the Windows-relevant file lifetime too.
    let renamed = path.with_extension("closed.sqlite");
    std::fs::rename(&path, &renamed).unwrap();
    let connection = Connection::open(&renamed).unwrap();
    assert_eq!(
        db::setting(&connection, "resource-round").unwrap(),
        Some("7".into())
    );
    drop(connection);
    std::fs::remove_file(renamed).unwrap();
}

#[tokio::test]
async fn cancelled_async_readers_keep_the_physical_query_budget_until_work_really_finishes() {
    let path = crate::test_support::temp_path("reader-physical-permits").with_extension("sqlite");
    let (writer, reader, worker) = db::open(&path).unwrap();
    let finished = Arc::downgrade(&reader.inner._checkpoint.stop);
    let capacity = Arc::clone(&reader.inner.permits);
    let mut releases = Vec::new();
    let mut callers = Vec::new();
    for _ in 0..READERS {
        let reading = reader.clone();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        callers.push(tokio::spawn(async move {
            reading
                .read(move |connection| {
                    let _ = entered.send(());
                    blocked.recv().map_err(|_| rusqlite::Error::InvalidQuery)?;
                    connection.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
                })
                .await
        }));
        tokio::time::timeout(Duration::from_secs(10), started)
            .await
            .unwrap()
            .unwrap();
        releases.push(release);
    }
    assert_eq!(capacity.available_permits(), 0);
    for caller in callers {
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
    }
    assert_eq!(
        capacity.available_permits(),
        0,
        "aborting the HTTP/async caller cannot create another physical query slot"
    );
    let reading = reader.clone();
    let (entered, started) = tokio::sync::oneshot::channel();
    let next = tokio::spawn(async move {
        reading
            .read(move |connection| {
                let _ = entered.send(());
                connection.query_row("SELECT 2", [], |row| row.get::<_, i64>(0))
            })
            .await
    });
    assert!(finished.upgrade().is_some());
    releases.remove(0).send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), started)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.await.unwrap().unwrap(), 2);
    for release in releases {
        release.send(()).unwrap();
    }
    let all = tokio::time::timeout(
        Duration::from_secs(10),
        Arc::clone(&capacity).acquire_many_owned(READERS as u32),
    )
    .await
    .unwrap()
    .unwrap();
    drop(all);
    assert_eq!(capacity.available_permits(), READERS);
    assert!(reader.inner.idle.lock().unwrap().len() <= READERS);
    drop(writer);
    drop(reader);
    worker.join().unwrap();
    assert!(finished.upgrade().is_none());
}

#[test]
fn a_restart_lets_a_writer_that_never_pauses_start_its_wal_over() {
    let path = crate::test_support::temp_path("checkpoint-restart").with_extension("sqlite");
    let wal = path.with_extension("sqlite-wal");
    let writer = db::connect(&path, false).unwrap();
    let checkpoint = db::connect(&path, false).unwrap();
    checkpoint.busy_timeout(Duration::ZERO).unwrap();
    let reader = db::connect(&path, true).unwrap();
    writer
        .pragma_update(None, "journal_size_limit", 16_384)
        .unwrap();
    writer
        .execute_batch("CREATE TABLE work (id INTEGER PRIMARY KEY, payload BLOB)")
        .unwrap();
    let size = || std::fs::metadata(&wal).unwrap().len();
    // Under load the writer's next transaction is already open whenever a pass copies, so each
    // commit lands behind frames the pass could not see and the WAL only grows.
    let mut grown = size();
    for id in 0..6 {
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        writer
            .execute("INSERT INTO work VALUES(?1, zeroblob(16384))", [id])
            .unwrap();
        let (busy, frames, copied) = pass(&checkpoint, size(), u64::MAX).unwrap();
        assert!(!busy && frames > 0 && frames == copied);
        writer.execute_batch("COMMIT").unwrap();
        assert!(
            size() > grown,
            "copying alone never lets this writer start over"
        );
        grown = size();
    }
    // A reader on an older snapshot keeps frames uncopied; no restart holds the writer for it.
    reader.execute_batch("BEGIN").unwrap();
    reader
        .query_row("SELECT COUNT(*) FROM work", [], |row| row.get::<_, u64>(0))
        .unwrap();
    writer
        .execute("INSERT INTO work VALUES(6, zeroblob(16384))", [])
        .unwrap();
    let (busy, frames, copied) = pass(&checkpoint, size(), 0).unwrap();
    assert!(!busy && frames > copied);
    reader.execute_batch("ROLLBACK").unwrap();
    // A writer inside a transaction makes the restart give up after its wait.
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    writer
        .execute("INSERT INTO work VALUES(7, zeroblob(16384))", [])
        .unwrap();
    let started = Instant::now();
    let (busy, _, _) = pass(&checkpoint, size(), 0).unwrap();
    assert!(busy);
    assert!(started.elapsed() < 10 * RESTART_WAIT);
    let timeout: i64 = checkpoint
        .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
        .unwrap();
    assert_eq!(timeout, 0);
    writer.execute_batch("COMMIT").unwrap();
    assert!(size() > grown);
    // Between two commits it copies the rest, and the next commit starts the WAL over.
    let (busy, frames, copied) = pass(&checkpoint, size(), 0).unwrap();
    assert!(!busy && frames > 0 && frames == copied);
    writer
        .execute("INSERT INTO work VALUES(8, zeroblob(0))", [])
        .unwrap();
    assert!(size() <= 16_384);
    let rows: u64 = reader
        .query_row("SELECT COUNT(*) FROM work", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 9);
    drop((reader, checkpoint, writer));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn passes_copy_what_the_writer_added_before_a_restart_holds_it_back() {
    let run = |statuses: &[(bool, i64, i64)], restarting: bool| {
        let mut calls = 0;
        let status = catch_up(
            || {
                calls += 1;
                Ok(statuses[calls - 1])
            },
            restarting,
        )
        .unwrap();
        (calls, status)
    };
    // Each pass finds what the writer added during the one before, less each time, until a
    // restart would copy only a few frames while it holds the writer back.
    let busy_writer = [
        (false, 20_000, 20_000),
        (false, 27_000, 27_000),
        (false, 29_100, 29_100),
        (false, 29_400, 29_400),
        (false, 29_450, 29_450),
    ];
    assert_eq!(run(&busy_writer, true), (4, busy_writer[3]));
    assert_eq!(run(&busy_writer, false), (1, busy_writer[0]));
    // A pass held back by a reader, a busy one and an empty WAL end at once.
    for first in [
        (false, 20_000, 19_000),
        (true, 20_000, 20_000),
        (false, 0, 0),
    ] {
        assert_eq!(run(&[first], true), (1, first));
    }
    // A pass that stops short of a later frame leaves the restart to the next round.
    let held = [(false, 20_000, 20_000), (false, 26_000, 25_000)];
    assert_eq!(run(&held, true), (2, held[1]));
    // A writer that started the WAL over meanwhile leaves nothing to chase.
    let restarted = [(false, 20_000, 20_000), (false, 300, 300)];
    assert_eq!(run(&restarted, true), (2, restarted[1]));
    // A writer that outruns every pass gets a bounded number of them.
    let outrun: Vec<(bool, i64, i64)> = (1..=20)
        .map(|pass| (false, pass * 10_000, pass * 10_000))
        .collect();
    assert_eq!(
        run(&outrun, true),
        (1 + CATCH_UP_PASSES, outrun[CATCH_UP_PASSES])
    );
    // A failed pass ends the round with its error.
    let mut calls = 0;
    let failed = catch_up(
        || {
            calls += 1;
            if calls == 1 {
                Ok((false, 20_000, 20_000))
            } else {
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                    None,
                ))
            }
        },
        true,
    );
    assert!(failed.is_err());
    assert_eq!(calls, 2);
}
