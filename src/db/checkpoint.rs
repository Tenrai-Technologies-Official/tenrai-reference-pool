use super::CHECKPOINT_EVERY;
use anyhow::Result;
use rusqlite::Connection;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex},
    thread::JoinHandle,
    time::{Duration, Instant},
};

// Batch checkpoint writes to reduce contention with the node.
const WAL_POLL: Duration = Duration::from_secs(1);
const WAL_GROWTH_BYTES: u64 = 32 << 20;
const MAX_BACKOFF: Duration = Duration::from_secs(4);
/// A writer that commits without pause never finds every frame copied when it starts, so it never
/// starts the WAL over. Past this size a restart waits for the writer once.
const RESTART_ABOVE_BYTES: u64 = 256 << 20;
/// How long a restart may hold the writer back while it copies the last frames and readers leave.
const RESTART_WAIT: Duration = Duration::from_millis(100);
/// Target number of new frames before a restart.
const RESTART_REMAINDER: i64 = 512;
/// Maximum catch-up passes before one restart.
const CATCH_UP_PASSES: usize = 8;
const WAL_WARN_BYTES: u64 = 1 << 30;
const WARN_EVERY: Duration = Duration::from_secs(600);

#[derive(Default)]
struct Schedule {
    bytes: u64,
    frames: Option<(i64, i64)>,
    delay: Option<Duration>,
}

impl Schedule {
    fn due(&mut self, elapsed: Duration, bytes: u64) -> bool {
        if bytes < self.bytes {
            *self = Self {
                bytes,
                ..Self::default()
            };
        }
        self.delay.map_or_else(
            || elapsed >= CHECKPOINT_EVERY || bytes - self.bytes >= WAL_GROWTH_BYTES,
            |delay| elapsed >= delay,
        )
    }

    fn record(&mut self, bytes: u64, frame_bytes: u64, status: Option<(bool, i64, i64)>) {
        let growing = bytes.saturating_sub(self.bytes) >= WAL_GROWTH_BYTES;
        self.bytes = bytes;
        let backoff = self
            .delay
            .unwrap_or(WAL_POLL)
            .saturating_mul(2)
            .min(MAX_BACKOFF);
        let Some((false, frames, copied)) = status else {
            self.delay = Some(backoff);
            return;
        };
        let last = self.frames.replace((frames, copied));
        let recycled = last.is_some_and(|(previous, _)| frames < previous);
        let caught_up = last == Some((frames, copied)) && frames == copied;
        let behind = (frames.saturating_sub(copied) as u64).saturating_mul(frame_bytes);
        self.delay = if recycled || frames <= 0 || (caught_up && !growing) {
            None
        } else if growing || behind >= WAL_GROWTH_BYTES || self.delay.is_some() {
            Some(if copied > last.map_or(0, |(_, previous)| previous) {
                WAL_POLL
            } else {
                backoff
            })
        } else {
            None
        };
    }
}

struct Stop {
    requested: Mutex<bool>,
    wake: Condvar,
}

/// Only real reader/writer owners retain this object; the worker retains Stop only.
pub(super) struct Owner {
    stop: Arc<Stop>,
    worker: Mutex<Option<JoinHandle<()>>>,
    _process_owner: Option<Arc<super::process_owner::ProcessOwner>>,
}

impl Owner {
    pub(super) fn process_lease(&self) -> Option<super::ProcessLease> {
        self._process_owner
            .as_ref()
            .map(|owner| super::ProcessLease {
                _owner: Arc::clone(owner),
            })
    }
    pub(super) fn start(
        connection: Connection,
        db_path: &Path,
        process_owner: Option<Arc<super::process_owner::ProcessOwner>>,
    ) -> Result<Arc<Self>> {
        connection.busy_timeout(Duration::ZERO)?;
        let mut wal = db_path.as_os_str().to_owned();
        wal.push("-wal");
        let wal = PathBuf::from(wal);
        let stop = Arc::new(Stop {
            requested: Mutex::new(false),
            wake: Condvar::new(),
        });
        let signal = Arc::clone(&stop);
        let worker = std::thread::Builder::new()
            .name("pool-db-checkpoint".into())
            .spawn(move || checkpoint(connection, &wal, signal))?;
        Ok(Arc::new(Self {
            stop,
            worker: Mutex::new(Some(worker)),
            _process_owner: process_owner,
        }))
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        *self
            .stop
            .requested
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = true;
        self.stop.wake.notify_all();
        if let Some(worker) = self
            .worker
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            && worker.join().is_err()
        {
            tracing::warn!("database checkpoint worker stopped after a panic");
        }
    }
}

fn checkpoint(connection: Connection, wal: &Path, stop: Arc<Stop>) {
    let page_bytes: u64 = connection
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .unwrap_or(4_096);
    let frame_bytes = page_bytes.saturating_add(24);
    let mut schedule = Schedule::default();
    let mut last_attempt = Instant::now();
    let mut warned: Option<Instant> = None;
    loop {
        let requested = stop
            .requested
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (requested, _) = stop
            .wake
            .wait_timeout_while(requested, WAL_POLL, |requested| !*requested)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *requested {
            return;
        }
        drop(requested);
        let bytes = fs::metadata(wal).map_or(schedule.bytes, |entry| entry.len());
        if bytes >= WAL_WARN_BYTES && warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
            tracing::warn!(
                "database WAL holds {} MiB; checkpoints could not start it over yet",
                bytes >> 20
            );
            warned = Some(Instant::now());
        }
        if !schedule.due(last_attempt.elapsed(), bytes) {
            continue;
        }
        let started = Instant::now();
        let status = pass(&connection, bytes, RESTART_ABOVE_BYTES);
        last_attempt = Instant::now();
        schedule.record(bytes, frame_bytes, status.as_ref().ok().copied());
        let elapsed = last_attempt.duration_since(started);
        match status {
            Ok((busy, frames, copied)) if elapsed > Duration::from_secs(2) => {
                tracing::debug!(
                    busy,
                    frames,
                    copied,
                    "database checkpoint took {} ms",
                    elapsed.as_millis()
                );
            }
            Ok(_) => {}
            Err(error) => tracing::warn!("database checkpoint failed: {error}"),
        }
    }
}

/// Copies without blocking anyone; once that caught up with a large WAL, a restart copies the few
/// frames written meanwhile, so the writer's next commit starts the WAL over and trims it.
fn pass(
    connection: &Connection,
    bytes: u64,
    restart_above: u64,
) -> rusqlite::Result<(bool, i64, i64)> {
    let restarting = bytes >= restart_above;
    let status = catch_up(|| checkpoint_once(connection), restarting)?;
    match status {
        (false, frames, copied) if frames > 0 && frames == copied && restarting => {
            restart_once(connection)
        }
        _ => Ok(status),
    }
}

/// Copies newly written frames before the restart takes the writer lock.
fn catch_up(
    mut copy: impl FnMut() -> rusqlite::Result<(bool, i64, i64)>,
    restarting: bool,
) -> rusqlite::Result<(bool, i64, i64)> {
    let mut status = copy()?;
    if !restarting {
        return Ok(status);
    }
    for _ in 0..CATCH_UP_PASSES {
        let (busy, frames, copied) = status;
        if busy || frames <= 0 || frames != copied {
            break;
        }
        status = copy()?;
        if status.1 - frames <= RESTART_REMAINDER {
            break;
        }
    }
    Ok(status)
}

fn checkpoint_once(connection: &Connection) -> rusqlite::Result<(bool, i64, i64)> {
    // TRUNCATE can hold its lock during disk sync; the writer trims the WAL after a restart.
    connection.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    })
}

/// Holds new commits back for at most `RESTART_WAIT` beyond the copy and its sync; a busy writer
/// or a reader still on the WAL answers busy and the next pass tries again.
fn restart_once(connection: &Connection) -> rusqlite::Result<(bool, i64, i64)> {
    connection.busy_timeout(RESTART_WAIT)?;
    let status = connection.query_row("PRAGMA wal_checkpoint(RESTART)", [], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    });
    connection.busy_timeout(Duration::ZERO)?;
    status
}

#[cfg(test)]
mod tests;
