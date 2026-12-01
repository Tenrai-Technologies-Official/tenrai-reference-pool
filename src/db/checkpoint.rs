use super::{CHECKPOINT_EVERY, WAL_LIMIT_BYTES};
use anyhow::Result;
use rusqlite::Connection;
use std::{
    sync::{Arc, Condvar, Mutex},
    thread::JoinHandle,
    time::{Duration, Instant},
};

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
        process_owner: Option<Arc<super::process_owner::ProcessOwner>>,
    ) -> Result<Arc<Self>> {
        connection.busy_timeout(Duration::ZERO)?;
        let stop = Arc::new(Stop {
            requested: Mutex::new(false),
            wake: Condvar::new(),
        });
        let signal = Arc::clone(&stop);
        let worker = std::thread::Builder::new()
            .name("pool-db-checkpoint".into())
            .spawn(move || checkpoint(connection, signal))?;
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

fn checkpoint(connection: Connection, stop: Arc<Stop>) {
    let page_bytes: i64 = connection
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .unwrap_or(4_096);
    loop {
        let requested = stop
            .requested
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (requested, _) = stop
            .wake
            .wait_timeout_while(requested, CHECKPOINT_EVERY, |requested| !*requested)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *requested {
            return;
        }
        drop(requested);
        let started = Instant::now();
        match checkpoint_once(&connection, page_bytes, WAL_LIMIT_BYTES) {
            Ok(truncated) if truncated || started.elapsed() > Duration::from_secs(2) => {
                tracing::debug!(
                    "database checkpoint{} took {} ms",
                    if truncated { " with truncation" } else { "" },
                    started.elapsed().as_millis()
                );
            }
            Ok(_) => {}
            Err(error) => tracing::warn!("database checkpoint failed: {error}"),
        }
    }
}

fn checkpoint_once(
    connection: &Connection,
    page_bytes: i64,
    wal_limit: i64,
) -> rusqlite::Result<bool> {
    let (busy, frames, copied) = checkpoint_status(connection, "PRAGMA wal_checkpoint(PASSIVE)")?;
    if busy || frames != copied || frames.saturating_mul(page_bytes) <= wal_limit {
        return Ok(false);
    }
    let (busy, frames, copied) = checkpoint_status(connection, "PRAGMA wal_checkpoint(TRUNCATE)")?;
    Ok(!busy && frames == 0 && copied == 0)
}

fn checkpoint_status(connection: &Connection, sql: &str) -> rusqlite::Result<(bool, i64, i64)> {
    connection.query_row(sql, [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
}

#[cfg(test)]
mod tests;
