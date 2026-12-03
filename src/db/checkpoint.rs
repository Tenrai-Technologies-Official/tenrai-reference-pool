use super::CHECKPOINT_EVERY;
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
        match checkpoint_once(&connection) {
            Ok((busy, frames, copied)) if started.elapsed() > Duration::from_secs(2) => {
                tracing::debug!(
                    busy,
                    frames,
                    copied,
                    "database checkpoint took {} ms",
                    started.elapsed().as_millis()
                );
            }
            Ok(_) => {}
            Err(error) => tracing::warn!("database checkpoint failed: {error}"),
        }
    }
}

fn checkpoint_once(connection: &Connection) -> rusqlite::Result<(bool, i64, i64)> {
    // Leave WAL recycling to the writer. TRUNCATE can hold its lock during disk sync.
    connection.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    })
}

#[cfg(test)]
mod tests;
