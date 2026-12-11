//! Commit batching trades a short wait for fewer disk syncs. Replies still require a durable commit.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};
use tokio::time::{Instant, MissedTickBehavior, interval_at};

/// The longest window a setting may ask for.
pub const MAX_WINDOW: Duration = Duration::from_secs(1);

const CHECK_EVERY: Duration = if cfg!(test) {
    Duration::from_millis(50)
} else {
    Duration::from_secs(5)
};

/// The window shared by the writer and whatever sets it; zero keeps the writer's short default.
#[derive(Clone, Default)]
pub struct CommitBundle(Arc<AtomicU64>);

impl CommitBundle {
    pub fn new(window: Duration) -> Self {
        let bundle = Self::default();
        bundle.set(window);
        bundle
    }

    pub fn set(&self, window: Duration) {
        let micros = u64::try_from(window.min(MAX_WINDOW).as_micros()).unwrap_or(u64::MAX);
        self.0.store(micros, Ordering::Relaxed);
    }

    /// `None` while no window is set.
    pub fn window(&self) -> Option<Duration> {
        match self.0.load(Ordering::Relaxed) {
            0 => None,
            micros => Some(Duration::from_micros(micros)),
        }
    }
}

/// Applies the suite's test window when a test leaves it unset.
#[cfg(test)]
pub(super) fn apply_test_window(bundle: &CommitBundle) {
    let millis = std::env::var("TENRAI_POOL_TEST_COMMIT_BUNDLE_MS")
        .ok()
        .and_then(|text| text.parse::<u64>().ok());
    if let (None, Some(millis)) = (bundle.window(), millis) {
        bundle.set(Duration::from_millis(millis));
    }
}

/// Watches a millisecond override file and falls back to the configured window.
pub fn follow(path: PathBuf, configured: Duration, bundle: CommitBundle) {
    let mut seen = stamp(&path);
    apply(&path, configured, &bundle);
    tokio::spawn(async move {
        let mut ticker = interval_at(Instant::now() + CHECK_EVERY, CHECK_EVERY);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        while Arc::strong_count(&bundle.0) > 1 {
            ticker.tick().await;
            let current = stamp(&path);
            if current != seen {
                seen = current;
                apply(&path, configured, &bundle);
            }
        }
    });
}

fn apply(path: &Path, configured: Duration, bundle: &CommitBundle) {
    let window = match read(path) {
        Ok(Some(window)) => window,
        Ok(None) => configured,
        Err(error) => {
            tracing::warn!(
                "{error}; the commit window stays {} ms",
                configured.as_millis()
            );
            configured
        }
    };
    if bundle.window().unwrap_or_default() != window {
        tracing::info!("commit window {} ms", window.as_millis());
    }
    bundle.set(window);
}

fn read(path: &Path) -> Result<Option<Duration>, String> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("cannot read {}: {error}", path.display())),
    };
    let millis = text
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("{} holds no number of milliseconds", path.display()))?;
    let window = Duration::from_millis(millis);
    if window > MAX_WINDOW {
        return Err(format!(
            "{} asks for more than {} ms",
            path.display(),
            MAX_WINDOW.as_millis()
        ));
    }
    Ok(Some(window))
}

type Stamp = Option<(SystemTime, u64)>;

fn stamp(path: &Path) -> Stamp {
    let metadata = std::fs::metadata(path).ok()?;
    Some((metadata.modified().ok()?, metadata.len()))
}

#[cfg(test)]
#[path = "../tests/commit_bundle.rs"]
mod tests;
