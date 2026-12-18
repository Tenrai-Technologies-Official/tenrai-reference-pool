use std::time::{Duration, Instant};

/// How long past shares keep counting toward a session's hashrate.
const MEMORY: Duration = Duration::from_secs(120);

/// A session's recent hashrate, from the work its valid shares prove.
pub(in crate::stratum) struct Pace {
    work: f64,
    at: Instant,
    started: Instant,
}

impl Pace {
    pub(super) const fn new(now: Instant) -> Self {
        Self {
            work: 0.0,
            at: now,
            started: now,
        }
    }

    pub(in crate::stratum) fn record(&mut self, now: Instant, weight: u64) {
        self.work = self.decayed(now) + weight as f64;
        self.at = self.at.max(now);
    }

    fn decayed(&self, now: Instant) -> f64 {
        let elapsed = now.saturating_duration_since(self.at).as_secs_f64();
        self.work * (-elapsed / MEMORY.as_secs_f64()).exp()
    }

    /// Hashes per second; a young session's window is only as long as the session.
    pub(super) fn hashrate(&self, now: Instant) -> f64 {
        let memory = MEMORY.as_secs_f64();
        let age = now.saturating_duration_since(self.started).as_secs_f64();
        let span = memory * (1.0 - (-age / memory).exp());
        if span <= 0.0 {
            return 0.0;
        }
        self.decayed(now) / span
    }

    pub(super) fn expected_blocks(&self, now: Instant, period: Duration, network: u128) -> f64 {
        if network == 0 {
            return 0.0;
        }
        self.hashrate(now) * period.as_secs_f64() / network as f64
    }
}

#[cfg(test)]
#[path = "../../tests/pace.rs"]
mod tests;
