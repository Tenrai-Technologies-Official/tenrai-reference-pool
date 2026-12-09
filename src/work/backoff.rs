use super::template_retry_delay;
use std::time::{Duration, Instant};

/// Retry state of one template kind, so a failing kind does not hold up the other.
#[derive(Default)]
pub(super) struct Backoff {
    until: Option<Instant>,
    short_retries: u8,
}

impl Backoff {
    pub(super) fn waiting(&self, now: Instant) -> bool {
        self.until.is_some_and(|until| now < until)
    }

    /// No failure since the last success.
    pub(super) const fn clear(&self) -> bool {
        self.until.is_none()
    }

    pub(super) fn succeeded(&mut self) {
        self.until = None;
        self.short_retries = 0;
    }

    /// The pause, and whether this failure started it rather than joining a running one.
    pub(super) fn failed(&mut self, error: &anyhow::Error, now: Instant) -> (Duration, bool) {
        let first = !self.waiting(now);
        let pause = template_retry_delay(error, &mut self.short_retries);
        self.until = Some(now + pause);
        (pause, first)
    }
}
