use super::*;
use crate::{
    db::accepted::read::EXPIRY_PAGE,
    node::{BlockState, WindowQuery},
};
use tokio::time::timeout;

const UNKNOWN: &str = "the node does not know the block after its window closed";
const UNREGISTERED: &str = "not registered before the window closed";
const FIRST_PAGE: Duration = Duration::from_secs(5);
const PAUSE: Duration = Duration::from_secs(1);
const MAX_PAUSE: Duration = Duration::from_secs(60);
const PAGE_BUDGET: Duration = Duration::from_secs(20);
const SLOW_PAGE: Duration = Duration::from_secs(5);
const SLOW_CLOSE: Duration = Duration::from_secs(2);
const WRITER_BACKLOG: usize = 4_096;

#[derive(Default)]
pub(super) struct Findings {
    pub(super) stages: Vec<(Hash384, Stage)>,
    pub(super) rewards: Vec<(Hash384, u64, u64)>,
}

impl Findings {
    /// Keeps progress and paid rewards and answers why the block expired, if it did.
    pub(super) fn note(
        &mut self,
        id: Hash384,
        state: Option<BlockState>,
        height: u64,
    ) -> Option<&'static str> {
        let Some(state) = state else {
            return Some(UNKNOWN);
        };
        let stage = if state.execution_height.is_some() {
            Some(Stage::Executed)
        } else if state.registration_height.is_some() {
            Some(Stage::Registered)
        } else {
            None
        };
        if let Some(stage) = stage {
            self.stages.push((id, stage));
        }
        if let Some(reward) = state.reward {
            match reward.paid() {
                Ok(Some(amount)) => {
                    let cut = reward
                        .payable_from_height
                        .or(state.execution_height)
                        .unwrap_or(height);
                    self.rewards.push((id, amount, cut));
                }
                Ok(None) => {}
                Err(error) => tracing::warn!("cannot read reward of {id}: {error}"),
            }
            None
        } else {
            (state.state == "pooled"
                && state.registration_height.is_none()
                && state.execution_height.is_none())
            .then_some(UNREGISTERED)
        }
    }
}

pub(super) struct Drain {
    after: (u64, i64),
    due: tokio::time::Instant,
    pause: Duration,
    closed: u64,
    since: Option<Instant>,
}

impl Drain {
    pub(super) fn new() -> Self {
        Self {
            after: (0, 0),
            due: tokio::time::Instant::now() + FIRST_PAGE,
            pause: PAUSE,
            closed: 0,
            since: None,
        }
    }
    pub(super) const fn due(&self) -> tokio::time::Instant {
        self.due
    }
    fn next(&mut self, slow: bool) {
        self.pause = if slow {
            (self.pause * 2).min(MAX_PAUSE)
        } else {
            PAUSE
        };
        self.due = tokio::time::Instant::now() + self.pause;
    }
    fn wrap(&mut self) {
        self.after = (0, 0);
        self.pause = PAUSE;
        self.due = tokio::time::Instant::now() + LOOKUP_EVERY;
    }
    fn count(&mut self, closed: usize) {
        self.closed = self.closed.saturating_add(closed as u64);
        let since = *self.since.get_or_insert_with(Instant::now);
        if since.elapsed() >= REPORT_EVERY {
            tracing::info!(
                "{} expired blocks closed in {} s",
                self.closed,
                since.elapsed().as_secs()
            );
            self.closed = 0;
            self.since = None;
        }
    }
}

impl Ledger {
    /// One durable commit per page; a busy writer or a slow node backs it off.
    pub(super) async fn expire_page(
        &mut self,
        events: &mut mpsc::Receiver<ChainEvent>,
        lookups: &mut tokio::time::Interval,
    ) {
        if self.hub.writer.queued() > WRITER_BACKLOG {
            self.drain.next(true);
            return;
        }
        let height = *self.heights.borrow();
        let before = height.saturating_sub(LOOKUP_GRACE);
        let page = match self.hub.blocks.expiry_page(before, self.drain.after).await {
            Ok(page) => page,
            Err(error) => {
                tracing::warn!("cannot read expired work: {error:#}");
                self.drain.next(true);
                return;
            }
        };
        let Some((_, last, _)) = page.last() else {
            self.drain.wrap();
            return;
        };
        let full = page.len() == EXPIRY_PAGE;
        self.drain.after = (last.window_end, last.id);
        let candidates = page
            .into_iter()
            .filter_map(|(id, block, untouched)| untouched.then_some((id, block)))
            .collect::<Vec<_>>();
        let queries = candidates
            .iter()
            .map(|(id, block)| WindowQuery {
                id: *id,
                anchor: block.height,
                window_end: block.window_end,
            })
            .collect::<Vec<_>>();
        let mut pending = queries.iter().map(|q| q.id).collect::<HashSet<_>>();
        let started = Instant::now();
        let answers = if queries.is_empty() {
            Vec::new()
        } else {
            let node = self.node.clone();
            let page = timeout(
                PAGE_BUDGET,
                node.blocks_in_registration_windows(&queries, self.hub.chain_id, LOOKUP_GRACE),
            );
            // Resume the same requests after a cut. Dropping this future cancels the page.
            tokio::pin!(page);
            let result = loop {
                tokio::select! {
                    biased;
                    event = events.recv() => {
                        let Some(event) = event else { return };
                        let gap = matches!(event, ChainEvent::Gap);
                        self.handle_event(event, lookups, Some(&mut pending)).await;
                        if gap {
                            self.drain.next(true);
                            return;
                        }
                    }
                    result = &mut page => break result,
                }
            };
            match result {
                Ok(Ok(answers)) => answers,
                Ok(Err(error)) => {
                    tracing::debug!("cannot check expired work: {error}");
                    self.drain.next(true);
                    return;
                }
                Err(_) => {
                    tracing::debug!("checking expired work exceeded its budget");
                    self.drain.next(true);
                    return;
                }
            }
        };
        let mut slow = started.elapsed() > SLOW_PAGE;
        let mut findings = Findings::default();
        let mut expired = Vec::new();
        for ((id, block), answer) in candidates.into_iter().zip(answers) {
            match answer {
                Ok(state) => {
                    if let Some(reason) = findings.note(id, state, height)
                        && pending.contains(&id)
                    {
                        expired.push((id, block, reason));
                    }
                }
                Err(error) => tracing::debug!("cannot look up block {id}: {error}"),
            }
        }
        findings.stages.retain(|(id, _)| pending.contains(id));
        let Findings { stages, rewards } = findings;
        if !stages.is_empty()
            && let Err(error) = self.hub.blocks.record_stages(&self.hub, &stages).await
        {
            tracing::warn!("cannot persist recovered block progress: {error:#}");
        }
        self.settle(rewards).await;
        if !expired.is_empty() {
            let started = Instant::now();
            match self.hub.blocks.expire(&self.hub, expired).await {
                Ok(closed) => self.drain.count(closed),
                Err(error) => {
                    tracing::warn!("cannot close expired blocks: {error:#}");
                    slow = true;
                }
            }
            slow |= started.elapsed() > SLOW_CLOSE;
        }
        if full {
            self.drain.next(slow);
        } else {
            self.drain.wrap();
        }
    }
}

#[cfg(test)]
mod tests;
