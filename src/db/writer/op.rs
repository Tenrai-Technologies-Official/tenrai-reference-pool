use super::{BlockStatus, Op};

impl Op {
    const fn block_retry(&self) -> bool {
        matches!(
            self,
            Self::BlockAttempts { .. }
                | Self::BlockOutcome {
                    status: BlockStatus::Pending,
                    ..
                }
        )
    }

    pub(super) const fn flush_soon(&self) -> bool {
        matches!(
            self,
            Self::AcceptWork { .. } | Self::AcceptBatch { .. } | Self::ReplayWork { .. }
        ) || self.block_retry()
    }

    pub(super) const fn immediate(&self) -> bool {
        matches!(self, Self::Shutdown(_) | Self::Flush(_))
    }

    /// Written with a full sync: found blocks and payouts cannot be read back from the chain.
    pub(super) const fn durable(&self) -> bool {
        if self.block_retry() {
            return false;
        }
        matches!(
            self,
            Self::BlockProgress { .. }
                | Self::Shutdown(_)
                | Self::BlockOutcome { .. }
                | Self::BlocksExpired { .. }
                | Self::Credit { .. }
                | Self::BlockFound { .. }
                | Self::AcceptWork { .. }
                | Self::AcceptBatch { .. }
                | Self::EnsureMiner { .. }
                | Self::PayoutCreate { .. }
                | Self::PayoutAttempt { .. }
                | Self::PayoutPreflightDeferred { .. }
                | Self::PayoutSent { .. }
                | Self::PayoutNeverSigned { .. }
                | Self::PayoutClosed { .. }
        )
    }

    /// Ops that end the batch at once. Found blocks are batched: at low difficulty every share is one.
    pub(super) const fn urgent(&self) -> bool {
        if self.block_retry() {
            return false;
        }
        matches!(
            self,
            Self::BlockProgress { .. }
                | Self::BlockOutcome { .. }
                | Self::BlocksExpired { .. }
                | Self::Credit { .. }
                | Self::PayoutCreate { .. }
                | Self::PayoutAttempt { .. }
                | Self::PayoutPreflightDeferred { .. }
                | Self::PayoutSent { .. }
                | Self::PayoutNeverSigned { .. }
                | Self::PayoutClosed { .. }
                | Self::Shutdown(_)
                | Self::Flush(_)
        )
    }

    pub(super) const fn kind(&self) -> &'static str {
        match self {
            Self::AcceptWork { .. } => "accepted work",
            Self::AcceptBatch { .. } => "accepted work batch",
            Self::ReplayWork { .. } => "receipt replay",
            Self::EnsureMiner { .. } => "ensure miner",
            Self::Miner { .. } => "miner",
            #[cfg(test)]
            Self::Worker { .. } => "worker",
            Self::Share { .. } => "share",
            Self::Telemetry(record) => record.kind(),
            Self::BlockFound { .. } => "found",
            Self::BlockProgress { .. } => "block progress",
            Self::BlockAttempts { .. } => "block retry schedule",
            Self::BlockOutcome { .. } if self.block_retry() => "block retry schedule",
            Self::BlockOutcome { .. } => "durable block outcome",
            Self::BlockState { .. } => "state",
            Self::BlocksExpired { .. } => "expired blocks",
            Self::Credit { .. } => "credit",
            Self::CutHeight(_) => "cut height",
            Self::PayoutCreate { .. }
            | Self::PayoutAttempt { .. }
            | Self::PayoutPreflightDeferred { .. }
            | Self::PayoutSent { .. }
            | Self::PayoutNeverSigned { .. }
            | Self::PayoutClosed { .. } => "payout",
            Self::PruneAccepted { .. } => "bounded prune",
            Self::RetireWorkers { .. } => "worker retirement",
            Self::Prune { .. } => "prune",
            Self::TrimBlocks { .. } => "trim",
            Self::Setting { .. } => "setting",
            Self::PayableSince { .. } => "payable since",
            Self::Flush(_) => "flush",
            Self::Shutdown(_) => "shutdown",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[test]
    fn only_pending_block_outcomes_are_batched_as_retry_metadata() {
        let attempts = Op::BlockAttempts {
            rows: vec![(1, true), (2, false)],
            retry_height: 10,
            at: 1000,
            done: oneshot::channel().0,
        };
        assert!(attempts.flush_soon());
        assert!(!attempts.durable());
        assert!(!attempts.urgent());
        let outcome = |status| Op::BlockOutcome {
            id: 1,
            retry_height: 10,
            status,
            reason: None,
            at: 1000,
            done: oneshot::channel().0,
        };
        let pending = outcome(BlockStatus::Pending);
        assert!(pending.flush_soon());
        assert!(!pending.durable());
        assert!(!pending.urgent());
        for status in [
            BlockStatus::Confirmed,
            BlockStatus::Expired,
            BlockStatus::Rejected,
        ] {
            let terminal = outcome(status);
            assert!(terminal.durable());
            assert!(terminal.urgent());
        }
    }
}
