use crate::{
    blocks::Blocks,
    chain::{Hash384, Network},
    config::Config,
    console::Tally,
    db::{Reader, Writer, accepted::AcceptedReceipt},
    pplns::ShareLog,
    rate::CheckBudget,
    registry::Registry,
    stats::{Stats, WorkerKey},
    stratum::admission::Admission,
    work::WorkSource,
};
use std::sync::{Arc, Mutex};
use tokio::sync::{Semaphore, watch};

/// State shared by the sessions, the ledger and the API.
pub struct Hub {
    pub config: Config,
    pub network: Network,
    pub chain_id: Hash384,
    pub pool_address: String,
    pub work: WorkSource,
    pub heights: watch::Receiver<u64>,
    pub verify: Arc<Semaphore>,
    pub budget: CheckBudget,
    pub admission: Arc<Admission>,
    pub stats: Arc<Stats>,
    pub registry: Arc<Registry>,
    pub pplns: Mutex<ShareLog>,
    pub writer: Writer,
    pub reader: Reader,
    pub blocks: Blocks,
    pub tally: Arc<Tally>,
    pub shutdown: watch::Receiver<bool>,
}

impl Hub {
    /// Height at which a block found now is registered.
    pub fn registration_height(&self) -> u64 {
        self.heights.borrow().saturating_add(1)
    }

    /// Optional cache and statistics updates after the monetary commit, before the Stratum ACK.
    pub(crate) fn record_committed(
        &self,
        key: &WorkerKey,
        network: Option<u128>,
        receipt: &AcceptedReceipt,
    ) {
        if receipt.fresh {
            self.registry.remember(&key.address, receipt.miner);
            self.stats
                .accepted(key, (receipt.miner, receipt.worker), receipt.weight);
            if receipt.mode == crate::config::Mode::Pplns
                && let Ok(mut log) = self.pplns.lock()
                && let Err(error) =
                    log.record(receipt.id, receipt.time, receipt.miner, receipt.weight)
            {
                tracing::warn!(
                    "accepted share is durable; optional cache update failed: {error:#}"
                );
            }
            if let (Some(block), Some(network)) = (&receipt.block, network) {
                self.blocks.committed(self, key, block, network);
            }
        }
    }
}
