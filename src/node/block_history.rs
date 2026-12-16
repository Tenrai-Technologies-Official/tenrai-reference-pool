//! A missing work query is negative evidence only while its whole registration window is held.
use super::*;
use futures_util::{StreamExt, stream};

const PAGE_PARALLEL: usize = 8;
const PAGE_SPACING: Duration = Duration::from_millis(5);

#[derive(Clone, Copy, Debug)]
pub(crate) struct WindowQuery {
    pub(crate) id: Hash384,
    pub(crate) anchor: u64,
    pub(crate) window_end: u64,
}

impl NodeClient {
    /// The configured node is a trusted local/pinned service; these are authenticated service
    /// observations, not a new consensus absence proof. Old positive facts remain useful.
    pub(crate) async fn block_in_registration_window(
        &self,
        id: Hash384,
        anchor: u64,
        window_end: u64,
        chain: Hash384,
    ) -> Result<Option<BlockState>, NodeError> {
        let first = first_cut(anchor, window_end)?;
        let (before, floor_before) = tokio::join!(self.settlement_head(), self.history_floor());
        let before = before?;
        if before.chain_id != chain.to_hex() {
            return Err(NodeError::Answer(
                "work settlement belongs to another chain".into(),
            ));
        }
        let block = self.block_view(id).await?;
        let (after, floor_after) = tokio::join!(self.settlement_head(), self.history_floor());
        let after = after?;
        consistent(&before, &after)?;
        if absent(block.as_ref()) {
            // The raw floor is conservative: its complete bodies also retain registration
            // metadata, including the first possible cut. An older gap cannot expire an intent.
            if before.height <= window_end
                || after.height <= window_end
                || floor_before? > first
                || floor_after? > first
            {
                return Err(unproven());
            }
        }
        Ok(block)
    }

    /// One head and floor context brackets the page; absence also needs the head past `grace`.
    pub(crate) async fn blocks_in_registration_windows(
        &self,
        queries: &[WindowQuery],
        chain: Hash384,
        grace: u64,
    ) -> Result<Vec<Result<Option<BlockState>, NodeError>>, NodeError> {
        let (before, floor_before) = tokio::join!(self.settlement_head(), self.history_floor());
        let (before, floor_before) = (before?, floor_before?);
        if before.chain_id != chain.to_hex() {
            return Err(NodeError::Answer(
                "work settlement belongs to another chain".into(),
            ));
        }
        let started = tokio::time::Instant::now();
        let mut answers = stream::iter(queries.iter().copied().enumerate())
            .map(|(index, query)| async move {
                let first = first_cut(query.anchor, query.window_end)?;
                tokio::time::sleep_until(started + PAGE_SPACING * index as u32).await;
                Ok((first, self.block_view(query.id).await?))
            })
            .buffered(PAGE_PARALLEL)
            .collect::<Vec<Result<(u64, Option<BlockState>), NodeError>>>()
            .await;
        if let Some(position) = answers
            .iter()
            .position(|answer| matches!(answer, Err(NodeError::Transport(_) | NodeError::Trust(_))))
            && let Err(error) = answers.swap_remove(position)
        {
            return Err(error);
        }
        let (after, floor_after) = tokio::join!(self.settlement_head(), self.history_floor());
        let (after, floor_after) = (after?, floor_after?);
        consistent(&before, &after)?;
        Ok(queries
            .iter()
            .zip(answers)
            .map(|(query, answer)| {
                let (first, block) = answer?;
                let settled = query.window_end.saturating_add(grace);
                if absent(block.as_ref())
                    && (before.height <= settled
                        || after.height <= settled
                        || floor_before > first
                        || floor_after > first)
                {
                    return Err(unproven());
                }
                Ok(block)
            })
            .collect())
    }

    async fn block_view(&self, id: Hash384) -> Result<Option<BlockState>, NodeError> {
        let reply = self
            .request(
                Method::GET,
                &self.api,
                &format!("v1/blocks/{}", id.to_hex()),
                Vec::new(),
            )
            .await?;
        if reply.status == StatusCode::NOT_FOUND {
            let failure = error_document(&reply.body, reply.status);
            if failure.code.as_deref() != Some("not_found")
                || failure.reason.as_deref() != Some("history_not_held")
            {
                return Err(status_error(reply));
            }
            return Ok(None);
        }
        decode(reply).map(Some)
    }
}

fn first_cut(anchor: u64, window_end: u64) -> Result<u64, NodeError> {
    anchor
        .checked_add(1)
        .filter(|first| *first <= window_end)
        .ok_or_else(|| NodeError::Answer("invalid local work registration window".into()))
}

fn consistent(before: &SettlementHead, after: &SettlementHead) -> Result<(), NodeError> {
    if after.chain_id != before.chain_id
        || after.height < before.height
        || (after.height == before.height && after != before)
    {
        return Err(NodeError::Answer(
            "work settlement head changed inconsistently".into(),
        ));
    }
    Ok(())
}

fn absent(block: Option<&BlockState>) -> bool {
    block.is_none_or(|state| {
        state.state == "pooled"
            && state.registration_height.is_none()
            && state.execution_height.is_none()
            && state.reward.is_none()
    })
}

fn unproven() -> NodeError {
    NodeError::Answer(
        "the node cannot establish absence across this work registration window".into(),
    )
}

#[cfg(test)]
mod tests;
