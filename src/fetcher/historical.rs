use crate::db::{Event, Repository, SyncState};
use crate::events::*;
use crate::position_manager::PositionManager;
use alloy::primitives::Address;
use alloy::providers::{Provider, RootProvider};
use alloy::pubsub::PubSubFrontend;
use alloy::rpc::types::{BlockNumberOrTag, Filter};
use alloy::sol_types::SolEvent;
use anyhow::{Context, Result};
use tracing::{info, warn};

const BATCH_SIZE: u64 = 10000; // Process events in batches to avoid RPC limits

pub struct HistoricalFetcher {
    provider: RootProvider<PubSubFrontend>,
    pool_address: Address,
    repo: Repository,
    position_manager: PositionManager,
}

impl HistoricalFetcher {
    pub fn new(
        provider: RootProvider<PubSubFrontend>,
        pool_address: Address,
        repo: Repository,
        position_manager: PositionManager,
    ) -> Self {
        Self {
            provider,
            pool_address,
            repo,
            position_manager,
        }
    }

    /// Fetch all historical events from start_block to latest block
    pub async fn sync_historical_events(&self, start_block: u64) -> Result<()> {
        let latest_block = self
            .provider
            .get_block_number()
            .await
            .context("Failed to get latest block number")?;

        info!(
            "Starting historical sync from block {} to {}",
            start_block, latest_block
        );

        let mut current_block = start_block;

        while current_block <= latest_block {
            let to_block = std::cmp::min(current_block + BATCH_SIZE - 1, latest_block);

            info!(
                "Fetching events from block {} to {} ({:.2}% complete)",
                current_block,
                to_block,
                (current_block - start_block) as f64 / (latest_block - start_block) as f64 * 100.0
            );

            self.fetch_and_process_batch(current_block, to_block)
                .await?;

            // Update sync state after each batch
            if let Some(block) = self.provider.get_block_by_number(to_block.into(), false.into()).await? {
                let block_hash = format!("{:?}", block.header.hash);
                let sync_state = SyncState::new(to_block, block_hash);
                self.repo.upsert_sync_state(&sync_state).await?;
            }

            current_block = to_block + 1;
        }

        info!("Historical sync completed up to block {}", latest_block);

        // Print statistics
        let stats = self.position_manager.get_stats().await?;
        info!(
            "Sync complete: {} active positions, {} total events processed",
            stats.active_positions, stats.total_events
        );

        Ok(())
    }

    async fn fetch_and_process_batch(&self, from_block: u64, to_block: u64) -> Result<()> {
        // Create a filter for all Aave V3 Pool events
        let filter = Filter::new()
            .address(self.pool_address)
            .from_block(BlockNumberOrTag::Number(from_block))
            .to_block(BlockNumberOrTag::Number(to_block))
            .event_signature(vec![
                Supply::SIGNATURE_HASH,
                Withdraw::SIGNATURE_HASH,
                Borrow::SIGNATURE_HASH,
                Repay::SIGNATURE_HASH,
                LiquidationCall::SIGNATURE_HASH,
            ]);

        let logs = self
            .provider
            .get_logs(&filter)
            .await
            .context("Failed to fetch logs")?;

        info!("Processing {} events in this batch", logs.len());

        for log in logs {
            let block_number = log
                .block_number
                .context("Log missing block number")?;
            let tx_hash = format!("{:?}", log.transaction_hash.context("Log missing tx hash")?);
            let log_index = log.log_index.context("Log missing log index")?;

            // Check if already processed
            if self.repo.event_exists(&tx_hash, log_index as i64).await? {
                continue;
            }

            // Decode and process the event
            if let Some(aave_event) = self.decode_event(&log) {
                // Save event to database
                let event = Event::new(
                    block_number,
                    format!("{:?}", log.block_hash.unwrap_or_default()),
                    tx_hash.clone(),
                    log_index,
                    aave_event.event_type().to_string(),
                    aave_event.user(),
                    aave_event.reserve(),
                    aave_event.amount(),
                );

                self.repo.insert_event(&event).await?;

                // Update position
                self.position_manager
                    .process_event(&aave_event, block_number, tx_hash)
                    .await?;
            }
        }

        Ok(())
    }

    fn decode_event(&self, log: &alloy::rpc::types::Log) -> Option<AaveEvent> {
        let topic0 = log.topic0()?;

        // Convert RPC Log to primitive Log for decoding
        let prim_log = &log.inner;

        if topic0 == &Supply::SIGNATURE_HASH {
            let decoded = Supply::decode_log(prim_log, true).ok()?;
            Some(AaveEvent::Supply {
                reserve: decoded.data.reserve,
                user: decoded.data.user,
                on_behalf_of: decoded.data.onBehalfOf,
                amount: decoded.data.amount,
            })
        } else if topic0 == &Withdraw::SIGNATURE_HASH {
            let decoded = Withdraw::decode_log(prim_log, true).ok()?;
            Some(AaveEvent::Withdraw {
                reserve: decoded.data.reserve,
                user: decoded.data.user,
                to: decoded.data.to,
                amount: decoded.data.amount,
            })
        } else if topic0 == &Borrow::SIGNATURE_HASH {
            let decoded = Borrow::decode_log(prim_log, true).ok()?;
            Some(AaveEvent::Borrow {
                reserve: decoded.data.reserve,
                user: decoded.data.user,
                on_behalf_of: decoded.data.onBehalfOf,
                amount: decoded.data.amount,
            })
        } else if topic0 == &Repay::SIGNATURE_HASH {
            let decoded = Repay::decode_log(prim_log, true).ok()?;
            Some(AaveEvent::Repay {
                reserve: decoded.data.reserve,
                user: decoded.data.user,
                repayer: decoded.data.repayer,
                amount: decoded.data.amount,
            })
        } else if topic0 == &LiquidationCall::SIGNATURE_HASH {
            let decoded = LiquidationCall::decode_log(prim_log, true).ok()?;
            Some(AaveEvent::LiquidationCall {
                collateral_asset: decoded.data.collateralAsset,
                debt_asset: decoded.data.debtAsset,
                user: decoded.data.user,
                debt_to_cover: decoded.data.debtToCover,
                liquidated_collateral_amount: decoded.data.liquidatedCollateralAmount,
            })
        } else {
            warn!("Unknown event signature: {:?}", topic0);
            None
        }
    }
}
