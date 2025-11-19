use crate::db::{Event, Repository, SyncState};
use crate::events::*;
use crate::position_manager::PositionManager;
use alloy::primitives::Address;
use alloy::providers::{Provider, RootProvider};
use alloy::pubsub::PubSubFrontend;
use alloy::rpc::types::{BlockNumberOrTag, Filter};
use alloy::sol_types::SolEvent;
use anyhow::{Context, Result};
use futures_util::StreamExt;
use tracing::{error, info, warn};

pub struct RealtimeListener {
    provider: RootProvider<PubSubFrontend>,
    pool_address: Address,
    repo: Repository,
    position_manager: PositionManager,
}

impl RealtimeListener {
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

    /// Start listening for new blocks and process events
    pub async fn start(&self) -> Result<()> {
        info!("Starting real-time event listener");

        // Subscribe to new blocks
        let subscription = self
            .provider
            .subscribe_blocks()
            .await
            .context("Failed to subscribe to new blocks")?;

        let mut stream = subscription.into_stream();

        info!("Successfully subscribed to new blocks");

        while let Some(block) = stream.next().await {
            let block_number = block.number;
            let block_hash = format!("{:?}", block.hash);

            info!("New block received: {}", block_number);

            // Process events in this block
            if let Err(e) = self.process_block(block_number, &block_hash).await {
                error!(
                    "Error processing block {}: {:?}",
                    block_number, e
                );
                continue;
            }

            // Update sync state
            let sync_state = SyncState::new(block_number, block_hash);
            if let Err(e) = self.repo.upsert_sync_state(&sync_state).await {
                error!("Error updating sync state: {:?}", e);
            }

            // Print stats periodically (every 100 blocks)
            if block_number % 100 == 0
                && let Ok(stats) = self.position_manager.get_stats().await
            {
                info!(
                    "Stats at block {}: {} active positions, {} total events",
                    block_number, stats.active_positions, stats.total_events
                );
            }
        }

        Ok(())
    }

    async fn process_block(&self, block_number: u64, block_hash: &str) -> Result<()> {
        // Create filter for events in this block
        let filter = Filter::new()
            .address(self.pool_address)
            .from_block(BlockNumberOrTag::Number(block_number))
            .to_block(BlockNumberOrTag::Number(block_number))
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
            .context("Failed to fetch logs for block")?;

        if logs.is_empty() {
            return Ok(());
        }

        info!("Processing {} events in block {}", logs.len(), block_number);

        for log in logs {
            let tx_hash = format!("{:?}", log.transaction_hash.context("Log missing tx hash")?);
            let log_index = log.log_index.context("Log missing log index")?;

            // Check if already processed (to handle potential duplicates)
            if self.repo.event_exists(&tx_hash, log_index as i64).await? {
                continue;
            }

            // Decode and process the event
            if let Some(aave_event) = self.decode_event(&log) {
                // Save event to database
                let event = Event::new(
                    block_number,
                    block_hash.to_string(),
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
                    .process_event(&aave_event, block_number, tx_hash.clone())
                    .await?;

                info!(
                    "Processed {} event: user={:?} reserve={:?} amount={}",
                    aave_event.event_type(),
                    aave_event.user(),
                    aave_event.reserve(),
                    aave_event.amount()
                );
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
