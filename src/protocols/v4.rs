use super::{Delta, LogMeta, apply_delta};
use crate::db::{self, addr_str, v4 as dbv4};
use crate::events::v4::V4Event;
use alloy::primitives::{Address, B256, U256};
use alloy::rpc::types::Log;
use anyhow::{Context, Result};
use sqlx::{SqliteConnection, SqlitePool};
use tracing::{debug, info, warn};

/// Aave V4 sink: positions keyed by (user, spoke, reserve id), balances are
/// tracked in shares. Shares only change on Spoke events, so balances are
/// exact and zero-detection (position deletion) is exact too.
pub struct V4Sink {
    spoke_addresses: Vec<Address>,
    db: SqlitePool,
}

impl V4Sink {
    pub fn new(spoke_addresses: Vec<Address>, db: SqlitePool) -> Self {
        Self {
            spoke_addresses,
            db,
        }
    }

    async fn apply_event(
        &self,
        conn: &mut SqliteConnection,
        event: &V4Event,
        spoke: Address,
        block: u64,
        tx_hash: &str,
    ) -> Result<()> {
        match event {
            V4Event::Supply {
                reserve_id,
                user,
                shares,
                ..
            } => {
                self.adjust(
                    conn,
                    *user,
                    spoke,
                    *reserve_id,
                    Some(Delta::Add(*shares)),
                    None,
                    block,
                    tx_hash,
                )
                .await
            }
            V4Event::Withdraw {
                reserve_id,
                user,
                shares,
                ..
            } => {
                self.adjust(
                    conn,
                    *user,
                    spoke,
                    *reserve_id,
                    Some(Delta::Sub(*shares)),
                    None,
                    block,
                    tx_hash,
                )
                .await
            }
            V4Event::Borrow {
                reserve_id,
                user,
                shares,
                ..
            } => {
                self.adjust(
                    conn,
                    *user,
                    spoke,
                    *reserve_id,
                    None,
                    Some(Delta::Add(*shares)),
                    block,
                    tx_hash,
                )
                .await
            }
            V4Event::Repay {
                reserve_id,
                user,
                shares,
                ..
            } => {
                self.adjust(
                    conn,
                    *user,
                    spoke,
                    *reserve_id,
                    None,
                    Some(Delta::Sub(*shares)),
                    block,
                    tx_hash,
                )
                .await
            }
            V4Event::LiquidationCall {
                collateral_reserve_id,
                debt_reserve_id,
                user,
                liquidator,
                receive_shares,
                drawn_shares_liquidated,
                collateral_shares_liquidated,
                collateral_shares_to_liquidator,
                ..
            } => {
                self.adjust(
                    conn,
                    *user,
                    spoke,
                    *debt_reserve_id,
                    None,
                    Some(Delta::Sub(*drawn_shares_liquidated)),
                    block,
                    tx_hash,
                )
                .await?;
                self.adjust(
                    conn,
                    *user,
                    spoke,
                    *collateral_reserve_id,
                    Some(Delta::Sub(*collateral_shares_liquidated)),
                    None,
                    block,
                    tx_hash,
                )
                .await?;
                // The liquidator can opt to receive collateral as supply
                // shares instead of underlying - that opens/grows their
                // own supply position without a Supply event
                if *receive_shares && !collateral_shares_to_liquidator.is_zero() {
                    self.adjust(
                        conn,
                        *liquidator,
                        spoke,
                        *collateral_reserve_id,
                        Some(Delta::Add(*collateral_shares_to_liquidator)),
                        None,
                        block,
                        tx_hash,
                    )
                    .await?;
                }
                info!(
                    "[aave-v4] Liquidation: user={} spoke={} debt_shares={} collateral_shares={}",
                    addr_str(*user),
                    addr_str(spoke),
                    drawn_shares_liquidated,
                    collateral_shares_liquidated
                );
                Ok(())
            }
            V4Event::ReportDeficit {
                reserve_id,
                user,
                drawn_shares,
            } => {
                // Bad debt written off to the Hub - clears the user's
                // remaining drawn shares
                self.adjust(
                    conn,
                    *user,
                    spoke,
                    *reserve_id,
                    None,
                    Some(Delta::Sub(*drawn_shares)),
                    block,
                    tx_hash,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn adjust(
        &self,
        conn: &mut SqliteConnection,
        user: Address,
        spoke: Address,
        reserve_id: U256,
        supply_delta: Option<Delta>,
        drawn_delta: Option<Delta>,
        block: u64,
        tx_hash: &str,
    ) -> Result<()> {
        let user_s = addr_str(user);
        let spoke_s = addr_str(spoke);
        let reserve_id = reserve_id_i64(reserve_id)?;

        let existing = dbv4::get_position(&mut *conn, &user_s, &spoke_s, reserve_id).await?;
        let existed = existing.is_some();
        let (mut supply, mut drawn) = existing
            .map(|p| (p.get_supply_shares(), p.get_drawn_shares()))
            .unwrap_or_default();

        if let Some(delta) = supply_delta {
            let (value, underflow) = apply_delta(supply, delta);
            if underflow {
                // Shares are exact - underflow means we missed events
                warn!(
                    "[aave-v4] Supply shares underflow: user={user_s} spoke={spoke_s} \
                     reserve={reserve_id} tracked={supply} delta={delta:?} tx={tx_hash}"
                );
            }
            supply = value;
        }
        if let Some(delta) = drawn_delta {
            let (value, underflow) = apply_delta(drawn, delta);
            if underflow {
                warn!(
                    "[aave-v4] Drawn shares underflow: user={user_s} spoke={spoke_s} \
                     reserve={reserve_id} tracked={drawn} delta={delta:?} tx={tx_hash}"
                );
            }
            drawn = value;
        }

        if supply.is_zero() && drawn.is_zero() {
            if existed {
                dbv4::delete_position(&mut *conn, &user_s, &spoke_s, reserve_id).await?;
                debug!(
                    "[aave-v4] Position deleted (both shares zero): user={user_s} \
                     spoke={spoke_s} reserve={reserve_id}"
                );
            }
        } else {
            dbv4::upsert_position(
                &mut *conn,
                &dbv4::Position {
                    user_address: user_s,
                    spoke_address: spoke_s,
                    reserve_id,
                    supply_shares: supply.to_string(),
                    drawn_shares: drawn.to_string(),
                    last_updated_block: block as i64,
                    last_updated_tx: tx_hash.to_string(),
                    updated_at: chrono::Utc::now().timestamp(),
                },
            )
            .await?;
        }

        Ok(())
    }
}

fn reserve_id_i64(reserve_id: U256) -> Result<i64> {
    i64::try_from(reserve_id)
        .map_err(|_| anyhow::anyhow!("Reserve id {reserve_id} does not fit in i64"))
}

#[async_trait::async_trait]
impl crate::sync::LogSink for V4Sink {
    fn label(&self) -> &'static str {
        "aave-v4"
    }

    fn addresses(&self) -> Vec<Address> {
        self.spoke_addresses.clone()
    }

    fn signatures(&self) -> Vec<B256> {
        V4Event::signatures()
    }

    async fn last_synced_block(&self) -> Result<Option<u64>> {
        Ok(db::get_sync_state(&self.db)
            .await?
            .map(|s| s.last_synced_block as u64))
    }

    async fn process_batch(&self, logs: Vec<Log>, through: u64, through_hash: &str) -> Result<()> {
        let mut tx = self
            .db
            .begin()
            .await
            .context("Failed to begin transaction")?;

        for log in &logs {
            let Some(event) = V4Event::decode(log) else {
                warn!("[aave-v4] Undecodable log, topic0={:?}", log.topic0());
                continue;
            };
            let spoke = log.address();
            let meta = LogMeta::from_log(log)?;

            let inserted = dbv4::insert_event(
                &mut *tx,
                &dbv4::Event {
                    block_number: meta.block_number as i64,
                    block_hash: meta.block_hash.clone(),
                    tx_hash: meta.tx_hash.clone(),
                    log_index: meta.log_index as i64,
                    event_type: event.event_type().to_string(),
                    spoke_address: addr_str(spoke),
                    user_address: addr_str(event.user()),
                    reserve_id: reserve_id_i64(event.reserve_id())?,
                    shares: event.shares().to_string(),
                    amount: event.amount().to_string(),
                    liquidator: event.liquidator().map(addr_str),
                },
            )
            .await?;
            if !inserted {
                // Already processed (duplicate delivery / overlapping refetch)
                continue;
            }

            self.apply_event(&mut tx, &event, spoke, meta.block_number, &meta.tx_hash)
                .await?;
        }

        db::upsert_sync_state(&mut *tx, through, through_hash).await?;
        tx.commit().await.context("Failed to commit batch")?;

        Ok(())
    }

    async fn log_stats(&self, block: u64) -> Result<()> {
        let positions = dbv4::count_active_positions(&self.db).await?;
        let events = dbv4::count_events(&self.db).await?;
        info!("[aave-v4] Stats at block {block}: {positions} active positions, {events} events");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::v4 as ev;
    use crate::protocols::test_util::{make_log, test_pool};
    use crate::sync::LogSink;
    use alloy::primitives::{I256, U256, address};
    use alloy::sol_types::SolEvent;

    const SPOKE: Address = address!("94e7A5dCbE816e498b89aB752661904E2F56c485");
    const USER: Address = address!("2222222222222222222222222222222222222222");
    const LIQUIDATOR: Address = address!("9999999999999999999999999999999999999999");
    const R_COLL: u64 = 1; // collateral reserve id
    const R_DEBT: u64 = 7; // debt reserve id

    fn premium_zero() -> ev::PremiumDelta {
        ev::PremiumDelta {
            sharesDelta: I256::ZERO,
            offsetRayDelta: I256::ZERO,
            restoredPremiumRay: U256::ZERO,
        }
    }

    async fn sink() -> V4Sink {
        V4Sink::new(vec![SPOKE], test_pool(&crate::db::V4_MIGRATOR).await)
    }

    async fn positions(sink: &V4Sink) -> Vec<(String, i64, String, String)> {
        sqlx::query_as(
            "SELECT user_address, reserve_id, supply_shares, drawn_shares \
             FROM positions ORDER BY user_address, reserve_id",
        )
        .fetch_all(&sink.db)
        .await
        .unwrap()
    }

    fn supply(reserve: u64, user: Address, shares: u64, tx: u8, li: u64) -> Log {
        let data = ev::Supply {
            reserveId: U256::from(reserve),
            caller: user,
            user,
            suppliedShares: U256::from(shares),
            suppliedAmount: U256::from(shares),
        }
        .encode_log_data();
        make_log(SPOKE, data, 100, tx, li)
    }

    fn withdraw(reserve: u64, user: Address, shares: u64, tx: u8, li: u64) -> Log {
        let data = ev::Withdraw {
            reserveId: U256::from(reserve),
            caller: user,
            user,
            withdrawnShares: U256::from(shares),
            withdrawnAmount: U256::from(shares),
        }
        .encode_log_data();
        make_log(SPOKE, data, 100, tx, li)
    }

    fn borrow(reserve: u64, user: Address, shares: u64, tx: u8, li: u64) -> Log {
        let data = ev::Borrow {
            reserveId: U256::from(reserve),
            caller: user,
            user,
            drawnShares: U256::from(shares),
            drawnAmount: U256::from(shares),
        }
        .encode_log_data();
        make_log(SPOKE, data, 100, tx, li)
    }

    fn repay(reserve: u64, user: Address, shares: u64, tx: u8, li: u64) -> Log {
        let data = ev::Repay {
            reserveId: U256::from(reserve),
            caller: user,
            user,
            drawnShares: U256::from(shares),
            totalAmountRepaid: U256::from(shares),
            premiumDelta: premium_zero(),
        }
        .encode_log_data();
        make_log(SPOKE, data, 100, tx, li)
    }

    #[tokio::test]
    async fn full_close_deletes_position() {
        let sink = sink().await;

        sink.process_batch(
            vec![
                supply(R_COLL, USER, 1000, 1, 0),
                borrow(R_DEBT, USER, 500, 1, 1),
            ],
            100,
            "",
        )
        .await
        .unwrap();
        assert_eq!(positions(&sink).await.len(), 2);

        // Shares are exact: repaying/withdrawing the exact shares closes out
        sink.process_batch(
            vec![
                repay(R_DEBT, USER, 500, 2, 0),
                withdraw(R_COLL, USER, 1000, 2, 1),
            ],
            101,
            "",
        )
        .await
        .unwrap();

        assert!(
            positions(&sink).await.is_empty(),
            "closed positions must be deleted"
        );
        assert_eq!(dbv4::count_events(&sink.db).await.unwrap(), 4);
    }

    #[tokio::test]
    async fn full_liquidation_deletes_user_and_credits_liquidator() {
        let sink = sink().await;
        sink.process_batch(
            vec![
                supply(R_COLL, USER, 1000, 1, 0),
                borrow(R_DEBT, USER, 500, 1, 1),
            ],
            100,
            "",
        )
        .await
        .unwrap();

        // Full liquidation, liquidator takes collateral as shares
        let liq = ev::LiquidationCall {
            collateralReserveId: U256::from(R_COLL),
            debtReserveId: U256::from(R_DEBT),
            user: USER,
            liquidator: LIQUIDATOR,
            receiveShares: true,
            debtAmountRestored: U256::from(500),
            drawnSharesLiquidated: U256::from(500),
            premiumDelta: premium_zero(),
            collateralAmountRemoved: U256::from(1000),
            collateralSharesLiquidated: U256::from(1000),
            collateralSharesToLiquidator: U256::from(950),
        }
        .encode_log_data();
        sink.process_batch(vec![make_log(SPOKE, liq, 101, 2, 0)], 101, "")
            .await
            .unwrap();

        let rows = positions(&sink).await;
        assert_eq!(rows.len(), 1, "user rows deleted, liquidator row created");
        assert_eq!(rows[0].0, crate::db::addr_str(LIQUIDATOR));
        assert_eq!(rows[0].1, R_COLL as i64);
        assert_eq!(rows[0].2, "950", "liquidator received collateral shares");
        assert_eq!(rows[0].3, "0");
    }

    #[tokio::test]
    async fn partial_liquidation_then_deficit_deletes_position() {
        let sink = sink().await;
        sink.process_batch(
            vec![
                supply(R_COLL, USER, 100, 1, 0),
                borrow(R_DEBT, USER, 500, 1, 1),
            ],
            100,
            "",
        )
        .await
        .unwrap();

        // Liquidation seizes all collateral but only part of the debt
        let liq = ev::LiquidationCall {
            collateralReserveId: U256::from(R_COLL),
            debtReserveId: U256::from(R_DEBT),
            user: USER,
            liquidator: LIQUIDATOR,
            receiveShares: false,
            debtAmountRestored: U256::from(300),
            drawnSharesLiquidated: U256::from(300),
            premiumDelta: premium_zero(),
            collateralAmountRemoved: U256::from(100),
            collateralSharesLiquidated: U256::from(100),
            collateralSharesToLiquidator: U256::from(95),
        }
        .encode_log_data();
        sink.process_batch(vec![make_log(SPOKE, liq, 101, 2, 0)], 101, "")
            .await
            .unwrap();

        let rows = positions(&sink).await;
        assert_eq!(rows.len(), 1, "collateral row deleted, bad debt remains");
        assert_eq!(rows[0].1, R_DEBT as i64);
        assert_eq!(rows[0].3, "200");

        // Bad debt written off to the Hub -> position fully gone
        let deficit = ev::ReportDeficit {
            reserveId: U256::from(R_DEBT),
            user: USER,
            drawnShares: U256::from(200),
            premiumDelta: premium_zero(),
        }
        .encode_log_data();
        sink.process_batch(vec![make_log(SPOKE, deficit, 102, 3, 0)], 102, "")
            .await
            .unwrap();

        assert!(
            positions(&sink).await.is_empty(),
            "deficit write-off must delete the position"
        );
    }

    #[tokio::test]
    async fn duplicate_log_applied_once() {
        let sink = sink().await;
        let log = supply(R_COLL, USER, 100, 1, 0);

        sink.process_batch(vec![log.clone()], 100, "")
            .await
            .unwrap();
        sink.process_batch(vec![log], 100, "").await.unwrap();

        let rows = positions(&sink).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].2, "100", "duplicate must not double-apply");
        assert_eq!(dbv4::count_events(&sink.db).await.unwrap(), 1);
    }
}
