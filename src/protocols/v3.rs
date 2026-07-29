use super::{Delta, LogMeta, apply_delta};
use crate::db::{self, addr_str, v3 as dbv3};
use crate::events::v3::V3Event;
use alloy::primitives::{Address, B256};
use alloy::rpc::types::Log;
use anyhow::{Context, Result};
use sqlx::{SqliteConnection, SqlitePool};
use tracing::{debug, info, warn};

/// Aave V3 sink: positions keyed by (user, reserve address), balances are
/// event-derived underlying amounts (approximate - interest accrual is not
/// reflected, the consumer verifies exact state on-chain).
///
/// Also serves Aave v3.0.x forks with identical events (e.g. SparkLend) —
/// pass the fork's pool address and a distinguishing label.
pub struct V3Sink {
    pool_address: Address,
    db: SqlitePool,
    label: &'static str,
}

impl V3Sink {
    pub fn new(pool_address: Address, db: SqlitePool, label: &'static str) -> Self {
        Self {
            pool_address,
            db,
            label,
        }
    }

    async fn apply_event(
        &self,
        conn: &mut SqliteConnection,
        event: &V3Event,
        block: u64,
        tx_hash: &str,
    ) -> Result<()> {
        match event {
            V3Event::Supply {
                reserve,
                on_behalf_of,
                amount,
            } => {
                self.adjust(
                    conn,
                    *on_behalf_of,
                    *reserve,
                    Some(Delta::Add(*amount)),
                    None,
                    block,
                    tx_hash,
                )
                .await
            }
            V3Event::Withdraw {
                reserve,
                user,
                amount,
            } => {
                self.adjust(
                    conn,
                    *user,
                    *reserve,
                    Some(Delta::Sub(*amount)),
                    None,
                    block,
                    tx_hash,
                )
                .await
            }
            V3Event::Borrow {
                reserve,
                on_behalf_of,
                amount,
            } => {
                self.adjust(
                    conn,
                    *on_behalf_of,
                    *reserve,
                    None,
                    Some(Delta::Add(*amount)),
                    block,
                    tx_hash,
                )
                .await
            }
            V3Event::Repay {
                reserve,
                user,
                amount,
                use_atokens,
            } => {
                // repayWithATokens burns the user's aTokens, so the supply
                // side shrinks by the same amount as the debt side
                let supply = use_atokens.then_some(Delta::Sub(*amount));
                self.adjust(
                    conn,
                    *user,
                    *reserve,
                    supply,
                    Some(Delta::Sub(*amount)),
                    block,
                    tx_hash,
                )
                .await
            }
            V3Event::LiquidationCall {
                collateral_asset,
                debt_asset,
                user,
                debt_to_cover,
                liquidated_collateral_amount,
                liquidator: _,
            } => {
                self.adjust(
                    conn,
                    *user,
                    *debt_asset,
                    None,
                    Some(Delta::Sub(*debt_to_cover)),
                    block,
                    tx_hash,
                )
                .await?;
                self.adjust(
                    conn,
                    *user,
                    *collateral_asset,
                    Some(Delta::Sub(*liquidated_collateral_amount)),
                    None,
                    block,
                    tx_hash,
                )
                .await?;
                info!(
                    "[{}] Liquidation: user={} debt_covered={} collateral_liquidated={}",
                    self.label,
                    addr_str(*user),
                    debt_to_cover,
                    liquidated_collateral_amount
                );
                Ok(())
            }
            V3Event::DeficitCreated {
                user,
                debt_asset,
                amount_created,
            } => {
                // v3.3+: remaining bad debt is burned after liquidation -
                // without this the user would keep a phantom borrow balance
                self.adjust(
                    conn,
                    *user,
                    *debt_asset,
                    None,
                    Some(Delta::Sub(*amount_created)),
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
        reserve: Address,
        supply_delta: Option<Delta>,
        borrow_delta: Option<Delta>,
        block: u64,
        tx_hash: &str,
    ) -> Result<()> {
        let user_s = addr_str(user);
        let reserve_s = addr_str(reserve);

        let existing = dbv3::get_position(&mut *conn, &user_s, &reserve_s).await?;
        let existed = existing.is_some();
        let (mut supply, mut borrow) = existing
            .map(|p| (p.get_supply_balance(), p.get_borrow_balance()))
            .unwrap_or_default();

        if let Some(delta) = supply_delta {
            let (value, underflow) = apply_delta(supply, delta);
            if underflow {
                // Expected for V3: tracked balances exclude accrued interest,
                // so full withdrawals/repayments exceed the tracked amount
                debug!(
                    "Supply underflow (interest accrual): user={user_s} reserve={reserve_s} \
                     tracked={supply} delta={delta:?}"
                );
            }
            supply = value;
        }
        if let Some(delta) = borrow_delta {
            let (value, underflow) = apply_delta(borrow, delta);
            if underflow {
                debug!(
                    "Borrow underflow (interest accrual): user={user_s} reserve={reserve_s} \
                     tracked={borrow} delta={delta:?}"
                );
            }
            borrow = value;
        }

        if supply.is_zero() && borrow.is_zero() {
            if existed {
                dbv3::delete_position(&mut *conn, &user_s, &reserve_s).await?;
                debug!("Position deleted (both balances zero): user={user_s} reserve={reserve_s}");
            }
        } else {
            dbv3::upsert_position(
                &mut *conn,
                &dbv3::Position {
                    user_address: user_s,
                    reserve_address: reserve_s,
                    supply_balance: supply.to_string(),
                    borrow_balance: borrow.to_string(),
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

#[async_trait::async_trait]
impl crate::sync::LogSink for V3Sink {
    fn label(&self) -> &'static str {
        self.label
    }

    fn addresses(&self) -> Vec<Address> {
        vec![self.pool_address]
    }

    fn signatures(&self) -> Vec<B256> {
        V3Event::signatures()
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
            let Some(event) = V3Event::decode(log) else {
                warn!(
                    "[{}] Undecodable log, topic0={:?}",
                    self.label,
                    log.topic0()
                );
                continue;
            };
            let meta = LogMeta::from_log(log)?;

            let inserted = dbv3::insert_event(
                &mut *tx,
                &dbv3::Event {
                    block_number: meta.block_number as i64,
                    block_hash: meta.block_hash.clone(),
                    tx_hash: meta.tx_hash.clone(),
                    log_index: meta.log_index as i64,
                    event_type: event.event_type().to_string(),
                    user_address: addr_str(event.user()),
                    reserve_address: addr_str(event.reserve()),
                    amount: event.amount().to_string(),
                    liquidator: event.liquidator().map(addr_str),
                },
            )
            .await?;
            if !inserted {
                // Already processed (duplicate delivery / overlapping refetch)
                continue;
            }

            self.apply_event(&mut tx, &event, meta.block_number, &meta.tx_hash)
                .await?;
        }

        db::upsert_sync_state(&mut *tx, through, through_hash).await?;
        tx.commit().await.context("Failed to commit batch")?;

        Ok(())
    }

    async fn log_stats(&self, block: u64) -> Result<()> {
        let positions = dbv3::count_active_positions(&self.db).await?;
        let events = dbv3::count_events(&self.db).await?;
        info!(
            "[{}] Stats at block {block}: {positions} active positions, {events} events",
            self.label
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::v3 as ev;
    use crate::protocols::test_util::{make_log, test_pool};
    use crate::sync::LogSink;
    use alloy::primitives::{U256, address};
    use alloy::sol_types::SolEvent;

    const POOL: Address = address!("87870Bca3F3fD6335C3F4ce8392D69350B4fA4E2");
    const USER: Address = address!("1111111111111111111111111111111111111111");
    const WETH: Address = address!("C02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2");
    const DAI: Address = address!("6B175474E89094C44Da98b954EedeAC495271d0F");

    async fn sink() -> V3Sink {
        V3Sink::new(POOL, test_pool(&crate::db::V3_MIGRATOR).await, "aave-v3")
    }

    async fn positions(sink: &V3Sink) -> Vec<(String, String, String, String)> {
        sqlx::query_as(
            "SELECT user_address, reserve_address, supply_balance, borrow_balance \
             FROM positions ORDER BY user_address, reserve_address",
        )
        .fetch_all(&sink.db)
        .await
        .unwrap()
    }

    fn supply(reserve: Address, user: Address, amount: u64, tx: u8, li: u64) -> Log {
        let data = ev::Supply {
            reserve,
            user,
            onBehalfOf: user,
            amount: U256::from(amount),
            referralCode: 0,
        }
        .encode_log_data();
        make_log(POOL, data, 100, tx, li)
    }

    fn withdraw(reserve: Address, user: Address, amount: u64, tx: u8, li: u64) -> Log {
        let data = ev::Withdraw {
            reserve,
            user,
            to: user,
            amount: U256::from(amount),
        }
        .encode_log_data();
        make_log(POOL, data, 100, tx, li)
    }

    fn borrow(reserve: Address, user: Address, amount: u64, tx: u8, li: u64) -> Log {
        let data = ev::Borrow {
            reserve,
            user,
            onBehalfOf: user,
            amount: U256::from(amount),
            interestRateMode: 2,
            borrowRate: U256::ZERO,
            referralCode: 0,
        }
        .encode_log_data();
        make_log(POOL, data, 100, tx, li)
    }

    fn repay(reserve: Address, user: Address, amount: u64, atokens: bool, tx: u8, li: u64) -> Log {
        let data = ev::Repay {
            reserve,
            user,
            repayer: user,
            amount: U256::from(amount),
            useATokens: atokens,
        }
        .encode_log_data();
        make_log(POOL, data, 100, tx, li)
    }

    #[tokio::test]
    async fn full_close_deletes_position() {
        let sink = sink().await;

        // Open: 100 WETH supplied, 50 DAI borrowed
        sink.process_batch(
            vec![supply(WETH, USER, 100, 1, 0), borrow(DAI, USER, 50, 1, 1)],
            100,
            "",
        )
        .await
        .unwrap();
        assert_eq!(positions(&sink).await.len(), 2);

        // Close: repay more than tracked (interest accrued), withdraw all
        sink.process_batch(
            vec![
                repay(DAI, USER, 55, false, 2, 0),
                withdraw(WETH, USER, 100, 2, 1),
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
        assert_eq!(dbv3::count_events(&sink.db).await.unwrap(), 4);
    }

    #[tokio::test]
    async fn liquidation_then_deficit_deletes_position() {
        let sink = sink().await;
        sink.process_batch(
            vec![supply(WETH, USER, 100, 1, 0), borrow(DAI, USER, 80, 1, 1)],
            100,
            "",
        )
        .await
        .unwrap();

        // Partial liquidation: covers 50 DAI debt, seizes 60 WETH collateral
        let liq = ev::LiquidationCall {
            collateralAsset: WETH,
            debtAsset: DAI,
            user: USER,
            debtToCover: U256::from(50),
            liquidatedCollateralAmount: U256::from(60),
            liquidator: Address::repeat_byte(0x99),
            receiveAToken: false,
        }
        .encode_log_data();
        sink.process_batch(vec![make_log(POOL, liq, 101, 2, 0)], 101, "")
            .await
            .unwrap();

        let rows = positions(&sink).await;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1, crate::db::addr_str(DAI));
        assert_eq!(rows[0].3, "30", "debt reduced by liquidation");
        assert_eq!(rows[1].1, crate::db::addr_str(WETH));
        assert_eq!(rows[1].2, "40", "collateral reduced by liquidation");

        // v3.3 bad debt burn clears the remaining debt -> DAI row deleted
        let deficit = ev::DeficitCreated {
            user: USER,
            debtAsset: DAI,
            amountCreated: U256::from(30),
        }
        .encode_log_data();
        sink.process_batch(vec![make_log(POOL, deficit, 102, 3, 0)], 102, "")
            .await
            .unwrap();

        let rows = positions(&sink).await;
        assert_eq!(
            rows.len(),
            1,
            "deficit must delete the emptied debt position"
        );
        assert_eq!(rows[0].1, crate::db::addr_str(WETH));

        // Withdraw the seized-remainder -> everything gone
        sink.process_batch(vec![withdraw(WETH, USER, 40, 4, 0)], 103, "")
            .await
            .unwrap();
        assert!(positions(&sink).await.is_empty());
    }

    #[tokio::test]
    async fn repay_with_atokens_reduces_supply_too() {
        let sink = sink().await;
        sink.process_batch(
            vec![supply(DAI, USER, 100, 1, 0), borrow(DAI, USER, 40, 1, 1)],
            100,
            "",
        )
        .await
        .unwrap();

        sink.process_batch(vec![repay(DAI, USER, 40, true, 2, 0)], 101, "")
            .await
            .unwrap();

        let rows = positions(&sink).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].2, "60", "repayWithATokens burns supply");
        assert_eq!(rows[0].3, "0");

        sink.process_batch(vec![withdraw(DAI, USER, 60, 3, 0)], 102, "")
            .await
            .unwrap();
        assert!(positions(&sink).await.is_empty());
    }

    #[tokio::test]
    async fn duplicate_log_applied_once() {
        let sink = sink().await;
        let log = supply(WETH, USER, 100, 1, 0);

        sink.process_batch(vec![log.clone()], 100, "")
            .await
            .unwrap();
        // Same (tx_hash, log_index) redelivered - e.g. overlapping refetch
        sink.process_batch(vec![log], 100, "").await.unwrap();

        let rows = positions(&sink).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].2, "100", "duplicate must not double-apply");
        assert_eq!(dbv3::count_events(&sink.db).await.unwrap(), 1);
    }
}
