use super::{Delta, LogMeta, apply_delta};
use crate::db::{self, addr_str, morpho as dbm};
use crate::events::morpho::MorphoEvent;
use alloy::primitives::{Address, B256};
use alloy::rpc::types::Log;
use anyhow::{Context, Result};
use sqlx::{SqliteConnection, SqlitePool};
use tracing::{debug, info, warn};

/// Canonical market-id encoding for DB storage: 0x-prefixed lowercase hex
pub fn market_str(id: B256) -> String {
    format!("0x{}", alloy::hex::encode(id))
}

/// Morpho Blue sink: positions keyed by (market id, user). Collateral is
/// tracked in underlying assets and debt in borrow shares - both are exact
/// (they only change on events), so zero-detection is exact too.
pub struct MorphoSink {
    morpho_address: Address,
    db: SqlitePool,
}

impl MorphoSink {
    pub fn new(morpho_address: Address, db: SqlitePool) -> Self {
        Self { morpho_address, db }
    }

    async fn apply_event(
        &self,
        conn: &mut SqliteConnection,
        event: &MorphoEvent,
        block: u64,
        tx_hash: &str,
    ) -> Result<()> {
        match event {
            MorphoEvent::CreateMarket {
                id,
                loan_token,
                collateral_token,
                oracle,
                irm,
                lltv,
            } => {
                dbm::upsert_market(
                    &mut *conn,
                    &dbm::Market {
                        market_id: market_str(*id),
                        loan_token: addr_str(*loan_token),
                        collateral_token: addr_str(*collateral_token),
                        oracle: addr_str(*oracle),
                        irm: addr_str(*irm),
                        lltv: lltv.to_string(),
                        created_block: block as i64,
                    },
                )
                .await
            }
            MorphoEvent::SupplyCollateral {
                id,
                on_behalf,
                assets,
            } => {
                self.adjust(
                    conn,
                    *id,
                    *on_behalf,
                    Some(Delta::Add(*assets)),
                    None,
                    block,
                    tx_hash,
                )
                .await
            }
            MorphoEvent::WithdrawCollateral {
                id,
                on_behalf,
                assets,
            } => {
                self.adjust(
                    conn,
                    *id,
                    *on_behalf,
                    Some(Delta::Sub(*assets)),
                    None,
                    block,
                    tx_hash,
                )
                .await
            }
            MorphoEvent::Borrow {
                id,
                on_behalf,
                shares,
                ..
            } => {
                self.adjust(
                    conn,
                    *id,
                    *on_behalf,
                    None,
                    Some(Delta::Add(*shares)),
                    block,
                    tx_hash,
                )
                .await
            }
            MorphoEvent::Repay {
                id,
                on_behalf,
                shares,
                ..
            } => {
                self.adjust(
                    conn,
                    *id,
                    *on_behalf,
                    None,
                    Some(Delta::Sub(*shares)),
                    block,
                    tx_hash,
                )
                .await
            }
            MorphoEvent::Liquidate {
                id,
                borrower,
                repaid_shares,
                seized_assets,
                bad_debt_shares,
                ..
            } => {
                // Bad debt is written off in the same event when the borrower's
                // collateral is fully seized - clear those shares too, or the
                // borrower would keep a phantom debt balance
                self.adjust(
                    conn,
                    *id,
                    *borrower,
                    Some(Delta::Sub(*seized_assets)),
                    Some(Delta::Sub(*repaid_shares + *bad_debt_shares)),
                    block,
                    tx_hash,
                )
                .await?;
                info!(
                    "[morpho] Liquidation: borrower={} market={} repaid_shares={} seized={}",
                    addr_str(*borrower),
                    market_str(*id),
                    repaid_shares,
                    seized_assets
                );
                Ok(())
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn adjust(
        &self,
        conn: &mut SqliteConnection,
        market: B256,
        user: Address,
        collateral_delta: Option<Delta>,
        borrow_delta: Option<Delta>,
        block: u64,
        tx_hash: &str,
    ) -> Result<()> {
        let market_s = market_str(market);
        let user_s = addr_str(user);

        let existing = dbm::get_position(&mut *conn, &market_s, &user_s).await?;
        let existed = existing.is_some();
        let (mut collateral, mut borrow) = existing
            .map(|p| (p.get_collateral_balance(), p.get_borrow_shares()))
            .unwrap_or_default();

        if let Some(delta) = collateral_delta {
            let (value, underflow) = apply_delta(collateral, delta);
            if underflow {
                // Collateral is exact - underflow means we missed events
                warn!(
                    "[morpho] Collateral underflow: market={market_s} user={user_s} \
                     tracked={collateral} delta={delta:?} tx={tx_hash}"
                );
            }
            collateral = value;
        }
        if let Some(delta) = borrow_delta {
            let (value, underflow) = apply_delta(borrow, delta);
            if underflow {
                warn!(
                    "[morpho] Borrow shares underflow: market={market_s} user={user_s} \
                     tracked={borrow} delta={delta:?} tx={tx_hash}"
                );
            }
            borrow = value;
        }

        if collateral.is_zero() && borrow.is_zero() {
            if existed {
                dbm::delete_position(&mut *conn, &market_s, &user_s).await?;
                debug!("[morpho] Position deleted (both zero): market={market_s} user={user_s}");
            }
        } else {
            dbm::upsert_position(
                &mut *conn,
                &dbm::Position {
                    market_id: market_s,
                    user_address: user_s,
                    collateral_balance: collateral.to_string(),
                    borrow_shares: borrow.to_string(),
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
impl crate::sync::LogSink for MorphoSink {
    fn label(&self) -> &'static str {
        "morpho"
    }

    fn addresses(&self) -> Vec<Address> {
        vec![self.morpho_address]
    }

    fn signatures(&self) -> Vec<B256> {
        MorphoEvent::signatures()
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
            let Some(event) = MorphoEvent::decode(log) else {
                warn!("[morpho] Undecodable log, topic0={:?}", log.topic0());
                continue;
            };
            let meta = LogMeta::from_log(log)?;

            let inserted = dbm::insert_event(
                &mut *tx,
                &dbm::Event {
                    block_number: meta.block_number as i64,
                    block_hash: meta.block_hash.clone(),
                    tx_hash: meta.tx_hash.clone(),
                    log_index: meta.log_index as i64,
                    event_type: event.event_type().to_string(),
                    market_id: market_str(event.market_id()),
                    user_address: addr_str(event.user()),
                    amount: event.amount().to_string(),
                    shares: event.shares().to_string(),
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
        let positions = dbm::count_active_positions(&self.db).await?;
        let events = dbm::count_events(&self.db).await?;
        info!(
            "[morpho] Stats at block {block}: {positions} liquidatable-universe positions, {events} events"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::morpho as ev;
    use crate::protocols::test_util::{make_log, test_pool};
    use crate::sync::LogSink;
    use alloy::primitives::{U256, address, b256};
    use alloy::sol_types::SolEvent;

    const MORPHO: Address = address!("BBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb");
    const USER: Address = address!("1111111111111111111111111111111111111111");
    const MARKET: B256 = b256!("00000000000000000000000000000000000000000000000000000000000000aa");

    async fn sink() -> MorphoSink {
        MorphoSink::new(MORPHO, test_pool(&crate::db::MORPHO_MIGRATOR).await)
    }

    async fn positions(sink: &MorphoSink) -> Vec<(String, String, String, String)> {
        sqlx::query_as(
            "SELECT market_id, user_address, collateral_balance, borrow_shares \
             FROM positions ORDER BY market_id, user_address",
        )
        .fetch_all(&sink.db)
        .await
        .unwrap()
    }

    fn supply_collateral(user: Address, assets: u64, tx: u8, li: u64) -> Log {
        let data = ev::SupplyCollateral {
            id: MARKET,
            caller: user,
            onBehalf: user,
            assets: U256::from(assets),
        }
        .encode_log_data();
        make_log(MORPHO, data, 100, tx, li)
    }

    fn borrow(user: Address, assets: u64, shares: u64, tx: u8, li: u64) -> Log {
        let data = ev::Borrow {
            id: MARKET,
            caller: user,
            onBehalf: user,
            receiver: user,
            assets: U256::from(assets),
            shares: U256::from(shares),
        }
        .encode_log_data();
        make_log(MORPHO, data, 100, tx, li)
    }

    #[tokio::test]
    async fn create_market_registers_market() {
        let sink = sink().await;
        let data = ev::CreateMarket {
            id: MARKET,
            marketParams: ev::MarketParams {
                loanToken: address!("6B175474E89094C44Da98b954EedeAC495271d0F"),
                collateralToken: address!("C02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"),
                oracle: address!("2222222222222222222222222222222222222222"),
                irm: address!("3333333333333333333333333333333333333333"),
                lltv: U256::from(860_000_000_000_000_000u64),
            },
        }
        .encode_log_data();
        sink.process_batch(vec![make_log(MORPHO, data, 100, 1, 0)], 100, "")
            .await
            .unwrap();

        let rows: Vec<(String, String)> = sqlx::query_as("SELECT market_id, lltv FROM markets")
            .fetch_all(&sink.db)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, market_str(MARKET));
        assert_eq!(rows[0].1, "860000000000000000");
    }

    #[tokio::test]
    async fn liquidation_with_bad_debt_deletes_position() {
        let sink = sink().await;
        sink.process_batch(
            vec![
                supply_collateral(USER, 100, 1, 0),
                borrow(USER, 80, 80_000_000, 1, 1),
            ],
            100,
            "",
        )
        .await
        .unwrap();
        assert_eq!(positions(&sink).await.len(), 1);

        // Full seize: 60M shares repaid, 20M written off as bad debt
        let liq = ev::Liquidate {
            id: MARKET,
            caller: Address::repeat_byte(0x99),
            borrower: USER,
            repaidAssets: U256::from(60),
            repaidShares: U256::from(60_000_000u64),
            seizedAssets: U256::from(100),
            badDebtAssets: U256::from(20),
            badDebtShares: U256::from(20_000_000u64),
        }
        .encode_log_data();
        sink.process_batch(vec![make_log(MORPHO, liq, 101, 2, 0)], 101, "")
            .await
            .unwrap();

        assert!(
            positions(&sink).await.is_empty(),
            "fully-seized position with bad debt written off must be deleted"
        );
    }

    #[tokio::test]
    async fn partial_liquidation_keeps_position() {
        let sink = sink().await;
        sink.process_batch(
            vec![
                supply_collateral(USER, 100, 1, 0),
                borrow(USER, 80, 80_000_000, 1, 1),
            ],
            100,
            "",
        )
        .await
        .unwrap();

        let liq = ev::Liquidate {
            id: MARKET,
            caller: Address::repeat_byte(0x99),
            borrower: USER,
            repaidAssets: U256::from(40),
            repaidShares: U256::from(40_000_000u64),
            seizedAssets: U256::from(55),
            badDebtAssets: U256::ZERO,
            badDebtShares: U256::ZERO,
        }
        .encode_log_data();
        sink.process_batch(vec![make_log(MORPHO, liq, 101, 2, 0)], 101, "")
            .await
            .unwrap();

        let rows = positions(&sink).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].2, "45", "collateral reduced by seizure");
        assert_eq!(
            rows[0].3, "40000000",
            "borrow shares reduced by repaid shares"
        );
    }

    #[tokio::test]
    async fn duplicate_log_applied_once() {
        let sink = sink().await;
        let log = supply_collateral(USER, 100, 1, 0);

        sink.process_batch(vec![log.clone()], 100, "")
            .await
            .unwrap();
        sink.process_batch(vec![log], 100, "").await.unwrap();

        let rows = positions(&sink).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].2, "100", "duplicate must not double-apply");
        assert_eq!(dbm::count_events(&sink.db).await.unwrap(), 1);
    }
}
