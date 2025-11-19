use crate::db::{Position, Repository};
use crate::events::AaveEvent;
use alloy::primitives::{Address, U256};
use anyhow::Result;
use tracing::{debug, info};

#[derive(Clone)]
pub struct PositionManager {
    repo: Repository,
}

impl PositionManager {
    pub fn new(repo: Repository) -> Self {
        Self { repo }
    }

    /// Process an Aave event and update positions accordingly
    pub async fn process_event(
        &self,
        event: &AaveEvent,
        block_number: u64,
        tx_hash: String,
    ) -> Result<()> {
        match event {
            AaveEvent::Supply {
                reserve,
                on_behalf_of,
                amount,
                ..
            } => {
                self.handle_supply(*on_behalf_of, *reserve, *amount, block_number, tx_hash)
                    .await?;
            }
            AaveEvent::Withdraw {
                reserve,
                user,
                amount,
                ..
            } => {
                self.handle_withdraw(*user, *reserve, *amount, block_number, tx_hash)
                    .await?;
            }
            AaveEvent::Borrow {
                reserve,
                on_behalf_of,
                amount,
                ..
            } => {
                self.handle_borrow(*on_behalf_of, *reserve, *amount, block_number, tx_hash)
                    .await?;
            }
            AaveEvent::Repay {
                reserve,
                user,
                amount,
                ..
            } => {
                self.handle_repay(*user, *reserve, *amount, block_number, tx_hash)
                    .await?;
            }
            AaveEvent::LiquidationCall {
                collateral_asset,
                debt_asset,
                user,
                debt_to_cover,
                liquidated_collateral_amount,
            } => {
                self.handle_liquidation(
                    *user,
                    *debt_asset,
                    *collateral_asset,
                    *debt_to_cover,
                    *liquidated_collateral_amount,
                    block_number,
                    tx_hash,
                )
                .await?;
            }
        }

        Ok(())
    }

    async fn handle_supply(
        &self,
        user: Address,
        reserve: Address,
        amount: U256,
        block: u64,
        tx_hash: String,
    ) -> Result<()> {
        let user_str = format!("{:?}", user);
        let reserve_str = format!("{:?}", reserve);

        let mut position = self
            .repo
            .get_position(&user_str, &reserve_str)
            .await?
            .unwrap_or_else(|| {
                Position::new(user, reserve, U256::ZERO, U256::ZERO, block, tx_hash.clone())
            });

        let new_supply = position.get_supply_balance() + amount;
        position.supply_balance = new_supply.to_string();
        position.last_updated_block = block as i64;
        position.last_updated_tx = tx_hash;
        position.updated_at = chrono::Utc::now().timestamp();

        self.repo.upsert_position(&position).await?;

        debug!(
            "Supply: user={} reserve={} amount={} new_balance={}",
            user_str, reserve_str, amount, new_supply
        );

        Ok(())
    }

    async fn handle_withdraw(
        &self,
        user: Address,
        reserve: Address,
        amount: U256,
        block: u64,
        tx_hash: String,
    ) -> Result<()> {
        let user_str = format!("{:?}", user);
        let reserve_str = format!("{:?}", reserve);

        let mut position = self
            .repo
            .get_position(&user_str, &reserve_str)
            .await?
            .unwrap_or_else(|| {
                Position::new(user, reserve, U256::ZERO, U256::ZERO, block, tx_hash.clone())
            });

        let current_supply = position.get_supply_balance();
        let new_supply = if current_supply >= amount {
            current_supply - amount
        } else {
            U256::ZERO
        };

        position.supply_balance = new_supply.to_string();
        position.last_updated_block = block as i64;
        position.last_updated_tx = tx_hash;
        position.updated_at = chrono::Utc::now().timestamp();

        // Delete position if both balances are zero
        if new_supply == U256::ZERO && position.get_borrow_balance() == U256::ZERO {
            self.repo.delete_position(&user_str, &reserve_str).await?;
            debug!(
                "Withdraw: user={} reserve={} amount={} - Position deleted (both balances zero)",
                user_str, reserve_str, amount
            );
        } else {
            self.repo.upsert_position(&position).await?;
            debug!(
                "Withdraw: user={} reserve={} amount={} new_balance={}",
                user_str, reserve_str, amount, new_supply
            );
        }

        Ok(())
    }

    async fn handle_borrow(
        &self,
        user: Address,
        reserve: Address,
        amount: U256,
        block: u64,
        tx_hash: String,
    ) -> Result<()> {
        let user_str = format!("{:?}", user);
        let reserve_str = format!("{:?}", reserve);

        let mut position = self
            .repo
            .get_position(&user_str, &reserve_str)
            .await?
            .unwrap_or_else(|| {
                Position::new(user, reserve, U256::ZERO, U256::ZERO, block, tx_hash.clone())
            });

        let new_borrow = position.get_borrow_balance() + amount;
        position.borrow_balance = new_borrow.to_string();
        position.last_updated_block = block as i64;
        position.last_updated_tx = tx_hash;
        position.updated_at = chrono::Utc::now().timestamp();

        self.repo.upsert_position(&position).await?;

        debug!(
            "Borrow: user={} reserve={} amount={} new_balance={}",
            user_str, reserve_str, amount, new_borrow
        );

        Ok(())
    }

    async fn handle_repay(
        &self,
        user: Address,
        reserve: Address,
        amount: U256,
        block: u64,
        tx_hash: String,
    ) -> Result<()> {
        let user_str = format!("{:?}", user);
        let reserve_str = format!("{:?}", reserve);

        let mut position = self
            .repo
            .get_position(&user_str, &reserve_str)
            .await?
            .unwrap_or_else(|| {
                Position::new(user, reserve, U256::ZERO, U256::ZERO, block, tx_hash.clone())
            });

        let current_borrow = position.get_borrow_balance();
        let new_borrow = if current_borrow >= amount {
            current_borrow - amount
        } else {
            U256::ZERO
        };

        position.borrow_balance = new_borrow.to_string();
        position.last_updated_block = block as i64;
        position.last_updated_tx = tx_hash;
        position.updated_at = chrono::Utc::now().timestamp();

        // Delete position if both balances are zero
        if new_borrow == U256::ZERO && position.get_supply_balance() == U256::ZERO {
            self.repo.delete_position(&user_str, &reserve_str).await?;
            debug!(
                "Repay: user={} reserve={} amount={} - Position deleted (both balances zero)",
                user_str, reserve_str, amount
            );
        } else {
            self.repo.upsert_position(&position).await?;
            debug!(
                "Repay: user={} reserve={} amount={} new_balance={}",
                user_str, reserve_str, amount, new_borrow
            );
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_liquidation(
        &self,
        user: Address,
        debt_asset: Address,
        collateral_asset: Address,
        debt_to_cover: U256,
        liquidated_collateral: U256,
        block: u64,
        tx_hash: String,
    ) -> Result<()> {
        let user_str = format!("{:?}", user);

        // Update debt position (reduce borrow)
        let debt_str = format!("{:?}", debt_asset);
        if let Some(mut debt_position) = self.repo.get_position(&user_str, &debt_str).await? {
            let current_borrow = debt_position.get_borrow_balance();
            let new_borrow = if current_borrow >= debt_to_cover {
                current_borrow - debt_to_cover
            } else {
                U256::ZERO
            };

            debt_position.borrow_balance = new_borrow.to_string();
            debt_position.last_updated_block = block as i64;
            debt_position.last_updated_tx = tx_hash.clone();
            debt_position.updated_at = chrono::Utc::now().timestamp();

            // Delete if both balances are zero
            if new_borrow == U256::ZERO && debt_position.get_supply_balance() == U256::ZERO {
                self.repo.delete_position(&user_str, &debt_str).await?;
            } else {
                self.repo.upsert_position(&debt_position).await?;
            }
        }

        // Update collateral position (reduce supply)
        let collateral_str = format!("{:?}", collateral_asset);
        if let Some(mut collateral_position) =
            self.repo.get_position(&user_str, &collateral_str).await?
        {
            let current_supply = collateral_position.get_supply_balance();
            let new_supply = if current_supply >= liquidated_collateral {
                current_supply - liquidated_collateral
            } else {
                U256::ZERO
            };

            collateral_position.supply_balance = new_supply.to_string();
            collateral_position.last_updated_block = block as i64;
            collateral_position.last_updated_tx = tx_hash;
            collateral_position.updated_at = chrono::Utc::now().timestamp();

            // Delete if both balances are zero
            if new_supply == U256::ZERO && collateral_position.get_borrow_balance() == U256::ZERO {
                self.repo.delete_position(&user_str, &collateral_str).await?;
            } else {
                self.repo.upsert_position(&collateral_position).await?;
            }
        }

        info!(
            "Liquidation: user={} debt_covered={} collateral_liquidated={}",
            user_str, debt_to_cover, liquidated_collateral
        );

        Ok(())
    }

    /// Get statistics about tracked positions
    pub async fn get_stats(&self) -> Result<PositionStats> {
        let active_positions = self.repo.count_active_positions().await?;
        let total_events = self.repo.count_events().await?;

        Ok(PositionStats {
            active_positions,
            total_events,
        })
    }
}

#[derive(Debug)]
pub struct PositionStats {
    pub active_positions: i64,
    pub total_events: i64,
}
