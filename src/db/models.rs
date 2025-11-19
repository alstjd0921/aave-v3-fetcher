use alloy::primitives::{Address, U256};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Position {
    pub user_address: String,
    pub reserve_address: String,
    pub supply_balance: String,
    pub borrow_balance: String,
    pub last_updated_block: i64,
    pub last_updated_tx: String,
    pub updated_at: i64,
}

impl Position {
    pub fn new(
        user: Address,
        reserve: Address,
        supply_balance: U256,
        borrow_balance: U256,
        block: u64,
        tx_hash: String,
    ) -> Self {
        Self {
            user_address: format!("{:?}", user),
            reserve_address: format!("{:?}", reserve),
            supply_balance: supply_balance.to_string(),
            borrow_balance: borrow_balance.to_string(),
            last_updated_block: block as i64,
            last_updated_tx: tx_hash,
            updated_at: chrono::Utc::now().timestamp(),
        }
    }

    pub fn get_supply_balance(&self) -> U256 {
        U256::from_str_radix(&self.supply_balance, 10).unwrap_or(U256::ZERO)
    }

    pub fn get_borrow_balance(&self) -> U256 {
        U256::from_str_radix(&self.borrow_balance, 10).unwrap_or(U256::ZERO)
    }

    #[allow(dead_code)]
    pub fn is_active(&self) -> bool {
        self.get_supply_balance() > U256::ZERO || self.get_borrow_balance() > U256::ZERO
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct SyncState {
    pub id: i64,
    pub last_synced_block: i64,
    pub last_synced_block_hash: String,
    pub updated_at: i64,
}

impl SyncState {
    pub fn new(block: u64, block_hash: String) -> Self {
        Self {
            id: 1,
            last_synced_block: block as i64,
            last_synced_block_hash: block_hash,
            updated_at: chrono::Utc::now().timestamp(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Event {
    pub id: Option<i64>,
    pub block_number: i64,
    pub block_hash: String,
    pub tx_hash: String,
    pub log_index: i64,
    pub event_type: String,
    pub user_address: String,
    pub reserve_address: String,
    pub amount: String,
    pub processed_at: i64,
}

impl Event {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        block_number: u64,
        block_hash: String,
        tx_hash: String,
        log_index: u64,
        event_type: String,
        user: Address,
        reserve: Address,
        amount: U256,
    ) -> Self {
        Self {
            id: None,
            block_number: block_number as i64,
            block_hash,
            tx_hash,
            log_index: log_index as i64,
            event_type,
            user_address: format!("{:?}", user),
            reserve_address: format!("{:?}", reserve),
            amount: amount.to_string(),
            processed_at: chrono::Utc::now().timestamp(),
        }
    }
}
