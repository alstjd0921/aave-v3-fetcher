pub mod morpho;
pub mod v3;
pub mod v4;

use alloy::primitives::U256;
use alloy::rpc::types::Log;
use anyhow::{Context, Result};

/// A change to one side of a position balance
#[derive(Debug, Clone, Copy)]
pub enum Delta {
    Add(U256),
    Sub(U256),
}

/// Apply a delta with saturating subtraction.
/// Returns (new_value, underflowed).
pub fn apply_delta(current: U256, delta: Delta) -> (U256, bool) {
    match delta {
        Delta::Add(v) => (current + v, false),
        Delta::Sub(v) if current >= v => (current - v, false),
        Delta::Sub(_) => (U256::ZERO, true),
    }
}

/// Metadata every processed log must carry
pub struct LogMeta {
    pub block_number: u64,
    pub block_hash: String,
    pub tx_hash: String,
    pub log_index: u64,
}

impl LogMeta {
    pub fn from_log(log: &Log) -> Result<Self> {
        Ok(Self {
            block_number: log.block_number.context("Log missing block number")?,
            block_hash: format!("{:?}", log.block_hash.unwrap_or_default()),
            tx_hash: format!("{:?}", log.transaction_hash.context("Log missing tx hash")?),
            log_index: log.log_index.context("Log missing log index")?,
        })
    }
}

#[cfg(test)]
pub(crate) mod test_util {
    use alloy::primitives::{Address, B256, LogData};
    use alloy::rpc::types::Log;
    use sqlx::SqlitePool;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::str::FromStr;

    /// In-memory database with the given migrations applied.
    /// max_connections(1) - every connection to :memory: is a separate DB.
    pub async fn test_pool(migrator: &sqlx::migrate::Migrator) -> SqlitePool {
        let options = SqliteConnectOptions::from_str("sqlite::memory:").unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        migrator.run(&pool).await.unwrap();
        pool
    }

    /// Build an rpc Log from encoded event data with synthetic metadata.
    /// tx_seed differentiates tx hashes; (tx_seed, log_index) must be unique
    /// per log for the dedup constraint.
    pub fn make_log(
        address: Address,
        data: LogData,
        block_number: u64,
        tx_seed: u8,
        log_index: u64,
    ) -> Log {
        Log {
            inner: alloy::primitives::Log { address, data },
            block_hash: Some(B256::repeat_byte(0xbb)),
            block_number: Some(block_number),
            block_timestamp: None,
            transaction_hash: Some(B256::repeat_byte(tx_seed)),
            transaction_index: Some(0),
            log_index: Some(log_index),
            removed: false,
        }
    }
}
