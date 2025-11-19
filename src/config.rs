use alloy::primitives::{Address, address};
use anyhow::{Context, Result};
use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    /// RPC WebSocket URL (for real-time event listening)
    pub ws_rpc_url: String,

    /// rpc auth
    pub username: Option<String>,
    pub password: Option<String>,

    /// Aave V3 Pool contract address
    pub pool_address: Address,

    /// SQLite database path
    pub database_url: String,

    /// Starting block for historical sync (deployment block of Aave V3)
    pub start_block: u64,

    /// Whether to run historical sync
    pub sync_historical: bool,

    /// Whether to run real-time listener
    pub sync_realtime: bool,
}

impl Config {
    /// Load configuration from environment variables
    pub fn from_env() -> Result<Self> {
        dotenvy::dotenv().ok();

        let ws_rpc_url = env::var("WS_RPC_URL").context(
            "WS_RPC_URL must be set (e.g., wss://eth-mainnet.g.alchemy.com/v2/your-api-key)",
        )?;

        let username = env::var("USERNAME").ok();
        let password = env::var("PASSWORD").ok();

        let pool_address = env::var("POOL_ADDRESS")
            .unwrap_or_else(|_| "0x87870Bca3F3fD6335C3F4ce8392D69350B4fA4E2".into())
            .parse()
            .context("Invalid POOL_ADDRESS format")?;

        let database_url =
            env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite://./data/aave.db".to_string());

        let start_block = env::var("START_BLOCK")
            .unwrap_or_else(|_| "0".to_string())
            .parse()
            .context("Invalid START_BLOCK format")?;

        let sync_historical = env::var("SYNC_HISTORICAL")
            .unwrap_or_else(|_| "true".to_string())
            .parse()
            .context("Invalid SYNC_HISTORICAL format")?;

        let sync_realtime = env::var("SYNC_REALTIME")
            .unwrap_or_else(|_| "true".to_string())
            .parse()
            .context("Invalid SYNC_REALTIME format")?;

        Ok(Self {
            ws_rpc_url,
            username,
            password,
            pool_address,
            database_url,
            start_block,
            sync_historical,
            sync_realtime,
        })
    }
}
