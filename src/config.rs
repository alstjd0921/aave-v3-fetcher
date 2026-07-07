use alloy::primitives::Address;
use anyhow::{Context, Result, ensure};
use std::env;

/// Aave V3 Pool (Ethereum Mainnet)
const DEFAULT_V3_POOL: &str = "0x87870Bca3F3fD6335C3F4ce8392D69350B4fA4E2";
/// Aave V3 Pool deployment block (Ethereum Mainnet)
const DEFAULT_V3_START_BLOCK: u64 = 16_291_127;

/// Aave V4 Spokes (Ethereum Mainnet, launched 2026-03-30):
/// Main, Bluechip, Ethena Correlated, Ethena Ecosystem
const DEFAULT_V4_SPOKES: &str = "0x94e7A5dCbE816e498b89aB752661904E2F56c485,\
0x973a023A77420ba610f06b3858aD991Df6d85A08,\
0x58131E79531caB1d52301228d1f7b842F26B9649,\
0xba1B3D55D249692b669A164024A838309B7508AF";
/// Earliest V4 Spoke deployment block on mainnet (Main Spoke)
const DEFAULT_V4_START_BLOCK: u64 = 24_720_899;

#[derive(Debug, Clone)]
pub struct Config {
    /// RPC WebSocket URL (shared by all protocol pipelines)
    pub ws_rpc_url: String,

    /// rpc auth
    pub username: Option<String>,
    pub password: Option<String>,

    /// Whether to run historical sync
    pub sync_historical: bool,

    /// Whether to run real-time listener
    pub sync_realtime: bool,

    /// Max block range per get_logs call (shrinks automatically on RPC errors)
    pub batch_size: u64,

    /// Aave V3 pipeline (None when disabled)
    pub v3: Option<V3Config>,

    /// Aave V4 pipeline (None when disabled)
    pub v4: Option<V4Config>,
}

#[derive(Debug, Clone)]
pub struct V3Config {
    /// Aave V3 Pool contract address
    pub pool_address: Address,

    /// SQLite database path
    pub database_url: String,

    /// Starting block for historical sync (only used on first run)
    pub start_block: u64,
}

#[derive(Debug, Clone)]
pub struct V4Config {
    /// Aave V4 Spoke contract addresses (positions live on spokes)
    pub spoke_addresses: Vec<Address>,

    /// SQLite database path (separate from the V3 database)
    pub database_url: String,

    /// Starting block for historical sync (only used on first run)
    pub start_block: u64,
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

        let sync_historical = parse_env("SYNC_HISTORICAL", true)?;
        let sync_realtime = parse_env("SYNC_REALTIME", true)?;
        let batch_size: u64 = parse_env("BATCH_SIZE", 10_000)?;
        ensure!(batch_size > 0, "BATCH_SIZE must be positive");

        let v3 = if parse_env("V3_ENABLED", true)? {
            Some(V3Config {
                pool_address: env::var("POOL_ADDRESS")
                    .unwrap_or_else(|_| DEFAULT_V3_POOL.into())
                    .parse()
                    .context("Invalid POOL_ADDRESS format")?,
                database_url: env::var("DATABASE_URL")
                    .unwrap_or_else(|_| "sqlite://./data/aave.db".into()),
                start_block: parse_env("START_BLOCK", DEFAULT_V3_START_BLOCK)?,
            })
        } else {
            None
        };

        let v4 = if parse_env("V4_ENABLED", true)? {
            let spoke_addresses = env::var("V4_SPOKE_ADDRESSES")
                .unwrap_or_else(|_| DEFAULT_V4_SPOKES.into())
                .split(',')
                .map(|s| s.trim().parse::<Address>())
                .collect::<Result<Vec<_>, _>>()
                .context("Invalid V4_SPOKE_ADDRESSES format (comma-separated addresses)")?;
            ensure!(
                !spoke_addresses.is_empty(),
                "V4_SPOKE_ADDRESSES must contain at least one address"
            );
            Some(V4Config {
                spoke_addresses,
                database_url: env::var("V4_DATABASE_URL")
                    .unwrap_or_else(|_| "sqlite://./data/aave_v4.db".into()),
                start_block: parse_env("V4_START_BLOCK", DEFAULT_V4_START_BLOCK)?,
            })
        } else {
            None
        };

        ensure!(
            v3.is_some() || v4.is_some(),
            "At least one of V3_ENABLED / V4_ENABLED must be true"
        );
        if let (Some(v3), Some(v4)) = (&v3, &v4) {
            ensure!(
                v3.database_url != v4.database_url,
                "DATABASE_URL and V4_DATABASE_URL must point to different databases"
            );
        }

        Ok(Self {
            ws_rpc_url,
            username,
            password,
            sync_historical,
            sync_realtime,
            batch_size,
            v3,
            v4,
        })
    }
}

fn parse_env<T: std::str::FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env::var(name) {
        Ok(v) => v
            .parse()
            .with_context(|| format!("Invalid {name} format: {v}")),
        Err(_) => Ok(default),
    }
}
