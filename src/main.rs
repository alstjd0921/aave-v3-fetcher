mod config;
mod db;
mod events;
mod fetcher;
mod position_manager;

use alloy::providers::{ProviderBuilder, WsConnect};
use alloy::transports::Authorization;
use anyhow::{Context, Result};
use config::Config;
use db::{Repository, init_db};
use fetcher::{HistoricalFetcher, RealtimeListener};
use position_manager::PositionManager;
use tracing::{error, info};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "aave3_fetcher=info,sqlx=warn".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    info!("Starting Aave V3 Position Fetcher");

    // Load configuration
    let config = Config::from_env().context("Failed to load configuration")?;
    info!("Configuration loaded successfully");
    info!("Pool address: {:?}", config.pool_address);
    info!("Database: {}", config.database_url);
    info!("Start block: {}", config.start_block);

    // Initialize database
    let pool = init_db(&config.database_url)
        .await
        .context("Failed to initialize database")?;
    let repo = Repository::new(pool);
    let position_manager = PositionManager::new(repo.clone());

    // Connect to WebSocket provider
    info!("Connecting to RPC: {}", config.ws_rpc_url);
    let ws = if let (Some(username), Some(password)) = (config.username, config.password) {
        WsConnect::new(&config.ws_rpc_url).with_auth(Authorization::basic(username, password))
    } else {
        WsConnect::new(&config.ws_rpc_url)
    };
    let provider = ProviderBuilder::new()
        .on_ws(ws)
        .await
        .context("Failed to connect to WebSocket provider")?;

    info!("Successfully connected to RPC");

    // Determine starting block for sync
    let sync_start_block = if let Some(sync_state) = repo.get_sync_state().await? {
        let resume_block = (sync_state.last_synced_block + 1) as u64;
        info!(
            "🔄 Database found! Resuming sync from block {} (previous sync stopped at block {})",
            resume_block, sync_state.last_synced_block
        );
        info!("📝 Note: START_BLOCK config is ignored when resuming from existing database");
        resume_block
    } else {
        info!("🆕 No previous sync state found - starting fresh sync");
        if config.start_block == 0 {
            info!("⚠️  WARNING: START_BLOCK is 0. Syncing from genesis will take a very long time!");
            info!("💡 Tip: Set START_BLOCK to Aave V3 deployment block (Ethereum: 16291127)");
        }
        info!("📍 Starting from block {} (from START_BLOCK config)", config.start_block);
        config.start_block
    };

    // Run historical sync if enabled
    if config.sync_historical {
        info!("Starting historical event sync");

        let historical_fetcher = HistoricalFetcher::new(
            provider.clone(),
            config.pool_address,
            repo.clone(),
            position_manager.clone(),
        );

        if let Err(e) = historical_fetcher
            .sync_historical_events(sync_start_block)
            .await
        {
            error!("Historical sync failed: {:?}", e);
            return Err(e);
        }

        info!("Historical sync completed successfully");
    }

    // Run real-time listener if enabled
    if config.sync_realtime {
        info!("Starting real-time event listener");

        let realtime_listener = RealtimeListener::new(
            provider.clone(),
            config.pool_address,
            repo.clone(),
            position_manager.clone(),
        );

        if let Err(e) = realtime_listener.start().await {
            error!("Real-time listener failed: {:?}", e);
            return Err(e);
        }
    }

    Ok(())
}
