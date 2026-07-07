mod config;
mod db;
mod events;
mod protocols;
mod sync;

use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use alloy::transports::Authorization;
use anyhow::{Context, Result};
use config::{Config, V3Config, V4Config};
use protocols::{v3::V3Sink, v4::V4Sink};
use sqlx::SqlitePool;
use std::time::{Duration, Instant};
use sync::{LogSink, SyncEngine};
use tracing::{error, info};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// Initial delay between reconnect attempts (doubles up to the max)
const RECONNECT_DELAY: Duration = Duration::from_secs(5);
const RECONNECT_DELAY_MAX: Duration = Duration::from_secs(60);
/// A run that survived this long resets the reconnect backoff
const STABLE_RUN: Duration = Duration::from_secs(300);

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "aave3_fetcher=info,sqlx=warn".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    info!("Starting Aave Position Fetcher");

    let config = Config::from_env().context("Failed to load configuration")?;
    info!(
        "Configuration loaded (v3: {}, v4: {})",
        config.v3.is_some(),
        config.v4.is_some()
    );

    // Databases are local - initialize once; failures here are configuration
    // problems that should be visible immediately, not retried
    let v3 = match &config.v3 {
        Some(cfg) => {
            info!("[aave-v3] Pool address: {:?}", cfg.pool_address);
            let pool = db::init_db(&cfg.database_url, &db::V3_MIGRATOR)
                .await
                .context("Failed to initialize V3 database")?;
            Some((cfg.clone(), pool))
        }
        None => None,
    };
    let v4 = match &config.v4 {
        Some(cfg) => {
            info!("[aave-v4] Spoke addresses: {:?}", cfg.spoke_addresses);
            let pool = db::init_db(&cfg.database_url, &db::V4_MIGRATOR)
                .await
                .context("Failed to initialize V4 database")?;
            Some((cfg.clone(), pool))
        }
        None => None,
    };

    // Supervision loop: any RPC/transport failure (endpoint down at startup,
    // connection lost mid-run, stalled subscription) tears the pipelines
    // down, rebuilds the connection, and resumes from the last committed
    // block. The process only exits on its own when all work is done
    // (i.e. historical-only mode).
    let mut delay = RECONNECT_DELAY;
    loop {
        let started = Instant::now();
        match run_pipelines(&config, v3.as_ref(), v4.as_ref()).await {
            Ok(()) => break,
            Err(e) => {
                if started.elapsed() > STABLE_RUN {
                    delay = RECONNECT_DELAY;
                }
                error!("Pipelines stopped: {e:#}");
                info!("Reconnecting in {delay:?} (sync will resume from the last committed block)");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(RECONNECT_DELAY_MAX);
            }
        }
    }

    Ok(())
}

/// Connect to the RPC and run the enabled pipelines until completion
/// (historical-only mode) or a fatal transport error.
async fn run_pipelines(
    config: &Config,
    v3: Option<&(V3Config, SqlitePool)>,
    v4: Option<&(V4Config, SqlitePool)>,
) -> Result<()> {
    info!("Connecting to RPC: {}", config.ws_rpc_url);
    let ws = if let (Some(username), Some(password)) = (&config.username, &config.password) {
        WsConnect::new(&config.ws_rpc_url).with_auth(Authorization::basic(username, password))
    } else {
        WsConnect::new(&config.ws_rpc_url)
    };
    let provider = ProviderBuilder::new()
        .connect_ws(ws)
        .await
        .context("Failed to connect to WebSocket provider")?;
    info!("Successfully connected to RPC");

    let v3_pipeline = async {
        let Some((cfg, pool)) = v3 else {
            return Ok(());
        };
        let sink = V3Sink::new(cfg.pool_address, pool.clone());
        run_pipeline(config, provider.clone(), sink, cfg.start_block).await
    };

    let v4_pipeline = async {
        let Some((cfg, pool)) = v4 else {
            return Ok(());
        };
        let sink = V4Sink::new(cfg.spoke_addresses.clone(), pool.clone());
        run_pipeline(config, provider.clone(), sink, cfg.start_block).await
    };

    tokio::try_join!(v3_pipeline, v4_pipeline)?;

    Ok(())
}

async fn run_pipeline<P, S>(config: &Config, provider: P, sink: S, start_block: u64) -> Result<()>
where
    P: Provider,
    S: LogSink,
{
    let label = sink.label();
    let engine = SyncEngine::new(provider, sink, config.batch_size);

    // Resume from the database when sync state exists; the configured
    // start block is only used on the very first run
    let sync_start = match engine.sink().last_synced_block().await? {
        Some(last) => {
            info!(
                "[{label}] 🔄 Resuming sync from block {} (previous sync stopped at {last}, \
                 configured start block is ignored)",
                last + 1
            );
            last + 1
        }
        None => {
            info!("[{label}] 🆕 No previous sync state - starting fresh from block {start_block}");
            start_block
        }
    };

    if config.sync_historical {
        engine
            .sync_historical(sync_start)
            .await
            .with_context(|| format!("[{label}] Historical sync failed"))?;
    }

    if config.sync_realtime {
        engine
            .run_realtime()
            .await
            .with_context(|| format!("[{label}] Real-time listener failed"))?;
    }

    Ok(())
}
