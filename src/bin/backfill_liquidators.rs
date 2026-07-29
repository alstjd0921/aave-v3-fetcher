//! One-shot backfill: fill the `liquidator` column of liquidation events that
//! were synced before the column existed (rows with `liquidator IS NULL`).
//!
//! For each enabled pipeline it scans only the block range that still has
//! NULL liquidation rows, re-fetches just the liquidation logs via
//! topic-filtered `eth_getLogs`, and updates matching rows by
//! `(tx_hash, log_index)`. Idempotent and resumable — re-running skips
//! everything already filled.
//!
//! Usage (same .env as the fetcher; the fetcher can keep running):
//!   cargo run --release --bin backfill_liquidators

use aave3_fetcher::config::Config;
use aave3_fetcher::db;
use aave3_fetcher::events::{morpho::MorphoEvent, v3::V3Event, v4::V4Event};
use aave3_fetcher::protocols::LogMeta;
use alloy::primitives::{Address, B256};
use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use alloy::rpc::types::{Filter, Log};
use alloy::sol_types::SolEvent;
use alloy::transports::Authorization;
use anyhow::{Context, Result};
use sqlx::SqlitePool;
use tracing::{info, warn};

/// getLogs ranges below this size are not halved further on RPC errors
const MIN_RANGE: u64 = 1_000;

struct Target {
    label: &'static str,
    pool: SqlitePool,
    addresses: Vec<Address>,
    /// topic0 of the liquidation event
    signature: B256,
    /// SQL event_type value of liquidation rows
    event_type: &'static str,
    /// Decode a log into the liquidator address
    decode: fn(&Log) -> Option<Address>,
}

fn v3_liquidator(log: &Log) -> Option<Address> {
    V3Event::decode(log)?.liquidator()
}

fn v4_liquidator(log: &Log) -> Option<Address> {
    V4Event::decode(log)?.liquidator()
}

fn morpho_liquidator(log: &Log) -> Option<Address> {
    MorphoEvent::decode(log)?.liquidator()
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let config = Config::from_env().context("Failed to load configuration")?;

    let ws = if let (Some(u), Some(p)) = (&config.username, &config.password) {
        WsConnect::new(&config.ws_rpc_url).with_auth(Authorization::basic(u, p))
    } else {
        WsConnect::new(&config.ws_rpc_url)
    };
    let provider = ProviderBuilder::new()
        .connect_ws(ws)
        .await
        .context("Failed to connect to WebSocket provider")?;
    info!("Connected to RPC: {}", config.ws_rpc_url);

    let mut targets = Vec::new();
    if let Some(cfg) = &config.v3 {
        targets.push(Target {
            label: "aave-v3",
            pool: db::init_db(&cfg.database_url, &db::V3_MIGRATOR).await?,
            addresses: vec![cfg.pool_address],
            signature: aave3_fetcher::events::v3::LiquidationCall::SIGNATURE_HASH,
            event_type: "LiquidationCall",
            decode: v3_liquidator,
        });
    }
    if let Some(cfg) = &config.spark {
        targets.push(Target {
            label: "spark",
            pool: db::init_db(&cfg.database_url, &db::V3_MIGRATOR).await?,
            addresses: vec![cfg.pool_address],
            signature: aave3_fetcher::events::v3::LiquidationCall::SIGNATURE_HASH,
            event_type: "LiquidationCall",
            decode: v3_liquidator,
        });
    }
    if let Some(cfg) = &config.v4 {
        targets.push(Target {
            label: "aave-v4",
            pool: db::init_db(&cfg.database_url, &db::V4_MIGRATOR).await?,
            addresses: cfg.spoke_addresses.clone(),
            signature: aave3_fetcher::events::v4::LiquidationCall::SIGNATURE_HASH,
            event_type: "LiquidationCall",
            decode: v4_liquidator,
        });
    }
    if let Some(cfg) = &config.morpho {
        targets.push(Target {
            label: "morpho",
            pool: db::init_db(&cfg.database_url, &db::MORPHO_MIGRATOR).await?,
            addresses: vec![cfg.morpho_address],
            signature: aave3_fetcher::events::morpho::Liquidate::SIGNATURE_HASH,
            event_type: "Liquidate",
            decode: morpho_liquidator,
        });
    }

    for target in &targets {
        if let Err(e) = backfill(&provider, target, config.batch_size).await {
            warn!("[{}] backfill failed: {e:#}", target.label);
        }
    }

    Ok(())
}

async fn backfill<P: Provider>(provider: &P, target: &Target, batch_size: u64) -> Result<()> {
    let (count, min_block, max_block): (i64, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT COUNT(*), MIN(block_number), MAX(block_number) FROM events \
         WHERE event_type = ? AND liquidator IS NULL",
    )
    .bind(target.event_type)
    .fetch_one(&target.pool)
    .await?;

    let (Some(min_block), Some(max_block)) = (min_block, max_block) else {
        info!("[{}] nothing to backfill", target.label);
        return Ok(());
    };
    info!(
        "[{}] backfilling {count} liquidation rows across blocks {min_block}..={max_block}",
        target.label
    );

    let (min_block, max_block) = (min_block as u64, max_block as u64);
    let total_span = (max_block - min_block + 1) as f64;
    let mut updated = 0u64;
    let mut from = min_block;

    while from <= max_block {
        let mut size = batch_size;
        let logs = loop {
            let to = from.saturating_add(size - 1).min(max_block);
            let filter = Filter::new()
                .address(target.addresses.clone())
                .event_signature(target.signature)
                .from_block(from)
                .to_block(to);
            match provider.get_logs(&filter).await {
                Ok(logs) => break (logs, to),
                Err(e) if size > MIN_RANGE => {
                    warn!(
                        "[{}] get_logs {from}..={to} failed ({e}); halving range",
                        target.label
                    );
                    size /= 2;
                }
                Err(e) => return Err(e).context("get_logs failed at minimum range"),
            }
        };
        let (logs, to) = logs;

        let mut tx = target.pool.begin().await?;
        for log in &logs {
            let Some(liquidator) = (target.decode)(log) else {
                continue;
            };
            let meta = LogMeta::from_log(log)?;
            let res = sqlx::query(
                "UPDATE events SET liquidator = ? \
                 WHERE tx_hash = ? AND log_index = ? AND liquidator IS NULL",
            )
            .bind(db::addr_str(liquidator))
            .bind(&meta.tx_hash)
            .bind(meta.log_index as i64)
            .execute(&mut *tx)
            .await?;
            updated += res.rows_affected();
        }
        tx.commit().await?;

        let pct = ((to - min_block + 1) as f64 / total_span * 100.0).min(100.0);
        info!(
            "[{}] {pct:.1}% (block {to}, {updated}/{count} filled)",
            target.label
        );
        from = to + 1;
    }

    let (remaining,): (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM events WHERE event_type = ? AND liquidator IS NULL")
            .bind(target.event_type)
            .fetch_one(&target.pool)
            .await?;
    info!(
        "[{}] done: {updated} filled, {remaining} still NULL{}",
        target.label,
        if remaining > 0 {
            " (logs no longer on canonical chain, or re-run needed)"
        } else {
            ""
        }
    );
    Ok(())
}
