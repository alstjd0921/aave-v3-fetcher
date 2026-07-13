pub mod morpho;
pub mod v3;
pub mod v4;

use alloy::primitives::Address;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use sqlx::migrate::Migrator;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use std::path::Path;
use std::str::FromStr;
use tracing::info;

pub static V3_MIGRATOR: Migrator = sqlx::migrate!("./migrations");
pub static V4_MIGRATOR: Migrator = sqlx::migrate!("./migrations_v4");
pub static MORPHO_MIGRATOR: Migrator = sqlx::migrate!("./migrations_morpho");

/// Canonical address encoding for DB storage: 0x-prefixed lowercase hex.
/// Existing rows written by older versions used lowercase, and the
/// b-arb-artemis consumer compares strings verbatim - keep it stable.
pub fn addr_str(addr: Address) -> String {
    format!("0x{}", alloy::hex::encode(addr))
}

/// Initialize a database and run its migrations
pub async fn init_db(database_url: &str, migrator: &Migrator) -> Result<SqlitePool> {
    info!("Initializing database at: {}", database_url);

    // Create the parent directory if it doesn't exist
    let db_path = database_url
        .strip_prefix("sqlite://")
        .unwrap_or(database_url);
    if let Some(parent) = Path::new(db_path).parent() {
        std::fs::create_dir_all(parent)?;
    }

    let options = SqliteConnectOptions::from_str(database_url)?
        .create_if_missing(true)
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
        // With WAL, NORMAL only risks the last transaction on power loss;
        // events/positions/sync_state commit atomically so a lost batch is re-fetched
        .synchronous(sqlx::sqlite::SqliteSynchronous::Normal);

    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(options)
        .await?;

    info!("Running database migrations");
    migrator.run(&pool).await?;

    info!("Database initialized successfully");
    Ok(pool)
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct SyncState {
    pub id: i64,
    pub last_synced_block: i64,
    pub last_synced_block_hash: String,
    pub updated_at: i64,
}

/// Get the current sync state
pub async fn get_sync_state<'e, E>(exec: E) -> Result<Option<SyncState>>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let state = sqlx::query_as::<_, SyncState>(
        r#"
        SELECT id, last_synced_block, last_synced_block_hash, updated_at
        FROM sync_state
        WHERE id = 1
        "#,
    )
    .fetch_optional(exec)
    .await?;

    Ok(state)
}

/// Update or insert the singleton sync state row
pub async fn upsert_sync_state<'e, E>(exec: E, block: u64, block_hash: &str) -> Result<()>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    sqlx::query(
        r#"
        INSERT INTO sync_state (id, last_synced_block, last_synced_block_hash, updated_at)
        VALUES (1, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            last_synced_block = excluded.last_synced_block,
            last_synced_block_hash = excluded.last_synced_block_hash,
            updated_at = excluded.updated_at
        "#,
    )
    .bind(block as i64)
    .bind(block_hash)
    .bind(chrono::Utc::now().timestamp())
    .execute(exec)
    .await?;

    Ok(())
}
