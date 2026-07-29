use alloy::primitives::U256;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;

/// Aave V4 position: balances are tracked in SHARES, which only change
/// on Spoke events (no interest-accrual drift). Zero means exactly zero.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Position {
    pub user_address: String,
    pub spoke_address: String,
    pub reserve_id: i64,
    pub supply_shares: String,
    pub drawn_shares: String,
    pub last_updated_block: i64,
    pub last_updated_tx: String,
    pub updated_at: i64,
}

impl Position {
    pub fn get_supply_shares(&self) -> U256 {
        U256::from_str_radix(&self.supply_shares, 10).unwrap_or(U256::ZERO)
    }

    pub fn get_drawn_shares(&self) -> U256 {
        U256::from_str_radix(&self.drawn_shares, 10).unwrap_or(U256::ZERO)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Event {
    pub block_number: i64,
    pub block_hash: String,
    pub tx_hash: String,
    pub log_index: i64,
    pub event_type: String,
    pub spoke_address: String,
    pub user_address: String,
    pub reserve_id: i64,
    pub shares: String,
    pub amount: String,
    /// Liquidation executor (LiquidationCall only)
    pub liquidator: Option<String>,
}

/// Get a position for (user, spoke, reserve)
pub async fn get_position<'e, E>(
    exec: E,
    user: &str,
    spoke: &str,
    reserve_id: i64,
) -> Result<Option<Position>>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let position = sqlx::query_as::<_, Position>(
        r#"
        SELECT user_address, spoke_address, reserve_id, supply_shares, drawn_shares,
               last_updated_block, last_updated_tx, updated_at
        FROM positions
        WHERE user_address = ? AND spoke_address = ? AND reserve_id = ?
        "#,
    )
    .bind(user)
    .bind(spoke)
    .bind(reserve_id)
    .fetch_optional(exec)
    .await?;

    Ok(position)
}

/// Upsert a position
pub async fn upsert_position<'e, E>(exec: E, position: &Position) -> Result<()>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    sqlx::query(
        r#"
        INSERT INTO positions (user_address, spoke_address, reserve_id, supply_shares,
                              drawn_shares, last_updated_block, last_updated_tx, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(user_address, spoke_address, reserve_id) DO UPDATE SET
            supply_shares = excluded.supply_shares,
            drawn_shares = excluded.drawn_shares,
            last_updated_block = excluded.last_updated_block,
            last_updated_tx = excluded.last_updated_tx,
            updated_at = excluded.updated_at
        "#,
    )
    .bind(&position.user_address)
    .bind(&position.spoke_address)
    .bind(position.reserve_id)
    .bind(&position.supply_shares)
    .bind(&position.drawn_shares)
    .bind(position.last_updated_block)
    .bind(&position.last_updated_tx)
    .bind(position.updated_at)
    .execute(exec)
    .await?;

    Ok(())
}

/// Delete a position (used when both share balances are zero)
pub async fn delete_position<'e, E>(exec: E, user: &str, spoke: &str, reserve_id: i64) -> Result<()>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    sqlx::query(
        r#"
        DELETE FROM positions
        WHERE user_address = ? AND spoke_address = ? AND reserve_id = ?
        "#,
    )
    .bind(user)
    .bind(spoke)
    .bind(reserve_id)
    .execute(exec)
    .await?;

    Ok(())
}

/// Insert an event; returns false when it was already processed
/// (deduplicated on (tx_hash, log_index))
pub async fn insert_event<'e, E>(exec: E, event: &Event) -> Result<bool>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let result = sqlx::query(
        r#"
        INSERT INTO events (block_number, block_hash, tx_hash, log_index, event_type,
                           spoke_address, user_address, reserve_id, shares, amount,
                           liquidator, processed_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(tx_hash, log_index) DO NOTHING
        "#,
    )
    .bind(event.block_number)
    .bind(&event.block_hash)
    .bind(&event.tx_hash)
    .bind(event.log_index)
    .bind(&event.event_type)
    .bind(&event.spoke_address)
    .bind(&event.user_address)
    .bind(event.reserve_id)
    .bind(&event.shares)
    .bind(&event.amount)
    .bind(&event.liquidator)
    .bind(chrono::Utc::now().timestamp())
    .execute(exec)
    .await?;

    Ok(result.rows_affected() > 0)
}

/// Count positions with a non-zero share balance
pub async fn count_active_positions<'e, E>(exec: E) -> Result<i64>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let result: (i64,) = sqlx::query_as(
        r#"
        SELECT COUNT(*) FROM positions
        WHERE supply_shares != '0' OR drawn_shares != '0'
        "#,
    )
    .fetch_one(exec)
    .await?;

    Ok(result.0)
}

/// Count total events processed
pub async fn count_events<'e, E>(exec: E) -> Result<i64>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let result: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM events")
        .fetch_one(exec)
        .await?;

    Ok(result.0)
}
