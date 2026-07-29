use alloy::primitives::U256;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;

/// Aave V3 position: balances are event-derived underlying amounts.
/// Note: they exclude accrued interest, so they are approximations -
/// the consumer recomputes exact debt on-chain and only relies on
/// "does this user have debt" (borrow_balance != '0').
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
    pub fn get_supply_balance(&self) -> U256 {
        U256::from_str_radix(&self.supply_balance, 10).unwrap_or(U256::ZERO)
    }

    pub fn get_borrow_balance(&self) -> U256 {
        U256::from_str_radix(&self.borrow_balance, 10).unwrap_or(U256::ZERO)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Event {
    pub block_number: i64,
    pub block_hash: String,
    pub tx_hash: String,
    pub log_index: i64,
    pub event_type: String,
    pub user_address: String,
    pub reserve_address: String,
    pub amount: String,
    /// Liquidation executor (LiquidationCall only)
    pub liquidator: Option<String>,
}

/// Get a position for a user and reserve
pub async fn get_position<'e, E>(exec: E, user: &str, reserve: &str) -> Result<Option<Position>>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let position = sqlx::query_as::<_, Position>(
        r#"
        SELECT user_address, reserve_address, supply_balance, borrow_balance,
               last_updated_block, last_updated_tx, updated_at
        FROM positions
        WHERE user_address = ? AND reserve_address = ?
        "#,
    )
    .bind(user)
    .bind(reserve)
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
        INSERT INTO positions (user_address, reserve_address, supply_balance, borrow_balance,
                              last_updated_block, last_updated_tx, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(user_address, reserve_address) DO UPDATE SET
            supply_balance = excluded.supply_balance,
            borrow_balance = excluded.borrow_balance,
            last_updated_block = excluded.last_updated_block,
            last_updated_tx = excluded.last_updated_tx,
            updated_at = excluded.updated_at
        "#,
    )
    .bind(&position.user_address)
    .bind(&position.reserve_address)
    .bind(&position.supply_balance)
    .bind(&position.borrow_balance)
    .bind(position.last_updated_block)
    .bind(&position.last_updated_tx)
    .bind(position.updated_at)
    .execute(exec)
    .await?;

    Ok(())
}

/// Delete a position (used when both supply and borrow are zero)
pub async fn delete_position<'e, E>(exec: E, user: &str, reserve: &str) -> Result<()>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    sqlx::query(
        r#"
        DELETE FROM positions
        WHERE user_address = ? AND reserve_address = ?
        "#,
    )
    .bind(user)
    .bind(reserve)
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
                           user_address, reserve_address, amount, liquidator, processed_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(tx_hash, log_index) DO NOTHING
        "#,
    )
    .bind(event.block_number)
    .bind(&event.block_hash)
    .bind(&event.tx_hash)
    .bind(event.log_index)
    .bind(&event.event_type)
    .bind(&event.user_address)
    .bind(&event.reserve_address)
    .bind(&event.amount)
    .bind(&event.liquidator)
    .bind(chrono::Utc::now().timestamp())
    .execute(exec)
    .await?;

    Ok(result.rows_affected() > 0)
}

/// Count positions with a non-zero balance
pub async fn count_active_positions<'e, E>(exec: E) -> Result<i64>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let result: (i64,) = sqlx::query_as(
        r#"
        SELECT COUNT(*) FROM positions
        WHERE supply_balance != '0' OR borrow_balance != '0'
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
