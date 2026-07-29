use alloy::primitives::U256;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;

/// Morpho Blue position: collateral in underlying assets (exact), debt in
/// borrow shares (exact). The consumer recomputes exact debt assets on-chain
/// from the market's share/asset totals.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Position {
    pub market_id: String,
    pub user_address: String,
    pub collateral_balance: String,
    pub borrow_shares: String,
    pub last_updated_block: i64,
    pub last_updated_tx: String,
    pub updated_at: i64,
}

impl Position {
    pub fn get_collateral_balance(&self) -> U256 {
        U256::from_str_radix(&self.collateral_balance, 10).unwrap_or(U256::ZERO)
    }

    pub fn get_borrow_shares(&self) -> U256 {
        U256::from_str_radix(&self.borrow_shares, 10).unwrap_or(U256::ZERO)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Event {
    pub block_number: i64,
    pub block_hash: String,
    pub tx_hash: String,
    pub log_index: i64,
    pub event_type: String,
    pub market_id: String,
    pub user_address: String,
    pub amount: String,
    pub shares: String,
    /// Liquidation executor (Liquidate only)
    pub liquidator: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Market {
    pub market_id: String,
    pub loan_token: String,
    pub collateral_token: String,
    pub oracle: String,
    pub irm: String,
    pub lltv: String,
    pub created_block: i64,
}

pub async fn get_position<'e, E>(exec: E, market: &str, user: &str) -> Result<Option<Position>>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let position = sqlx::query_as::<_, Position>(
        r#"
        SELECT market_id, user_address, collateral_balance, borrow_shares,
               last_updated_block, last_updated_tx, updated_at
        FROM positions
        WHERE market_id = ? AND user_address = ?
        "#,
    )
    .bind(market)
    .bind(user)
    .fetch_optional(exec)
    .await?;

    Ok(position)
}

pub async fn upsert_position<'e, E>(exec: E, position: &Position) -> Result<()>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    sqlx::query(
        r#"
        INSERT INTO positions (market_id, user_address, collateral_balance, borrow_shares,
                              last_updated_block, last_updated_tx, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(market_id, user_address) DO UPDATE SET
            collateral_balance = excluded.collateral_balance,
            borrow_shares = excluded.borrow_shares,
            last_updated_block = excluded.last_updated_block,
            last_updated_tx = excluded.last_updated_tx,
            updated_at = excluded.updated_at
        "#,
    )
    .bind(&position.market_id)
    .bind(&position.user_address)
    .bind(&position.collateral_balance)
    .bind(&position.borrow_shares)
    .bind(position.last_updated_block)
    .bind(&position.last_updated_tx)
    .bind(position.updated_at)
    .execute(exec)
    .await?;

    Ok(())
}

pub async fn delete_position<'e, E>(exec: E, market: &str, user: &str) -> Result<()>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    sqlx::query(
        r#"
        DELETE FROM positions
        WHERE market_id = ? AND user_address = ?
        "#,
    )
    .bind(market)
    .bind(user)
    .execute(exec)
    .await?;

    Ok(())
}

pub async fn upsert_market<'e, E>(exec: E, market: &Market) -> Result<()>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    sqlx::query(
        r#"
        INSERT INTO markets (market_id, loan_token, collateral_token, oracle, irm, lltv, created_block)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(market_id) DO NOTHING
        "#,
    )
    .bind(&market.market_id)
    .bind(&market.loan_token)
    .bind(&market.collateral_token)
    .bind(&market.oracle)
    .bind(&market.irm)
    .bind(&market.lltv)
    .bind(market.created_block)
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
                           market_id, user_address, amount, shares, liquidator, processed_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(tx_hash, log_index) DO NOTHING
        "#,
    )
    .bind(event.block_number)
    .bind(&event.block_hash)
    .bind(&event.tx_hash)
    .bind(event.log_index)
    .bind(&event.event_type)
    .bind(&event.market_id)
    .bind(&event.user_address)
    .bind(&event.amount)
    .bind(&event.shares)
    .bind(&event.liquidator)
    .bind(chrono::Utc::now().timestamp())
    .execute(exec)
    .await?;

    Ok(result.rows_affected() > 0)
}

/// Count positions that matter to the liquidation bot (debt + collateral)
pub async fn count_active_positions<'e, E>(exec: E) -> Result<i64>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let result: (i64,) = sqlx::query_as(
        r#"
        SELECT COUNT(*) FROM positions
        WHERE borrow_shares != '0' AND collateral_balance != '0'
        "#,
    )
    .fetch_one(exec)
    .await?;

    Ok(result.0)
}

pub async fn count_events<'e, E>(exec: E) -> Result<i64>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let result: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM events")
        .fetch_one(exec)
        .await?;

    Ok(result.0)
}
