use super::models::{Event, Position, SyncState};
use anyhow::Result;
use sqlx::SqlitePool;
use tracing::debug;

#[derive(Clone)]
pub struct Repository {
    pool: SqlitePool,
}

impl Repository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    // ========== Position Operations ==========

    /// Get a position for a user and reserve
    pub async fn get_position(
        &self,
        user: &str,
        reserve: &str,
    ) -> Result<Option<Position>> {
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
        .fetch_optional(&self.pool)
        .await?;

        Ok(position)
    }

    /// Upsert a position
    pub async fn upsert_position(&self, position: &Position) -> Result<()> {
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
        .execute(&self.pool)
        .await?;

        debug!(
            "Upserted position for user {} reserve {} at block {}",
            position.user_address, position.reserve_address, position.last_updated_block
        );

        Ok(())
    }

    /// Delete a position (used when both supply and borrow are zero)
    pub async fn delete_position(&self, user: &str, reserve: &str) -> Result<()> {
        sqlx::query(
            r#"
            DELETE FROM positions
            WHERE user_address = ? AND reserve_address = ?
            "#,
        )
        .bind(user)
        .bind(reserve)
        .execute(&self.pool)
        .await?;

        debug!(
            "Deleted position for user {} reserve {} (both balances are zero)",
            user, reserve
        );

        Ok(())
    }

    /// Get all active positions (non-zero balance)
    #[allow(dead_code)]
    pub async fn get_active_positions(&self) -> Result<Vec<Position>> {
        let positions = sqlx::query_as::<_, Position>(
            r#"
            SELECT user_address, reserve_address, supply_balance, borrow_balance,
                   last_updated_block, last_updated_tx, updated_at
            FROM positions
            WHERE supply_balance != '0' OR borrow_balance != '0'
            ORDER BY last_updated_block DESC
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(positions)
    }

    /// Get all positions for a user
    #[allow(dead_code)]
    pub async fn get_user_positions(&self, user: &str) -> Result<Vec<Position>> {
        let positions = sqlx::query_as::<_, Position>(
            r#"
            SELECT user_address, reserve_address, supply_balance, borrow_balance,
                   last_updated_block, last_updated_tx, updated_at
            FROM positions
            WHERE user_address = ?
            "#,
        )
        .bind(user)
        .fetch_all(&self.pool)
        .await?;

        Ok(positions)
    }

    // ========== Sync State Operations ==========

    /// Get the current sync state
    pub async fn get_sync_state(&self) -> Result<Option<SyncState>> {
        let state = sqlx::query_as::<_, SyncState>(
            r#"
            SELECT id, last_synced_block, last_synced_block_hash, updated_at
            FROM sync_state
            WHERE id = 1
            "#,
        )
        .fetch_optional(&self.pool)
        .await?;

        Ok(state)
    }

    /// Update or insert sync state
    pub async fn upsert_sync_state(&self, state: &SyncState) -> Result<()> {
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
        .bind(state.last_synced_block)
        .bind(&state.last_synced_block_hash)
        .bind(state.updated_at)
        .execute(&self.pool)
        .await?;

        debug!("Updated sync state to block {}", state.last_synced_block);

        Ok(())
    }

    // ========== Event Operations ==========

    /// Insert a new event
    pub async fn insert_event(&self, event: &Event) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO events (block_number, block_hash, tx_hash, log_index, event_type,
                               user_address, reserve_address, amount, processed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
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
        .bind(event.processed_at)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Check if an event has been processed
    pub async fn event_exists(&self, tx_hash: &str, log_index: i64) -> Result<bool> {
        let result: (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM events
            WHERE tx_hash = ? AND log_index = ?
            "#,
        )
        .bind(tx_hash)
        .bind(log_index)
        .fetch_one(&self.pool)
        .await?;

        Ok(result.0 > 0)
    }

    /// Get events for a specific block
    #[allow(dead_code)]
    pub async fn get_events_by_block(&self, block_number: i64) -> Result<Vec<Event>> {
        let events = sqlx::query_as::<_, Event>(
            r#"
            SELECT id, block_number, block_hash, tx_hash, log_index, event_type,
                   user_address, reserve_address, amount, processed_at
            FROM events
            WHERE block_number = ?
            ORDER BY log_index
            "#,
        )
        .bind(block_number)
        .fetch_all(&self.pool)
        .await?;

        Ok(events)
    }

    /// Count total active positions
    pub async fn count_active_positions(&self) -> Result<i64> {
        let result: (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM positions
            WHERE supply_balance != '0' OR borrow_balance != '0'
            "#,
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(result.0)
    }

    /// Count total events processed
    pub async fn count_events(&self) -> Result<i64> {
        let result: (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM events
            "#,
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(result.0)
    }
}
