pub mod models;
pub mod repository;

use anyhow::Result;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use std::path::Path;
use std::str::FromStr;
use tracing::info;

pub use models::*;
pub use repository::*;

/// Initialize the database and run migrations
pub async fn init_db(database_url: &str) -> Result<SqlitePool> {
    info!("Initializing database at: {}", database_url);

    // Create the database file if it doesn't exist
    let db_path = database_url.strip_prefix("sqlite://").unwrap_or(database_url);
    if let Some(parent) = Path::new(db_path).parent() {
        std::fs::create_dir_all(parent)?;
    }

    // Configure SQLite connection
    let options = SqliteConnectOptions::from_str(database_url)?
        .create_if_missing(true)
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal);

    // Create connection pool
    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(options)
        .await?;

    // Run migrations
    info!("Running database migrations");
    sqlx::migrate!("./migrations").run(&pool).await?;

    info!("Database initialized successfully");
    Ok(pool)
}
