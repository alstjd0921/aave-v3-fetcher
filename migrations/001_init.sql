-- Positions table: tracks user positions per reserve
CREATE TABLE IF NOT EXISTS positions (
    user_address TEXT NOT NULL,
    reserve_address TEXT NOT NULL,
    supply_balance TEXT NOT NULL DEFAULT '0',  -- Stored as string to handle U256
    borrow_balance TEXT NOT NULL DEFAULT '0',  -- Stored as string to handle U256
    last_updated_block INTEGER NOT NULL,
    last_updated_tx TEXT NOT NULL,
    updated_at INTEGER NOT NULL,  -- Unix timestamp
    PRIMARY KEY (user_address, reserve_address)
);

-- Index for querying by user
CREATE INDEX IF NOT EXISTS idx_positions_user ON positions(user_address);

-- Index for querying by reserve
CREATE INDEX IF NOT EXISTS idx_positions_reserve ON positions(reserve_address);

-- Index for non-zero positions
CREATE INDEX IF NOT EXISTS idx_positions_active ON positions(user_address, reserve_address)
    WHERE supply_balance != '0' OR borrow_balance != '0';

-- Sync state table: tracks synchronization progress
CREATE TABLE IF NOT EXISTS sync_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),  -- Singleton table
    last_synced_block INTEGER NOT NULL,
    last_synced_block_hash TEXT NOT NULL,
    updated_at INTEGER NOT NULL  -- Unix timestamp
);

-- Events table: audit trail of all processed events
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    event_type TEXT NOT NULL,  -- 'Supply', 'Withdraw', 'Borrow', 'Repay', 'LiquidationCall'
    user_address TEXT NOT NULL,
    reserve_address TEXT NOT NULL,
    amount TEXT NOT NULL,  -- Stored as string to handle U256
    processed_at INTEGER NOT NULL,  -- Unix timestamp
    UNIQUE(tx_hash, log_index)
);

-- Index for querying events by block
CREATE INDEX IF NOT EXISTS idx_events_block ON events(block_number);

-- Index for querying events by user
CREATE INDEX IF NOT EXISTS idx_events_user ON events(user_address);

-- Index for querying events by reserve
CREATE INDEX IF NOT EXISTS idx_events_reserve ON events(reserve_address);
