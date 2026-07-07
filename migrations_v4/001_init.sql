-- Aave V4 positions: tracked in SHARES (supply shares / drawn debt shares).
-- Shares are exact: they only change on Spoke events (no interest-accrual drift),
-- so zero-balance detection and position deletion are exact.
-- A reserve is identified by (spoke_address, reserve_id) - reserve ids are per-spoke.
CREATE TABLE IF NOT EXISTS positions (
    user_address TEXT NOT NULL,
    spoke_address TEXT NOT NULL,
    reserve_id INTEGER NOT NULL,
    supply_shares TEXT NOT NULL DEFAULT '0',  -- U256 as decimal string
    drawn_shares TEXT NOT NULL DEFAULT '0',   -- U256 as decimal string (borrow debt shares)
    last_updated_block INTEGER NOT NULL,
    last_updated_tx TEXT NOT NULL,
    updated_at INTEGER NOT NULL,  -- Unix timestamp
    PRIMARY KEY (user_address, spoke_address, reserve_id)
);

CREATE INDEX IF NOT EXISTS idx_positions_user ON positions(user_address);
CREATE INDEX IF NOT EXISTS idx_positions_spoke_reserve ON positions(spoke_address, reserve_id);

-- Partial index matching the liquidation-bot consumer query:
--   SELECT DISTINCT user_address FROM positions WHERE drawn_shares != '0'
CREATE INDEX IF NOT EXISTS idx_positions_borrowers ON positions(user_address)
    WHERE drawn_shares != '0';

-- Sync state: singleton row tracking synchronization progress
CREATE TABLE IF NOT EXISTS sync_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_synced_block INTEGER NOT NULL,
    last_synced_block_hash TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

-- Events: audit trail of all processed Spoke events
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    event_type TEXT NOT NULL,  -- 'Supply', 'Withdraw', 'Borrow', 'Repay', 'LiquidationCall', 'ReportDeficit'
    spoke_address TEXT NOT NULL,
    user_address TEXT NOT NULL,
    reserve_id INTEGER NOT NULL,
    shares TEXT NOT NULL,   -- share delta of the primary reserve, U256 as decimal string
    amount TEXT NOT NULL,   -- underlying asset amount, U256 as decimal string
    processed_at INTEGER NOT NULL,
    UNIQUE(tx_hash, log_index)
);

CREATE INDEX IF NOT EXISTS idx_events_block ON events(block_number);
CREATE INDEX IF NOT EXISTS idx_events_user ON events(user_address);
CREATE INDEX IF NOT EXISTS idx_events_spoke_reserve ON events(spoke_address, reserve_id);
