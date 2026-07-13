-- Morpho Blue positions: collateral is tracked in underlying assets (no
-- interest accrues on collateral, so it is exact); debt is tracked in BORROW
-- SHARES (exact - shares only change on events, interest accrues on the
-- market's totalBorrowAssets, not on a user's share count).
-- A market is identified by its 32-byte id (keccak of the MarketParams).
CREATE TABLE IF NOT EXISTS positions (
    market_id TEXT NOT NULL,
    user_address TEXT NOT NULL,
    collateral_balance TEXT NOT NULL DEFAULT '0',  -- U256 as decimal string
    borrow_shares TEXT NOT NULL DEFAULT '0',       -- U256 as decimal string
    last_updated_block INTEGER NOT NULL,
    last_updated_tx TEXT NOT NULL,
    updated_at INTEGER NOT NULL,  -- Unix timestamp
    PRIMARY KEY (market_id, user_address)
);

CREATE INDEX IF NOT EXISTS idx_positions_user ON positions(user_address);

-- Partial index matching the liquidation-bot consumer query:
--   SELECT market_id, user_address FROM positions
--   WHERE borrow_shares != '0' AND collateral_balance != '0'
CREATE INDEX IF NOT EXISTS idx_positions_borrowers ON positions(market_id, user_address)
    WHERE borrow_shares != '0' AND collateral_balance != '0';

-- Market registry from CreateMarket events (audit/reference; the consumer
-- re-reads authoritative params on-chain via idToMarketParams)
CREATE TABLE IF NOT EXISTS markets (
    market_id TEXT PRIMARY KEY,
    loan_token TEXT NOT NULL,
    collateral_token TEXT NOT NULL,
    oracle TEXT NOT NULL,
    irm TEXT NOT NULL,
    lltv TEXT NOT NULL,             -- WAD as decimal string
    created_block INTEGER NOT NULL
);

-- Sync state: singleton row tracking synchronization progress
CREATE TABLE IF NOT EXISTS sync_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_synced_block INTEGER NOT NULL,
    last_synced_block_hash TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

-- Events: audit trail of all processed Morpho events
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    event_type TEXT NOT NULL,  -- 'CreateMarket', 'SupplyCollateral', 'WithdrawCollateral', 'Borrow', 'Repay', 'Liquidate'
    market_id TEXT NOT NULL,
    user_address TEXT NOT NULL,
    amount TEXT NOT NULL,   -- primary asset amount, U256 as decimal string
    shares TEXT NOT NULL,   -- borrow-share delta where applicable ('0' otherwise)
    processed_at INTEGER NOT NULL,
    UNIQUE(tx_hash, log_index)
);

CREATE INDEX IF NOT EXISTS idx_events_block ON events(block_number);
CREATE INDEX IF NOT EXISTS idx_events_user ON events(user_address);
CREATE INDEX IF NOT EXISTS idx_events_market ON events(market_id);
