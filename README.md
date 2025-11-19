# Aave V3 Position Fetcher

A high-performance Rust application that fetches and tracks all user positions on Aave V3 lending pools. It performs initial historical synchronization and then monitors new blocks in real-time to keep positions up-to-date.

## Features

- **Historical Sync**: Fetches all historical events from Aave V3 deployment block to current
- **Real-time Monitoring**: Subscribes to new blocks and processes position changes instantly
- **SQLite Storage**: Efficient local database with indexed queries for fast lookups
- **Position Tracking**: Automatically maintains supply and borrow balances per user per reserve
- **Event Audit Trail**: Stores all processed events for complete transparency
- **Resumable**: Can resume from last synced block after interruption
- **Production Ready**: Built with alloy-rs, sqlx, and tokio for reliability and performance

## Tracked Events

The application monitors these Aave V3 Pool events:

- **Supply**: User deposits assets into the pool
- **Withdraw**: User withdraws assets from the pool
- **Borrow**: User borrows assets from the pool
- **Repay**: User repays borrowed assets
- **LiquidationCall**: Liquidation of undercollateralized positions

## Prerequisites

- Rust 1.75+ (2024 edition)
- WebSocket RPC endpoint (Alchemy, Infura, or QuickNode recommended)

## Quick Start

### 1. Clone and Setup

```bash
git clone <repository-url>
cd aave3-fetcher

# Copy environment template
cp .env.example .env
```

### 2. Configure Environment

Edit `.env` with your settings:

```env
# Required: Your WebSocket RPC URL
WS_RPC_URL=wss://eth-mainnet.g.alchemy.com/v2/YOUR_API_KEY

# Aave V3 Pool address (Ethereum Mainnet)
POOL_ADDRESS=0x87870Bca3F3fD6335C3F4ce8392D69350B4fA4E2

# Database location
DATABASE_URL=sqlite://./data/aave.db

# Start from Aave V3 deployment block (Ethereum Mainnet)
START_BLOCK=16291127

# Enable both historical and real-time sync
SYNC_HISTORICAL=true
SYNC_REALTIME=true
```

### 3. Build and Run

```bash
# Build the project
cargo build --release

# Run the application
cargo run --release
```

## Network Configuration

### Ethereum Mainnet
```env
POOL_ADDRESS=0x87870Bca3F3fD6335C3F4ce8392D69350B4fA4E2
START_BLOCK=16291127
```

### Polygon
```env
POOL_ADDRESS=0x794a61358D6845594F94dc1DB02A252b5b4814aD
START_BLOCK=41170190
```

### Arbitrum
```env
POOL_ADDRESS=0x794a61358D6845594F94dc1DB02A252b5b4814aD
START_BLOCK=84922188
```

### Optimism
```env
POOL_ADDRESS=0x794a61358D6845594F94dc1DB02A252b5b4814aD
START_BLOCK=93398033
```

## Database Schema

### Positions Table
Stores current position state for each user and reserve:

```sql
CREATE TABLE positions (
    user_address TEXT NOT NULL,
    reserve_address TEXT NOT NULL,
    supply_balance TEXT NOT NULL,  -- U256 as string
    borrow_balance TEXT NOT NULL,  -- U256 as string
    last_updated_block INTEGER NOT NULL,
    last_updated_tx TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (user_address, reserve_address)
);
```

### Events Table
Audit trail of all processed events:

```sql
CREATE TABLE events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    user_address TEXT NOT NULL,
    reserve_address TEXT NOT NULL,
    amount TEXT NOT NULL,
    processed_at INTEGER NOT NULL,
    UNIQUE(tx_hash, log_index)
);
```

### Sync State Table
Tracks synchronization progress:

```sql
CREATE TABLE sync_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_synced_block INTEGER NOT NULL,
    last_synced_block_hash TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
```

## Usage Modes

### Historical Sync Only
Fetch all historical data without real-time monitoring:

```env
SYNC_HISTORICAL=true
SYNC_REALTIME=false
```

### Real-time Only
Monitor new blocks only (assumes historical data already synced):

```env
SYNC_HISTORICAL=false
SYNC_REALTIME=true
```

### Full Mode (Recommended)
Historical sync followed by real-time monitoring:

```env
SYNC_HISTORICAL=true
SYNC_REALTIME=true
```

## Querying Positions

Use any SQLite client to query the database:

```bash
sqlite3 ./data/aave.db
```

Example queries:

```sql
-- Get all active positions
SELECT * FROM positions
WHERE supply_balance != '0' OR borrow_balance != '0';

-- Get positions for a specific user
SELECT * FROM positions
WHERE user_address = '0x...';

-- Get total active positions
SELECT COUNT(*) FROM positions
WHERE supply_balance != '0' OR borrow_balance != '0';

-- Get recent events
SELECT * FROM events
ORDER BY block_number DESC
LIMIT 100;
```

## Performance

- **Batch Processing**: Historical events fetched in 10,000 block batches to optimize RPC usage
- **Indexed Queries**: All tables have appropriate indexes for fast lookups
- **WAL Mode**: SQLite configured with Write-Ahead Logging for better concurrency
- **Connection Pooling**: Configurable connection pool (default: 5 connections)

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     Main Application                     │
├─────────────────────────────────────────────────────────┤
│                                                          │
│  ┌──────────────────┐      ┌────────────────────┐      │
│  │ Historical       │      │ Realtime           │      │
│  │ Fetcher          │      │ Listener           │      │
│  │                  │      │                    │      │
│  │ - Batch fetch    │      │ - Block subscribe  │      │
│  │ - Event decode   │      │ - Event decode     │      │
│  └────────┬─────────┘      └─────────┬──────────┘      │
│           │                          │                 │
│           └──────────┬───────────────┘                 │
│                      │                                 │
│           ┌──────────▼──────────┐                      │
│           │  Position Manager   │                      │
│           │                     │                      │
│           │  - Supply tracking  │                      │
│           │  - Borrow tracking  │                      │
│           │  - Liquidations     │                      │
│           └──────────┬──────────┘                      │
│                      │                                 │
│           ┌──────────▼──────────┐                      │
│           │   DB Repository     │                      │
│           │                     │                      │
│           │  - Positions        │                      │
│           │  - Events           │                      │
│           │  - Sync State       │                      │
│           └─────────────────────┘                      │
└─────────────────────────────────────────────────────────┘
```

## Monitoring

The application logs important events and statistics:

```
INFO  Starting Aave V3 Position Fetcher
INFO  Configuration loaded successfully
INFO  Pool address: 0x87870...
INFO  Successfully connected to RPC
INFO  Starting historical event sync
INFO  Fetching events from block 16291127 to 16301127 (0.05% complete)
INFO  Processing 1247 events in this batch
INFO  Stats at block 19500000: 12543 active positions, 1245678 total events
```

## Error Handling

- **Network Errors**: Automatic retry with exponential backoff (TODO)
- **RPC Rate Limits**: Configurable batch sizes to stay within limits
- **Chain Reorgs**: Block hash tracking for reorg detection (basic implementation)
- **Duplicate Events**: Unique constraints prevent duplicate processing

## Contributing

Contributions are welcome! Please open an issue or submit a pull request.

## License

MIT

## Acknowledgments

- Built with [alloy-rs](https://github.com/alloy-rs/alloy) - Modern Ethereum library for Rust
- [sqlx](https://github.com/launchbadge/sqlx) - Async SQL with compile-time checked queries
- [Aave V3](https://github.com/aave/aave-v3-core) - Decentralized lending protocol

## Support

For issues and questions:
- Open an issue on GitHub
- Check Aave V3 documentation: https://docs.aave.com/
- Alloy documentation: https://alloy.rs/
