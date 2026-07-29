# Aave Position Fetcher (V3 + V4)

A high-performance Rust application that fetches and tracks all user positions on Aave V3 and Aave V4. It performs initial historical synchronization and then monitors new blocks in real-time to keep positions up-to-date.

It is built as the position source for the `b-arb-artemis` liquidation bot, which polls the SQLite databases (read-only, WAL mode) every block for the list of users with outstanding debt.

## Features

- **Dual Protocol**: Syncs Aave V3 (Pool events) and Aave V4 (Spoke events) concurrently into **separate databases**
- **Historical Sync**: Fetches all historical events from deployment block to current, batched in one SQLite transaction per `eth_getLogs` range
- **Real-time Monitoring**: Subscribes to new blocks; every gap (missed blocks, websocket hiccups, RPC errors) is backfilled automatically, so the sync is gap-free
- **Adaptive Batching**: The `get_logs` block range shrinks automatically when the provider rejects a request (response size limits) and grows back after consecutive successes
- **Resilient**: Never exits on RPC failures - a supervision loop rebuilds the connection with backoff (endpoint down at startup, connection lost mid-run, stalled subscription via a 90s header watchdog) and resumes from the last committed block; also retries with backoff on per-request errors and tolerates lagging load-balanced RPC nodes
- **Position Tracking**: Maintains supply and borrow balances per user per reserve; positions are deleted when both sides reach zero
- **Consumer-oriented Indexing**: Partial indexes matching the liquidation bot's query (`WHERE borrow_balance != '0'` / `WHERE drawn_shares != '0'`)
- **Event Audit Trail**: Stores all processed events; batches commit atomically (events + positions + sync state), so a crash can never half-apply a batch
- **Resumable**: Resumes from the last synced block after interruption (per protocol, independently)

## Tracked Events

### Aave V3 (Pool, v3.3+)

| Event | Effect |
|---|---|
| `Supply` | supply_balance += amount |
| `Withdraw` | supply_balance -= amount |
| `Borrow` | borrow_balance += amount |
| `Repay` | borrow_balance -= amount; with `useATokens`, supply_balance -= amount too |
| `LiquidationCall` | borrow -= debtToCover (debt reserve), supply -= liquidatedCollateral (collateral reserve) |
| `DeficitCreated` | borrow -= amountCreated (bad debt burned after liquidation, v3.3+) |

V3 balances are event-derived underlying amounts. They **exclude accrued interest**, so they are approximations — the consumer recomputes exact debt on-chain and only relies on "does this user have debt".

### Aave V4 (Spokes)

V4 positions live on Spoke contracts and all events are denominated in **shares**, which only change on events (no interest-accrual drift). Balances are therefore **exact**, including zero-detection for position deletion.

| Event | Effect |
|---|---|
| `Supply` | supply_shares += suppliedShares |
| `Withdraw` | supply_shares -= withdrawnShares |
| `Borrow` | drawn_shares += drawnShares |
| `Repay` | drawn_shares -= drawnShares |
| `LiquidationCall` | user: drawn_shares -= drawnSharesLiquidated, supply_shares -= collateralSharesLiquidated; liquidator: supply_shares += collateralSharesToLiquidator (when receiveShares) |
| `ReportDeficit` | drawn_shares -= drawnShares (bad debt written off to the Hub) |

A V4 reserve is identified by `(spoke_address, reserve_id)` — reserve ids are per-spoke.

## Quick Start

```bash
cp .env.example .env
# edit .env: set WS_RPC_URL

cargo build --release
cargo run --release
```

## Configuration

All configuration is via environment variables (or `.env`):

| Variable | Default | Description |
|---|---|---|
| `WS_RPC_URL` | (required) | WebSocket RPC endpoint, shared by both pipelines |
| `USERNAME` / `PASSWORD` | — | Optional RPC basic auth |
| `SYNC_HISTORICAL` | `true` | Run historical sync |
| `SYNC_REALTIME` | `true` | Run real-time listener |
| `BATCH_SIZE` | `10000` | Max block range per `eth_getLogs` (auto-shrinks on errors) |
| `V3_ENABLED` | `true` | Enable the V3 pipeline |
| `POOL_ADDRESS` | mainnet V3 Pool | Aave V3 Pool address |
| `DATABASE_URL` | `sqlite://./data/aave.db` | V3 SQLite database |
| `START_BLOCK` | `16291127` | V3 sync start (first run only) |
| `V4_ENABLED` | `true` | Enable the V4 pipeline |
| `V4_SPOKE_ADDRESSES` | 4 mainnet spokes | Comma-separated V4 Spoke addresses |
| `V4_DATABASE_URL` | `sqlite://./data/aave_v4.db` | V4 SQLite database (separate from V3) |
| `V4_START_BLOCK` | `24720899` | V4 sync start (first run only) |

**Note about start blocks:** they are **only used on the first run** when no sync state exists. On subsequent runs, each pipeline **automatically resumes** from its own last synced block. To start fresh, delete the corresponding database file.

### Aave V4 Mainnet Addresses (launched 2026-03-30)

Spokes (default `V4_SPOKE_ADDRESSES`):

| Spoke | Address | Deployed at block |
|---|---|---|
| Main | `0x94e7A5dCbE816e498b89aB752661904E2F56c485` | 24720899 |
| Bluechip | `0x973a023A77420ba610f06b3858aD991Df6d85A08` | 24720920 |
| Ethena Correlated | `0x58131E79531caB1d52301228d1f7b842F26B9649` | 24720926 |
| Ethena Ecosystem | `0xba1B3D55D249692b669A164024A838309B7508AF` | 24720923 |

## Database Schema

### V3 (`DATABASE_URL`)

Unchanged from previous versions — existing databases keep working and the consumer query is untouched:

```sql
CREATE TABLE positions (
    user_address TEXT NOT NULL,          -- 0x-prefixed lowercase hex
    reserve_address TEXT NOT NULL,
    supply_balance TEXT NOT NULL,        -- U256 as decimal string
    borrow_balance TEXT NOT NULL,
    last_updated_block INTEGER NOT NULL,
    last_updated_tx TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (user_address, reserve_address)
);
-- + events (incl. nullable `liquidator` — set on LiquidationCall/Liquidate
--   rows so downstream consumers can attribute liquidations), sync_state,
--   and a partial index on borrowers:
-- CREATE INDEX idx_positions_borrowers ON positions(user_address) WHERE borrow_balance != '0';
```

### V4 (`V4_DATABASE_URL`)

```sql
CREATE TABLE positions (
    user_address TEXT NOT NULL,
    spoke_address TEXT NOT NULL,
    reserve_id INTEGER NOT NULL,
    supply_shares TEXT NOT NULL,         -- U256 as decimal string, exact
    drawn_shares TEXT NOT NULL,          -- debt shares, exact
    last_updated_block INTEGER NOT NULL,
    last_updated_tx TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (user_address, spoke_address, reserve_id)
);
-- + events (with spoke_address, reserve_id, shares, amount), sync_state,
-- and the same partial borrower index on drawn_shares != '0'
```

### Consumer queries

```sql
-- V3: users with outstanding debt (used by b-arb-artemis)
SELECT DISTINCT user_address FROM positions WHERE borrow_balance != '0';

-- V4: users with outstanding debt, per spoke
SELECT DISTINCT user_address FROM positions WHERE drawn_shares != '0';
SELECT DISTINCT user_address FROM positions
WHERE drawn_shares != '0' AND spoke_address = '0x94e7a5dcbe816e498b89ab752661904e2f56c485';
```

Both queries are served by the `idx_positions_borrowers` partial index. Addresses are stored as 0x-prefixed **lowercase** hex.

## Architecture

```
                    ┌────────────────────────────┐
                    │   Shared WS Provider       │
                    └──────┬──────────────┬──────┘
                           │              │
              ┌────────────▼───┐   ┌──────▼─────────┐
              │ SyncEngine(V3) │   │ SyncEngine(V4) │   generic engine:
              │                │   │                │   - historical batches
              │  V3Sink        │   │  V4Sink        │   - adaptive range
              │  Pool events   │   │  Spoke events  │   - realtime + gap backfill
              └───────┬────────┘   └──────┬─────────┘   - retry/backoff
                      │                   │
              ┌───────▼────────┐   ┌──────▼─────────┐
              │  aave.db       │   │  aave_v4.db    │
              │  positions     │   │  positions     │
              │  events        │   │  events        │
              │  sync_state    │   │  sync_state    │
              └────────────────┘   └────────────────┘
```

Each batch (one `get_logs` range or one realtime block) is written in a **single SQLite transaction**: event rows, position updates, and the sync state advance together. Duplicate logs are ignored via the `(tx_hash, log_index)` unique constraint, so overlapping refetches are safe.

## Consistency & Limitations

- **Atomic batches**: a crash never leaves a half-applied batch; on restart the pipeline resumes from the last committed block.
- **V3 balances are approximate** (interest accrual, aToken transfers are invisible to Pool events). The debt-side signal (`borrow_balance != '0'`) errs on the side of keeping users listed; `DeficitCreated` handling cleans up bad-debt phantoms.
- **V4 balances are exact** (share-denominated events cover every position change, including liquidator share receipts and deficit write-offs).
- **Reorgs**: events are deduplicated by `(tx_hash, log_index)` and blocks are re-queried by number, so shallow reorgs converge; deep reorg recovery (rewinding positions) is not implemented.

## Deployment (systemd)

Build on the server (SQLite is bundled - no system packages beyond a C toolchain):

```bash
# prerequisites: rustup + cc
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
sudo apt-get install -y build-essential   # Debian/Ubuntu

git clone <repo> && cd aave3-fetcher
cargo build --release

sudo mkdir -p /opt/aave-fetcher/data
sudo cp target/release/aave3-fetcher /opt/aave-fetcher/
sudo cp .env.example /opt/aave-fetcher/.env   # edit: WS_RPC_URL 필수
sudo cp deploy/aave-fetcher.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now aave-fetcher
journalctl -u aave-fetcher -f
```

Notes:

- **First run starts from the deployment blocks** (V3: 16291127, V4: 24720899) because no sync state exists yet; subsequent restarts resume automatically.
- The full V3 historical sync fetches ~9.2M blocks of Pool events (millions of rows, DB roughly 2 GB). Duration depends on the RPC endpoint - typically well under an hour on a private node, a few hours on rate-limited public endpoints. Progress percentage is logged per batch.
- Run the consumer (b-arb-artemis) **on the same machine** and point it at the same file: `--aave-position-db /opt/aave-fetcher/data/aave.db`. SQLite over NFS is not safe.
- To re-sync from scratch: stop the service and delete `data/aave.db*` (or `data/aave_v4.db*`).

## Backfilling liquidators

Liquidation rows synced before the `liquidator` column existed have `NULL`
liquidators. Instead of a full re-sync, run the one-shot backfill (same `.env`;
the fetcher can keep running - it only touches NULL rows):

```bash
cargo run --release --bin backfill_liquidators
```

For each enabled pipeline it scans only the block range that still has NULL
liquidation rows, re-fetches just the liquidation logs via topic-filtered
`eth_getLogs` (liquidations are sparse, so this is fast), and updates rows by
`(tx_hash, log_index)`. Idempotent and resumable - re-running skips filled
rows; rows whose logs are no longer on the canonical chain stay NULL and are
reported at the end.

## Development

```bash
cargo build --release
cargo fmt --all
cargo clippy --all-targets
```

## Acknowledgments

- Built with [alloy-rs](https://github.com/alloy-rs/alloy) and [sqlx](https://github.com/launchbadge/sqlx)
- [Aave V3](https://github.com/aave-dao/aave-v3-origin) / [Aave V4](https://github.com/aave/aave-v4)
