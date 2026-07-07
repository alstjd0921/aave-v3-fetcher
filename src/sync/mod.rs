use alloy::primitives::{Address, B256};
use alloy::providers::Provider;
use alloy::rpc::types::{Filter, Log};
use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use std::time::Duration;
use tracing::{debug, error, info, warn};

/// Minimum block range per get_logs call when shrinking on RPC errors
const MIN_BATCH: u64 = 32;
/// Consecutive successful batches before growing the range back
const GROW_AFTER: u32 = 3;
/// Consecutive failures before giving up (the caller reconnects and resumes)
const MAX_CONSECUTIVE_FAILURES: u32 = 12;
/// Delay before resubscribing after the block stream ends
const RESUBSCRIBE_DELAY: Duration = Duration::from_secs(3);
/// get_logs attempts per realtime range (short retries within one block interval)
const REALTIME_LOG_ATTEMPTS: u32 = 4;
/// Consecutive subscribe failures before declaring the transport dead
/// (alloy's ws auto-reconnect gives up after its own retry limit, after
/// which every call on this provider fails forever - must rebuild it)
const MAX_SUBSCRIBE_FAILURES: u32 = 5;
/// No header for this long means the subscription silently stalled
/// (mainnet block time is 12s)
const HEADER_TIMEOUT: Duration = Duration::from_secs(90);

/// A protocol-specific consumer of raw logs. Implementations decode logs,
/// update positions, and persist everything (events + positions + sync
/// state) atomically per batch.
#[async_trait::async_trait]
pub trait LogSink: Send + Sync {
    /// Short label for log output, e.g. "aave-v3"
    fn label(&self) -> &'static str;

    /// Contract addresses to filter on
    fn addresses(&self) -> Vec<Address>;

    /// Event signature hashes (topic0) to filter on
    fn signatures(&self) -> Vec<B256>;

    /// Last block recorded in this sink's sync state
    async fn last_synced_block(&self) -> Result<Option<u64>>;

    /// Atomically persist a batch of logs and advance the sync state to
    /// `through`. Called with an empty batch too - progress must still advance.
    async fn process_batch(&self, logs: Vec<Log>, through: u64, through_hash: &str) -> Result<()>;

    /// Log position/event statistics
    async fn log_stats(&self, block: u64) -> Result<()>;
}

pub struct SyncEngine<P, S> {
    provider: P,
    sink: S,
    max_batch: u64,
}

impl<P, S> SyncEngine<P, S>
where
    P: Provider,
    S: LogSink,
{
    pub fn new(provider: P, sink: S, max_batch: u64) -> Self {
        Self {
            provider,
            sink,
            max_batch,
        }
    }

    pub fn sink(&self) -> &S {
        &self.sink
    }

    fn filter(&self, from: u64, to: u64) -> Filter {
        Filter::new()
            .address(self.sink.addresses())
            .from_block(from)
            .to_block(to)
            .event_signature(self.sink.signatures())
    }

    /// Fetch all historical events from start_block up to the chain head.
    /// The block range per request shrinks on RPC errors (providers cap
    /// get_logs responses) and grows back after consecutive successes.
    pub async fn sync_historical(&self, start_block: u64) -> Result<()> {
        let label = self.sink.label();
        let mut latest = self
            .provider
            .get_block_number()
            .await
            .context("Failed to get latest block number")?;

        info!(
            "[{label}] Starting historical sync from block {start_block} to {latest} \
             ({} contract(s))",
            self.sink.addresses().len()
        );

        let mut current = start_block;
        let mut batch = self.max_batch;
        let mut successes: u32 = 0;
        let mut failures: u32 = 0;

        loop {
            if current > latest {
                // Catch up with blocks mined while we were syncing
                let head = self
                    .provider
                    .get_block_number()
                    .await
                    .context("Failed to refresh latest block number")?;
                if head <= latest {
                    break;
                }
                latest = head;
                continue;
            }

            let to = std::cmp::min(current + batch - 1, latest);

            match self.provider.get_logs(&self.filter(current, to)).await {
                Ok(logs) => {
                    if !logs.is_empty() {
                        info!(
                            "[{label}] Blocks {current}-{to}: {} events ({:.2}% complete)",
                            logs.len(),
                            (to - start_block) as f64 / (latest - start_block).max(1) as f64
                                * 100.0
                        );
                    } else {
                        debug!("[{label}] Blocks {current}-{to}: no events");
                    }

                    self.sink
                        .process_batch(logs, to, "")
                        .await
                        .with_context(|| {
                            format!("[{label}] Failed to process batch {current}-{to}")
                        })?;

                    current = to + 1;
                    failures = 0;
                    successes += 1;
                    if successes >= GROW_AFTER && batch < self.max_batch {
                        batch = std::cmp::min(batch * 2, self.max_batch);
                        successes = 0;
                        debug!("[{label}] Growing batch size to {batch}");
                    }
                }
                Err(e) => {
                    successes = 0;
                    failures += 1;
                    if failures >= MAX_CONSECUTIVE_FAILURES {
                        bail!(
                            "[{label}] get_logs failed {MAX_CONSECUTIVE_FAILURES} times in a row \
                             (blocks {current}-{to}): {e:?}"
                        );
                    }
                    if batch > MIN_BATCH {
                        batch = std::cmp::max(batch / 2, MIN_BATCH);
                        warn!(
                            "[{label}] get_logs failed for blocks {current}-{to}, \
                             shrinking batch to {batch}: {e}"
                        );
                    } else {
                        let backoff = Duration::from_secs(1 << failures.min(5));
                        warn!(
                            "[{label}] get_logs failed for blocks {current}-{to}, \
                             retrying in {backoff:?}: {e}"
                        );
                        tokio::time::sleep(backoff).await;
                    }
                }
            }
        }

        info!("[{label}] Historical sync completed up to block {latest}");
        self.sink.log_stats(latest).await.ok();

        Ok(())
    }

    /// Subscribe to new blocks and process their events. Any gap between the
    /// sync state and a received header (missed blocks, ws reconnect, fetch
    /// errors) is backfilled before processing, so the sync is gap-free.
    ///
    /// Returns Err only when the transport looks dead (repeated subscribe
    /// failures) - the caller is expected to rebuild the provider and call
    /// again; sync resumes from the last committed block.
    pub async fn run_realtime(&self) -> Result<()> {
        let label = self.sink.label();
        let mut subscribe_failures: u32 = 0;

        loop {
            let subscription = match self.provider.subscribe_blocks().await {
                Ok(sub) => sub,
                Err(e) => {
                    subscribe_failures += 1;
                    if subscribe_failures >= MAX_SUBSCRIBE_FAILURES {
                        bail!(
                            "[{label}] Failed to subscribe to blocks {subscribe_failures} times \
                             in a row - transport needs a reconnect: {e:?}"
                        );
                    }
                    error!(
                        "[{label}] Failed to subscribe to blocks \
                         (attempt {subscribe_failures}/{MAX_SUBSCRIBE_FAILURES}), retrying: {e}"
                    );
                    tokio::time::sleep(RESUBSCRIBE_DELAY).await;
                    continue;
                }
            };
            subscribe_failures = 0;
            let mut stream = subscription.into_stream();
            info!("[{label}] Subscribed to new blocks");

            loop {
                let header = match tokio::time::timeout(HEADER_TIMEOUT, stream.next()).await {
                    Ok(Some(header)) => header,
                    Ok(None) => {
                        warn!("[{label}] Block stream ended - resubscribing");
                        break;
                    }
                    Err(_) => {
                        warn!(
                            "[{label}] No block header for {HEADER_TIMEOUT:?} \
                             (stalled subscription) - resubscribing"
                        );
                        break;
                    }
                };
                let number = header.number;
                let hash = format!("{:?}", header.hash);

                let last = self
                    .sink
                    .last_synced_block()
                    .await?
                    .unwrap_or(number.saturating_sub(1));

                if number <= last {
                    warn!(
                        "[{label}] Received block {number} at or below sync state {last} \
                         (duplicate header or reorg) - skipping"
                    );
                    continue;
                }

                let from = last + 1;
                if from < number {
                    info!("[{label}] Backfilling blocks {from}-{}", number - 1);
                }

                match self.get_logs_with_retry(from, number).await {
                    Ok(logs) => {
                        if !logs.is_empty() {
                            info!("[{label}] Block {number}: processing {} events", logs.len());
                        }
                        self.sink
                            .process_batch(logs, number, &hash)
                            .await
                            .with_context(|| {
                                format!("[{label}] Failed to process blocks {from}-{number}")
                            })?;
                    }
                    Err(e) => {
                        // Sync state was not advanced - the next header's
                        // backfill will retry this range
                        error!("[{label}] get_logs failed for blocks {from}-{number}: {e}");
                        continue;
                    }
                }

                if number % 100 == 0 {
                    self.sink.log_stats(number).await.ok();
                }
            }

            tokio::time::sleep(RESUBSCRIBE_DELAY).await;
        }
    }

    /// get_logs with a few short retries. Load-balanced RPC providers often
    /// announce a new head from one node while another (lagging) node serves
    /// the get_logs call ("block range extends beyond current head block") -
    /// retrying within the block interval usually lands on a caught-up node.
    async fn get_logs_with_retry(&self, from: u64, to: u64) -> Result<Vec<Log>> {
        let label = self.sink.label();
        let mut delay = Duration::from_millis(500);

        for attempt in 1..=REALTIME_LOG_ATTEMPTS {
            match self.provider.get_logs(&self.filter(from, to)).await {
                Ok(logs) => return Ok(logs),
                Err(e) if attempt < REALTIME_LOG_ATTEMPTS => {
                    debug!(
                        "[{label}] get_logs attempt {attempt} failed for blocks {from}-{to}, \
                         retrying in {delay:?}: {e}"
                    );
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                }
                Err(e) => return Err(e).context("get_logs failed after retries"),
            }
        }
        unreachable!()
    }
}
