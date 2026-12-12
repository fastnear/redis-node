//! Streams blocks out of an embedded `neard` node into one or two Redis streams.
//!
//! A single process can serve several finalities at once, because `finality` only picks the head
//! a sweep runs up to - every block below it is fetched by height from the canonical index and
//! built by the same code. Set `OPTIMISTIC_BLOCKS_KEY` to get the chain head alongside the final
//! stream instead of running a second node for it.
//!
//! Environment:
//!   REDIS_URL                     single URL (no commas - only `caching-saver` splits them)
//!   BLOCKS_KEY                    stream key for the primary output
//!   FINALITY                      JSON string: "final" | "near-final" | "optimistic"
//!   STREAM_TO_REDIS               "true" to actually XADD
//!   MAX_NUM_BLOCKS                XADD MAXLEN ~ N
//!   START_BLOCK                   where to start when the stream is empty
//!   RECEIPT_BACKFILL_DEPTH        blocks replayed to warm the receipt -> tx map (default 250)
//!   MISSING_RECEIPTS_WHITELIST    receipt ids allowed to have no tx hash
//!   LOG_BLOCKS                    write res/blocks_log.csv (default: STREAM_TO_REDIS)
//!   SWEEP_INTERVAL_MS             poll interval (default 50)
//!   NEARDATA_CHAIN_ID             "mainnet" | "testnet", falls back to CHAIN_ID
//!
//!   OPTIMISTIC_BLOCKS_KEY         set to also stream the chain head to this key
//!   OPTIMISTIC_MAX_NUM_BLOCKS     MAXLEN for that stream (default: MAX_NUM_BLOCKS)
//!   OPTIMISTIC_ENABLE_THRESHOLD   how close the primary output must be to its head before the
//!                                 optimistic one starts (default 200)
//!   BLOCK_CACHE_WINDOW            blocks kept for the second output to reuse (default 64,
//!                                 0 disables the cache)
//!   BLOCK_CACHE_MAX_BYTES         cache backstop (default 256 MiB)
//!
//!   INDEXER_HEALTH_PORT           port serving `GET /indexer-health` (default 3040). Returns 200
//!                                 while every configured stream's last processed block is younger
//!                                 than its limit below, 503 otherwise
//!   INDEXER_HEALTH_MAX_OPTIMISTIC_LATENCY_SEC
//!                                 limit for a stream following the chain head (default 5)
//!   INDEXER_HEALTH_MAX_FINAL_LATENCY_SEC
//!                                 limit for a final / near-final stream (default 15)
//!
//! A node that falls more than `epoch_sync.epoch_sync_horizon_num_epochs` (default 2) epochs
//! behind cannot catch up in place: nearcore validates an epoch sync proof and then asks the host
//! binary to delete its data and restart. Like `neard`, this binary then writes
//! `<home>/<store.path>/.EPOCH_SYNC_DATA_RESET`, re-execs itself, and on startup **deletes the
//! hot store directory** (default `<home>/data`) before bootstrapping it from scratch via epoch,
//! header, state and block sync. Archival nodes never take this path and never delete. While the
//! node re-syncs, the final stream stays parked and follows the Redis tip that other writers
//! advance, so it resumes near live once the node catches up.
//!
//! Each stream is written by its own task on its own Redis connection, strictly in order, so the
//! sweep builds the next blocks while uploads are in flight, and a stream whose writer is slow does
//! not hold up the other one. A writer that is told a block is a duplicate while more are waiting
//! looks up the stream's tip and drops everything other writers already added, queued or not yet
//! built, without uploading it: uploading costs far more than building, so this is what lets a
//! lagging node catch up quickly behind redundant writers.

use std::io::Write;
mod common;
mod redis_db;

use dotenv::dotenv;
use fastnear_neardata_fetcher::fetcher;
use fastnear_primitives::block_with_tx_hash::BlockWithTxHashes;
use fastnear_primitives::near_primitives::hash::hash;
use fastnear_primitives::near_primitives::hash::CryptoHash;
use fastnear_primitives::near_primitives::views::ReceiptView;
use near_client::client_actor::ShutdownReason;
use near_indexer::near_primitives::hash::CryptoHash as BlockHash;
use near_indexer::near_primitives::types::{BlockHeight, Finality};
use redis_db::RedisDB;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::fs::{create_dir_all, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub type BlockHashes = Vec<CryptoHash>;

const PROJECT_ID: &str = "redisnode";
const BLOCK_KEY: &str = "block";

const MAX_RETRIES: usize = 10;
const INITIAL_RETRY_DELAY: u64 = 100;
const RECEIPT_BACKFILL_DEPTH: u64 = 250;
const EMPTY_REDIS_DEPTH: u64 = 1000;
const OPTIMISTIC_DEPTH: u64 = 10;

/// The number of blocks of receipts to keep in the cache before we start cleaning up.
/// It's necessary to keep receipts in memory for longer than one block in order to support
/// reorgs when streaming optimistic blocks.
const RECEIPT_HASH_CLEANUP_BLOCKS: u64 = 10;

/// How many times to retry fetching or building a single block before giving up.
///
/// `near_indexer::streamer::start` logged and *skipped* a block on error, which then tripped the
/// skipped-block assert in `emit_block` on the next block and crash-looped the process. Now that
/// we drive the sweep ourselves we retry instead, which is strictly better.
const MAX_BUILD_RETRIES: usize = 10;

const DEFAULT_SWEEP_INTERVAL_MS: u64 = 50;

/// How far the primary output may lag its head before the optimistic output is allowed to start.
const DEFAULT_OPTIMISTIC_ENABLE_THRESHOLD: u64 = 200;

/// How many blocks ahead of the slowest cursor a built block is still worth caching.
const DEFAULT_BLOCK_CACHE_WINDOW: u64 = 64;

/// Backstop on the block cache. Typical mainnet blocks are 100-500 KB of JSON, so the window is
/// normally the binding constraint and this only matters on a run of unusually large blocks.
const DEFAULT_BLOCK_CACHE_MAX_BYTES: usize = 256 * 1024 * 1024;

/// How far behind its head an output has to be before it counts as backfilling rather than live.
const BACKFILL_GAP: u64 = 32;

/// Multiple of `OPTIMISTIC_ENABLE_THRESHOLD` at which a running optimistic output is shed so the
/// primary can catch up alone.
const OPTIMISTIC_DISABLE_MULTIPLIER: u64 = 4;

/// How old the primary's head block may be for the node to count as caught up with the network.
/// Threshold width alone is not enough to keep the gate stable: starting the optimistic output is
/// itself what makes the primary lag, so a purely cursor-based gate oscillates. Head age moves on
/// the timescale of syncing rather than of one sweep, which is what actually settles it.
const OPTIMISTIC_ENABLE_MAX_HEAD_AGE_SECS: u64 = 30;

/// How long the primary must stay over the shed threshold before we shed, and how long to wait
/// afterwards before reconsidering - the optimistic output re-anchors and replays ~260 blocks every
/// time it starts, so starting it must never be cheap to trigger. Wall clock rather than ticks: a
/// tick lasts 50ms when live but up to `TICK_WORK_BUDGET` per output while catching up.
const OPTIMISTIC_SHED_AFTER: Duration = Duration::from_secs(5);
const OPTIMISTIC_COOLDOWN: Duration = Duration::from_secs(30);

/// How often to log cursor/cache stats.
const STATS_EVERY: Duration = Duration::from_secs(10);

/// The longest one output may sweep in a single tick before yielding to the other output and to
/// the control logic (heads, Redis tips, the optimistic gate, stats). Without it a backlog is swept
/// in one tick, during which none of that runs: the optimistic output can never be shed, and two
/// lagging outputs take turns in multi-minute sweeps.
const TICK_WORK_BUDGET: Duration = Duration::from_millis(500);

/// How often to re-read the Redis tip of an output parked waiting for a re-syncing node, which can
/// last hours.
const REDIS_TIP_REFRESH_WAITING: Duration = Duration::from_secs(10);

/// Serialized blocks each output may have queued for its Redis writer before the sweep leaves that
/// output alone until there is room.
const WRITE_QUEUE_DEPTH: usize = 32;

const DEFAULT_INDEXER_HEALTH_PORT: u16 = 3040;

/// How old the last processed block may be for `/indexer-health` to report a stream as healthy.
const DEFAULT_INDEXER_HEALTH_MAX_OPTIMISTIC_LATENCY_SEC: f64 = 5.0;
const DEFAULT_INDEXER_HEALTH_MAX_FINAL_LATENCY_SEC: f64 = 15.0;

/// Written into the hot store directory to request that it be deleted on the next start. Same
/// name and place as `neard`'s, so either binary honours a reset the other one requested.
const EPOCH_SYNC_DATA_RESET_MARKER: &str = ".EPOCH_SYNC_DATA_RESET";

#[derive(Default)]
pub struct TxCache {
    pub receipt_to_tx: HashMap<CryptoHash, CryptoHash>,
    pub block_hashes: HashMap<BlockHeight, BlockHashes>,
}

impl TxCache {
    pub fn peek_receipt_to_tx(&self, receipt_id: &CryptoHash) -> Option<CryptoHash> {
        self.receipt_to_tx.get(receipt_id).cloned()
    }

    pub fn store_receipt_to_tx(&mut self, receipt_id: &CryptoHash, tx_hash: &CryptoHash) {
        let old_tx_hash = self
            .receipt_to_tx
            .insert(receipt_id.clone(), tx_hash.clone());

        if let Some(old_tx_hash) = old_tx_hash {
            assert_eq!(
                &old_tx_hash, tx_hash,
                "Duplicate receipt_id: {} with different TX HASHES!",
                receipt_id
            );
            tracing::log::warn!(target: PROJECT_ID, "Duplicate receipt_id: {} old_tx_hash: {} new_tx_hash: {}", receipt_id, old_tx_hash, tx_hash);
        }
    }

    pub fn set_receipt_hashes_to_remove(
        &mut self,
        block_height: BlockHeight,
        receipt_hashes: BlockHashes,
    ) {
        self.block_hashes.insert(block_height, receipt_hashes);
    }

    pub fn clean_receipt_hashes_to_remove(&mut self, block_height: BlockHeight) {
        let receipt_hashes = self.block_hashes.remove(&block_height);
        if let Some(receipt_hashes) = receipt_hashes {
            for receipt_hash in receipt_hashes {
                self.receipt_to_tx.remove(&receipt_hash);
            }
        }
    }
}

async fn last_neardata_block_height() -> BlockHeight {
    let client = reqwest::Client::new();
    // `CHAIN_ID` is overloaded: `caching-saver` uses it as a raw Redis key prefix and may legally
    // be set to something like `mainnet_opt`, which `ChainId::try_from` rejects. `NEARDATA_CHAIN_ID`
    // lets the two binaries share an env file.
    let raw_chain_id = env::var("NEARDATA_CHAIN_ID")
        .or_else(|_| env::var("CHAIN_ID"))
        .expect("Neither NEARDATA_CHAIN_ID nor CHAIN_ID is set");
    let chain_id = fastnear_primitives::types::ChainId::try_from(raw_chain_id.clone())
        .unwrap_or_else(|_| {
            panic!(
                "Invalid neardata chain id {:?}. Set NEARDATA_CHAIN_ID to `mainnet` or `testnet`.",
                raw_chain_id
            )
        });
    let last_block_height = fetcher::fetch_last_block(&client, chain_id)
        .await
        .expect("Last block doesn't exists")
        .block
        .header
        .height;
    last_block_height
}

/// Cache of built `StreamerMessage`s, serialized once and keyed by **block hash**.
///
/// Keying by hash rather than height is load-bearing. A reorg rewrites the canonical height index,
/// so the same height can resolve to a different block over time; a hash miss is exactly the signal
/// that the block at that height changed and has to be rebuilt.
#[derive(Default)]
pub struct BlockCache {
    by_hash: HashMap<BlockHash, Arc<Vec<u8>>>,
    /// One-to-many on purpose: after a reorg two hashes share a height, and a
    /// `HashMap<BlockHeight, BlockHash>` would silently drop the orphan and leak it in `by_hash`.
    heights: BTreeMap<BlockHeight, Vec<BlockHash>>,
    bytes: usize,
    /// Admission window, in blocks ahead of the slowest output's cursor. Admission is the right
    /// knob here rather than eviction: any normal eviction policy drops the *lowest* heights,
    /// which is precisely what the lagging output needs next. `0` disables caching entirely.
    window: u64,
    max_bytes: usize,
}

impl BlockCache {
    pub fn new(window: u64, max_bytes: usize) -> Self {
        Self {
            window,
            max_bytes,
            ..Default::default()
        }
    }

    pub fn get(&self, block_hash: &BlockHash) -> Option<Arc<Vec<u8>>> {
        self.by_hash.get(block_hash).cloned()
    }

    pub fn admit(
        &mut self,
        block_height: BlockHeight,
        block_hash: BlockHash,
        bytes: &Arc<Vec<u8>>,
        keep_until: BlockHeight,
    ) {
        if self.window == 0
            || block_height > keep_until.saturating_add(self.window)
            || self.bytes + bytes.len() > self.max_bytes
            || self.by_hash.contains_key(&block_hash)
        {
            return;
        }
        self.bytes += bytes.len();
        self.by_hash.insert(block_hash, Arc::clone(bytes));
        self.heights
            .entry(block_height)
            .or_default()
            .push(block_hash);
    }

    pub fn prune_below(&mut self, block_height: BlockHeight) {
        if self.by_hash.is_empty() {
            return;
        }
        let keep = self.heights.split_off(&block_height);
        let dropped = std::mem::replace(&mut self.heights, keep);
        for (_, block_hashes) in dropped {
            for block_hash in block_hashes {
                if let Some(bytes) = self.by_hash.remove(&block_hash) {
                    self.bytes = self.bytes.saturating_sub(bytes.len());
                }
            }
        }
    }

    /// The cache only earns its keep while two outputs are actually sweeping. Setting the window
    /// to 0 (single output, or the optimistic output still held off) makes it provably inert.
    pub fn set_window(&mut self, window: u64) {
        if window == self.window {
            return;
        }
        self.window = window;
        if window == 0 {
            self.by_hash.clear();
            self.heights.clear();
            self.bytes = 0;
        }
    }

    pub fn len(&self) -> usize {
        self.by_hash.len()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

/// Builds (or serves from cache) one block at a time, shared by every output.
///
/// It owns the whole `near_indexer::Indexer` rather than destructuring it: the third argument of
/// `build_streamer_message` is a `near_epoch_manager::shard_tracker::ShardTracker`, and
/// `near-epoch-manager` is not a dependency of this crate, so that type cannot be named here.
/// Passing `&self.indexer.shard_tracker` inline sidesteps it (same trick as `backfill_and_save.rs`).
///
/// NOTE: we deliberately never call `indexer.streamer()`. Driving the sweep here is what lets a
/// single process serve several finalities: `streamer::start` opens `<home>/data/indexer` with
/// `DB::open_default` (a second open panics) and relies on nearcore's process-global
/// `DELAYED_LOCAL_RECEIPTS_CACHE`, whose destructive `remove()` breaks if two builders race.
///
/// In steady state each (height, hash) is built exactly once and the second output reads the
/// cache, so that global map sees the same insert/remove pairing a single-finality node produces.
/// That is not true in general - an output further behind than `BLOCK_CACHE_WINDOW` gets no cache
/// hits - which is why `run` makes a backfilling output bypass the cache and rebuild contiguously
/// rather than alternate between hits and misses.
pub struct Builder {
    indexer: near_indexer::Indexer,
    cache: BlockCache,
}

impl Builder {
    pub fn new(indexer: near_indexer::Indexer, cache: BlockCache) -> Self {
        Self { indexer, cache }
    }

    /// Current head height at the given finality. `Finality::None` is the (reorg-able) chain head,
    /// `Finality::Final` the final head. This is the *only* thing finality controls.
    pub async fn head(&self, finality: &Finality) -> Option<(BlockHeight, u64)> {
        match self
            .indexer
            .view_client
            .fetch_latest_block(finality.clone())
            .await
        {
            Ok(block) => Some((block.header.height, block.header.timestamp)),
            Err(err) => {
                tracing::log::warn!(target: PROJECT_ID, "Failed to fetch latest block at {:?}: {:?}", finality, err);
                None
            }
        }
    }

    /// Returns the serialized `StreamerMessage` for the canonical block at `block_height`, building
    /// it if it isn't cached. `None` means there is no block at that height (a skipped height).
    ///
    /// The `fetch_block_by_height` round trip is paid by every output on every block and is what
    /// makes reorgs safe: it re-resolves the canonical hash before the cache is consulted.
    pub async fn get_or_build(
        &mut self,
        block_height: BlockHeight,
        keep_until: BlockHeight,
        use_cache: bool,
    ) -> Option<(BlockHash, Arc<Vec<u8>>)> {
        let mut delay = Duration::from_millis(INITIAL_RETRY_DELAY);
        for attempt in 0..MAX_BUILD_RETRIES {
            let block = match self
                .indexer
                .view_client
                .fetch_block_by_height(block_height)
                .await
            {
                Ok(Some(block)) => block,
                Ok(None) => {
                    tracing::log::debug!(target: PROJECT_ID, "Skipping height {} - no block", block_height);
                    return None;
                }
                Err(err) => {
                    tracing::log::warn!(target: PROJECT_ID, "Attempt #{} failed to fetch block {}: {:?}", attempt, block_height, err);
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                    continue;
                }
            };

            let block_hash = block.header.hash;
            if use_cache {
                if let Some(bytes) = self.cache.get(&block_hash) {
                    return Some((block_hash, bytes));
                }
            }

            // Boxed because the future is large - `near_indexer::streamer::start` boxes it too.
            let streamer_message = match Box::pin(near_indexer::build_streamer_message(
                &self.indexer.view_client,
                block,
                &self.indexer.shard_tracker,
            ))
            .await
            {
                Ok(streamer_message) => streamer_message,
                Err(err) => {
                    tracing::log::warn!(target: PROJECT_ID, "Attempt #{} failed to build block {}: {:?}", attempt, block_height, err);
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                    continue;
                }
            };

            let bytes = Arc::new(
                serde_json::to_vec(&streamer_message)
                    .expect("Failed to serialize streamer message"),
            );
            if use_cache {
                self.cache
                    .admit(block_height, block_hash, &bytes, keep_until);
            }
            return Some((block_hash, bytes));
        }
        panic!(
            "Failed to fetch or build block {} after {} attempts",
            block_height, MAX_BUILD_RETRIES
        );
    }
}

/// Immutable configuration of one output stream.
pub struct OutputConfig {
    /// Short label used in logs to tell the outputs apart.
    pub name: &'static str,
    pub blocks_key: String,
    /// Only ever used to pick this output's head height.
    pub finality: Finality,
    pub max_num_blocks: Option<usize>,
    pub stream_to_redis: bool,
    pub log_blocks: bool,
    /// Whether a prev-hash mismatch is fatal. Optimistic streams see reorgs by design.
    pub strict_hash_check: bool,
    /// Whether exhausting the Redis write retries kills the process. Final streams must not have
    /// gaps (`caching-saver` assumes contiguity); the optimistic stream tolerates them.
    pub fatal_on_redis_failure: bool,
    /// Whether a receipt with no known tx hash kills the process. A stream that follows the chain
    /// head necessarily has an incomplete tx map: after a reorg its cursor has already passed the
    /// replaced heights, so transactions that only exist on the new fork were never recorded, and
    /// their receipts legitimately resolve to `None` a few blocks later.
    pub fatal_on_missing_tx_hashes: bool,
    pub receipt_backfill_depth: u64,
    pub missing_receipts_whitelist: Arc<HashSet<CryptoHash>>,
}

/// The last block an output processed, shared with the `/indexer-health` server thread.
///
/// Holds the block's own timestamp rather than the latency logged for it: the endpoint derives the
/// latency from the clock at request time, so a stalled sweep reads as growing latency instead of
/// freezing at the last good value.
///
/// For a stream that writes to Redis, a block counts once it is in Redis, so a backed-up writer
/// reads as latency too.
#[derive(Default)]
pub struct StreamHealth {
    /// Header timestamp (unix nanos) of the last processed block. 0 until the first block.
    pub last_block_timestamp_ns: AtomicU64,
    pub last_block_height: AtomicU64,
}

impl StreamHealth {
    /// Never moves backwards: the sweep records blocks it does not write (warm-up, already in
    /// Redis) while the writer may still be finishing earlier ones.
    pub fn record(&self, block_height: BlockHeight, block_timestamp_ns: u64) {
        self.last_block_timestamp_ns
            .fetch_max(block_timestamp_ns, Ordering::Relaxed);
        self.last_block_height
            .fetch_max(block_height, Ordering::Relaxed);
    }
}

/// What is known about the top of an output's Redis stream, shared between the sweep and the
/// output's writer, which is the one that finds out.
#[derive(Default)]
pub struct StreamTip {
    /// The highest block known to be in the stream. 0 if unknown. Redis refuses any XADD at or
    /// below its top, so it only ever grows.
    height: AtomicU64,
    /// Blocks not uploaded because the stream already had them.
    skipped_writes: AtomicU64,
}

impl StreamTip {
    pub fn height(&self) -> BlockHeight {
        self.height.load(Ordering::Relaxed)
    }

    pub fn raise(&self, block_height: BlockHeight) {
        self.height.fetch_max(block_height, Ordering::Relaxed);
    }

    pub fn skipped_writes(&self) -> u64 {
        self.skipped_writes.load(Ordering::Relaxed)
    }

    pub fn count_skipped_write(&self) {
        self.skipped_writes.fetch_add(1, Ordering::Relaxed);
    }
}

/// Mutable per-output state.
pub struct Output {
    pub config: OutputConfig,
    pub health: Arc<StreamHealth>,
    /// Never shared between outputs: an optimistic cache legitimately holds receipts from abandoned
    /// fork blocks, which would trip `store_receipt_to_tx`'s assert in another output.
    pub tx_cache: TxCache,
    /// Next height to consider.
    pub cursor: BlockHeight,
    /// Blocks at or below this are warm-up: already in Redis, so not re-emitted, and allowed to be
    /// missing tx hashes.
    pub redis_watermark: BlockHeight,
    pub expected_block_height: BlockHeight,
    pub last_block_height: Option<BlockHeight>,
    pub last_block_hash: Option<CryptoHash>,
    /// Refreshed once per sweep tick.
    pub head: BlockHeight,
    /// Timestamp (unix nanos) of the block at `head`, for judging whether the node is caught up.
    pub head_timestamp: u64,
    pub enabled: bool,
    /// When the primary went over the shed threshold, while this (optimistic) output runs.
    pub overloaded_since: Option<Instant>,
    /// Before this, a shed output must not be reconsidered.
    pub reactivate_after: Option<Instant>,
    pub redis_tip: Arc<StreamTip>,
    /// When the sweep last read the tip, which it only does while waiting for its node.
    pub redis_tip_read_at: Option<Instant>,
    /// Where serialized blocks go to be written, in order. `None` unless streaming to Redis.
    pub writer: Option<tokio::sync::mpsc::Sender<WriteRequest>>,
}

impl Output {
    pub fn new(config: OutputConfig, cursor: BlockHeight, redis_watermark: BlockHeight) -> Self {
        Self {
            config,
            health: Arc::default(),
            tx_cache: TxCache::default(),
            cursor,
            redis_watermark,
            expected_block_height: cursor,
            last_block_height: None,
            last_block_hash: None,
            head: 0,
            head_timestamp: 0,
            enabled: true,
            overloaded_since: None,
            reactivate_after: None,
            redis_tip: Arc::default(),
            redis_tip_read_at: None,
            writer: None,
        }
    }

    /// Blocks queued for the writer but not yet written.
    pub fn queued_writes(&self) -> usize {
        self.writer
            .as_ref()
            .map_or(0, |writer| writer.max_capacity() - writer.capacity())
    }

    fn writer_is_full(&self) -> bool {
        self.writer
            .as_ref()
            .is_some_and(|writer| writer.capacity() == 0)
    }
}

fn main() {
    #[allow(deprecated)]
    openssl_probe::init_ssl_cert_env_vars();
    dotenv().ok();

    let missing_receipts_whitelist: HashSet<_> = env::var("MISSING_RECEIPTS_WHITELIST")
        .map(|s| {
            s.split(',')
                .map(|s| {
                    s.parse::<CryptoHash>()
                        .expect("Failed to parse CryptoHash in MISSING_RECEIPTS_WHITELIST")
                })
                .collect()
        })
        .unwrap_or_default();
    let missing_receipts_whitelist = Arc::new(missing_receipts_whitelist);
    let receipt_backfill_depth = env::var("RECEIPT_BACKFILL_DEPTH")
        .map(|s| s.parse().unwrap())
        .unwrap_or(RECEIPT_BACKFILL_DEPTH);
    let finality: Finality =
        serde_json::from_str(&env::var("FINALITY").expect("Missing FINALITY env var"))
            .expect("Failed to parse Finality");
    let blocks_key = env::var("BLOCKS_KEY").expect("Missing BLOCKS_KEY env var");
    let stream_to_redis =
        env::var("STREAM_TO_REDIS").expect("Missing STREAM_TO_REDIS env var") == "true";
    let log_blocks = env::var("LOG_BLOCKS")
        .map(|s| s == "true")
        .unwrap_or(stream_to_redis);
    let max_num_blocks = env::var("MAX_NUM_BLOCKS").map(|s| s.parse().unwrap()).ok();
    let sweep_interval = Duration::from_millis(
        env::var("SWEEP_INTERVAL_MS")
            .map(|s| s.parse().unwrap())
            .unwrap_or(DEFAULT_SWEEP_INTERVAL_MS),
    );

    // Setting OPTIMISTIC_BLOCKS_KEY is what turns this into a two-stream node.
    let optimistic_blocks_key = env::var("OPTIMISTIC_BLOCKS_KEY")
        .ok()
        .filter(|s| !s.is_empty());
    if let Some(optimistic_blocks_key) = optimistic_blocks_key.as_ref() {
        assert_ne!(
            optimistic_blocks_key, &blocks_key,
            "BLOCKS_KEY and OPTIMISTIC_BLOCKS_KEY must differ. Pointing both sweeps at one stream \
             would silently drop half the blocks: the second write of each height comes back as \
             `The ID specified in XADD is equal or smaller ...`, which we treat as a benign duplicate."
        );
        assert_ne!(
            finality,
            Finality::None,
            "FINALITY must not be `optimistic` when OPTIMISTIC_BLOCKS_KEY is set, otherwise both \
             outputs would sweep the same head."
        );
    }
    let optimistic_max_num_blocks = env::var("OPTIMISTIC_MAX_NUM_BLOCKS")
        .map(|s| s.parse().unwrap())
        .ok()
        .or(max_num_blocks);
    let optimistic_enable_threshold = env::var("OPTIMISTIC_ENABLE_THRESHOLD")
        .map(|s| s.parse().unwrap())
        .unwrap_or(DEFAULT_OPTIMISTIC_ENABLE_THRESHOLD);
    let block_cache_window = env::var("BLOCK_CACHE_WINDOW")
        .map(|s| s.parse().unwrap())
        .unwrap_or(DEFAULT_BLOCK_CACHE_WINDOW);
    let block_cache_max_bytes = env::var("BLOCK_CACHE_MAX_BYTES")
        .map(|s| s.parse().unwrap())
        .unwrap_or(DEFAULT_BLOCK_CACHE_MAX_BYTES);

    let indexer_health_port: u16 = env::var("INDEXER_HEALTH_PORT")
        .map(|s| s.parse().unwrap())
        .unwrap_or(DEFAULT_INDEXER_HEALTH_PORT);
    let max_optimistic_latency = Duration::from_secs_f64(
        env::var("INDEXER_HEALTH_MAX_OPTIMISTIC_LATENCY_SEC")
            .map(|s| s.parse().unwrap())
            .unwrap_or(DEFAULT_INDEXER_HEALTH_MAX_OPTIMISTIC_LATENCY_SEC),
    );
    let max_final_latency = Duration::from_secs_f64(
        env::var("INDEXER_HEALTH_MAX_FINAL_LATENCY_SEC")
            .map(|s| s.parse().unwrap())
            .unwrap_or(DEFAULT_INDEXER_HEALTH_MAX_FINAL_LATENCY_SEC),
    );

    // `RedisDB::new` hands the whole string to `Client::open`; only `caching-saver` splits on `,`.
    let redis_url = env::var("REDIS_URL").expect("Missing REDIS_URL env var");
    assert!(
        !redis_url.contains(','),
        "REDIS_URL must be a single URL for `node` (only `caching-saver` accepts a comma-separated list)"
    );

    let args: Vec<String> = std::env::args().collect();
    let home_dir = std::path::PathBuf::from(near_indexer::get_default_home());

    // `sync` carries the epoch sync lifecycle ("entering epoch sync", "requesting data reset",
    // "bootstrapped from epoch sync"); without it a stuck sync is invisible.
    common::setup_tracing("redis=info,tokio_reactor=info,near=info,stats=info,telemetry=info,indexer=info,aggregated=info,redisnode=info,sync=info");

    tracing::log::info!(target: PROJECT_ID, "Starting indexer");

    let command = args
        .get(1)
        .map(|arg| arg.as_str())
        .expect("You need to provide a command: `init` or `run` as arg");

    // Create or append file
    create_dir_all("res").expect("Failed to create res directory");
    let log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open("res/blocks_log.csv")
        .expect("Failed to create a log file");

    let start_block: Option<BlockHeight> = env::var("START_BLOCK").ok().map(|s| s.parse().unwrap());

    match command {
        "run" => {
            let sys = actix::System::new();
            sys.block_on(async move {
                let mut db = RedisDB::new(None).await.unwrap();
                let last_id = db.last_id(&blocks_key).await.unwrap();
                let mut last_redis_block_height: Option<BlockHeight> =
                    last_id.as_deref().map(stream_id_height);
                let expected_block_height = if finality == Finality::None
                    || (start_block.is_none() && last_redis_block_height.is_none())
                {
                    // We are in optimistic mode, we need to stream closer to the last block in the redis.
                    tracing::log::info!(target: PROJECT_ID, "We are in optimistic mode or last_redis_block_height is none.");
                    let last_block_height = last_neardata_block_height().await;
                    let empty_redis_depth = if finality == Finality::None {
                        OPTIMISTIC_DEPTH
                    } else {
                        EMPTY_REDIS_DEPTH
                    };
                    last_redis_block_height = Some(last_block_height - empty_redis_depth);
                    last_redis_block_height.clone().unwrap() - receipt_backfill_depth - 1
                } else if let Some(last_redis_block_height) = last_redis_block_height {
                    tracing::log::info!(target: PROJECT_ID, "last_redis_block_height {}", last_redis_block_height);
                    last_redis_block_height + 1 - receipt_backfill_depth
                } else {
                    let start_block_height: BlockHeight = start_block.unwrap();
                    tracing::log::info!(target: PROJECT_ID, "start_block_height {}", start_block_height);
                    last_redis_block_height = Some(start_block_height - 1);

                    start_block_height - receipt_backfill_depth - 1
                };

                tracing::log::info!(target: PROJECT_ID, "Redis at block height: {:?}", last_redis_block_height);
                tracing::log::info!(target: PROJECT_ID, "Starting sweep at block height: {}", expected_block_height);

                let mut outputs = vec![Output::new(
                    OutputConfig {
                        name: "final",
                        blocks_key,
                        finality: finality.clone(),
                        max_num_blocks,
                        stream_to_redis,
                        log_blocks,
                        strict_hash_check: true,
                        fatal_on_redis_failure: true,
                        fatal_on_missing_tx_hashes: true,
                        receipt_backfill_depth,
                        missing_receipts_whitelist: Arc::clone(&missing_receipts_whitelist),
                    },
                    expected_block_height,
                    last_redis_block_height.unwrap_or(0),
                )];

                if let Some(optimistic_blocks_key) = optimistic_blocks_key {
                    let mut optimistic = Output::new(
                        OutputConfig {
                            name: "optimistic",
                            blocks_key: optimistic_blocks_key,
                            finality: Finality::None,
                            max_num_blocks: optimistic_max_num_blocks,
                            stream_to_redis,
                            log_blocks,
                            // Streaming the chain head means seeing reorgs; that is the point.
                            strict_hash_check: false,
                            // Neither of these may take the final stream down with it: the process
                            // aborts on panic, so an optimistic-only failure would cost a full
                            // neard restart plus a 250-block final backfill.
                            fatal_on_redis_failure: false,
                            fatal_on_missing_tx_hashes: false,
                            receipt_backfill_depth,
                            missing_receipts_whitelist: Arc::clone(&missing_receipts_whitelist),
                        },
                        0,
                        0,
                    );
                    // Anchored by `maybe_activate_optimistic` once the final output has caught up.
                    optimistic.enabled = false;
                    outputs.push(optimistic);
                }

                // One writer per stream, each on its own connection, so the sweep never waits on an
                // upload and the two streams' uploads overlap rather than queue behind each other.
                for output in outputs.iter_mut().filter(|o| o.config.stream_to_redis) {
                    let sink = RedisDB::new(None).await.expect("Failed to connect the Redis writer");
                    let (writer, write_rx) = tokio::sync::mpsc::channel(WRITE_QUEUE_DEPTH);
                    actix::spawn(run_writer(
                        sink,
                        WriterConfig {
                            name: output.config.name,
                            blocks_key: output.config.blocks_key.clone(),
                            max_num_blocks: output.config.max_num_blocks,
                            fatal_on_redis_failure: output.config.fatal_on_redis_failure,
                            initial_retry_delay: Duration::from_millis(INITIAL_RETRY_DELAY),
                        },
                        Arc::clone(&output.health),
                        Arc::clone(&output.redis_tip),
                        write_rx,
                    ));
                    output.writer = Some(writer);
                }

                // Bound before neard boots, so a port conflict fails in milliseconds rather than
                // after the node has opened its database.
                let health_checks = outputs
                    .iter()
                    .map(|output| HealthCheck {
                        name: output.config.name,
                        // By finality, not by name: a single-stream `FINALITY="optimistic"` node
                        // still labels its only output "final".
                        max_latency: if output.config.finality == Finality::None {
                            max_optimistic_latency
                        } else {
                            max_final_latency
                        },
                        health: Arc::clone(&output.health),
                    })
                    .collect();
                let health_server = start_health_server(indexer_health_port, health_checks);
                actix::spawn(async move {
                    if let Err(err) = health_server.await {
                        tracing::log::error!(target: PROJECT_ID, "Indexer health server stopped: {}", err);
                    }
                });
                tracing::log::info!(target: PROJECT_ID, "Serving indexer health on 0.0.0.0:{}/indexer-health", indexer_health_port);

                let indexer_config = near_indexer::IndexerConfig {
                    home_dir: home_dir.clone(),
                    // `sync_mode`, `finality` and `interval` only feed `streamer::start`, which we
                    // never call. Sweeping is driven by `Builder`/`Output` below.
                    sync_mode: near_indexer::SyncModeEnum::BlockHeight(expected_block_height),
                    await_for_node_synced: near_indexer::AwaitForNodeSyncedEnum::StreamWhileSyncing,
                    validate_genesis: false,
                    interval: sweep_interval,
                    finality,
                    skip_broken_blocks: false,
                };

                // Started by hand rather than through `near_indexer::Indexer::new`, which passes no
                // shutdown signal. Without one a node that falls past the epoch sync horizon
                // validates a proof, finds nobody to ask for a data reset, and retries epoch sync
                // forever.
                let near_config = indexer_config
                    .load_near_config()
                    .expect("Failed to load near config");
                // Same rule as `neard`: the hot store lives at `store.path`, relative to home.
                let hot_store_path = home_dir.join(
                    near_config
                        .config
                        .store
                        .path
                        .as_deref()
                        .unwrap_or_else(|| Path::new("data")),
                );
                apply_pending_data_reset(&hot_store_path, near_config.client_config.archive);
                let (shutdown_tx, shutdown_rx) = tokio::sync::broadcast::channel(16);
                let near_node = nearcore::start_with_config_and_synchronization(
                    &home_dir,
                    near_config.clone(),
                    near_async::ActorSystem::new(),
                    Some(shutdown_tx),
                    None,
                )
                .await
                .expect("Failed to start near node");
                actix::spawn(watch_node_shutdown(shutdown_rx, hot_store_path, exec_restart));
                let indexer = near_indexer::Indexer::from_near_node(indexer_config, near_config, &near_node);
                // The remaining handles, which `Indexer::new` drops as well.
                drop(near_node);

                // `run` turns the window on only once two outputs are actually sweeping.
                let block_cache_window = if outputs.len() > 1 { block_cache_window } else { 0 };
                let builder = Builder::new(indexer, BlockCache::new(0, block_cache_max_bytes));

                run(
                    builder,
                    outputs,
                    db,
                    log_file,
                    sweep_interval,
                    optimistic_enable_threshold,
                    block_cache_window,
                )
                .await;

                actix::System::current().stop();
            });
            sys.run().unwrap();
        }
        _ => panic!("You have to pass `run` arg"),
    }
}

/// One stream as `/indexer-health` judges it.
struct HealthCheck {
    name: &'static str,
    max_latency: Duration,
    health: Arc<StreamHealth>,
}

/// Whether a stream's last processed block is recent enough. A stream that has not processed a
/// block yet is unhealthy, which also covers an optimistic output that is held off or shed.
fn stream_is_healthy(now_ns: u64, last_block_timestamp_ns: u64, max_latency: Duration) -> bool {
    last_block_timestamp_ns != 0
        && Duration::from_nanos(now_ns.saturating_sub(last_block_timestamp_ns)) < max_latency
}

async fn indexer_health(checks: actix_web::web::Data<Vec<HealthCheck>>) -> actix_web::HttpResponse {
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let mut all_healthy = true;
    let streams: Vec<_> = checks
        .iter()
        .map(|check| {
            let timestamp_ns = check.health.last_block_timestamp_ns.load(Ordering::Relaxed);
            let block_height = check.health.last_block_height.load(Ordering::Relaxed);
            let healthy = stream_is_healthy(now_ns, timestamp_ns, check.max_latency);
            all_healthy &= healthy;
            let seen = timestamp_ns != 0;
            serde_json::json!({
                "name": check.name,
                "healthy": healthy,
                "block_height": seen.then_some(block_height),
                "latency_sec": seen.then(|| now_ns.saturating_sub(timestamp_ns) as f64 / 1e9f64),
                "max_latency_sec": check.max_latency.as_secs_f64(),
            })
        })
        .collect();
    let body = serde_json::json!({ "healthy": all_healthy, "streams": streams });
    if all_healthy {
        actix_web::HttpResponse::Ok().json(body)
    } else {
        actix_web::HttpResponse::ServiceUnavailable().json(body)
    }
}

/// Binds the health endpoint and returns the server future, which the caller must spawn.
///
/// Requests are answered on the server's own worker thread, so the endpoint keeps responding while
/// the sweep task is busy or stuck - which is exactly when it has to report 503.
fn start_health_server(port: u16, checks: Vec<HealthCheck>) -> actix_web::dev::Server {
    let checks = actix_web::web::Data::new(checks);
    actix_web::HttpServer::new(move || {
        actix_web::App::new()
            .app_data(checks.clone())
            .route("/indexer-health", actix_web::web::get().to(indexer_health))
            // Some uptime checkers probe with HEAD; without this they would get a 404.
            .route("/indexer-health", actix_web::web::head().to(indexer_health))
    })
    .workers(1)
    // Nothing else in this process handles signals, so SIGTERM/SIGINT kill it outright. Left
    // enabled, actix-web would catch them and shut down only this server, leaving the node running.
    .disable_signals()
    .bind(("0.0.0.0", port))
    .unwrap_or_else(|err| panic!("Failed to bind indexer health to port {}: {}", port, err))
    .run()
}

/// Deletes the hot store if a previous run asked for it with the reset marker, returning whether
/// it did. Must run before the node opens its store. Archival nodes keep their data, as in `neard`;
/// they never enter epoch sync, so for them the marker can only be a mistake.
fn apply_pending_data_reset(hot_store_path: &Path, is_archival: bool) -> bool {
    let marker_path = hot_store_path.join(EPOCH_SYNC_DATA_RESET_MARKER);
    if !marker_path.exists() {
        return false;
    }
    if is_archival {
        tracing::log::warn!(target: PROJECT_ID, "Found {} but the node is archival; keeping its data", marker_path.display());
        return false;
    }
    tracing::log::warn!(target: PROJECT_ID, "Found {}: deleting {} so the node bootstraps from scratch via epoch sync", marker_path.display(), hot_store_path.display());
    std::fs::remove_dir_all(hot_store_path).unwrap_or_else(|err| {
        panic!(
            "Failed to delete {} for the epoch sync data reset: {}",
            hot_store_path.display(),
            err
        )
    });
    true
}

/// Durably records that the hot store must be deleted on the next start. The directory is fsynced
/// too, because fsyncing the file alone does not persist its directory entry on every filesystem.
fn write_data_reset_marker(hot_store_path: &Path) {
    let marker_path = hot_store_path.join(EPOCH_SYNC_DATA_RESET_MARKER);
    create_dir_all(hot_store_path).expect("Failed to create the hot store directory");
    std::fs::write(&marker_path, b"").expect("Failed to write the epoch sync data reset marker");
    File::open(&marker_path)
        .and_then(|f| f.sync_all())
        .expect("Failed to fsync the epoch sync data reset marker");
    File::open(hot_store_path)
        .and_then(|d| d.sync_all())
        .expect("Failed to fsync the hot store directory");
}

/// Acts on the node's own shutdown requests, which is what `neard`'s main loop does for it.
///
/// On `EpochSyncDataReset` the node has proven it is too far behind to catch up in place. Nothing
/// here awaits between writing the marker and calling `restart`, and this task shares the sweep's
/// single-threaded runtime, so the sweep is parked at an await point throughout: it never sees the
/// actors gone and is never cut mid-write. The store is not closed first, as in `neard`, because
/// the next start deletes it.
async fn watch_node_shutdown(
    mut shutdown_rx: tokio::sync::broadcast::Receiver<ShutdownReason>,
    hot_store_path: PathBuf,
    restart: impl FnOnce(),
) {
    use tokio::sync::broadcast::error::RecvError;
    loop {
        match shutdown_rx.recv().await {
            Ok(ShutdownReason::EpochSyncDataReset) => {
                tracing::log::error!(target: PROJECT_ID, "The node is too far behind to catch up in place. Deleting {} and restarting to bootstrap it via epoch sync", hot_store_path.display());
                write_data_reset_marker(&hot_store_path);
                near_async::shutdown_all_actors();
                restart();
                return;
            }
            Ok(ShutdownReason::ExpectedShutdown) => {
                tracing::log::warn!(target: PROJECT_ID, "The node reached its configured expected_shutdown height; exiting");
                std::process::exit(0);
            }
            Err(RecvError::Lagged(_)) => continue,
            Err(RecvError::Closed) => return,
        }
    }
}

/// Replaces this process with a fresh copy of itself, same arguments, same PID. Falls back to
/// `argv[0]` when the running binary has been replaced on disk (Linux then reports its old path
/// with a " (deleted)" suffix), which also picks up a newly deployed build.
#[cfg(unix)]
fn exec_restart() {
    use std::os::unix::process::CommandExt;
    let binary = env::current_exe()
        .ok()
        .filter(|path| path.exists())
        .or_else(|| env::args_os().next().map(PathBuf::from))
        .expect("Failed to determine the executable to restart");
    let args: Vec<_> = env::args_os().skip(1).collect();
    tracing::log::warn!(target: PROJECT_ID, "Restarting {:?} with {:?}", binary, args);
    let err = std::process::Command::new(&binary).args(&args).exec();
    // The marker is already on disk, so whatever restarts us next still deletes the store.
    panic!("Failed to exec {:?}: {}", binary, err);
}

#[cfg(not(unix))]
fn exec_restart() {
    tracing::log::error!(target: PROJECT_ID, "Restart the process to finish the epoch sync data reset");
    std::process::exit(1);
}

/// Blocks still to sweep before this output is level with its head.
///
/// `Some(0)` is the caught-up state: the cursor sits one past the last block emitted, and that
/// block is the head. That is why the bound is `head + 1` and not `head` - comparing against
/// `head` reports the normal steady state as underflow. `None` means the cursor is beyond the head
/// entirely, i.e. the node has not reached what we already streamed, which is the opposite of
/// caught up and must never read as zero work.
fn remaining_work(output: &Output) -> Option<BlockHeight> {
    output.head.saturating_add(1).checked_sub(output.cursor)
}

/// Age of the block at this output's head, in seconds. Large while the node is syncing.
fn head_age_secs(output: &Output) -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    now.saturating_sub(output.head_timestamp) / 1_000_000_000
}

/// Whether the primary has little enough left to do, and a recent enough head, to let the
/// optimistic output start. `None` work means the node has not reached what we streamed, which is
/// never close enough.
fn should_activate_optimistic(
    work: Option<BlockHeight>,
    head_age_secs: u64,
    threshold: u64,
) -> bool {
    matches!(work, Some(work) if work <= threshold)
        && head_age_secs <= OPTIMISTIC_ENABLE_MAX_HEAD_AGE_SECS
}

/// Whether the primary is overloaded this tick, counting towards shedding the optimistic output.
/// Shedding only happens once this has held continuously for `OPTIMISTIC_SHED_AFTER`.
fn optimistic_is_crowding_primary(work: Option<BlockHeight>, threshold: u64) -> bool {
    !matches!(work, Some(work) if work <= threshold.saturating_mul(OPTIMISTIC_DISABLE_MULTIPLIER))
}

/// Whether an overload that began at `overloaded_since` has lasted long enough to shed.
fn shed_due(overloaded_since: Option<Instant>, now: Instant) -> bool {
    overloaded_since.is_some_and(|since| now.saturating_duration_since(since) >= OPTIMISTIC_SHED_AFTER)
}

fn describe_work(work: Option<BlockHeight>) -> String {
    match work {
        Some(work) => format!("{} blocks behind its head", work),
        None => "ahead of its own node's head".to_string(),
    }
}

/// Block height of a Redis stream entry id (`<height>-0`).
fn stream_id_height(id: &str) -> BlockHeight {
    id.split_once('-')
        .and_then(|(height, _)| height.parse().ok())
        .unwrap_or_else(|| panic!("Unexpected stream id {:?}", id))
}

/// Whether this output is in the state of a freshly started process: it has not processed a block
/// since it was anchored, and its node is still below its cursor, so it could not have. Only Redis-
/// anchored outputs qualify; the optimistic one anchors on the chain head instead.
fn waiting_for_node(output: &Output) -> bool {
    output.config.finality != Finality::None
        && output.last_block_height.is_none()
        && remaining_work(output).is_none()
}

/// The `(cursor, watermark)` a restart would anchor this output on right now, if it is waiting
/// for its node and the Redis tip has moved past what it was anchored on.
///
/// This exists for the hours a node spends re-syncing after an epoch sync data reset, while other
/// writers keep advancing the stream. Anchored only once, at startup, the output would come back
/// to rebuild everything they wrote in the meantime, or, if the node re-synced into a later epoch,
/// to a cursor below the node's first block and hit the skipped-block assert. It only ever moves
/// forward, onto blocks Redis already holds, so it cannot open a gap; with a single writer the tip
/// cannot move while the output waits, and this never fires.
fn reanchor_target(output: &Output, redis_top: BlockHeight) -> Option<(BlockHeight, BlockHeight)> {
    if !waiting_for_node(output) || redis_top <= output.redis_watermark {
        return None;
    }
    let cursor = (redis_top + 1).saturating_sub(output.config.receipt_backfill_depth);
    Some((cursor, redis_top))
}

/// Whether `block_height` is already in this output's stream, so writing it would only be
/// rejected as a duplicate. Uploading a block costs far more than building it, so skipping these
/// is what makes catching up behind other writers fast. Safe because the stream's top only grows:
/// Redis refuses any XADD at or below it.
fn already_in_redis(output: &Output, block_height: BlockHeight) -> bool {
    output.config.stream_to_redis && block_height <= output.redis_tip.height()
}

/// Re-anchors an output that is still waiting for its node on the Redis tip other writers have
/// advanced meanwhile. Does nothing once the output is running: from then on its writer is what
/// keeps track of the tip.
async fn reanchor_from_redis(output: &mut Output, db: &mut RedisDB, now: Instant) {
    if !waiting_for_node(output)
        || output.redis_tip_read_at.is_some_and(|read_at| {
            now.saturating_duration_since(read_at) < REDIS_TIP_REFRESH_WAITING
        })
    {
        return;
    }
    output.redis_tip_read_at = Some(now);
    let redis_top = match db.last_id_only(&output.config.blocks_key).await {
        Ok(Some(id)) => stream_id_height(&id),
        Ok(None) => return,
        Err(err) => {
            tracing::log::warn!(target: PROJECT_ID, "[{}] Failed to read the Redis tip: {}", output.config.name, err);
            let _ = db.reconnect().await;
            return;
        }
    };
    output.redis_tip.raise(redis_top);
    let Some((cursor, watermark)) = reanchor_target(output, redis_top) else {
        return;
    };
    tracing::log::info!(target: PROJECT_ID, "[{}] node head {} is below cursor {}; re-anchored from Redis tip {}, sweeping from {}", output.config.name, output.head, output.cursor, redis_top, cursor);
    output.cursor = cursor;
    output.expected_block_height = cursor;
    output.redis_watermark = watermark;
}

/// Sweep order: outputs that are up to date go first, so a backfill (notably the ~260 blocks the
/// optimistic output replays when it activates) never sits in front of somebody's live block.
/// Among those, lowest finality first, because `Finality::None` is the latency-sensitive stream.
///
/// This is only a preference. Both outputs share one symmetric `get_or_build`, so whichever
/// reaches a height first pays to build it and correctness never depends on the order.
fn priority_order(outputs: &[Output]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..outputs.len()).collect();
    order.sort_by_key(|&i| {
        let backfilling = remaining_work(&outputs[i]).is_some_and(|work| work > BACKFILL_GAP);
        let finality_rank = match outputs[i].config.finality {
            Finality::None => 0,
            Finality::DoomSlug => 1,
            Finality::Final => 2,
        };
        (backfilling, finality_rank)
    });
    order
}

/// The optimistic stream has no completeness contract - it already re-anchors near the head on
/// every restart - so while the primary output has a real backlog we don't run it at all and spend
/// the whole machine on catching up. Once the primary is close again it re-activates near the head,
/// which is also how the optimistic stream skips a backlog instead of replaying it. This only works
/// because `TICK_WORK_BUDGET` keeps ticks short: when one tick swept a whole backlog, the overload
/// was never observed for long enough to shed.
///
/// Activation anchors on the node's *local* head rather than neardata. By this point the node is
/// caught up, so the local head is the better anchor, and it keeps startup off
/// `fetch_block_until_success`, which retries forever with no overall timeout - a neardata outage
/// would otherwise hang the whole process and neither stream would start.
async fn update_optimistic_gate(
    builder: &Builder,
    outputs: &mut [Output],
    threshold: u64,
    now: Instant,
    log_stats: bool,
) {
    if outputs.len() < 2 {
        return;
    }
    let work = remaining_work(&outputs[0]);
    let head_age = head_age_secs(&outputs[0]);

    if outputs[1].enabled {
        // Shed the optimistic output if the primary falls badly behind. Both outputs share one
        // sequential task, and once they drift further apart than the cache window the second one
        // stops hitting the cache, so staying enabled doubles the build load exactly when the
        // machine is already losing. The primary holds the completeness contract, so it gets the
        // machine. Shedding needs the overload to persist: a single bad tick is as likely to be
        // the optimistic output's own activation backfill, and reacting to that oscillates.
        if !optimistic_is_crowding_primary(work, threshold) {
            outputs[1].overloaded_since = None;
        } else if outputs[1].overloaded_since.is_none() {
            outputs[1].overloaded_since = Some(now);
        }
        if shed_due(outputs[1].overloaded_since, now) {
            let shed_at = threshold.saturating_mul(OPTIMISTIC_DISABLE_MULTIPLIER);
            outputs[1].enabled = false;
            outputs[1].overloaded_since = None;
            outputs[1].reactivate_after = Some(now + OPTIMISTIC_COOLDOWN);
            tracing::log::error!(target: PROJECT_ID, "[{}] disabled: [{}] stayed {} for {:?} (shed threshold {}); giving the machine to the final stream", outputs[1].config.name, outputs[0].config.name, describe_work(work), OPTIMISTIC_SHED_AFTER, shed_at);
        }
        return;
    }

    if outputs[1].reactivate_after.is_some_and(|after| now < after) {
        return;
    }

    if !should_activate_optimistic(work, head_age, threshold) {
        if log_stats {
            tracing::log::info!(target: PROJECT_ID, "[{}] holding off, [{}] is {} and its head is {}s old (thresholds {} blocks / {}s)", outputs[1].config.name, outputs[0].config.name, describe_work(work), head_age, threshold, OPTIMISTIC_ENABLE_MAX_HEAD_AGE_SECS);
        }
        return;
    }
    let Some((head, head_timestamp)) = builder.head(&outputs[1].config.finality).await else {
        return;
    };
    let watermark = head.saturating_sub(OPTIMISTIC_DEPTH);
    let cursor = watermark.saturating_sub(outputs[1].config.receipt_backfill_depth + 1);
    let optimistic = &mut outputs[1];
    optimistic.redis_watermark = watermark;
    optimistic.cursor = cursor;
    optimistic.expected_block_height = cursor;
    optimistic.last_block_height = None;
    optimistic.last_block_hash = None;
    optimistic.head = head;
    optimistic.head_timestamp = head_timestamp;
    optimistic.enabled = true;
    optimistic.overloaded_since = None;
    tracing::log::info!(target: PROJECT_ID, "[{}] activated at head {}: sweeping from {}, emitting above {}", optimistic.config.name, head, cursor, watermark);
}

async fn run(
    mut builder: Builder,
    mut outputs: Vec<Output>,
    mut db: RedisDB,
    mut log_file: File,
    interval: Duration,
    optimistic_enable_threshold: u64,
    block_cache_window: u64,
) {
    debug_assert!(
        outputs.len() <= 2 && (outputs.len() < 2 || outputs[1].config.finality == Finality::None),
        "outputs[0] is the primary stream and outputs[1], when present, is the optimistic one"
    );
    let mut next_stats_at = Instant::now() + STATS_EVERY;
    let mut backlog = false;
    loop {
        // A tick that ran out of budget goes straight on: the interval only paces polling for new
        // blocks, and a backlog has plenty.
        if !backlog {
            tokio::time::sleep(interval).await;
        }
        let now = Instant::now();
        let log_stats = now >= next_stats_at;
        if log_stats {
            next_stats_at = now + STATS_EVERY;
        }

        for output in outputs.iter_mut() {
            if !output.enabled {
                continue;
            }
            if let Some((head, head_timestamp)) = builder.head(&output.config.finality).await {
                output.head = head;
                output.head_timestamp = head_timestamp;
            }
            reanchor_from_redis(output, &mut db, now).await;
        }

        update_optimistic_gate(&builder, &mut outputs, optimistic_enable_threshold, now, log_stats).await;

        backlog = false;
        let enabled = outputs.iter().filter(|o| o.enabled).count();
        builder
            .cache
            .set_window(if enabled > 1 { block_cache_window } else { 0 });

        let keep_until = outputs
            .iter()
            .filter(|o| o.enabled)
            .map(|o| o.cursor)
            .min()
            .unwrap_or(0);
        builder.cache.prune_below(keep_until);

        for i in priority_order(&outputs) {
            if !outputs[i].enabled {
                continue;
            }
            // A backfilling output bypasses the cache entirely and rebuilds every block in order.
            // Alternating cache hits and misses is the one pattern that breaks nearcore's global
            // DELAYED_LOCAL_RECEIPTS_CACHE: a hit skips `build_streamer_message`, so the receipt
            // that block inserts is never inserted, and the later block that consumes it finds
            // nothing and falls into a 1000-block backward scan. Building contiguously keeps the
            // insert/remove pairing self-consistent, exactly as a single-finality node does.
            let use_cache = outputs[i].head.saturating_sub(outputs[i].cursor) <= BACKFILL_GAP;
            backlog |= advance(
                &mut builder,
                &mut outputs[i],
                &mut log_file,
                keep_until,
                use_cache,
                Instant::now() + TICK_WORK_BUDGET,
            )
            .await;
        }

        if log_stats {
            let cursors = outputs
                .iter()
                .filter(|o| o.enabled)
                .map(|o| {
                    format!(
                        "{}=cursor {} head {} ({} left, head {}s old, redis tip {}, skipped {}, queued {})",
                        o.config.name,
                        o.cursor,
                        o.head,
                        remaining_work(o)
                            .map(|w| w.to_string())
                            .unwrap_or_else(|| "-".to_string()),
                        head_age_secs(o),
                        o.redis_tip.height(),
                        o.redis_tip.skipped_writes(),
                        o.queued_writes()
                    )
                })
                .collect::<Vec<_>>()
                .join("  ");
            tracing::log::info!(target: PROJECT_ID, "{}  cache {} blocks / {} bytes", cursors, builder.cache.len(), builder.cache.bytes());
        }
    }
}

/// Walks one output from its cursor up to the head it saw at the start of this tick.
///
/// The cursor only moves past a height that actually produced a block. Empty heights are still
/// stepped over within the sweep, but if the tail of the range is empty the cursor stays put and
/// those heights are re-read next tick. That matters at the tip: `fetch_latest_block` can return a
/// head whose height index is not readable yet, and retiring that height permanently would leave a
/// hole that trips the skipped-block assert on the very next block.
///
/// Once `deadline` passes it stops after the next block it emits and returns `true` if heights up
/// to the head are left, which the next tick picks up where this one stopped. Only ever right after
/// a block: the cursor does not move past empty heights, so stopping among them would make every
/// tick re-walk the same ones without progress, instead of reaching the block after them.
///
/// It also stops, returning `false`, at a block its writer has no room for. Waiting for room here
/// would hold up the other output too, since one task sweeps both; the next tick tries again.
async fn advance(
    builder: &mut Builder,
    output: &mut Output,
    log_file: &mut File,
    keep_until: BlockHeight,
    use_cache: bool,
    deadline: Instant,
) -> bool {
    let mut block_height = output.cursor;
    while block_height <= output.head {
        if output.writer_is_full() && !already_in_redis(output, block_height) {
            return false;
        }
        if let Some((_block_hash, bytes)) = builder
            .get_or_build(block_height, keep_until, use_cache)
            .await
        {
            emit_block(output, log_file, &bytes).await;
            output.cursor = block_height + 1;
            if output.cursor <= output.head && Instant::now() >= deadline {
                return true;
            }
        }
        block_height += 1;
    }
    false
}

async fn emit_block(output: &mut Output, log_file: &mut File, bytes: &[u8]) {
    // Bridges the two copies of `near_primitives` in the dependency graph (2.13.4 from the git
    // fork vs 0.37.4 from crates.io). Each output needs its own instance because
    // `BlockWithTxHashes` is not `Clone` and `process_block` mutates it in place.
    let fastnear_streamer_message: fastnear_primitives::near_indexer_primitives::StreamerMessage =
        serde_json::from_slice(bytes).unwrap();
    let mut block: BlockWithTxHashes = fastnear_streamer_message.into();
    let block_height = block.block.header.height;
    let prev_block_height = block.block.header.prev_height;
    if let Some(prev_block_height) = prev_block_height {
        assert!(
            output.expected_block_height > prev_block_height,
            "[{}] The indexer skipped a block. Expected block height: {}, but got: {}",
            output.config.name,
            output.expected_block_height,
            prev_block_height
        );
    }
    output.expected_block_height = block_height + 1;
    let prev_block_hash = block.block.header.prev_hash;
    if let Some(last_block_hash) = output.last_block_hash {
        if last_block_hash != prev_block_hash {
            let message = format!(
                "[{}] Block hashes don't match at block height: {}. Last block height {:?}, prev block height {:?}. Expected: {}, got: {}",
                output.config.name,
                block_height,
                output.last_block_height,
                prev_block_height,
                last_block_hash,
                prev_block_hash
            );
            if output.config.strict_hash_check {
                tracing::log::error!(target: PROJECT_ID, "{}", message);
                panic!("{}", message);
            } else {
                tracing::log::warn!(target: PROJECT_ID, "{}", message);
            }
        }
    }
    output.last_block_hash = Some(block.block.header.hash);
    let block_timestamp = block.block.header.timestamp;
    let current_time_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let time_diff_ns = current_time_ns.saturating_sub(block_timestamp);
    tracing::log::info!(target: PROJECT_ID, "[{}] Processing block {}\tlatency {:.3} sec", output.config.name, block_height, time_diff_ns as f64 / 1e9f64);
    let receipts_with_missing_tx_hashes =
        process_block(&mut output.tx_cache, &mut block, output.last_block_height);
    output.last_block_height = Some(block_height);

    // nearcore's `build_streamer_message` has a `ProtocolFeature::Spice` early return that yields
    // a block with every shard's `chunk: None` and no outcomes at all (streamer/mod.rs, marked
    // "TODO(spice): Add indexer support for spice"). That block is structurally valid, so it would
    // stream to Redis as a chain with no transactions and nothing to distinguish it from a quiet
    // block. Spice is protocol version 180 and stable is 86, so this cannot fire today - it arms
    // the day we rebase onto a nearcore that stabilizes it. Halt rather than poison the streams.
    // The node tracks all shards (asserted by `IndexerConfig::load_near_config`), so any included
    // chunk is fetched, and `chunks_included > 0` with no chunks at all is otherwise impossible.
    if block.block.header.chunks_included > 0 && block.shards.iter().all(|s| s.chunk.is_none()) {
        panic!(
            "[{}] Block {} reports {} included chunks but carries none. \
             This is what nearcore emits once ProtocolFeature::Spice is active; the indexer does \
             not support it yet and would stream empty blocks. Refusing to write.",
            output.config.name, block_height, block.block.header.chunks_included
        );
    }

    let past_watermark = output.redis_watermark < block_height;

    if !receipts_with_missing_tx_hashes.is_empty() {
        let hashes_str = receipts_with_missing_tx_hashes
            .iter()
            .map(|h| h.receipt_id.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        tracing::log::warn!(target: PROJECT_ID, "[{}] Block {} is missing some tx hashes for receipts: [{}]", output.config.name, block_height, hashes_str);
        if past_watermark
            && receipts_with_missing_tx_hashes.iter().any(|r| {
                !output
                    .config
                    .missing_receipts_whitelist
                    .contains(&r.receipt_id)
            })
        {
            tracing::log::error!(target: PROJECT_ID, "[{}] Block {} is missing some tx hashes for receipts: [{:?}]", output.config.name, block_height, receipts_with_missing_tx_hashes);
            if output.config.fatal_on_missing_tx_hashes {
                panic!(
                    "[{}] Block {} is missing some tx hashes for receipts: [{}]",
                    output.config.name, block_height, hashes_str
                );
            }
            // `tx_hash: None` is a representable value and the whitelist already emits blocks
            // carrying it, so degrade rather than take the final stream down with us.
        }
    }

    // Nothing to write: warm-up below the watermark, a block another writer already added, or an
    // output that neither streams nor logs. Uploading costs far more than building, so skipping
    // the already-added ones is what lets a lagging output catch up behind other writers.
    let already_added = already_in_redis(output, block_height);
    if !past_watermark
        || already_added
        || (!output.config.stream_to_redis && !output.config.log_blocks)
    {
        if past_watermark && already_added {
            output.redis_tip.count_skipped_write();
        }
        output.health.record(block_height, block_timestamp);
        return;
    }

    let serialized_block = serde_json::to_string(&block).unwrap();
    let block_size = serialized_block.len();
    let block_local_hash = hash(serialized_block.as_bytes());
    let block_hash = block.block.header.hash;
    if output.config.log_blocks {
        writeln!(
            log_file,
            "{:?},{},{},{},{}",
            output.config.finality, block_height, block_hash, block_local_hash, block_size
        )
        .expect("Failed to write to log file");
    }

    let Some(writer) = &output.writer else {
        // Not streaming to Redis: the block is done once logged.
        output.health.record(block_height, block_timestamp);
        return;
    };
    // Never actually waits: `advance` does not get here without room in the queue, and nothing
    // else fills it. The writer only stops by panicking, which aborts the process, so a closed
    // channel cannot be observed here in practice.
    writer
        .send(WriteRequest {
            block_height,
            block_timestamp_ns: block_timestamp,
            serialized_block,
        })
        .await
        .expect("The Redis writer stopped");
}

/// A serialized block on its way to Redis.
pub struct WriteRequest {
    pub block_height: BlockHeight,
    pub block_timestamp_ns: u64,
    pub serialized_block: String,
}

/// What a writer needs to know about the stream it writes.
struct WriterConfig {
    name: &'static str,
    blocks_key: String,
    max_num_blocks: Option<usize>,
    /// See `OutputConfig::fatal_on_redis_failure`.
    fatal_on_redis_failure: bool,
    initial_retry_delay: Duration,
}

/// Where a writer sends blocks; a trait so tests can script what Redis answers.
trait StreamSink {
    async fn xadd(
        &mut self,
        key: &str,
        id: &str,
        data: &[(String, String)],
        max_len: Option<usize>,
    ) -> redis::RedisResult<String>;
    async fn reconnect(&mut self) -> redis::RedisResult<()>;
    /// Id of the stream's top entry, `None` if the stream is empty.
    async fn top_id(&mut self, key: &str) -> redis::RedisResult<Option<String>>;
}

impl StreamSink for RedisDB {
    async fn xadd(
        &mut self,
        key: &str,
        id: &str,
        data: &[(String, String)],
        max_len: Option<usize>,
    ) -> redis::RedisResult<String> {
        RedisDB::xadd(self, key, id, data, max_len).await
    }

    async fn reconnect(&mut self) -> redis::RedisResult<()> {
        RedisDB::reconnect(self).await
    }

    async fn top_id(&mut self, key: &str) -> redis::RedisResult<Option<String>> {
        self.last_id_only(key).await
    }
}

/// Writes one output's blocks to Redis in the order the sweep produced them, off the sweep's path,
/// so the sweep builds the next blocks while this uploads, and the two streams' uploads overlap.
///
/// Strictly one write in flight. Pipelining would let block h+1 land while h failed, and h's retry
/// would then be rejected as a duplicate: a silent gap in a stream that must not have one. Writing
/// in order and retrying each block until it is in keeps the stream a contiguous prefix of what the
/// sweep produced, exactly as writing inline did.
///
/// A duplicate with more blocks waiting means other writers are ahead and the queue is probably
/// full of duplicates too. Uploading each just to have it refused can take longer than the chain
/// takes to make the next one, and then the queue never drains. So this looks up the stream's top
/// once and drops every block at or below it. With nothing waiting it doesn't look: the next block
/// is a fair race, and asking first would add a round trip to the ones this writer wins.
async fn run_writer<S: StreamSink>(
    mut sink: S,
    config: WriterConfig,
    health: Arc<StreamHealth>,
    tip: Arc<StreamTip>,
    mut requests: tokio::sync::mpsc::Receiver<WriteRequest>,
) {
    while let Some(request) = requests.recv().await {
        let (block_height, block_timestamp_ns) = (request.block_height, request.block_timestamp_ns);
        if block_height <= tip.height() {
            tip.count_skipped_write();
            health.record(block_height, block_timestamp_ns);
            continue;
        }
        let outcome = write_block(&mut sink, &config, request).await;
        if outcome == WriteOutcome::GaveUp {
            continue;
        }
        tip.raise(block_height);
        health.record(block_height, block_timestamp_ns);
        if outcome == WriteOutcome::Duplicate && !requests.is_empty() {
            match sink.top_id(&config.blocks_key).await {
                Ok(Some(id)) => tip.raise(stream_id_height(&id)),
                Ok(None) => {}
                // Only costs uploading the next block, which has its own retries and reconnects.
                Err(err) => {
                    tracing::log::warn!(target: PROJECT_ID, "[{}] Failed to read the Redis tip: {}", config.name, err);
                }
            }
        }
    }
}

/// How writing a block ended.
#[derive(Debug, PartialEq, Eq)]
enum WriteOutcome {
    Added,
    /// Another writer already put it there.
    Duplicate,
    /// Out of retries on a stream that tolerates gaps, so the block is not in Redis.
    GaveUp,
}

fn is_duplicate_id(err: &redis::RedisError) -> bool {
    err.kind() == redis::ErrorKind::ResponseError
        && err
            .to_string()
            .contains("The ID specified in XADD is equal or smaller than the target stream top item")
}

/// Writes one block, retrying until Redis has it. Running out of retries is fatal for a stream that
/// must not have gaps, and skips the block otherwise.
async fn write_block<S: StreamSink>(
    sink: &mut S,
    config: &WriterConfig,
    request: WriteRequest,
) -> WriteOutcome {
    let id = format!("{}-0", request.block_height);
    let data = vec![(BLOCK_KEY.to_string(), request.serialized_block)];
    let mut delay = config.initial_retry_delay;
    for _ in 0..MAX_RETRIES {
        match sink
            .xadd(&config.blocks_key, &id, &data, config.max_num_blocks)
            .await
        {
            Ok(res) => {
                let current_time_ns = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos() as u64;
                let latency_ns = current_time_ns.saturating_sub(request.block_timestamp_ns);
                tracing::log::info!(target: PROJECT_ID, "[{}] Added {}\tlatency {:.3} sec", config.name, res, latency_ns as f64 / 1e9f64);
                return WriteOutcome::Added;
            }
            Err(err) if is_duplicate_id(&err) => {
                tracing::log::warn!(target: PROJECT_ID, "[{}] Duplicate ID {}: {}", config.name, id, err);
                return WriteOutcome::Duplicate;
            }
            Err(err) => {
                tracing::log::error!(target: PROJECT_ID, "[{}] Error: {}", config.name, err);
                tokio::time::sleep(delay).await;
                let _ = sink.reconnect().await;
                delay *= 2;
            }
        }
    }
    let message = format!(
        "[{}] Failed to write block {} to redis after {} attempts",
        config.name, request.block_height, MAX_RETRIES
    );
    if config.fatal_on_redis_failure {
        panic!("{}. Don't want to skip the block", message);
    }
    // The optimistic stream tolerates gaps by construction, so don't take the final stream down
    // with it.
    tracing::log::error!(target: PROJECT_ID, "{}. Skipping the block", message);
    WriteOutcome::GaveUp
}

fn process_block(
    tx_cache: &mut TxCache,
    block: &mut BlockWithTxHashes,
    last_block_height: Option<BlockHeight>,
) -> Vec<ReceiptView> {
    let mut receipts_with_missing_tx_hashes = vec![];
    let mut receipt_hashes_to_remove = vec![];
    // Extract all tx_hashes first
    for shard in &block.shards {
        if let Some(chunk) = &shard.chunk {
            for txwo in &chunk.transactions {
                let tx_hash = txwo.transaction.id();
                for receipt_id in &txwo.outcome.execution_outcome.outcome.receipt_ids {
                    tx_cache.store_receipt_to_tx(receipt_id, &tx_hash);
                }
            }
        }
    }
    // Finding all matching tx_hashes
    for shard in &mut block.shards {
        for reo in &mut shard.receipt_execution_outcomes {
            reo.tx_hash = tx_cache.peek_receipt_to_tx(&reo.receipt.receipt_id);
            receipt_hashes_to_remove.push(reo.receipt.receipt_id);
            if let Some(tx_hash) = reo.tx_hash {
                for receipt_id in &reo.execution_outcome.outcome.receipt_ids {
                    tx_cache.store_receipt_to_tx(receipt_id, &tx_hash);
                }
            } else {
                receipts_with_missing_tx_hashes.push(reo.receipt.clone());
            }
        }
    }

    let block_height = block.block.header.height;
    tx_cache.set_receipt_hashes_to_remove(block_height, receipt_hashes_to_remove);
    if let Some(last_block_height) = last_block_height {
        let diff = block_height.saturating_sub(last_block_height);
        for i in 0..=diff.min(RECEIPT_HASH_CLEANUP_BLOCKS) {
            tx_cache.clean_receipt_hashes_to_remove(
                last_block_height.saturating_sub(RECEIPT_HASH_CLEANUP_BLOCKS - i),
            );
        }
    }

    receipts_with_missing_tx_hashes
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block_hash(n: u8) -> BlockHash {
        BlockHash::hash_bytes(&[n])
    }

    fn bytes(len: usize) -> Arc<Vec<u8>> {
        Arc::new(vec![0u8; len])
    }

    fn output(
        name: &'static str,
        finality: Finality,
        cursor: BlockHeight,
        head: BlockHeight,
    ) -> Output {
        let mut o = Output::new(
            OutputConfig {
                name,
                blocks_key: name.to_string(),
                finality,
                max_num_blocks: None,
                stream_to_redis: false,
                log_blocks: false,
                strict_hash_check: true,
                fatal_on_redis_failure: true,
                fatal_on_missing_tx_hashes: true,
                receipt_backfill_depth: RECEIPT_BACKFILL_DEPTH,
                missing_receipts_whitelist: Arc::new(HashSet::new()),
            },
            cursor,
            0,
        );
        o.head = head;
        o
    }

    #[test]
    fn stream_health_follows_the_age_of_the_last_block() {
        const SEC: u64 = 1_000_000_000;
        let now = 1_000 * SEC;
        let limit = Duration::from_secs(5);

        // Nothing processed yet: warm-up, or an optimistic output that is held off or shed.
        assert!(!stream_is_healthy(now, 0, limit));

        assert!(stream_is_healthy(now, now - SEC, limit));
        assert!(stream_is_healthy(now, now - 5 * SEC + 1, limit));
        // The limit itself is already too old: healthy means strictly below it.
        assert!(!stream_is_healthy(now, now - 5 * SEC, limit));
        assert!(!stream_is_healthy(now, now - 60 * SEC, limit));

        // A block stamped ahead of the local clock reads as zero latency, as in the log line.
        assert!(stream_is_healthy(now, now + SEC, limit));
    }

    #[actix_web::test]
    async fn indexer_health_endpoint_turns_503_when_any_stream_is_stale() {
        fn now_ns() -> u64 {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
        }
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let final_health = Arc::new(StreamHealth::default());
        let optimistic_health = Arc::new(StreamHealth::default());
        let server = start_health_server(
            port,
            vec![
                HealthCheck {
                    name: "final",
                    max_latency: Duration::from_secs(15),
                    health: Arc::clone(&final_health),
                },
                HealthCheck {
                    name: "optimistic",
                    max_latency: Duration::from_secs(5),
                    health: Arc::clone(&optimistic_health),
                },
            ],
        );
        let handle = server.handle();
        actix::spawn(async move {
            let _ = server.await;
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://127.0.0.1:{}/indexer-health", port);

        // Nothing processed yet.
        let response = client.get(&url).send().await.unwrap();
        assert_eq!(response.status(), 503);
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["healthy"], false);
        assert!(body["streams"][0]["block_height"].is_null());

        // Only the final stream is live: the optimistic one is still held off.
        final_health
            .last_block_timestamp_ns
            .store(now_ns(), Ordering::Relaxed);
        final_health.last_block_height.store(42, Ordering::Relaxed);
        assert_eq!(client.get(&url).send().await.unwrap().status(), 503);

        optimistic_health
            .last_block_timestamp_ns
            .store(now_ns(), Ordering::Relaxed);
        optimistic_health
            .last_block_height
            .store(44, Ordering::Relaxed);
        let response = client.get(&url).send().await.unwrap();
        assert_eq!(response.status(), 200);
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["healthy"], true);
        assert_eq!(body["streams"][0]["name"], "final");
        assert_eq!(body["streams"][0]["block_height"], 42);
        assert_eq!(body["streams"][1]["block_height"], 44);
        assert_eq!(client.head(&url).send().await.unwrap().status(), 200);

        // The sweep shares this thread's runtime, so block it outright and probe from another
        // thread: the endpoint must still answer, or a stuck sweep would time probes out instead
        // of reporting 503.
        let probe = std::thread::spawn(move || {
            use std::io::Read;
            let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream
                .write_all(b"GET /indexer-health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            response
        });
        assert!(probe.join().unwrap().starts_with("HTTP/1.1 200"));

        // 10s old is fine for final but past the optimistic limit.
        let ten_secs_ago = now_ns() - 10_000_000_000;
        final_health
            .last_block_timestamp_ns
            .store(ten_secs_ago, Ordering::Relaxed);
        assert_eq!(client.get(&url).send().await.unwrap().status(), 200);
        optimistic_health
            .last_block_timestamp_ns
            .store(ten_secs_ago, Ordering::Relaxed);
        let response = client.get(&url).send().await.unwrap();
        assert_eq!(response.status(), 503);
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["streams"][0]["healthy"], true);
        assert_eq!(body["streams"][1]["healthy"], false);

        handle.stop(false).await;
    }

    #[test]
    fn cache_admits_within_the_window_only() {
        let mut cache = BlockCache::new(64, usize::MAX);
        cache.admit(1000, block_hash(1), &bytes(10), 1000);
        cache.admit(1064, block_hash(2), &bytes(10), 1000);
        // One past the window.
        cache.admit(1065, block_hash(3), &bytes(10), 1000);
        assert_eq!(cache.len(), 2);
        assert!(cache.get(&block_hash(3)).is_none());
        assert_eq!(cache.bytes(), 20);
    }

    #[test]
    fn cache_is_inert_with_a_zero_window() {
        let mut cache = BlockCache::new(0, usize::MAX);
        cache.admit(1000, block_hash(1), &bytes(10), 1000);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.bytes(), 0);
    }

    #[test]
    fn cache_stops_admitting_at_the_byte_backstop() {
        let mut cache = BlockCache::new(64, 100);
        cache.admit(1000, block_hash(1), &bytes(99), 1000);
        assert_eq!(cache.len(), 1);
        // Already at/over the cap, so nothing more is taken.
        cache.admit(1001, block_hash(2), &bytes(10), 1000);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.bytes(), 99);
    }

    #[test]
    fn prune_keeps_the_boundary_height() {
        let mut cache = BlockCache::new(64, usize::MAX);
        cache.admit(1000, block_hash(1), &bytes(10), 1000);
        cache.admit(1001, block_hash(2), &bytes(10), 1000);
        cache.admit(1002, block_hash(3), &bytes(10), 1000);
        cache.prune_below(1001);
        assert!(cache.get(&block_hash(1)).is_none());
        assert!(cache.get(&block_hash(2)).is_some());
        assert!(cache.get(&block_hash(3)).is_some());
        assert_eq!(cache.bytes(), 20);
    }

    /// A reorg leaves two hashes at one height. Both must be reachable while the height is live,
    /// and both must go when it is pruned - a one-to-one height index would leak the orphan.
    #[test]
    fn reorged_height_keeps_both_blocks_and_leaks_neither() {
        let mut cache = BlockCache::new(64, usize::MAX);
        let orphan = block_hash(1);
        let canonical = block_hash(2);
        cache.admit(1000, orphan, &bytes(10), 1000);
        cache.admit(1000, canonical, &bytes(10), 1000);
        assert_eq!(cache.len(), 2);
        assert!(cache.get(&orphan).is_some());
        assert!(cache.get(&canonical).is_some());

        cache.prune_below(1001);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.bytes(), 0);
    }

    #[test]
    fn admitting_the_same_block_twice_does_not_double_count() {
        let mut cache = BlockCache::new(64, usize::MAX);
        cache.admit(1000, block_hash(1), &bytes(10), 1000);
        cache.admit(1000, block_hash(1), &bytes(10), 1000);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.bytes(), 10);
        cache.prune_below(1001);
        assert_eq!(cache.bytes(), 0);
    }

    #[test]
    fn closing_the_window_drops_everything() {
        let mut cache = BlockCache::new(64, usize::MAX);
        cache.admit(1000, block_hash(1), &bytes(10), 1000);
        cache.set_window(0);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.bytes(), 0);
        cache.admit(1000, block_hash(1), &bytes(10), 1000);
        assert_eq!(cache.len(), 0);
    }

    /// Regression, both directions. The cursor sits one past the last block emitted, so being
    /// level with the head means `cursor == head + 1`. Measuring against `head` reported that
    /// normal steady state as underflow; measuring with saturating arithmetic reported a node
    /// that had not reached our cursor as zero work. Both mis-read the gate.
    #[test]
    fn remaining_work_separates_caught_up_from_behind() {
        let mut primary = output("final", Finality::Final, 1000, 1000);

        // Level with the head: nothing left to do.
        primary.head = 999;
        assert_eq!(remaining_work(&primary), Some(0));
        assert!(should_activate_optimistic(remaining_work(&primary), 0, 200));

        // One block to sweep.
        primary.head = 1000;
        assert_eq!(remaining_work(&primary), Some(1));

        // Node has not reached what we already streamed: catching up, not caught up.
        primary.head = 800;
        assert_eq!(remaining_work(&primary), None);
        assert!(!should_activate_optimistic(
            remaining_work(&primary),
            0,
            200
        ));
        assert!(optimistic_is_crowding_primary(
            remaining_work(&primary),
            200
        ));
    }

    /// A stale head means the node is still syncing, however little the cursor has left to do.
    #[test]
    fn a_stale_head_blocks_activation() {
        let work = Some(0);
        assert!(should_activate_optimistic(work, 5, 200));
        assert!(!should_activate_optimistic(
            work,
            OPTIMISTIC_ENABLE_MAX_HEAD_AGE_SECS + 1,
            200
        ));
    }

    #[test]
    fn optimistic_gate_has_hysteresis() {
        let threshold = 200;
        // Between the enable and shed thresholds: neither starts nor counts towards stopping.
        assert!(!should_activate_optimistic(Some(500), 0, threshold));
        assert!(!optimistic_is_crowding_primary(Some(500), threshold));
        // Past the shed threshold (4x).
        assert!(optimistic_is_crowding_primary(Some(801), threshold));
        // At the enable threshold exactly.
        assert!(should_activate_optimistic(Some(200), 0, threshold));
        assert!(!should_activate_optimistic(Some(201), 0, threshold));
    }

    #[test]
    fn live_outputs_sweep_before_backfilling_ones() {
        // Steady state: both caught up, so the latency-sensitive optimistic stream leads.
        let outputs = vec![
            output("final", Finality::Final, 1000, 1000),
            output("optimistic", Finality::None, 1002, 1002),
        ];
        assert_eq!(priority_order(&outputs), vec![1, 0]);

        // Just activated: the optimistic backfill must not sit in front of a live final block.
        let outputs = vec![
            output("final", Finality::Final, 1000, 1001),
            output("optimistic", Finality::None, 740, 1001),
        ];
        assert_eq!(priority_order(&outputs), vec![0, 1]);
    }

    /// A fresh directory standing in for `<home>/data`, unique per test so they can run in parallel.
    fn scratch_hot_store(name: &str) -> PathBuf {
        let path = env::temp_dir().join(format!("redis-node-{}-{}", std::process::id(), name));
        let _ = std::fs::remove_dir_all(&path);
        create_dir_all(path.join("nested")).unwrap();
        std::fs::write(path.join("nested").join("000001.sst"), b"data").unwrap();
        path
    }

    #[test]
    fn data_reset_marker_deletes_only_a_non_archival_store() {
        let hot_store = scratch_hot_store("data-reset");
        let marker = hot_store.join(EPOCH_SYNC_DATA_RESET_MARKER);

        // No marker: an ordinary start leaves the store alone, archival or not.
        assert!(!apply_pending_data_reset(&hot_store, false));
        assert!(!apply_pending_data_reset(&hot_store, true));
        assert!(hot_store.join("nested").join("000001.sst").exists());

        // The writer puts the marker exactly where the startup check looks for it.
        write_data_reset_marker(&hot_store);
        assert!(marker.exists());

        // Archival nodes keep everything, marker included, as `neard` does.
        assert!(!apply_pending_data_reset(&hot_store, true));
        assert!(marker.exists());
        assert!(hot_store.join("nested").join("000001.sst").exists());

        assert!(apply_pending_data_reset(&hot_store, false));
        assert!(!hot_store.exists());
    }

    #[actix_web::test]
    async fn data_reset_request_writes_the_marker_before_restarting() {
        let hot_store = scratch_hot_store("watch-reset");
        let marker = hot_store.join(EPOCH_SYNC_DATA_RESET_MARKER);
        let (shutdown_tx, shutdown_rx) = tokio::sync::broadcast::channel(16);
        shutdown_tx.send(ShutdownReason::EpochSyncDataReset).unwrap();

        // `Some(true)`: restart was called, and the marker was already durable at that point.
        let marker_seen_at_restart = std::cell::Cell::new(None);
        watch_node_shutdown(shutdown_rx, hot_store.clone(), || {
            marker_seen_at_restart.set(Some(marker.exists()))
        })
        .await;
        assert_eq!(marker_seen_at_restart.get(), Some(true));

        // The restarted process then deletes the store before the node opens it.
        assert!(apply_pending_data_reset(&hot_store, false));
        assert!(!hot_store.exists());
    }

    #[actix_web::test]
    async fn closed_shutdown_channel_never_restarts() {
        let hot_store = scratch_hot_store("watch-closed");
        let (shutdown_tx, shutdown_rx) = tokio::sync::broadcast::channel(16);
        drop(shutdown_tx);

        let restarted = std::cell::Cell::new(false);
        watch_node_shutdown(shutdown_rx, hot_store.clone(), || restarted.set(true)).await;
        assert!(!restarted.get());
        assert!(!hot_store.join(EPOCH_SYNC_DATA_RESET_MARKER).exists());
        std::fs::remove_dir_all(&hot_store).unwrap();
    }

    #[test]
    fn stream_ids_parse_to_their_block_height() {
        assert_eq!(stream_id_height("228210548-0"), 228210548);
    }

    #[test]
    fn parked_final_output_follows_the_redis_tip() {
        // Anchored at startup on Redis tip 1249 (cursor = 1249 + 1 - 250), with the node re-syncing
        // far below it.
        let parked = || {
            let mut o = output("final", Finality::Final, 1000, 500);
            o.redis_watermark = 1249;
            o
        };
        assert_eq!(remaining_work(&parked()), None);

        // Other writers moved Redis on: anchor where a restart would, right now.
        assert_eq!(reanchor_target(&parked(), 5000), Some((4751, 5000)));

        // Never backwards, and not for a tip it already accounts for.
        assert_eq!(reanchor_target(&parked(), 1249), None);
        assert_eq!(reanchor_target(&parked(), 1000), None);

        // Once the node reaches the cursor the output makes progress on its own. `head + 1 ==
        // cursor` is the caught-up state, not a parked one.
        let mut reached = parked();
        reached.head = 999;
        assert_eq!(reanchor_target(&reached, 5000), None);

        // Anything already processed pins the anchor: its tx cache and hash chain depend on it.
        let mut started = parked();
        started.last_block_height = Some(1001);
        assert_eq!(reanchor_target(&started, 5000), None);

        // A chain-head stream anchors on the head, not on Redis.
        let mut optimistic = output("final", Finality::None, 1000, 500);
        optimistic.redis_watermark = 1249;
        assert_eq!(reanchor_target(&optimistic, 5000), None);
    }

    #[test]
    fn only_blocks_at_or_below_the_redis_tip_are_skipped() {
        let mut o = output("final", Finality::Final, 1000, 2000);
        o.redis_tip.raise(1500);
        // A dry run never skips: its log must stay complete.
        assert!(!already_in_redis(&o, 1200));

        o.config.stream_to_redis = true;
        assert!(already_in_redis(&o, 1200));
        assert!(already_in_redis(&o, 1500));
        assert!(!already_in_redis(&o, 1501));

        // The stream's top never goes down, so neither does what we know of it.
        o.redis_tip.raise(1400);
        assert!(already_in_redis(&o, 1500));

        // An unknown tip skips nothing.
        o.redis_tip = Arc::default();
        assert!(!already_in_redis(&o, 1200));
    }

    #[test]
    fn a_full_write_queue_is_seen_before_a_block_is_built_for_it() {
        let mut o = output("final", Finality::Final, 1000, 2000);
        // A dry run has no queue to fill.
        assert!(!o.writer_is_full());

        let (writer, mut requests) = tokio::sync::mpsc::channel(2);
        o.writer = Some(writer.clone());
        assert!(!o.writer_is_full());
        writer.try_send(write_request(1000)).unwrap();
        assert!(!o.writer_is_full());
        writer.try_send(write_request(1001)).unwrap();
        assert!(o.writer_is_full());
        assert_eq!(o.queued_writes(), 2);

        requests.try_recv().unwrap();
        assert!(!o.writer_is_full());
    }

    #[test]
    fn optimistic_is_shed_after_five_seconds_of_overload() {
        let start = Instant::now();
        assert!(!shed_due(None, start));
        assert!(!shed_due(Some(start), start));
        assert!(!shed_due(Some(start), start + Duration::from_millis(4_999)));
        assert!(shed_due(Some(start), start + OPTIMISTIC_SHED_AFTER));
        assert!(shed_due(Some(start), start + Duration::from_secs(60)));
    }

    #[test]
    fn stream_health_never_moves_backwards() {
        let health = StreamHealth::default();
        health.record(100, 1_000);
        // An earlier block finishing its write after a later one was recorded.
        health.record(90, 900);
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), 100);
        assert_eq!(health.last_block_timestamp_ns.load(Ordering::Relaxed), 1_000);
        health.record(101, 1_100);
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), 101);
        assert_eq!(health.last_block_timestamp_ns.load(Ordering::Relaxed), 1_100);
    }

    /// Redis as a script: each XADD gets the next scripted answer. Once the script runs out it acts
    /// like a stream whose top is at `top`, refusing blocks at or below it.
    #[derive(Default)]
    struct ScriptedSink {
        answers: std::collections::VecDeque<redis::RedisResult<String>>,
        attempted_ids: Vec<String>,
        reconnects: usize,
        top: BlockHeight,
        /// How far other writers advance the stream each time this one finishes an XADD.
        others_advance_by: u64,
        top_reads: usize,
        top_read_fails: bool,
    }

    impl StreamSink for &mut ScriptedSink {
        async fn xadd(
            &mut self,
            _key: &str,
            id: &str,
            _data: &[(String, String)],
            _max_len: Option<usize>,
        ) -> redis::RedisResult<String> {
            self.attempted_ids.push(id.to_string());
            let answer = self.answers.pop_front().unwrap_or_else(|| {
                let block_height = stream_id_height(id);
                if block_height <= self.top {
                    return Err(duplicate_id_error());
                }
                self.top = block_height;
                Ok(id.to_string())
            });
            self.top += self.others_advance_by;
            answer
        }

        async fn reconnect(&mut self) -> redis::RedisResult<()> {
            self.reconnects += 1;
            Ok(())
        }

        async fn top_id(&mut self, _key: &str) -> redis::RedisResult<Option<String>> {
            self.top_reads += 1;
            if self.top_read_fails {
                return Err(connection_error());
            }
            Ok((self.top > 0).then(|| format!("{}-0", self.top)))
        }
    }

    fn duplicate_id_error() -> redis::RedisError {
        redis::RedisError::from((
            redis::ErrorKind::ResponseError,
            "An error was signalled by the server",
            "The ID specified in XADD is equal or smaller than the target stream top item"
                .to_string(),
        ))
    }

    fn connection_error() -> redis::RedisError {
        redis::RedisError::from(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "connection reset",
        ))
    }

    fn writer_config(fatal_on_redis_failure: bool) -> WriterConfig {
        WriterConfig {
            name: "test",
            blocks_key: "test".to_string(),
            max_num_blocks: None,
            fatal_on_redis_failure,
            initial_retry_delay: Duration::from_micros(1),
        }
    }

    fn write_request(block_height: BlockHeight) -> WriteRequest {
        WriteRequest {
            block_height,
            block_timestamp_ns: block_height * 1_000,
            serialized_block: format!("{{\"height\":{}}}", block_height),
        }
    }

    /// Feeds `heights` through a writer, then closes the queue and waits for it to drain.
    async fn run_scripted_writer(
        sink: &mut ScriptedSink,
        fatal_on_redis_failure: bool,
        heights: &[BlockHeight],
    ) -> Arc<StreamHealth> {
        run_scripted_writer_with_tip(sink, fatal_on_redis_failure, heights, Arc::default()).await
    }

    async fn run_scripted_writer_with_tip(
        sink: &mut ScriptedSink,
        fatal_on_redis_failure: bool,
        heights: &[BlockHeight],
        tip: Arc<StreamTip>,
    ) -> Arc<StreamHealth> {
        let health = Arc::new(StreamHealth::default());
        let (writer, requests) = tokio::sync::mpsc::channel(WRITE_QUEUE_DEPTH);
        for &height in heights {
            writer.send(write_request(height)).await.unwrap();
        }
        drop(writer);
        run_writer(
            sink,
            writer_config(fatal_on_redis_failure),
            Arc::clone(&health),
            tip,
            requests,
        )
        .await;
        health
    }

    #[test]
    fn duplicate_id_errors_are_recognised() {
        assert!(is_duplicate_id(&duplicate_id_error()));
        assert!(!is_duplicate_id(&connection_error()));
    }

    #[actix_web::test]
    async fn writer_writes_in_order_and_counts_duplicates_as_written() {
        let mut sink = ScriptedSink::default();
        sink.answers = [Ok("10-0".to_string()), Err(duplicate_id_error())].into();
        let health = run_scripted_writer(&mut sink, true, &[10, 11, 12]).await;
        assert_eq!(sink.attempted_ids, vec!["10-0", "11-0", "12-0"]);
        assert_eq!(sink.reconnects, 0);
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), 12);
        assert_eq!(health.last_block_timestamp_ns.load(Ordering::Relaxed), 12_000);
    }

    /// The stall this exists for: a full queue of blocks other writers already added, on a
    /// connection where uploading each takes longer than the chain takes to make the next.
    #[actix_web::test]
    async fn writer_drops_a_queue_of_duplicates_after_the_first() {
        let heights: Vec<BlockHeight> = (100..100 + WRITE_QUEUE_DEPTH as u64).collect();
        let last = *heights.last().unwrap();
        let tip = Arc::<StreamTip>::default();
        let mut sink = ScriptedSink { top: last + 20, ..Default::default() };
        let health = run_scripted_writer_with_tip(&mut sink, true, &heights, Arc::clone(&tip)).await;

        assert_eq!(sink.attempted_ids, vec!["100-0"]);
        assert_eq!(sink.top_reads, 1);
        assert_eq!(tip.skipped_writes(), heights.len() as u64 - 1);
        // Dropped blocks are in Redis, so they count as healthy.
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), last);
        // The sweep learns it too, so it doesn't even serialize what is left of the backlog.
        assert_eq!(tip.height(), last + 20);
    }

    #[actix_web::test]
    async fn writer_never_drops_a_block_above_the_redis_tip() {
        let tip = Arc::<StreamTip>::default();
        let mut sink = ScriptedSink { top: 12, ..Default::default() };
        let health =
            run_scripted_writer_with_tip(&mut sink, true, &[10, 11, 12, 13, 14], Arc::clone(&tip)).await;
        // 11 and 12 are dropped; 13 and 14 are only ours, so both are written.
        assert_eq!(sink.attempted_ids, vec!["10-0", "13-0", "14-0"]);
        assert_eq!(sink.top, 14);
        assert_eq!(tip.skipped_writes(), 2);
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), 14);
    }

    #[actix_web::test]
    async fn writer_keeps_up_with_writers_that_stay_ahead() {
        // Others add 3 blocks during each of our uploads, so uploading every block would fall
        // further behind with each one.
        let heights: Vec<BlockHeight> = (101..=130).collect();
        let mut sink = ScriptedSink { top: 101, others_advance_by: 3, ..Default::default() };
        let health = run_scripted_writer(&mut sink, true, &heights).await;
        assert!(
            sink.attempted_ids.len() <= heights.len() / 3,
            "uploaded {:?}",
            sink.attempted_ids
        );
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), 130);
    }

    #[actix_web::test]
    async fn writer_does_not_look_up_the_tip_while_live_or_winning() {
        // Winning every block.
        let mut sink = ScriptedSink::default();
        run_scripted_writer(&mut sink, true, &[10, 11, 12]).await;
        assert_eq!(sink.top_reads, 0);

        // Losing, but with nothing waiting behind the duplicate.
        let mut sink = ScriptedSink { top: 10, ..Default::default() };
        run_scripted_writer(&mut sink, true, &[10]).await;
        assert_eq!(sink.attempted_ids, vec!["10-0"]);
        assert_eq!(sink.top_reads, 0);
    }

    #[actix_web::test]
    async fn writer_uploads_as_before_when_the_tip_cannot_be_read() {
        let mut sink = ScriptedSink { top: 11, top_read_fails: true, ..Default::default() };
        let health = run_scripted_writer(&mut sink, true, &[10, 11, 12]).await;
        assert_eq!(sink.attempted_ids, vec!["10-0", "11-0", "12-0"]);
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), 12);
    }

    #[actix_web::test]
    async fn writer_retries_a_block_until_it_is_in() {
        let mut sink = ScriptedSink::default();
        sink.answers = [Err(connection_error()), Err(connection_error())].into();
        let health = run_scripted_writer(&mut sink, true, &[10, 11]).await;
        // Block 11 is never sent before block 10 is in.
        assert_eq!(sink.attempted_ids, vec!["10-0", "10-0", "10-0", "11-0"]);
        assert_eq!(sink.reconnects, 2);
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), 11);
    }

    #[actix_web::test]
    async fn optimistic_writer_skips_a_block_it_cannot_write() {
        let mut sink = ScriptedSink::default();
        sink.answers = (0..MAX_RETRIES).map(|_| Err(connection_error())).collect();
        let health = run_scripted_writer(&mut sink, false, &[10]).await;
        assert_eq!(sink.attempted_ids.len(), MAX_RETRIES);
        // Not in Redis, so not healthy on its account.
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), 0);

        // The next block still goes out.
        let health = run_scripted_writer(&mut sink, false, &[11]).await;
        assert_eq!(sink.attempted_ids.last().unwrap(), "11-0");
        assert_eq!(health.last_block_height.load(Ordering::Relaxed), 11);
    }

    #[actix_web::test]
    #[should_panic(expected = "Don't want to skip the block")]
    async fn final_writer_halts_rather_than_skip_a_block() {
        let mut sink = ScriptedSink::default();
        sink.answers = (0..MAX_RETRIES).map(|_| Err(connection_error())).collect();
        run_scripted_writer(&mut sink, true, &[10, 11]).await;
    }
}
