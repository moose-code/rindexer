//! Envio HyperSync backed implementation of [`ChainProvider`].
//!
//! HyperSync serves log queries orders of magnitude faster than `eth_getLogs`, but it is
//! not a JSON-RPC node: it cannot serve `eth_call`, receipts or traces, and its archive
//! height can lag slightly behind the chain head. [`HypersyncProvider`] therefore wraps
//! the network's [`JsonRpcCachedProvider`] and only routes historical log fetches to
//! HyperSync — every other request, and any log request past the archive height,
//! delegates to the RPC provider.

use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use alloy::network::{AnyRpcBlock, AnyTransactionReceipt};
use alloy::primitives::{Address, Bytes, FixedBytes, TxHash, B256, U256, U64};
use alloy::rpc::types::trace::parity::LocalizedTransactionTrace;
use alloy::rpc::types::Log;
use alloy_chains::Chain;
use async_trait::async_trait;
use hypersync_client::arrow_reader::{BlockReader, LogReader, ReadError};
use hypersync_client::net_types::block::BlockField;
use hypersync_client::net_types::log::{LogField, LogFilter};
use hypersync_client::net_types::Query;
use hypersync_client::{Client, StreamConfig};
use tokio::sync::broadcast::Sender;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::event::RindexerEventFilter;
use crate::manifest::network::HypersyncConfig;
use crate::metrics::rpc as rpc_metrics;
use crate::notifications::ChainStateNotification;
use crate::provider::{ChainProvider, JsonRpcCachedProvider, ProviderError, RetryClientError};

/// Default maximum block range per HyperSync logs request. This bounds the *outer*
/// request rindexer issues, and is intentionally far wider than a single HyperSync
/// response: within it the client's stream decomposes the range into many
/// adaptively-sized concurrent requests (see [`StreamConfig`]). A bound is still needed
/// because each `get_logs` call buffers the whole range's logs in memory. Overridable
/// via `hypersync.max_block_range` or `max_block_range`.
const DEFAULT_HYPERSYNC_MAX_BLOCK_RANGE: u64 = 50_000;

/// How long a cached archive height that is *behind* the requested block stays trusted
/// before we re-query `/height`. Heights only move forward, so a cached height that is
/// already past the requested block never needs refreshing.
const HEIGHT_CACHE_TTL: Duration = Duration::from_secs(2);

/// Default internal request concurrency per logs request, overridable via
/// `hypersync.stream_concurrency`. Dense block ranges decompose into hundreds of
/// adaptively-sized requests, and measured sweeps put 20 ~10-20% faster than the
/// client default of 10, with diminishing returns beyond.
const DEFAULT_STREAM_CONCURRENCY: usize = 20;

/// Target number of logs per historic `get_logs` window for density-adaptive sizing.
/// Sparse windows widen toward this target so a quiet contract is not scanned in
/// thousands of near-empty round trips; the target bounds how many logs a single
/// window buffers in memory (~35MB on the wire arrow-compressed at ~36 bytes/log,
/// roughly 350MB materialized as alloy logs — below what a single default 50k-block
/// window already buffers on high-throughput chains).
const ADAPTIVE_TARGET_LOGS_PER_WINDOW: u64 = 1_000_000;

/// Maximum widening factor per step. Bounds the overshoot when a widened window
/// lands on dense data right after an empty or sparse stretch.
const ADAPTIVE_WINDOW_GROWTH_CAP: u64 = 8;

/// Hard ceiling for density-adaptive windows, in blocks. HyperSync happily serves one
/// request across tens of millions of empty blocks, so the ceiling is generous; it
/// exists to bound the worst case where a window widened across an empty stretch lands
/// on suddenly-dense data.
const ADAPTIVE_WINDOW_CEILING: u64 = 10_000_000;

pub struct HypersyncProvider {
    client: Client,
    /// Fallback provider used for everything HyperSync cannot serve.
    rpc: Arc<JsonRpcCachedProvider>,
    max_block_range: Option<U64>,
    /// Whether `max_block_range` was set explicitly (in the hypersync config or on the
    /// network). An explicit value is a promise about the widest request we make, so it
    /// disables density-adaptive widening.
    explicit_max_block_range: bool,
    stream_config: StreamConfig,
    height_cache: Mutex<Option<(Instant, u64)>>,
    /// Whether the last `get_logs` was served by the RPC fallback rather than
    /// HyperSync. Adaptive widening is suspended while RPC is serving, so a HyperSync
    /// outage does not push RPC-sized requests past what the node can answer.
    last_get_logs_via_rpc: AtomicBool,
}

impl Debug for HypersyncProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HypersyncProvider")
            .field("url", &self.client.url().as_str())
            .field("chain", &self.rpc.chain)
            .field("max_block_range", &self.max_block_range)
            .finish()
    }
}

/// Resolve the HyperSync API token from the manifest or well-known environment variables.
fn resolve_api_token(config: &HypersyncConfig) -> Option<String> {
    config
        .api_token
        .clone()
        .filter(|token| !token.trim().is_empty())
        .or_else(|| std::env::var("HYPERSYNC_API_TOKEN").ok())
        .or_else(|| std::env::var("ENVIO_API_TOKEN").ok())
        .filter(|token| !token.trim().is_empty())
}

pub async fn create_hypersync_provider(
    config: &HypersyncConfig,
    network_name: &str,
    chain_id: u64,
    network_max_block_range: Option<U64>,
    rpc: Arc<JsonRpcCachedProvider>,
) -> Result<Arc<HypersyncProvider>, RetryClientError> {
    let url = config.url.clone().unwrap_or_else(|| format!("https://{chain_id}.hypersync.xyz"));

    let api_token = resolve_api_token(config).ok_or_else(|| {
        RetryClientError::HypersyncClientCantBeCreated(
            network_name.to_string(),
            "no API token found. Set `hypersync.api_token` in the manifest or the \
             HYPERSYNC_API_TOKEN / ENVIO_API_TOKEN environment variable (create one at \
             https://envio.dev/app/api-tokens)"
                .to_string(),
        )
    })?;

    let client = Client::builder().url(&url).api_token(api_token).build().map_err(|e| {
        RetryClientError::HypersyncClientCantBeCreated(network_name.to_string(), format!("{e:#}"))
    })?;

    // Guards against pointing a network at the wrong HyperSync endpoint.
    let hypersync_chain_id = client.get_chain_id().await.map_err(|e| {
        RetryClientError::HypersyncClientCantBeCreated(
            network_name.to_string(),
            format!("could not reach {url}: {e:#}"),
        )
    })?;

    if hypersync_chain_id != chain_id {
        return Err(RetryClientError::InvalidClientChainId(url, chain_id, hypersync_chain_id));
    }

    let explicit_max_block_range =
        config.max_block_range.is_some() || network_max_block_range.is_some();
    let max_block_range = config
        .max_block_range
        .or(network_max_block_range)
        .or(Some(U64::from(DEFAULT_HYPERSYNC_MAX_BLOCK_RANGE)));

    info!(
        "HyperSync enabled for network {} via {} (max_block_range: {:?})",
        network_name, url, max_block_range
    );

    // Sizing knobs for the client's internal request stream. The concurrency and
    // response-target defaults matter most on dense ranges; `max_batch_size` matters on
    // sparse ranges, where unbounded density projection otherwise collapses the stream
    // to a single serial request covering the whole remaining range.
    let stream_config = StreamConfig {
        concurrency: config.stream_concurrency.unwrap_or(DEFAULT_STREAM_CONCURRENCY),
        batch_size: config.batch_size.unwrap_or(StreamConfig::default_batch_size()),
        max_batch_size: config.max_batch_size,
        response_bytes_target: config
            .response_bytes_target
            .unwrap_or(StreamConfig::default_response_bytes_target()),
        ..Default::default()
    };

    Ok(Arc::new(HypersyncProvider {
        client,
        rpc,
        max_block_range,
        explicit_max_block_range,
        stream_config,
        height_cache: Mutex::new(None),
        last_get_logs_via_rpc: AtomicBool::new(false),
    }))
}

impl HypersyncProvider {
    /// Whether the HyperSync archive has fully ingested `to_block`.
    ///
    /// Uses a cached height: heights only move forward, so a cached height at or past
    /// `to_block` is always trusted; otherwise it is refreshed at most every
    /// [`HEIGHT_CACHE_TTL`]. Returns `false` on error so callers fall back to RPC.
    async fn covers_block(&self, to_block: u64) -> bool {
        let mut cache = self.height_cache.lock().await;

        if let Some((fetched_at, height)) = *cache {
            if height >= to_block {
                return true;
            }
            if fetched_at.elapsed() < HEIGHT_CACHE_TTL {
                return false;
            }
        }

        match self.client.get_height().await {
            Ok(height) => {
                *cache = Some((Instant::now(), height));
                height >= to_block
            }
            Err(e) => {
                warn!("HyperSync height check failed, falling back to RPC: {e:#}");
                false
            }
        }
    }

    async fn get_logs_via_hypersync(
        &self,
        event_filter: &RindexerEventFilter,
        addresses: Option<Vec<Address>>,
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<Log>, ProviderError> {
        let map_err = |e: anyhow::Error| ProviderError::CustomError(format!("hypersync: {e:#}"));

        let mut log_filter =
            LogFilter::all().and_topic0([event_filter.event_signature().0]).map_err(map_err)?;

        if let Some(addresses) = addresses {
            log_filter =
                log_filter.and_address(addresses.into_iter().map(|a| a.0 .0)).map_err(map_err)?;
        }

        for (idx, topic) in [event_filter.topic1(), event_filter.topic2(), event_filter.topic3()]
            .into_iter()
            .enumerate()
        {
            let values: Vec<[u8; 32]> = topic.iter().map(|t| t.0).collect();
            if !values.is_empty() {
                log_filter = match idx {
                    0 => log_filter.and_topic1(values),
                    1 => log_filter.and_topic2(values),
                    _ => log_filter.and_topic3(values),
                }
                .map_err(map_err)?;
            }
        }

        // Joined block numbers + timestamps let us stamp `block_timestamp` on each log,
        // which lets the block clock skip its `eth_getBlockByNumber` batches entirely.
        let query = Query::new()
            .from_block(from_block)
            .to_block_excl(to_block + 1)
            .where_logs(log_filter)
            .select_log_fields([
                LogField::Removed,
                LogField::LogIndex,
                LogField::TransactionIndex,
                LogField::TransactionHash,
                LogField::BlockHash,
                LogField::BlockNumber,
                LogField::Address,
                LogField::Data,
                LogField::Topic0,
                LogField::Topic1,
                LogField::Topic2,
                LogField::Topic3,
            ])
            .select_block_fields([BlockField::Number, BlockField::Timestamp]);

        // `collect_arrow` paginates internally until the full requested range is covered,
        // so a successful return always means complete coverage of [from_block, to_block].
        // The arrow response is materialized straight into alloy types via the arrow row
        // readers, skipping the intermediate simple-types allocation pass.
        let response =
            self.client.collect_arrow(query, self.stream_config.clone()).await.map_err(map_err)?;

        let map_read =
            |e: ReadError| ProviderError::CustomError(format!("hypersync: arrow read: {e}"));

        let mut block_timestamps: HashMap<u64, u64> = HashMap::new();
        for batch in &response.data.blocks {
            for block in BlockReader::iter(batch) {
                let number = block.number().map_err(map_read)?;
                let timestamp = block.timestamp().map_err(map_read)?;
                block_timestamps
                    .insert(number, U256::from_be_slice(timestamp.as_ref()).to::<u64>());
            }
        }

        let total_logs = response.data.logs.iter().map(|batch| batch.num_rows()).sum();
        let mut logs: Vec<Log> = Vec::with_capacity(total_logs);

        for batch in &response.data.logs {
            for log in LogReader::iter(batch) {
                let address = log.address().map_err(map_read)?;
                let data = log.data().map_err(map_read)?;
                let block_number = u64::from(log.block_number().map_err(map_read)?);

                let mut topics: Vec<B256> = Vec::with_capacity(4);
                for topic in [log.topic0(), log.topic1(), log.topic2(), log.topic3()] {
                    match topic.map_err(map_read)? {
                        Some(topic) => topics.push(B256::from(&topic)),
                        None => break,
                    }
                }

                logs.push(Log {
                    inner: alloy::primitives::Log {
                        address: Address::from(FixedBytes::<20>::from(&address)),
                        data: alloy::primitives::LogData::new_unchecked(
                            topics,
                            Bytes::copy_from_slice(data.as_ref()),
                        ),
                    },
                    block_hash: Some(B256::from(&log.block_hash().map_err(map_read)?)),
                    block_number: Some(block_number),
                    block_timestamp: block_timestamps.get(&block_number).copied(),
                    transaction_hash: Some(B256::from(&log.transaction_hash().map_err(map_read)?)),
                    transaction_index: Some(u64::from(log.transaction_index().map_err(map_read)?)),
                    log_index: Some(u64::from(log.log_index().map_err(map_read)?)),
                    removed: log.removed().map_err(map_read)?.unwrap_or(false),
                });
            }
        }

        // rindexer tracks sync progress off the last log's block number and handlers
        // assume chain order, so guarantee (block_number, log_index) ordering.
        logs.sort_by_key(|log| (log.block_number, log.log_index));

        Ok(logs)
    }
}

#[async_trait]
impl ChainProvider for HypersyncProvider {
    fn chain(&self) -> Chain {
        // Cached on the wrapped provider at construction — not a network call.
        self.rpc.chain
    }

    fn max_block_range(&self) -> Option<U64> {
        self.max_block_range
    }

    /// Density-adaptive window sizing: widen historic windows over sparse spans so a
    /// quiet contract's history is covered in a handful of wide requests instead of
    /// thousands of near-empty ones. Windows with data are sized so the next request
    /// projects to roughly [`ADAPTIVE_TARGET_LOGS_PER_WINDOW`] logs at the observed
    /// density; empty windows grow geometrically. Growth is capped per step so a
    /// window widened across an empty stretch cannot overshoot arbitrarily far into
    /// dense data, and the configured range is the floor, so dense contracts behave
    /// exactly as before.
    fn suggest_historic_block_range(
        &self,
        current: Option<U64>,
        span: u64,
        logs: usize,
    ) -> Option<U64> {
        // An explicit max_block_range is a promise about the widest request we make.
        if self.explicit_max_block_range {
            return current;
        }
        // While the RPC fallback is serving (outage, near-tip), suggesting
        // HyperSync-sized windows would push requests past what the node can answer.
        if self.last_get_logs_via_rpc.load(Ordering::Relaxed) {
            return current;
        }

        let floor = self
            .max_block_range
            .map(|range| range.to::<u64>())
            .unwrap_or(DEFAULT_HYPERSYNC_MAX_BLOCK_RANGE);
        let span = span.max(1);

        let projected = if logs == 0 {
            span.saturating_mul(ADAPTIVE_WINDOW_GROWTH_CAP)
        } else {
            let ideal = ADAPTIVE_TARGET_LOGS_PER_WINDOW.saturating_mul(span) / logs as u64;
            ideal.min(span.saturating_mul(ADAPTIVE_WINDOW_GROWTH_CAP))
        };

        Some(U64::from(projected.clamp(floor, ADAPTIVE_WINDOW_CEILING.max(floor))))
    }

    fn chain_state_notification(&self) -> Option<Sender<ChainStateNotification>> {
        self.rpc.get_chain_state_notification()
    }

    // Head tracking stays RPC-authoritative: the HyperSync archive height lags the chain
    // head by a few blocks, so deriving the tip from it would stall live indexing.

    async fn get_latest_block(&self) -> Result<Option<Arc<AnyRpcBlock>>, ProviderError> {
        self.rpc.get_latest_block().await
    }

    async fn get_block_number(&self) -> Result<U64, ProviderError> {
        self.rpc.get_block_number().await
    }

    async fn get_logs(
        &self,
        event_filter: &RindexerEventFilter,
    ) -> Result<Vec<Log>, ProviderError> {
        let from_block = event_filter.from_block().to::<u64>();
        let to_block = event_filter.to_block().to::<u64>();

        if from_block > to_block {
            return Ok(vec![]);
        }

        let addresses = event_filter.contract_addresses().await;

        // Same semantics as the RPC provider: an explicitly empty address set (e.g. a
        // factory with no known children yet) means there is nothing to fetch.
        let addresses = match addresses {
            Some(addresses) if addresses.is_empty() => return Ok(vec![]),
            Some(addresses) => Some(addresses.into_iter().collect::<Vec<_>>()),
            None => None,
        };

        // The archive lags the chain head by a few blocks, so near-tip requests (live
        // indexing) go to the RPC node, which is authoritative for the head.
        if !self.covers_block(to_block).await {
            self.last_get_logs_via_rpc.store(true, Ordering::Relaxed);
            return self.rpc.get_logs(event_filter).await;
        }

        let start = Instant::now();
        let result =
            self.get_logs_via_hypersync(event_filter, addresses, from_block, to_block).await;

        rpc_metrics::record_rpc_request(
            &self.rpc.chain.to_string(),
            "hypersync_getLogs",
            result.is_ok(),
            start.elapsed().as_secs_f64(),
        );

        match result {
            Ok(logs) => {
                self.last_get_logs_via_rpc.store(false, Ordering::Relaxed);
                Ok(logs)
            }
            Err(e) => {
                // A HyperSync failure degrades to RPC rather than failing the fetch.
                // This also covers a load-balanced instance lagging the height we
                // checked: the client errors loudly on zero progress instead of
                // stalling, and the range is served by RPC. If the range is too wide
                // for the RPC node, its error feeds the fetch loop's usual adaptive
                // range-halving.
                warn!(
                    "HyperSync get_logs failed for blocks [{from_block}..{to_block}], falling back to RPC: {e:#}",
                );
                self.last_get_logs_via_rpc.store(true, Ordering::Relaxed);
                self.rpc.get_logs(event_filter).await
            }
        }
    }

    // Blocks, receipts and traces could also be served from HyperSync, but faithfully
    // reconstructing `AnyRpcBlock`/`AnyTransactionReceipt` across chains is a large
    // conversion surface, and these paths are mostly cold here: logs already carry
    // joined timestamps, so the block clock's batch fetches are skipped entirely.
    // Serving them from HyperSync (e.g. for native transfers) is follow-up work.

    async fn get_block_by_number_batch(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
        self.rpc.get_block_by_number_batch(block_numbers, include_txs).await
    }

    async fn get_block_by_number_batch_with_size(
        &self,
        block_numbers: &[U64],
        include_txs: bool,
        rpc_batch_size: Option<usize>,
    ) -> Result<Vec<AnyRpcBlock>, ProviderError> {
        self.rpc
            .get_block_by_number_batch_with_size(block_numbers, include_txs, rpc_batch_size)
            .await
    }

    async fn get_tx_receipts_batch(
        &self,
        hashes: &[TxHash],
    ) -> Result<Vec<AnyTransactionReceipt>, ProviderError> {
        self.rpc.get_tx_receipts_batch(hashes).await
    }

    async fn trace_block(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
        self.rpc.trace_block(block_number).await
    }

    async fn debug_trace_block_by_number(
        &self,
        block_number: U64,
    ) -> Result<Vec<LocalizedTransactionTrace>, ProviderError> {
        self.rpc.debug_trace_block_by_number(block_number).await
    }

    async fn eth_call(
        &self,
        to: Address,
        data: Bytes,
        block_number: u64,
    ) -> Result<String, ProviderError> {
        self.rpc.eth_call(to, data, block_number).await
    }

    async fn eth_call_latest(&self, to: Address, data: Bytes) -> Result<String, ProviderError> {
        self.rpc.eth_call_latest(to, data).await
    }
}

#[cfg(test)]
mod tests {
    use alloy::transports::mock::Asserter;

    use super::*;

    /// A provider whose HyperSync endpoint refuses connections (nothing listens on the
    /// target port) and whose RPC side is a mock that serves pushed responses.
    fn provider_with_unreachable_hypersync() -> (HypersyncProvider, Asserter) {
        let (rpc, asserter) = JsonRpcCachedProvider::mock_with_asserter(1);
        let client = Client::builder()
            .url("http://127.0.0.1:9")
            .api_token("00000000-0000-0000-0000-000000000000")
            .max_num_retries(0)
            .build()
            .expect("building a client makes no network calls");

        let provider = HypersyncProvider {
            client,
            rpc,
            max_block_range: Some(U64::from(DEFAULT_HYPERSYNC_MAX_BLOCK_RANGE)),
            explicit_max_block_range: false,
            stream_config: StreamConfig::default(),
            height_cache: Mutex::new(None),
            last_get_logs_via_rpc: AtomicBool::new(false),
        };

        (provider, asserter)
    }

    #[tokio::test]
    async fn get_logs_falls_back_to_rpc_when_height_check_fails() {
        let (provider, asserter) = provider_with_unreachable_hypersync();
        asserter.push_success(&Vec::<Log>::new());

        let logs = provider.get_logs(&RindexerEventFilter::empty_for_test()).await.unwrap();

        assert!(logs.is_empty(), "expected the mocked RPC response, got {logs:?}");
    }

    #[tokio::test]
    async fn get_logs_falls_back_to_rpc_when_hypersync_query_errors() {
        let (provider, asserter) = provider_with_unreachable_hypersync();
        // Seed the height cache so `covers_block` passes and the HyperSync query path
        // runs — and errors against the unreachable endpoint — instead of the request
        // being routed to RPC by the height gate.
        *provider.height_cache.lock().await = Some((Instant::now(), u64::MAX));
        asserter.push_success(&Vec::<Log>::new());

        let logs = provider.get_logs(&RindexerEventFilter::empty_for_test()).await.unwrap();

        assert!(logs.is_empty(), "expected the mocked RPC response, got {logs:?}");
    }

    const FLOOR: u64 = DEFAULT_HYPERSYNC_MAX_BLOCK_RANGE;

    fn suggest(provider: &HypersyncProvider, span: u64, logs: usize) -> u64 {
        provider
            .suggest_historic_block_range(Some(U64::from(FLOOR)), span, logs)
            .expect("hypersync always suggests a range")
            .to::<u64>()
    }

    #[test]
    fn adaptive_empty_window_grows_geometrically() {
        let (provider, _asserter) = provider_with_unreachable_hypersync();
        assert_eq!(suggest(&provider, FLOOR, 0), FLOOR * ADAPTIVE_WINDOW_GROWTH_CAP);
    }

    #[test]
    fn adaptive_suggestion_survives_arc_dyn_dispatch() {
        // The fetch loop holds providers as `Arc<dyn ChainProvider>`, whose forwarding
        // impl must delegate this method — a defaulted trait method is NOT forwarded
        // automatically and would silently disable adaptation.
        let (provider, _asserter) = provider_with_unreachable_hypersync();
        let provider: Arc<dyn ChainProvider> = Arc::new(provider);
        let suggested =
            provider.suggest_historic_block_range(Some(U64::from(FLOOR)), FLOOR, 0).unwrap();
        assert_eq!(suggested.to::<u64>(), FLOOR * ADAPTIVE_WINDOW_GROWTH_CAP);
    }

    #[test]
    fn adaptive_near_empty_window_is_growth_capped() {
        let (provider, _asserter) = provider_with_unreachable_hypersync();
        // One log in 50k blocks projects to an absurdly wide ideal window; the per-step
        // growth cap keeps the ramp geometric.
        assert_eq!(suggest(&provider, FLOOR, 1), FLOOR * ADAPTIVE_WINDOW_GROWTH_CAP);
    }

    #[test]
    fn adaptive_sparse_window_projects_to_target_logs() {
        let (provider, _asserter) = provider_with_unreachable_hypersync();
        // 500k logs over 50k blocks: the next window targets ~1M logs => ~100k blocks.
        assert_eq!(suggest(&provider, FLOOR, 500_000), 100_000);
    }

    #[test]
    fn adaptive_dense_window_clamps_to_configured_floor() {
        let (provider, _asserter) = provider_with_unreachable_hypersync();
        // 5M logs over 50k blocks projects below the configured range; dense contracts
        // keep today's behaviour.
        assert_eq!(suggest(&provider, FLOOR, 5_000_000), FLOOR);
    }

    #[test]
    fn adaptive_window_respects_ceiling() {
        let (provider, _asserter) = provider_with_unreachable_hypersync();
        assert_eq!(suggest(&provider, 5_000_000, 0), ADAPTIVE_WINDOW_CEILING);
    }

    #[test]
    fn adaptive_disabled_when_max_block_range_is_explicit() {
        let (mut provider, _asserter) = provider_with_unreachable_hypersync();
        provider.explicit_max_block_range = true;
        let current = Some(U64::from(123_456u64));
        assert_eq!(provider.suggest_historic_block_range(current, FLOOR, 0), current);
    }

    #[test]
    fn adaptive_suspended_while_rpc_fallback_is_serving() {
        let (provider, _asserter) = provider_with_unreachable_hypersync();
        provider.last_get_logs_via_rpc.store(true, Ordering::Relaxed);
        let current = Some(U64::from(FLOOR));
        assert_eq!(provider.suggest_historic_block_range(current, FLOOR, 0), current);
    }

    #[tokio::test]
    async fn covers_block_trusts_cached_height_at_or_past_target() {
        let (provider, _asserter) = provider_with_unreachable_hypersync();
        *provider.height_cache.lock().await = Some((Instant::now(), 100));

        // At or below the cached height: trusted without a network call.
        assert!(provider.covers_block(100).await);
        // Past the cached height within the TTL: not covered, no refresh attempted.
        assert!(!provider.covers_block(101).await);
    }
}
