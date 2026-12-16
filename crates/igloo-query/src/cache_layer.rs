// src/cache_layer.rs
//! In-memory query-result cache: Arrow-native, bounded, thread-safe.
//!
//! Values are the actual Arrow record batches a query produced (not
//! display strings). Keys are canonicalized SQL text — a parse round-trip
//! with a lexical fallback, an interim scheme until plan fingerprinting
//! lands (roadmap F1.4). Entries expire after a TTL and the
//! least-recently-used entry is evicted once the configured capacity is
//! reached.

use std::collections::{HashMap, HashSet};
use std::mem::size_of;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};
use moka::sync::Cache as MokaCache;

/// Default result-cache byte budget (64 MiB).
pub const DEFAULT_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Canonicalizes SQL text for cache keying.
///
/// Primary path: parse with sqlparser's [`PostgreSqlDialect`] (re-exported
/// by DataFusion — no extra dependency) and use the statements' canonical
/// `Display` form, so whitespace, keyword casing, and trailing semicolons
/// all normalize away — "select 1", "SELECT  1" and "SELECT 1;" share one
/// key. Unquoted identifier case is deliberately NOT folded: that failure
/// mode is a spurious miss (re-execution), never a wrong hit.
///
/// Fallback: input sqlparser cannot parse (pgwire clients may send
/// anything) is normalized lexically by `normalize_lexical` so non-SQL
/// keys still cache consistently.
pub fn normalize_query(sql: &str) -> String {
    match Parser::parse_sql(&PostgreSqlDialect {}, sql) {
        Ok(statements) if !statements.is_empty() => statements
            .iter()
            .map(|statement| statement.to_string())
            .collect::<Vec<_>>()
            .join("; "),
        _ => normalize_lexical(sql),
    }
}

/// Lexical fallback normalization: trims, drops a trailing `;`, and
/// collapses whitespace runs to single spaces — but never inside quoted
/// string literals (`'...'`) or quoted identifiers (`"..."`), where
/// whitespace is significant.
fn normalize_lexical(sql: &str) -> String {
    #[derive(PartialEq)]
    enum QuoteState {
        None,
        Single,
        Double,
    }

    let trimmed = sql.trim();
    let trimmed = trimmed.strip_suffix(';').map_or(trimmed, str::trim_end);

    let mut out = String::with_capacity(trimmed.len());
    let mut state = QuoteState::None;
    let mut pending_space = false;
    for ch in trimmed.chars() {
        match state {
            QuoteState::None => {
                if ch.is_whitespace() {
                    pending_space = true;
                    continue;
                }
                if pending_space && !out.is_empty() {
                    out.push(' ');
                }
                pending_space = false;
                match ch {
                    '\'' => state = QuoteState::Single,
                    '"' => state = QuoteState::Double,
                    _ => {}
                }
                out.push(ch);
            }
            QuoteState::Single => {
                // A doubled '' is an escaped quote; treating each ' as a
                // state flip handles that correctly for normalization.
                if ch == '\'' {
                    state = QuoteState::None;
                }
                out.push(ch);
            }
            QuoteState::Double => {
                if ch == '"' {
                    state = QuoteState::None;
                }
                out.push(ch);
            }
        }
    }
    out
}

/// Snapshot of cache counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions_lru: u64,
    pub evictions_ttl: u64,
    pub evictions_bytes: u64,
    pub rejected_oversized: u64,
    pub entries: usize,
    /// Estimated bytes held by cache entries. This counts keys and Arrow
    /// array memory estimates; it excludes references retained outside the
    /// cache and process/allocator overhead.
    pub bytes: usize,
}

#[derive(Clone)]
struct CachedValue {
    batches: Arc<Vec<RecordBatch>>,
    bytes: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableDependency {
    pub table: String,
    pub snapshot_id: Option<i64>,
}

struct Entry {
    bytes: usize,
    inserted_at: Instant,
    last_used: u64,
    dependencies: Option<HashSet<TableDependency>>,
}

struct Inner {
    entries: HashMap<String, Entry>,
    tick: u64,
    hits: u64,
    misses: u64,
    evictions_lru: u64,
    evictions_ttl: u64,
    evictions_bytes: u64,
    rejected_oversized: u64,
    bytes: usize,
    generation: u64,
    global_fence: u64,
    table_fences: HashMap<TableDependency, u64>,
}

type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

/// Cache result and generation fence for canonical query keys.
pub enum CacheLookup {
    Hit(Arc<Vec<RecordBatch>>),
    Miss(CacheMiss),
}

/// A cache fill token for a query that missed the cache.
pub struct CacheMiss {
    key: String,
    generation: u64,
    dependencies: Option<HashSet<TableDependency>>,
}

/// Thread-safe query-result cache; share it as `Arc<Cache>`.
pub struct Cache {
    inner: Mutex<Inner>,
    store: MokaCache<String, CachedValue>,
    max_entries: usize,
    max_bytes: usize,
    ttl: Duration,
    clock: Clock,
}

impl Cache {
    /// `max_entries` and `ttl` must be positive; the config layer
    /// validates user input, this asserts against internal misuse.
    pub fn new(max_entries: usize, ttl: Duration) -> Self {
        Self::with_limits_and_clock(
            max_entries,
            DEFAULT_CACHE_MAX_BYTES,
            ttl,
            Arc::new(Instant::now),
        )
    }

    /// Injectable clock so TTL behavior is testable without sleeping.
    pub fn with_clock(max_entries: usize, ttl: Duration, clock: Clock) -> Self {
        Self::with_limits_and_clock(max_entries, DEFAULT_CACHE_MAX_BYTES, ttl, clock)
    }

    /// Creates a cache with explicit entry and estimated-byte limits.
    pub fn with_limits(max_entries: usize, max_bytes: usize, ttl: Duration) -> Self {
        Self::with_limits_and_clock(max_entries, max_bytes, ttl, Arc::new(Instant::now))
    }

    fn with_limits_and_clock(
        max_entries: usize,
        max_bytes: usize,
        ttl: Duration,
        clock: Clock,
    ) -> Self {
        assert!(max_entries > 0, "cache max_entries must be positive");
        assert!(max_bytes > 0, "cache max_bytes must be positive");
        assert!(!ttl.is_zero(), "cache ttl must be positive");
        log::debug!(
            "Initializing cache: max_entries={max_entries}, max_bytes={max_bytes}, ttl={ttl:?}"
        );
        Self {
            store: MokaCache::builder()
                .max_capacity(max_bytes as u64)
                .eviction_policy(moka::policy::EvictionPolicy::lru())
                .weigher(|_key: &String, value: &CachedValue| value.bytes)
                .build(),
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                tick: 0,
                hits: 0,
                misses: 0,
                evictions_lru: 0,
                evictions_ttl: 0,
                evictions_bytes: 0,
                rejected_oversized: 0,
                bytes: 0,
                generation: 0,
                global_fence: 0,
                table_fences: HashMap::new(),
            }),
            max_entries,
            max_bytes,
            ttl,
            clock,
        }
    }

    pub fn get(&self, sql: &str) -> Option<Arc<Vec<RecordBatch>>> {
        match self.lookup(normalize_query(sql)) {
            CacheLookup::Hit(batches) => Some(batches),
            CacheLookup::Miss(_) => None,
        }
    }

    /// Looks up a canonical key and captures the generation of a miss.
    pub fn lookup(&self, key: String) -> CacheLookup {
        self.lookup_with_dependencies(key, None)
    }

    pub fn lookup_with_dependencies(
        &self,
        key: String,
        dependencies: Option<HashSet<TableDependency>>,
    ) -> CacheLookup {
        let now = (self.clock)();
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.tick += 1;
        let tick = inner.tick;

        if let Some(entry) = inner.entries.get_mut(&key) {
            let expired = now.duration_since(entry.inserted_at) >= self.ttl;
            let same_dependencies = dependencies.is_none() || entry.dependencies == dependencies;
            let mut missing_value = false;
            if !expired && same_dependencies {
                entry.last_used = tick;
                if let Some(batches) = self.store.get(&key) {
                    inner.hits += 1;
                    return CacheLookup::Hit(batches.batches);
                }
                missing_value = true;
            }
            if let Some(entry) = inner.entries.remove(&key) {
                inner.bytes = inner.bytes.saturating_sub(entry.bytes);
            }
            self.store.invalidate(&key);
            self.store.run_pending_tasks();
            if expired {
                inner.evictions_ttl += 1;
            } else if missing_value {
                inner.evictions_bytes += 1;
            }
        }
        inner.misses += 1;
        CacheLookup::Miss(CacheMiss {
            key,
            generation: inner.generation,
            dependencies,
        })
    }

    /// Stores a result if its dependencies have remained valid since the miss.
    pub fn fill(&self, miss: CacheMiss, batches: Arc<Vec<RecordBatch>>) {
        self.insert(miss.key, batches, Some(miss.generation), miss.dependencies);
    }

    pub fn set(&self, sql: &str, batches: Vec<RecordBatch>) {
        self.insert(normalize_query(sql), Arc::new(batches), None, None);
    }

    /// Inserts a result only if no invalidation has occurred since the
    /// caller captured `expected_generation`.
    pub fn set_if_generation(
        &self,
        sql: &str,
        batches: Vec<RecordBatch>,
        expected_generation: u64,
    ) -> bool {
        self.insert(
            normalize_query(sql),
            Arc::new(batches),
            Some(expected_generation),
            None,
        )
    }

    fn insert(
        &self,
        key: String,
        batches: Arc<Vec<RecordBatch>>,
        expected_generation: Option<u64>,
        dependencies: Option<HashSet<TableDependency>>,
    ) -> bool {
        let bytes = estimate_entry_bytes(&key, &batches);
        let now = (self.clock)();
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(generation) = expected_generation {
            let invalidated = if generation > inner.generation {
                // The generation wrapped since this fill began.
                true
            } else if dependencies.is_none() {
                generation != inner.generation
            } else {
                generation < inner.global_fence
                    || dependencies.as_ref().is_some_and(|deps| {
                        deps.iter().any(|dependency| {
                            let table = TableDependency {
                                table: dependency.table.clone(),
                                snapshot_id: None,
                            };
                            [&table, dependency].iter().any(|target| {
                                inner
                                    .table_fences
                                    .get(*target)
                                    .is_some_and(|version| *version > generation)
                            })
                        })
                    })
            };
            if invalidated {
                return false;
            }
        }
        inner.tick += 1;
        let tick = inner.tick;

        // A replacement first releases its old allocation. This also means
        // an oversized replacement cannot leave a stale value cached.
        if let Some(old) = inner.entries.remove(&key) {
            inner.bytes = inner.bytes.saturating_sub(old.bytes);
        }
        self.store.invalidate(&key);
        self.store.run_pending_tasks();
        if bytes > self.max_bytes || bytes > u32::MAX as usize {
            inner.rejected_oversized += 1;
            return false;
        }

        while inner.entries.len() >= self.max_entries
            || inner.bytes.saturating_add(bytes) > self.max_bytes
        {
            let by_entries = inner.entries.len() >= self.max_entries;
            let Some((victim, live)) = inner
                .entries
                .iter()
                .map(|(key, entry)| {
                    (
                        key,
                        now.duration_since(entry.inserted_at) < self.ttl,
                        entry.last_used,
                    )
                })
                .min_by_key(|&(_, live, last_used)| (live, last_used))
                .map(|(key, live, _)| (key.clone(), live))
            else {
                break;
            };
            if live && !by_entries {
                break;
            }
            if let Some(evicted) = inner.entries.remove(&victim) {
                self.store.invalidate(&victim);
                self.store.run_pending_tasks();
                inner.bytes = inner.bytes.saturating_sub(evicted.bytes);
                if !live {
                    inner.evictions_ttl += 1;
                } else {
                    inner.evictions_lru += 1;
                }
            }
        }

        let byte_pressure = inner.bytes.saturating_add(bytes) > self.max_bytes;
        self.store.insert(
            key.clone(),
            CachedValue {
                batches,
                bytes: bytes as u32,
            },
        );
        self.store.run_pending_tasks();
        inner.entries.insert(
            key.clone(),
            Entry {
                bytes,
                inserted_at: now,
                last_used: tick,
                dependencies,
            },
        );
        inner.bytes = inner.bytes.saturating_add(bytes);
        if byte_pressure {
            let removed: Vec<_> = inner
                .entries
                .keys()
                .filter(|key| !self.store.contains_key(*key))
                .cloned()
                .collect();
            for removed_key in removed {
                if let Some(entry) = inner.entries.remove(&removed_key) {
                    inner.bytes = inner.bytes.saturating_sub(entry.bytes);
                    inner.evictions_bytes += 1;
                }
            }
        }
        inner.entries.contains_key(&key)
    }

    /// Removes every cached entry. Used when CDC signals that underlying
    /// data changed and cached results can no longer be trusted.
    pub fn clear(&self) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let evicted = inner.entries.len();
        inner.generation = inner.generation.wrapping_add(1);
        inner.global_fence = inner.generation;
        inner.table_fences.clear();
        inner.entries.clear();
        self.store.invalidate_all();
        self.store.run_pending_tasks();
        inner.bytes = 0;
        log::debug!("Cache cleared; {evicted} entries evicted.");
    }

    /// A table-wide invalidation matches every snapshot. A snapshot-specific
    /// invalidation matches dependencies pinned to that snapshot. Entries with
    /// unknown dependencies are invalidated conservatively.
    pub fn invalidate_dependency(&self, target: TableDependency) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.generation = inner.generation.wrapping_add(1);
        if inner.generation == 0
            || (inner.table_fences.len() >= 4096 && !inner.table_fences.contains_key(&target))
        {
            // Resetting the bounded map fences all outstanding fills.
            inner.global_fence = inner.generation;
            inner.table_fences.clear();
        }
        let generation = inner.generation;
        let keys: Vec<_> = inner
            .entries
            .iter()
            .filter(|(_, entry)| {
                entry.dependencies.as_ref().is_none_or(|deps| {
                    deps.iter().any(|dependency| {
                        dependency.table == target.table
                            && (target.snapshot_id.is_none()
                                || dependency.snapshot_id == target.snapshot_id)
                    })
                })
            })
            .map(|(key, _)| key.clone())
            .collect();
        inner.table_fences.insert(target, generation);
        for key in keys {
            if let Some(entry) = inner.entries.remove(&key) {
                inner.bytes = inner.bytes.saturating_sub(entry.bytes);
            }
            self.store.invalidate(&key);
        }
        self.store.run_pending_tasks();
    }

    /// Returns the current invalidation generation for fencing query fills.
    pub fn generation(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .generation
    }

    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn stats(&self) -> CacheStats {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        CacheStats {
            hits: inner.hits,
            misses: inner.misses,
            evictions_lru: inner.evictions_lru,
            evictions_ttl: inner.evictions_ttl,
            evictions_bytes: inner.evictions_bytes,
            rejected_oversized: inner.rejected_oversized,
            entries: inner.entries.len(),
            bytes: inner.bytes,
        }
    }
}

fn estimate_entry_bytes(key: &String, batches: &[RecordBatch]) -> usize {
    // Arrow reports each array's buffer and logical memory estimate. Count
    // each batch/array independently, which is conservative for shared
    // buffers. Include key bytes and modest structural overhead per entry,
    // batch and array; external Arc references and allocator overhead are
    // outside this cache budget estimate.
    let arrays = batches.iter().fold(0usize, |total, batch| {
        total.saturating_add(batch.get_array_memory_size())
    });
    // Moka and the metadata map each own a key buffer.
    key.capacity()
        .saturating_mul(2)
        .saturating_add(size_of::<Entry>())
        .saturating_add(size_of::<CachedValue>())
        .saturating_add(batches.len().saturating_mul(size_of::<RecordBatch>()))
        .saturating_add(
            batches
                .iter()
                .map(|batch| batch.num_columns().saturating_mul(size_of::<usize>()))
                .fold(0usize, usize::saturating_add),
        )
        .saturating_add(arrays)
}

#[cfg(test)]
mod tests {
    use super::{estimate_entry_bytes, normalize_query, Cache, CacheLookup};
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    fn batch(value: i64) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "v",
            DataType::Int64,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![value]))]).unwrap()
    }

    fn batch_many(values: Vec<i64>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "v",
            DataType::Int64,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).unwrap()
    }

    fn small_cache() -> Cache {
        Cache::new(16, Duration::from_secs(300))
    }

    // --- normalization ---

    #[test]
    fn normalization_equivalence_pairs() {
        let pairs = [
            ("SELECT 1", "  SELECT 1  "),
            ("SELECT 1", "SELECT 1;"),
            ("SELECT 1", "SELECT\n\t1"),
            ("SELECT a, b FROM t", "SELECT  a,  b\nFROM   t"),
            (
                "SELECT * FROM t WHERE x = 'lit'",
                "SELECT *  FROM t\nWHERE x = 'lit' ;",
            ),
        ];
        for (a, b) in pairs {
            assert_eq!(normalize_query(a), normalize_query(b), "{a:?} vs {b:?}");
        }
    }

    #[test]
    fn normalization_non_equivalence_pairs() {
        let pairs = [
            // Different literals.
            ("SELECT 'a'", "SELECT 'b'"),
            // Whitespace inside a string literal is significant.
            ("SELECT 'a b'", "SELECT 'a  b'"),
            // Case inside a literal is significant.
            ("SELECT 'ABC'", "SELECT 'abc'"),
            // Whitespace inside a quoted identifier is significant.
            ("SELECT \"a b\" FROM t", "SELECT \"a  b\" FROM t"),
        ];
        for (a, b) in pairs {
            assert_ne!(normalize_query(a), normalize_query(b), "{a:?} vs {b:?}");
        }
    }

    #[test]
    fn normalization_handles_escaped_quotes() {
        // 'it''s  x' contains an escaped quote; its inner whitespace must
        // survive normalization.
        let sql = "SELECT 'it''s  x'  FROM t";
        assert_eq!(normalize_query(sql), "SELECT 'it''s  x' FROM t");
    }

    #[test]
    fn normalization_folds_keyword_case() {
        // Only the parse round-trip gives this: keyword case folds while
        // literal case (tested above) stays significant.
        assert_eq!(normalize_query("select 1"), normalize_query("SELECT  1"));

        let cache = small_cache();
        cache.set("SELECT  1", vec![batch(1)]);
        assert!(cache.get("select 1").is_some(), "keyword-case variant hits");
    }

    #[test]
    fn normalization_falls_back_for_non_sql() {
        // Unparseable input takes the lexical path and still keys
        // consistently (pgwire clients may send anything).
        assert_eq!(
            normalize_query("  not sql   at all!!  "),
            normalize_query("not sql at all!!")
        );

        let cache = small_cache();
        cache.set("not sql at all!!", vec![batch(1)]);
        assert!(cache.get("  not sql   at all!!  ").is_some());
    }

    // --- basic behavior ---

    #[test]
    fn get_returns_none_for_missing_key() {
        let cache = small_cache();
        assert!(cache.get("SELECT 1").is_none());
        assert_eq!(cache.stats().misses, 1);
    }

    #[test]
    fn set_then_get_round_trips_batches() {
        let cache = small_cache();
        cache.set("SELECT 1", vec![batch(42)]);
        let got = cache.get("SELECT   1 ;").expect("normalized hit");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].num_rows(), 1);
        assert_eq!(cache.stats().hits, 1);
    }

    #[test]
    fn set_overwrites_existing_entry() {
        let cache = small_cache();
        cache.set("SELECT 1", vec![batch(1)]);
        cache.set("SELECT 1", vec![batch(2)]);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn clear_evicts_all_entries() {
        let cache = small_cache();
        cache.set("a", vec![batch(1)]);
        cache.set("b", vec![batch(2)]);
        cache.clear();
        assert!(cache.is_empty());
        assert!(cache.get("a").is_none());
    }

    #[test]
    fn byte_budget_evicts_lru_and_tracks_estimated_bytes() {
        let first_bytes = estimate_entry_bytes(&normalize_query("SELECT 1"), &[batch(1)]);
        let second_bytes = estimate_entry_bytes(&normalize_query("SELECT 2"), &[batch(2)]);
        let max_bytes = first_bytes.max(second_bytes);
        let cache = Cache::with_limits(8, max_bytes, Duration::from_secs(300));
        cache.set("SELECT 1", vec![batch(1)]);
        cache.set("SELECT 2", vec![batch(2)]);

        assert!(cache.get("SELECT 1").is_none(), "oldest entry evicted");
        assert!(cache.get("SELECT 2").is_some());
        let stats = cache.stats();
        assert_eq!(stats.evictions_bytes, 1);
        assert_eq!(stats.entries, 1);
        assert_eq!(stats.bytes, second_bytes);
    }

    #[test]
    fn oversized_replacement_removes_old_entry_and_is_counted() {
        let old_bytes = estimate_entry_bytes(&normalize_query("SELECT 1"), &[batch(1)]);
        let oversized = batch_many(vec![7; old_bytes]);
        let cache = Cache::with_limits(8, old_bytes, Duration::from_secs(300));
        cache.set("SELECT 1", vec![batch(1)]);
        assert!(!cache.set_if_generation("SELECT 1", vec![oversized], cache.generation()));

        assert!(cache.get("SELECT 1").is_none());
        let stats = cache.stats();
        assert_eq!(stats.rejected_oversized, 1);
        assert_eq!(stats.bytes, 0);
    }

    #[test]
    fn clear_fences_query_started_before_invalidation() {
        let cache = Cache::with_limits(8, 4096, Duration::from_secs(300));
        let query_generation = cache.generation();
        cache.clear();

        assert!(
            !cache.set_if_generation("SELECT 1", vec![batch(1)], query_generation),
            "in-flight fill rejected after clear"
        );
        assert!(cache.is_empty());
    }

    #[test]
    fn stale_fill_cannot_overwrite_a_fresh_generation_entry() {
        let cache = Cache::with_limits(8, 4096, Duration::from_secs(300));
        let stale_generation = cache.generation();
        cache.clear();
        let fresh_generation = cache.generation();
        assert!(cache.set_if_generation("SELECT 1", vec![batch(2)], fresh_generation));

        assert!(!cache.set_if_generation("SELECT 1", vec![batch(1)], stale_generation));
        let cached = cache.get("SELECT 1").unwrap();
        assert_eq!(
            cached[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );
    }

    // --- LRU ---

    #[test]
    fn lru_evicts_least_recently_used() {
        let cache = Cache::new(2, Duration::from_secs(300));
        cache.set("a", vec![batch(1)]);
        cache.set("b", vec![batch(2)]);
        // Touch "a" so "b" becomes least recently used.
        assert!(cache.get("a").is_some());
        cache.set("c", vec![batch(3)]);

        assert!(cache.get("a").is_some(), "recently used entry kept");
        assert!(cache.get("b").is_none(), "LRU entry evicted");
        assert!(cache.get("c").is_some());
        assert_eq!(cache.stats().evictions_lru, 1);
        assert_eq!(cache.len(), 2);
    }

    // --- TTL ---

    #[test]
    fn ttl_expires_entries_without_sleeping() {
        let now = Arc::new(Mutex::new(Instant::now()));
        let clock_now = now.clone();
        let cache = Cache::with_clock(
            16,
            Duration::from_secs(60),
            Arc::new(move || *clock_now.lock().unwrap()),
        );

        cache.set("SELECT 1", vec![batch(1)]);
        assert!(cache.get("SELECT 1").is_some(), "fresh entry hits");

        *now.lock().unwrap() += Duration::from_secs(60);
        assert!(cache.get("SELECT 1").is_none(), "expired entry misses");
        let stats = cache.stats();
        assert_eq!(stats.evictions_ttl, 1);
        assert_eq!(stats.entries, 0);
    }

    #[test]
    fn clear_rejects_in_flight_fills_even_when_cache_is_empty() {
        let cache = small_cache();
        let CacheLookup::Miss(stale) = cache.lookup(normalize_query("SELECT 1")) else {
            panic!("expected a cache miss");
        };
        cache.clear();
        cache.fill(stale, Arc::new(vec![batch(1)]));

        let CacheLookup::Miss(fresh) = cache.lookup(normalize_query("SELECT 1")) else {
            panic!("pre-invalidation result was cached");
        };
        cache.fill(fresh, Arc::new(vec![batch(2)]));
        assert!(cache.get("SELECT 1").is_some());
    }

    #[test]
    fn insertion_evicts_expired_entry_before_live_lru() {
        let now = Arc::new(Mutex::new(Instant::now()));
        let clock = now.clone();
        let cache = Cache::with_clock(
            2,
            Duration::from_secs(60),
            Arc::new(move || *clock.lock().unwrap()),
        );
        cache.set("old", vec![batch(1)]);
        *now.lock().unwrap() += Duration::from_secs(30);
        cache.set("live", vec![batch(2)]);
        assert!(cache.get("old").is_some());

        *now.lock().unwrap() += Duration::from_secs(30);
        cache.set("new", vec![batch(3)]);
        assert!(cache.get("live").is_some());
        assert_eq!(cache.stats().evictions_ttl, 1);
        assert_eq!(cache.stats().evictions_lru, 0);
    }

    // --- concurrency ---

    #[test]
    fn concurrent_get_set_smoke() {
        let cache = Arc::new(Cache::new(32, Duration::from_secs(300)));
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let cache = cache.clone();
                std::thread::spawn(move || {
                    for i in 0..200 {
                        let key = format!("SELECT {}", i % 40);
                        if (i + t) % 3 == 0 {
                            cache.set(&key, vec![batch(i as i64)]);
                        } else {
                            let _ = cache.get(&key);
                        }
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert!(cache.len() <= 32);
        let stats = cache.stats();
        assert!(stats.hits + stats.misses > 0);
    }
}
