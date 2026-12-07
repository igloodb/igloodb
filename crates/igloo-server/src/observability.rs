//! Health, readiness and Prometheus metrics for the SQL service.

use std::sync::{Arc, OnceLock};

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::{routing::get, Router};
use igloo_query::cache_layer::Cache;
use igloo_query::disk_cache::DiskRangeCache;
use tokio::net::TcpListener;

/// Shared metrics state published after the engine and both listeners are ready.
#[derive(Clone, Default)]
pub struct Observability {
    sources: Arc<OnceLock<MetricsSources>>,
}

struct MetricsSources {
    result_cache: Arc<Cache>,
    disk_cache: Option<Arc<DiskRangeCache>>,
}

impl Observability {
    pub fn mark_ready(&self, result_cache: Arc<Cache>, disk_cache: Option<Arc<DiskRangeCache>>) {
        let _ = self.sources.set(MetricsSources {
            result_cache,
            disk_cache,
        });
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/healthz", get(health))
            .route("/readyz", get(ready))
            .route("/metrics", get(metrics))
            .with_state(self.clone())
    }

    pub async fn serve(&self, listener: TcpListener) -> std::io::Result<()> {
        let address = listener.local_addr()?;
        log::info!("Igloo observability server listening on {address}");
        axum::serve(listener, self.router()).await
    }
}

async fn health() -> &'static str {
    "ok\n"
}

async fn ready(State(state): State<Observability>) -> (StatusCode, &'static str) {
    if state.sources.get().is_some() {
        (StatusCode::OK, "ready\n")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "initializing\n")
    }
}

async fn metrics(State(state): State<Observability>) -> impl IntoResponse {
    let sources = state.sources.get();
    let ready = u8::from(sources.is_some());
    let cache = sources
        .map(|sources| sources.result_cache.stats())
        .unwrap_or_default();
    let disk = sources.and_then(|sources| sources.disk_cache.clone());
    let disk_enabled = u8::from(disk.is_some());
    let disk = match disk {
        Some(disk) => tokio::task::spawn_blocking(move || disk.stats())
            .await
            .unwrap_or_default(),
        None => Default::default(),
    };

    let body = format!(
        concat!(
            "# TYPE igloo_ready gauge\n",
            "igloo_ready {ready}\n",
            "# TYPE igloo_result_cache_hits_total counter\n",
            "igloo_result_cache_hits_total {hits}\n",
            "# TYPE igloo_result_cache_misses_total counter\n",
            "igloo_result_cache_misses_total {misses}\n",
            "# TYPE igloo_result_cache_entries gauge\n",
            "igloo_result_cache_entries {entries}\n",
            "# TYPE igloo_result_cache_bytes gauge\n",
            "igloo_result_cache_bytes {bytes}\n",
            "# TYPE igloo_result_cache_evictions_total counter\n",
            "igloo_result_cache_evictions_total{{reason=\"entry_limit\"}} {evictions_lru}\n",
            "igloo_result_cache_evictions_total{{reason=\"ttl\"}} {evictions_ttl}\n",
            "igloo_result_cache_evictions_total{{reason=\"byte_limit\"}} {evictions_bytes}\n",
            "# TYPE igloo_result_cache_oversized_total counter\n",
            "igloo_result_cache_oversized_total {oversized}\n",
            "# TYPE igloo_parquet_cache_enabled gauge\n",
            "igloo_parquet_cache_enabled {disk_enabled}\n",
            "# TYPE igloo_parquet_cache_hits_total counter\n",
            "igloo_parquet_cache_hits_total {disk_hits}\n",
            "# TYPE igloo_parquet_cache_misses_total counter\n",
            "igloo_parquet_cache_misses_total {disk_misses}\n",
            "# TYPE igloo_parquet_cache_bytes gauge\n",
            "igloo_parquet_cache_bytes {disk_bytes}\n",
        ),
        ready = ready,
        hits = cache.hits,
        misses = cache.misses,
        entries = cache.entries,
        bytes = cache.bytes,
        evictions_lru = cache.evictions_lru,
        evictions_ttl = cache.evictions_ttl,
        evictions_bytes = cache.evictions_bytes,
        oversized = cache.rejected_oversized,
        disk_enabled = disk_enabled,
        disk_hits = disk.hits,
        disk_misses = disk.misses,
        disk_bytes = disk.disk_bytes,
    );
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}
