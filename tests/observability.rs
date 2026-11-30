use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use igloo::cache_layer::Cache;
use igloo::observability::Observability;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn get(addr: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}

#[tokio::test]
async fn observability_reports_startup_and_cache_metrics_over_http() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let metrics = Observability::default();
    let server = tokio::spawn({
        let metrics = metrics.clone();
        async move { metrics.serve(listener).await.unwrap() }
    });
    assert!(get(addr, "/healthz").await.starts_with("HTTP/1.1 200"));
    assert!(get(addr, "/readyz").await.starts_with("HTTP/1.1 503"));
    assert!(get(addr, "/metrics").await.contains("igloo_ready 0\n"));

    let cache = Arc::new(Cache::new(8, Duration::from_secs(30)));
    assert!(cache.get("SELECT 1").is_none());
    cache.set("SELECT 1", Vec::new());
    assert!(cache.get("SELECT 1").is_some());
    metrics.mark_ready(cache, None);

    assert!(get(addr, "/readyz").await.starts_with("HTTP/1.1 200"));
    let response = get(addr, "/metrics").await;
    assert!(response.starts_with("HTTP/1.1 200"));
    assert!(response.contains("content-type: text/plain; version=0.0.4"));
    assert!(response.contains("# TYPE igloo_result_cache_hits_total counter\n"));
    assert!(response.contains("igloo_result_cache_hits_total 1\n"));
    assert!(response.contains("igloo_result_cache_misses_total 1\n"));
    assert!(response.contains("igloo_result_cache_entries 1\n"));
    server.abort();
}
