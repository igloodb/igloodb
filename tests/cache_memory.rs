//! Isolated churn test for the result cache's Arrow memory budget.
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use igloo::cache_layer::Cache;
use igloo::datafusion_engine::DataFusionEngine;

#[cfg(target_os = "linux")]
fn rss_bytes() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let kb: usize = status
        .lines()
        .find_map(|line| {
            line.strip_prefix("VmRSS:")?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
        .unwrap();
    kb * 1024
}

#[tokio::test]
async fn wide_scans_stay_within_budget_during_churn() {
    const MIB: usize = 1024 * 1024;
    const CAP: usize = 16 * MIB;
    // Allows the cache budget, one 4 MiB in-flight batch, and 64 MiB of
    // process/allocator growth beyond the measured starting RSS.
    #[cfg(target_os = "linux")]
    const RSS_DELTA_LIMIT: usize = CAP + 4 * MIB + 64 * MIB;
    let cache = Cache::with_limits(32, CAP, Duration::from_secs(300));
    let names: Vec<_> = (0..32).map(|column| format!("v{column}")).collect();
    let schema = Arc::new(Schema::new(
        names
            .iter()
            .map(|name| Field::new(name, DataType::Int64, false))
            .collect::<Vec<_>>(),
    ));
    let columns: Vec<ArrayRef> = names
        .iter()
        .map(|_| Arc::new(Int64Array::from_iter_values(0..16 * 1024)) as ArrayRef)
        .collect();
    let engine = DataFusionEngine {
        ctx: SessionContext::new(),
    };
    engine
        .ctx
        .register_batch("wide", RecordBatch::try_new(schema, columns).unwrap())
        .unwrap();
    let sql = |offset| {
        let expressions = names
            .iter()
            .map(|name| format!("{name} + {offset} AS {name}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!("SELECT {expressions} FROM wide")
    };
    let warm = engine.query(&sql(0)).await.unwrap();
    assert_eq!(warm.iter().map(RecordBatch::num_rows).sum::<usize>(), 16384);
    drop(warm);
    #[cfg(target_os = "linux")]
    let baseline = rss_bytes();
    #[cfg(target_os = "linux")]
    let mut peak_delta = 0;
    for i in 1..=100 {
        let sql = sql(i);
        cache.set(&sql, engine.query(&sql).await.unwrap());
        assert!(cache.stats().bytes <= CAP);
        #[cfg(target_os = "linux")]
        {
            peak_delta = peak_delta.max(rss_bytes().saturating_sub(baseline));
            assert!(peak_delta <= RSS_DELTA_LIMIT);
        }
    }
    assert!(cache.stats().evictions_bytes > 0);
    #[cfg(target_os = "linux")]
    eprintln!("peak RSS growth: {peak_delta} bytes; limit: {RSS_DELTA_LIMIT} bytes");
}
