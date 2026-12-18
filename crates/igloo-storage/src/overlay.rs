//! Storage contract for isolated branch changes.
use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::Result;
use std::collections::HashSet;

#[derive(Debug, Clone)]
pub struct OverlayDelta {
    pub branch_id: String,
    pub table_key: String,
    pub delta_batches: Vec<RecordBatch>,
    pub tombstones: HashSet<String>,
    pub bytes_used: u64,
}

#[async_trait]
pub trait OverlayStore: Send + Sync {
    async fn append_delta(
        &self,
        branch_id: &str,
        table_key: &str,
        batches: Vec<RecordBatch>,
        max_bytes: u64,
    ) -> Result<()>;
    async fn add_tombstones(
        &self,
        branch_id: &str,
        table_key: &str,
        keys: HashSet<String>,
        max_bytes: u64,
    ) -> Result<()>;
    async fn load_overlay(&self, branch_id: &str, table_key: &str) -> Result<OverlayDelta>;
    async fn drop_branch(&self, branch_id: &str) -> Result<()>;
    async fn branch_bytes(&self, branch_id: &str) -> Result<u64>;
}
