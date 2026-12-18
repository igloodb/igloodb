//! Branch metadata contracts.

#[derive(Debug, Clone)]
pub struct BranchMeta {
    pub name: String,
    pub parent: String,
    pub created_at_epoch_s: u64,
    pub ttl_seconds: u64,
    pub max_bytes: u64,
    pub mode: BranchMode,
}

#[derive(Debug, Clone)]
pub enum BranchMode {
    IcebergRef { snapshot_id: i64 },
    FederatedOverlay,
}

#[derive(Debug, Clone)]
pub struct BranchDiff {
    pub branch: String,
    pub base: String,
    pub tables: Vec<TableDiff>,
}

#[derive(Debug, Clone)]
pub struct TableDiff {
    pub table: String,
    pub inserted_rows: u64,
    pub deleted_rows: u64,
    pub schema_changes: Vec<String>,
    pub sample_rows: Vec<serde_json::Value>,
}
