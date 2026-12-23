//! Branch metadata contracts.

pub mod postgres_promotion;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BranchMeta {
    pub name: String,
    pub parent: String,
    pub created_at_epoch_s: u64,
    pub ttl_seconds: u64,
    pub max_bytes: u64,
    pub mode: BranchMode,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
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

use datafusion::error::{DataFusionError, Result};
use igloo_storage::overlay::OverlayStore;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

const PII_FIELD_METADATA: &str = "igloo.ontology.sensitivity";
pub const PII_REDACTION: &str = "[REDACTED]";

pub fn is_pii_field(field: &datafusion::arrow::datatypes::Field) -> bool {
    field
        .metadata()
        .get(PII_FIELD_METADATA)
        .is_some_and(|value| value == "pii")
}

type TableLockMap = HashMap<(String, String), Arc<Mutex<()>>>;
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Manifest {
    meta: BranchMeta,
    tables: HashMap<String, (String, bool)>,
    #[serde(default)]
    deleting: bool,
    #[serde(default)]
    initializing: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_binding: Option<String>,
}

type LocalTableMap = HashMap<(String, String), (datafusion::arrow::datatypes::SchemaRef, String)>;

/// A process-local registry. One manager must exclusively own a given store prefix.
pub struct BranchManager {
    store: Arc<dyn OverlayStore>,
    durable: bool,
    manifests: Mutex<HashMap<String, Manifest>>,
    branches: Mutex<HashMap<String, BranchMeta>>,
    initializing: Mutex<std::collections::HashSet<String>>,
    table_locks: Mutex<TableLockMap>,
    table_keys: Mutex<HashMap<(String, String), String>>,
    local_tables: Mutex<LocalTableMap>,
}

fn now() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| DataFusionError::Execution("system time before epoch".into()))?
        .as_secs())
}
fn invalid() -> DataFusionError {
    DataFusionError::Execution("invalid or unknown branch".into())
}

impl BranchManager {
    pub fn new(store: Arc<dyn OverlayStore>) -> Arc<Self> {
        let manager = Arc::new(Self {
            store,
            durable: false,
            manifests: Mutex::new(HashMap::new()),
            branches: Mutex::new(HashMap::new()),
            initializing: Mutex::new(std::collections::HashSet::new()),
            table_locks: Mutex::new(HashMap::new()),
            table_keys: Mutex::new(HashMap::new()),
            local_tables: Mutex::new(HashMap::new()),
        });
        if tokio::runtime::Handle::try_current().is_ok() {
            let _ = manager.start_gc(Duration::from_secs(60));
        }
        manager
    }
    /// Recover a store prefix owned exclusively by this manager. Incomplete or
    /// inconsistent records fail closed; no source writes are performed.
    pub async fn open_durable(store: Arc<dyn OverlayStore>) -> Result<Arc<Self>> {
        let mut branches = HashMap::new();
        let mut manifests = HashMap::new();
        let mut keys = HashMap::new();
        let mut local = HashMap::new();
        for (name, bytes) in store.load_branch_metadata().await? {
            let mut manifest: Manifest = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            if name != manifest.meta.name
                || manifest.meta.parent != "main"
                || manifest.meta.max_bytes == 0
            {
                return Err(invalid());
            }
            if manifest.initializing && !manifest.deleting {
                manifest.deleting = true;
                let data = serde_json::to_vec(&manifest).map_err(|_| invalid())?;
                store.save_branch_metadata(&name, data, u64::MAX).await?;
            }
            if manifest.deleting {
                store.drop_branch(&name).await?;
                continue;
            }
            if manifest
                .meta
                .created_at_epoch_s
                .saturating_add(manifest.meta.ttl_seconds)
                <= now()?
            {
                // Persist intent before GC removes any objects, so a restart can finish it.
                manifest.deleting = true;
                let data = serde_json::to_vec(&manifest).map_err(|_| invalid())?;
                store.save_branch_metadata(&name, data, u64::MAX).await?;
                store.drop_branch(&name).await?;
                continue;
            }
            let mut touched = store.touched_tables(&name).await?;
            touched.sort();
            let mut expected: Vec<_> = manifest.tables.keys().cloned().collect();
            expected.sort();
            if touched
                .iter()
                .any(|table| !manifest.tables.contains_key(table))
            {
                return Err(invalid());
            }
            let missing: Vec<_> = expected
                .iter()
                .filter(|table| !touched.contains(table))
                .cloned()
                .collect();
            // An absent branch-local table is an uncommitted create intent. No
            // data was published, so removing that intent is safe. Missing base
            // tables remain ambiguous and must not expose an incomplete branch.
            if missing.iter().any(|table| !manifest.tables[table].1) {
                return Err(invalid());
            }
            if !missing.is_empty() {
                for table in missing {
                    manifest.tables.remove(&table);
                }
                let data = serde_json::to_vec(&manifest).map_err(|_| invalid())?;
                store
                    .save_branch_metadata(&name, data, manifest.meta.max_bytes)
                    .await?;
            }
            for (table, (key, is_local)) in &manifest.tables {
                let changes = store.load_ordered(&name, table).await?;
                let Some(igloo_storage::overlay::OrderedMutation::Initialize { before, .. }) =
                    changes.first()
                else {
                    return Err(invalid());
                };
                if changes
                    .iter()
                    .skip(1)
                    .any(|v| !matches!(v, igloo_storage::overlay::OrderedMutation::Replace { .. }))
                {
                    return Err(invalid());
                }
                let after = match changes.last() {
                    Some(igloo_storage::overlay::OrderedMutation::Initialize { after, .. })
                    | Some(igloo_storage::overlay::OrderedMutation::Replace { after }) => after,
                    _ => return Err(invalid()),
                };
                if before.schema() != after.schema() {
                    return Err(invalid());
                }
                TrustedMemorySnapshot::try_new(after.schema(), vec![after.clone()], key.clone())?;
                let id = (name.clone(), table.clone());
                keys.insert(id.clone(), key.clone());
                if *is_local {
                    local.insert(id, (after.schema(), key.clone()));
                }
            }
            branches.insert(name.clone(), manifest.meta.clone());
            manifests.insert(name, manifest);
        }
        let manager = Arc::new(Self {
            store,
            durable: true,
            manifests: Mutex::new(manifests),
            branches: Mutex::new(branches),
            initializing: Mutex::new(std::collections::HashSet::new()),
            table_locks: Mutex::new(HashMap::new()),
            table_keys: Mutex::new(keys),
            local_tables: Mutex::new(local),
        });
        let _ = manager.start_gc(Duration::from_secs(60));
        Ok(manager)
    }
    async fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        let data = serde_json::to_vec(manifest).map_err(|_| invalid())?;
        self.store
            .save_branch_metadata(&manifest.meta.name, data, manifest.meta.max_bytes)
            .await
    }
    async fn mark_deleting(&self, name: &str) -> Result<()> {
        if !self.durable {
            return Ok(());
        }
        let mut manifests = self.manifests.lock().await;
        let mut manifest = manifests.get(name).cloned().ok_or_else(invalid)?;
        manifest.deleting = true;
        // A deletion marker must remain writable even when the branch is full.
        let bytes = serde_json::to_vec(&manifest).map_err(|_| invalid())?;
        self.store
            .save_branch_metadata(name, bytes, u64::MAX)
            .await?;
        manifests.insert(name.to_owned(), manifest);
        Ok(())
    }
    /// Persist an opaque, credential-free source identity for a durable branch.
    pub async fn bind_source(&self, branch: &str, identity: String) -> Result<()> {
        if !self.durable
            || identity.len() != 64
            || !identity
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(invalid());
        }
        let branches = self.branches.lock().await;
        if !branches.contains_key(branch) {
            return Err(invalid());
        }
        let mut manifests = self.manifests.lock().await;
        let mut manifest = manifests.get(branch).cloned().ok_or_else(invalid)?;
        if manifest.source_binding.is_some() {
            return Err(invalid());
        }
        manifest.source_binding = Some(identity);
        self.save_manifest(&manifest).await?;
        manifests.insert(branch.to_owned(), manifest);
        Ok(())
    }
    /// Return the recorded identity only for a live durable branch.
    pub async fn source_binding(&self, branch: &str) -> Result<Option<String>> {
        let branches = self.branches.lock().await;
        self.ensure_published(branch).await?;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()? {
            return Err(invalid());
        }
        Ok(self
            .manifests
            .lock()
            .await
            .get(branch)
            .and_then(|m| m.source_binding.clone()))
    }
    async fn record_table_intent(
        &self,
        meta: &BranchMeta,
        table: &str,
        key: &str,
        local: bool,
    ) -> Result<()> {
        if !self.durable {
            return Ok(());
        }
        let mut manifests = self.manifests.lock().await;
        let mut manifest = manifests.get(&meta.name).cloned().ok_or_else(invalid)?;
        if manifest
            .tables
            .insert(table.into(), (key.into(), local))
            .is_some()
        {
            return Err(invalid());
        }
        self.save_manifest(&manifest).await?;
        manifests.insert(meta.name.clone(), manifest);
        Ok(())
    }
    async fn rollback_table_intent(&self, meta: &BranchMeta, table: &str) -> Result<()> {
        if !self.durable {
            return Ok(());
        }
        let mut manifests = self.manifests.lock().await;
        let mut manifest = manifests.get(&meta.name).cloned().ok_or_else(invalid)?;
        manifest.tables.remove(table);
        self.save_manifest(&manifest).await?;
        manifests.insert(meta.name.clone(), manifest);
        Ok(())
    }
    /// Serializes all table mutations made through this manager.
    pub async fn table_lock(&self, branch: &str, table: &str) -> Arc<Mutex<()>> {
        let mut locks = self.table_locks.lock().await;
        locks
            .entry((branch.to_owned(), table.to_owned()))
            .or_default()
            .clone()
    }
    /// Start periodic cleanup. The task exits once the manager is dropped.
    pub fn start_gc(self: &Arc<Self>, interval: Duration) -> Result<tokio::task::JoinHandle<()>> {
        if interval.is_zero() {
            return Err(invalid());
        }
        let weak = Arc::downgrade(self);
        Ok(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                let Some(manager) = weak.upgrade() else { break };
                let _ = manager.gc().await;
            }
        }))
    }
    pub async fn create(&self, meta: BranchMeta) -> Result<()> {
        self.create_inner(meta, false).await
    }
    pub async fn create_initializing(&self, meta: BranchMeta) -> Result<()> {
        self.create_inner(meta, true).await
    }
    async fn create_inner(&self, mut meta: BranchMeta, initializing: bool) -> Result<()> {
        if meta.ttl_seconds == 0 {
            meta.ttl_seconds = 24 * 60 * 60;
        }
        if meta.name.is_empty()
            || meta.name == "main"
            || meta.name == "."
            || meta.name == ".."
            || meta.parent != "main"
            || meta.name.contains(['/', '\\'])
            || meta.max_bytes == 0
            || meta
                .created_at_epoch_s
                .checked_add(meta.ttl_seconds)
                .is_none_or(|t| t <= now().unwrap_or(u64::MAX))
        {
            return Err(invalid());
        }
        let mut branches = self.branches.lock().await;
        if branches.contains_key(&meta.name) || self.store.branch_bytes(&meta.name).await? != 0 {
            return Err(invalid());
        }
        if self.durable {
            let manifest = Manifest {
                meta: meta.clone(),
                tables: HashMap::new(),
                deleting: false,
                initializing,
                source_binding: None,
            };
            self.save_manifest(&manifest).await?;
            self.manifests
                .lock()
                .await
                .insert(meta.name.clone(), manifest);
        }
        if initializing {
            self.initializing.lock().await.insert(meta.name.clone());
        }
        branches.insert(meta.name.clone(), meta);
        Ok(())
    }
    /// Publish an initialized branch only after its complete manifest has been saved.
    pub async fn finish_initialization(&self, branch: &str) -> Result<()> {
        let branches = self.branches.lock().await;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()? {
            return Err(invalid());
        }
        let mut pending = self.initializing.lock().await;
        if !pending.contains(branch) {
            return Err(invalid());
        }
        if !self
            .table_keys
            .lock()
            .await
            .keys()
            .any(|(name, _)| name == branch)
        {
            return Err(invalid());
        }
        if self.durable {
            let mut manifests = self.manifests.lock().await;
            let mut manifest = manifests.get(branch).cloned().ok_or_else(invalid)?;
            if !manifest.initializing || manifest.tables.is_empty() {
                return Err(invalid());
            }
            manifest.initializing = false;
            self.save_manifest(&manifest).await?;
            manifests.insert(branch.to_owned(), manifest);
        }
        pending.remove(branch);
        Ok(())
    }
    async fn ensure_published(&self, branch: &str) -> Result<()> {
        if self.initializing.lock().await.contains(branch) {
            return Err(invalid());
        }
        Ok(())
    }
    /// Atomically initializes a table from two validated owned snapshots.
    pub async fn commit_first_snapshot(
        &self,
        branch: &str,
        table: &str,
        before: &TrustedMemorySnapshot,
        after: &TrustedMemorySnapshot,
    ) -> Result<()> {
        if before.schema != after.schema || before.key_column != after.key_column {
            return Err(invalid());
        }
        let lock = self.table_lock(branch, table).await;
        let _guard = lock.lock().await;
        let branches = self.branches.lock().await;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()? {
            return Err(invalid());
        }
        if !matches!(meta.mode, BranchMode::FederatedOverlay) {
            return Err(invalid());
        }
        let before_batch =
            datafusion::arrow::compute::concat_batches(&before.schema, &before.batches)?;
        let after_batch =
            datafusion::arrow::compute::concat_batches(&after.schema, &after.batches)?;
        self.record_table_intent(meta, table, &before.key_column, false)
            .await?;
        let result = self
            .store
            .append_ordered(
                branch,
                table,
                igloo_storage::overlay::OrderedMutation::Initialize {
                    before: before_batch,
                    after: after_batch,
                },
                meta.max_bytes,
            )
            .await;
        if let Err(error) = result {
            self.rollback_table_intent(meta, table).await?;
            return Err(error);
        }
        self.table_keys.lock().await.insert(
            (branch.to_owned(), table.to_owned()),
            before.key_column.clone(),
        );
        Ok(())
    }
    /// Replace a branch view only if its revision still matches.
    pub async fn commit_snapshot(
        &self,
        branch: &str,
        table: &str,
        expected_revision: usize,
        after: &TrustedMemorySnapshot,
    ) -> Result<usize> {
        let lock = self.table_lock(branch, table).await;
        let _guard = lock.lock().await;
        let branches = self.branches.lock().await;
        self.ensure_published(branch).await?;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()?
            || !matches!(meta.mode, BranchMode::FederatedOverlay)
        {
            return Err(invalid());
        }
        let keys = self.table_keys.lock().await;
        if keys.get(&(branch.to_owned(), table.to_owned())) != Some(&after.key_column) {
            return Err(invalid());
        }
        let changes = self.store.load_ordered(branch, table).await?;
        if changes.len() != expected_revision {
            return Err(DataFusionError::Execution(
                "branch revision conflict".into(),
            ));
        }
        let Some(igloo_storage::overlay::OrderedMutation::Initialize { before, .. }) =
            changes.first()
        else {
            return Err(invalid());
        };
        if before.schema() != after.schema {
            return Err(invalid());
        }
        let after_batch =
            datafusion::arrow::compute::concat_batches(&after.schema, &after.batches)?;
        self.store
            .append_ordered(
                branch,
                table,
                igloo_storage::overlay::OrderedMutation::Replace { after: after_batch },
                meta.max_bytes,
            )
            .await?;
        Ok(expected_revision + 1)
    }

    /// Atomically registers a branch-local table with its initial snapshot.
    /// The caller must first reject conflicts with visible base catalog names.
    pub async fn create_table_from_snapshot(
        &self,
        branch: &str,
        table: &str,
        snapshot: &TrustedMemorySnapshot,
    ) -> Result<()> {
        let lock = self.table_lock(branch, table).await;
        let _guard = lock.lock().await;
        let branches = self.branches.lock().await;
        self.ensure_published(branch).await?;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()?
            || !matches!(meta.mode, BranchMode::FederatedOverlay)
        {
            return Err(invalid());
        }
        let mut keys = self.table_keys.lock().await;
        let mut local = self.local_tables.lock().await;
        let id = (branch.to_owned(), table.to_owned());
        if keys.contains_key(&id) || local.contains_key(&id) {
            return Err(invalid());
        }
        let before =
            datafusion::arrow::record_batch::RecordBatch::new_empty(snapshot.schema.clone());
        let after =
            datafusion::arrow::compute::concat_batches(&snapshot.schema, &snapshot.batches)?;
        self.record_table_intent(meta, table, &snapshot.key_column, true)
            .await?;
        let result = self
            .store
            .append_ordered(
                branch,
                table,
                igloo_storage::overlay::OrderedMutation::Initialize { before, after },
                meta.max_bytes,
            )
            .await;
        if let Err(error) = result {
            self.rollback_table_intent(meta, table).await?;
            return Err(error);
        }
        keys.insert(id.clone(), snapshot.key_column.clone());
        local.insert(id, (snapshot.schema.clone(), snapshot.key_column.clone()));
        Ok(())
    }
    /// Returns metadata only for tables created in the specified active branch.
    pub async fn branch_table_spec(
        &self,
        branch: &str,
        table: &str,
    ) -> Result<(datafusion::arrow::datatypes::SchemaRef, String)> {
        let branches = self.branches.lock().await;
        self.ensure_published(branch).await?;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()? {
            return Err(invalid());
        }
        self.local_tables
            .lock()
            .await
            .get(&(branch.to_owned(), table.to_owned()))
            .cloned()
            .ok_or_else(invalid)
    }

    /// Lists captured and branch-local table names without exposing other branches.
    pub async fn branch_tables(&self, branch: &str) -> Result<Vec<String>> {
        let branches = self.branches.lock().await;
        self.ensure_published(branch).await?;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()? {
            return Err(invalid());
        }
        let keys = self.table_keys.lock().await;
        let mut tables: Vec<_> = keys
            .keys()
            .filter(|(name, _)| name == branch)
            .map(|(_, table)| table.clone())
            .collect();
        tables.sort();
        Ok(tables)
    }

    /// Reads the current materialized branch state and its optimistic revision.
    pub async fn snapshot_view(
        &self,
        branch: &str,
        table: &str,
    ) -> Result<(usize, TrustedMemorySnapshot)> {
        let branches = self.branches.lock().await;
        self.ensure_published(branch).await?;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()?
            || !matches!(meta.mode, BranchMode::FederatedOverlay)
        {
            return Err(invalid());
        }
        let keys = self.table_keys.lock().await;
        let key = keys
            .get(&(branch.to_owned(), table.to_owned()))
            .ok_or_else(invalid)?;
        let changes = self.store.load_ordered(branch, table).await?;
        if !matches!(
            changes.first(),
            Some(igloo_storage::overlay::OrderedMutation::Initialize { .. })
        ) || changes.iter().skip(1).any(|change| {
            !matches!(
                change,
                igloo_storage::overlay::OrderedMutation::Replace { .. }
            )
        }) {
            return Err(invalid());
        }
        let after = match changes.last() {
            Some(igloo_storage::overlay::OrderedMutation::Initialize { after, .. })
            | Some(igloo_storage::overlay::OrderedMutation::Replace { after }) => after,
            _ => return Err(invalid()),
        };
        Ok((
            changes.len(),
            TrustedMemorySnapshot::try_new(after.schema(), vec![after.clone()], key.clone())?,
        ))
    }

    /// Insert rows into an already materialized branch table.
    pub async fn insert_batches(
        &self,
        branch: &str,
        table: &str,
        revision: usize,
        rows: datafusion::arrow::record_batch::RecordBatch,
    ) -> Result<usize> {
        self.mutate(branch, table, revision, Some(rows), None, false)
            .await
    }
    /// Delete rows by exact UTF-8 primary keys.
    pub async fn delete_keys(
        &self,
        branch: &str,
        table: &str,
        revision: usize,
        keys: Vec<String>,
    ) -> Result<usize> {
        self.mutate(branch, table, revision, None, Some(keys), false)
            .await
    }
    /// Replace rows identified by their unchanged primary keys.
    pub async fn update_rows(
        &self,
        branch: &str,
        table: &str,
        revision: usize,
        rows: datafusion::arrow::record_batch::RecordBatch,
    ) -> Result<usize> {
        self.mutate(branch, table, revision, Some(rows), None, true)
            .await
    }
    async fn mutate(
        &self,
        branch: &str,
        table: &str,
        revision: usize,
        rows: Option<datafusion::arrow::record_batch::RecordBatch>,
        delete: Option<Vec<String>>,
        update: bool,
    ) -> Result<usize> {
        use datafusion::arrow::array::BooleanArray;
        let lock = self.table_lock(branch, table).await;
        let _guard = lock.lock().await;
        let branches = self.branches.lock().await;
        self.ensure_published(branch).await?;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()?
            || !matches!(meta.mode, BranchMode::FederatedOverlay)
        {
            return Err(invalid());
        }
        let policies = self.table_keys.lock().await;
        let key = policies
            .get(&(branch.to_owned(), table.to_owned()))
            .ok_or_else(invalid)?;
        let changes = self.store.load_ordered(branch, table).await?;
        if changes.len() != revision {
            return Err(DataFusionError::Execution(
                "branch revision conflict".into(),
            ));
        }
        let current = match changes.last() {
            Some(igloo_storage::overlay::OrderedMutation::Initialize { after, .. })
            | Some(igloo_storage::overlay::OrderedMutation::Replace { after }) => after,
            _ => return Err(invalid()),
        };
        if changes.iter().skip(1).any(|change| {
            !matches!(
                change,
                igloo_storage::overlay::OrderedMutation::Replace { .. }
            )
        }) {
            return Err(invalid());
        }
        let schema = current.schema();
        let index = schema.index_of(key).map_err(|_| invalid())?;
        let existing = canonical_keys(current, index)?;
        let mut affected: std::collections::HashSet<String> =
            delete.unwrap_or_default().into_iter().collect();
        if let Some(ref batch) = rows {
            if batch.schema() != schema {
                return Err(invalid());
            }
            let input = canonical_keys(batch, index)?;
            let input_keys: std::collections::HashSet<String> = input.iter().cloned().collect();
            if input_keys.len() != input.len() {
                return Err(invalid());
            }
            if update {
                affected = input_keys;
            }
        }
        let current_keys: std::collections::HashSet<_> = existing.iter().cloned().collect();
        if update && !affected.is_subset(&current_keys) {
            return Err(invalid());
        }
        let mask: BooleanArray = existing
            .iter()
            .map(|value| Some(!affected.contains(value)))
            .collect();
        let kept = datafusion::arrow::compute::filter_record_batch(current, &mask)?;
        let mut batches = vec![kept];
        if let Some(batch) = rows {
            batches.push(batch);
        }
        let after = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
        TrustedMemorySnapshot::try_new(schema, vec![after.clone()], key.clone())?;
        self.store
            .append_ordered(
                branch,
                table,
                igloo_storage::overlay::OrderedMutation::Replace { after },
                meta.max_bytes,
            )
            .await?;
        Ok(revision + 1)
    }

    /// Computes net key insertions and deletions from materialized snapshots.
    pub async fn compute_branch_diff(&self, branch: &str) -> Result<BranchDiff> {
        let branches = self.branches.lock().await;
        self.ensure_published(branch).await?;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()? {
            return Err(invalid());
        }
        let keys = self.table_keys.lock().await;
        let local = self.local_tables.lock().await;
        let tables = self.store.touched_tables(branch).await?;
        let mut diffs = Vec::new();
        for table in tables {
            let key = keys
                .get(&(branch.to_owned(), table.clone()))
                .ok_or_else(invalid)?;
            let changes = self.store.load_ordered(branch, &table).await?;
            let Some(igloo_storage::overlay::OrderedMutation::Initialize { before, .. }) =
                changes.first()
            else {
                return Err(invalid());
            };
            if changes
                .iter()
                .skip(1)
                .any(|c| !matches!(c, igloo_storage::overlay::OrderedMutation::Replace { .. }))
            {
                return Err(invalid());
            }
            let after = match changes.last() {
                Some(igloo_storage::overlay::OrderedMutation::Initialize { after, .. })
                | Some(igloo_storage::overlay::OrderedMutation::Replace { after }) => after,
                _ => return Err(invalid()),
            };
            if before.schema() != after.schema() {
                return Err(invalid());
            }
            let index = before.schema().index_of(key).map_err(|_| invalid())?;
            let before_keys = canonical_keys(before, index)?;
            let after_keys = canonical_keys(after, index)?;
            let left: std::collections::HashSet<_> = before_keys.iter().cloned().collect();
            let right: std::collections::HashSet<_> = after_keys.iter().cloned().collect();
            if left.len() != before_keys.len() || right.len() != after_keys.len() {
                return Err(invalid());
            }
            let sample_rows = changed_row_samples(before, after, index)?;
            let schema_changes = if local.contains_key(&(branch.to_owned(), table.clone())) {
                vec!["created table".to_owned()]
            } else {
                vec![]
            };
            diffs.push(TableDiff {
                table,
                inserted_rows: right.difference(&left).count() as u64,
                deleted_rows: left.difference(&right).count() as u64,
                schema_changes,
                sample_rows,
            });
        }
        Ok(BranchDiff {
            branch: branch.to_owned(),
            base: meta.parent.clone(),
            tables: diffs,
        })
    }

    /// Export complete before/after snapshots for human review. This is not a
    /// promotion command: applying it requires an atomic source-specific
    /// conflict check against the before image.
    pub async fn review_export(&self, branch: &str) -> Result<serde_json::Value> {
        let branches = self.branches.lock().await;
        self.ensure_published(branch).await?;
        let meta = branches.get(branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()? {
            return Err(invalid());
        }
        let keys = self.table_keys.lock().await;
        let mut exports = Vec::new();
        let mut export_bytes = 0usize;
        let mut redacted = false;
        for table in self.store.touched_tables(branch).await? {
            let key = keys
                .get(&(branch.to_owned(), table.clone()))
                .ok_or_else(invalid)?;
            let changes = self.store.load_ordered(branch, &table).await?;
            let Some(igloo_storage::overlay::OrderedMutation::Initialize { before, .. }) =
                changes.first()
            else {
                return Err(invalid());
            };
            if changes
                .iter()
                .skip(1)
                .any(|c| !matches!(c, igloo_storage::overlay::OrderedMutation::Replace { .. }))
            {
                return Err(invalid());
            }
            let after = match changes.last() {
                Some(igloo_storage::overlay::OrderedMutation::Initialize { after, .. })
                | Some(igloo_storage::overlay::OrderedMutation::Replace { after }) => after,
                _ => return Err(invalid()),
            };
            if before.schema() != after.schema() {
                return Err(invalid());
            }
            // Reject oversized exports rather than returning an apparently complete partial plan.
            export_bytes = export_bytes
                .saturating_add(before.get_array_memory_size())
                .saturating_add(after.get_array_memory_size());
            if export_bytes > 262_144 || exports.len() >= 32 {
                return Err(DataFusionError::Execution(
                    "branch review export exceeds size limit".into(),
                ));
            }
            redacted |= before
                .schema()
                .fields()
                .iter()
                .any(|field| is_pii_field(field));
            exports.push(serde_json::json!({"table":table,"key_column":key,"schema":format!("{:?}",before.schema()),"before":batch_json(before)?,"after":batch_json(after)?}));
            if serde_json::to_vec(&exports).map_err(|_| invalid())?.len() > 524_288 {
                return Err(DataFusionError::Execution(
                    "branch review export exceeds size limit".into(),
                ));
            }
        }
        let apply_precondition = if redacted {
            "PII is redacted. A promotion requires an independently authorized review of the original values."
        } else {
            "Atomically verify the complete target matches each before snapshot, then apply the after snapshot; source-specific transaction and authorization are required."
        };
        Ok(serde_json::json!({
            "format": "igloo-review-snapshot-v1",
            "base": meta.parent,
            "tables": exports,
            "apply_precondition": apply_precondition,
            "redacted": redacted,
            "executable": false,
        }))
    }

    pub async fn gc(&self) -> Result<()> {
        let current = now()?;
        let mut branches = self.branches.lock().await;
        let expired: Vec<_> = branches
            .values()
            .filter(|b| b.created_at_epoch_s.saturating_add(b.ttl_seconds) <= current)
            .map(|b| b.name.clone())
            .collect();
        for name in expired {
            self.mark_deleting(&name).await?;
            branches.remove(&name);
            self.initializing.lock().await.remove(&name);
            self.manifests.lock().await.remove(&name);
            self.table_keys
                .lock()
                .await
                .retain(|(branch, _), _| branch != &name);
            self.local_tables
                .lock()
                .await
                .retain(|(branch, _), _| branch != &name);
            self.store.drop_branch(&name).await?;
        }
        Ok(())
    }
    pub async fn get(&self, name: &str) -> Result<BranchMeta> {
        self.gc().await?;
        let branches = self.branches.lock().await;
        self.ensure_published(name).await?;
        branches.get(name).cloned().ok_or_else(invalid)
    }
    pub async fn list(&self) -> Result<Vec<BranchMeta>> {
        self.gc().await?;
        let branches = self.branches.lock().await;
        let pending = self.initializing.lock().await;
        let mut values: Vec<_> = branches
            .values()
            .filter(|m| !pending.contains(&m.name))
            .cloned()
            .collect();
        values.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(values)
    }
    pub async fn drop_branch(&self, name: &str) -> Result<()> {
        let mut branches = self.branches.lock().await;
        if !branches.contains_key(name) {
            return Err(invalid());
        }
        self.mark_deleting(name).await?;
        branches.remove(name);
        self.initializing.lock().await.remove(name);
        self.manifests.lock().await.remove(name);
        self.table_keys
            .lock()
            .await
            .retain(|(branch, _), _| branch != name);
        self.local_tables
            .lock()
            .await
            .retain(|(branch, _), _| branch != name);
        self.store.drop_branch(name).await?;
        Ok(())
    }
}

/// Canonical type-tagged keys; callers of `delete_keys` must use these encodings.
pub fn canonical_keys(
    batch: &datafusion::arrow::record_batch::RecordBatch,
    index: usize,
) -> Result<Vec<String>> {
    use datafusion::arrow::{
        array::{Array, Int64Array, StringArray},
        datatypes::DataType,
    };
    if index >= batch.num_columns() {
        return Err(invalid());
    }
    let column = batch.column(index);
    if column.null_count() != 0 {
        return Err(invalid());
    }
    match column.data_type() {
        DataType::Utf8 => column
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(invalid)?
            .iter()
            .map(|v| {
                v.filter(|s| !s.is_empty())
                    .map(|s| format!("s:{s}"))
                    .ok_or_else(invalid)
            })
            .collect(),
        DataType::Int64 => column
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(invalid)?
            .iter()
            .map(|v| v.map(|i| format!("i:{i}")).ok_or_else(invalid))
            .collect(),
        _ => Err(invalid()),
    }
}

fn changed_row_samples(
    before: &datafusion::arrow::record_batch::RecordBatch,
    after: &datafusion::arrow::record_batch::RecordBatch,
    key_index: usize,
) -> Result<Vec<serde_json::Value>> {
    use datafusion::arrow::{
        array::UInt32Array,
        compute::take,
        row::{RowConverter, SortField},
    };
    let schema = before.schema();
    let converter = RowConverter::new(
        schema
            .fields()
            .iter()
            .map(|f| SortField::new(f.data_type().clone()))
            .collect(),
    )?;
    let old_rows = converter.convert_columns(before.columns())?;
    let new_rows = converter.convert_columns(after.columns())?;
    let old_keys = canonical_keys(before, key_index)?;
    let new_keys = canonical_keys(after, key_index)?;
    let old: HashMap<_, _> = old_keys
        .iter()
        .enumerate()
        .map(|(i, key)| (key, i))
        .collect();
    let selected: Vec<u32> = new_keys
        .iter()
        .enumerate()
        .filter_map(|(i, key)| {
            if old
                .get(key)
                .is_none_or(|j| old_rows.row(*j) != new_rows.row(i))
            {
                u32::try_from(i).ok()
            } else {
                None
            }
        })
        .take(20)
        .collect();
    if selected.is_empty() {
        return Ok(vec![]);
    }
    let indices = UInt32Array::from(selected);
    let columns = after
        .columns()
        .iter()
        .map(|a| take(a.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let sample = datafusion::arrow::record_batch::RecordBatch::try_new(schema.clone(), columns)?;
    batch_json(&sample)
}

fn batch_json(
    batch: &datafusion::arrow::record_batch::RecordBatch,
) -> Result<Vec<serde_json::Value>> {
    use datafusion::arrow::{array::Array, datatypes::DataType};
    let schema = batch.schema();
    let mut writer = datafusion::arrow::json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, datafusion::arrow::json::writer::LineDelimited>(Vec::new());
    writer.write(batch)?;
    writer.finish()?;
    let bytes = writer.into_inner();
    let mut result: Vec<serde_json::Value> = bytes
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).map_err(|_| invalid()))
        .collect::<Result<_>>()?;
    for (column, field) in batch.columns().iter().zip(schema.fields()) {
        let pii = is_pii_field(field);
        let stringify = matches!(
            field.data_type(),
            DataType::Int64
                | DataType::UInt64
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
        );
        if !pii && !stringify {
            continue;
        }
        for (row, object) in result.iter_mut().enumerate() {
            if column.is_null(row) {
                continue;
            }
            let value = if pii {
                PII_REDACTION.to_owned()
            } else {
                datafusion::arrow::util::display::array_value_to_string(column.as_ref(), row)?
            };
            object
                .as_object_mut()
                .ok_or_else(invalid)?
                .insert(field.name().clone(), serde_json::Value::String(value));
        }
    }
    Ok(result)
}

/// Owned immutable rows with an explicitly validated non-null UTF-8 key.
/// This capability cannot be obtained from an arbitrary external provider.
#[derive(Clone)]
pub struct TrustedMemorySnapshot {
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
    key_column: String,
}
impl TrustedMemorySnapshot {
    /// Materialize a read-only provider into an owned snapshot with a memory budget.
    /// The provider can change while it is scanned; this does not promise a
    /// transaction or a shared snapshot across sources. A single source batch
    /// may temporarily exceed the budget before it can be inspected.
    pub async fn capture(
        base: Arc<dyn datafusion::datasource::TableProvider>,
        state: &dyn datafusion::catalog::Session,
        key_column: String,
        max_bytes: usize,
    ) -> Result<Self> {
        use futures::TryStreamExt;
        let schema = base.schema();
        let plan = base.scan(state, None, &[], None).await?;
        let mut stream = datafusion::physical_plan::execute_stream(plan, state.task_ctx())?;
        let mut batches = Vec::new();
        let mut used = 0usize;
        while let Some(batch) = stream.try_next().await? {
            used = used
                .checked_add(batch.get_array_memory_size())
                .and_then(|n| {
                    n.checked_add(std::mem::size_of::<
                        datafusion::arrow::record_batch::RecordBatch,
                    >())
                })
                .ok_or_else(invalid)?;
            if used > max_bytes {
                return Err(DataFusionError::Execution(
                    "branch snapshot memory budget exceeded".into(),
                ));
            }
            batches.push(batch);
        }
        Self::try_new(schema, batches, key_column)
    }
    pub fn try_new(
        schema: datafusion::arrow::datatypes::SchemaRef,
        batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
        key_column: String,
    ) -> Result<Self> {
        use datafusion::arrow::datatypes::DataType;
        let index = schema.index_of(&key_column).map_err(|_| invalid())?;
        if !matches!(
            schema.field(index).data_type(),
            DataType::Utf8 | DataType::Int64
        ) {
            return Err(invalid());
        }
        let mut keys = std::collections::HashSet::new();
        for batch in &batches {
            if batch.schema() != schema {
                return Err(invalid());
            }
            for key in canonical_keys(batch, index)? {
                if !keys.insert(key) {
                    return Err(invalid());
                }
            }
        }
        Ok(Self {
            schema,
            batches,
            key_column,
        })
    }
    /// Keep source-provided tags and classify any additional ontology columns.
    pub fn with_pii_columns(mut self, columns: &std::collections::HashSet<String>) -> Result<Self> {
        use datafusion::arrow::{datatypes::Schema, record_batch::RecordBatch};
        if columns.is_empty() {
            return Ok(self);
        }
        let fields: Vec<_> = self
            .schema
            .fields()
            .iter()
            .map(|field| {
                if columns.contains(field.name()) && !is_pii_field(field) {
                    let mut metadata = field.metadata().clone();
                    metadata.insert(PII_FIELD_METADATA.to_owned(), "pii".to_owned());
                    Arc::new(field.as_ref().clone().with_metadata(metadata))
                } else {
                    field.clone()
                }
            })
            .collect();
        self.schema = Arc::new(Schema::new_with_metadata(
            fields,
            self.schema.metadata().clone(),
        ));
        self.batches = self
            .batches
            .into_iter()
            .map(|batch| RecordBatch::try_new(self.schema.clone(), batch.columns().to_vec()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(self)
    }

    pub fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef {
        &self.schema
    }
    pub fn batches(&self) -> &[datafusion::arrow::record_batch::RecordBatch] {
        &self.batches
    }
    pub fn key_column(&self) -> &str {
        &self.key_column
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::{
        array::StringArray,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    #[tokio::test]
    async fn capture_validates_keys_and_budget() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["a", "b"]))],
        )
        .unwrap();
        let base = Arc::new(
            datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![batch.clone()]])
                .unwrap(),
        );
        let ctx = datafusion::prelude::SessionContext::new();
        let state = ctx.state();
        let snapshot =
            TrustedMemorySnapshot::capture(base.clone(), &state, "id".into(), usize::MAX)
                .await
                .unwrap();
        assert_eq!(
            snapshot
                .batches()
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        assert!(TrustedMemorySnapshot::capture(base, &state, "id".into(), 0)
            .await
            .is_err());
        let duplicates = Arc::new(
            datafusion::datasource::MemTable::try_new(schema, vec![vec![batch.clone(), batch]])
                .unwrap(),
        );
        assert!(
            TrustedMemorySnapshot::capture(duplicates, &state, "id".into(), usize::MAX)
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn initializing_branches_are_hidden_and_abandoned_state_is_reclaimed() {
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path};
        let backend = Arc::new(InMemory::new());
        let store = || {
            Arc::new(ObjectStoreOverlayStore::new(
                backend.clone(),
                Path::from("initializing"),
            ))
        };
        let meta = |name: &str| BranchMeta {
            name: name.into(),
            parent: "main".into(),
            created_at_epoch_s: now().unwrap(),
            ttl_seconds: 3600,
            max_bytes: 1_000_000,
            mode: BranchMode::FederatedOverlay,
        };
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["one"]))],
        )
        .unwrap();
        let snapshot = TrustedMemorySnapshot::try_new(schema, vec![batch], "id".into()).unwrap();
        let manager = BranchManager::open_durable(store()).await.unwrap();
        manager.create_initializing(meta("empty")).await.unwrap();
        let intent_meta = meta("intent");
        manager
            .create_initializing(intent_meta.clone())
            .await
            .unwrap();
        manager
            .record_table_intent(&intent_meta, "source", "id", false)
            .await
            .unwrap();
        manager.create_initializing(meta("partial")).await.unwrap();
        manager
            .commit_first_snapshot("partial", "source", &snapshot, &snapshot)
            .await
            .unwrap();
        let (listed, scanned) =
            tokio::join!(manager.list(), manager.snapshot_view("partial", "source"));
        assert!(listed.unwrap().is_empty());
        assert!(scanned.is_err());
        drop(manager);
        let manager = BranchManager::open_durable(store()).await.unwrap();
        assert!(manager.list().await.unwrap().is_empty());
        assert_eq!(manager.store.branch_bytes("partial").await.unwrap(), 0);
        assert_eq!(manager.store.branch_bytes("empty").await.unwrap(), 0);
        assert_eq!(manager.store.branch_bytes("intent").await.unwrap(), 0);
        manager.create_initializing(meta("complete")).await.unwrap();
        manager
            .commit_first_snapshot("complete", "source", &snapshot, &snapshot)
            .await
            .unwrap();
        manager.finish_initialization("complete").await.unwrap();
        assert_eq!(manager.list().await.unwrap().len(), 1);
        drop(manager);
        let manager = BranchManager::open_durable(store()).await.unwrap();
        assert_eq!(
            manager
                .snapshot_view("complete", "source")
                .await
                .unwrap()
                .1
                .batches()[0]
                .num_rows(),
            1
        );
    }

    #[tokio::test]
    async fn durable_recovery_completes_interrupted_deletion() {
        use futures::TryStreamExt;
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
        let backend = Arc::new(InMemory::new());
        let store = || {
            Arc::new(ObjectStoreOverlayStore::new(
                backend.clone(),
                Path::from("deletion"),
            ))
        };
        let manager = BranchManager::open_durable(store()).await.unwrap();
        manager
            .create(BranchMeta {
                name: "b".into(),
                parent: "main".into(),
                created_at_epoch_s: now().unwrap(),
                ttl_seconds: 3600,
                max_bytes: 1_000_000,
                mode: BranchMode::FederatedOverlay,
            })
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["one"]))],
        )
        .unwrap();
        let snapshot = TrustedMemorySnapshot::try_new(schema, vec![batch], "id".into()).unwrap();
        manager
            .commit_first_snapshot("b", "source", &snapshot, &snapshot)
            .await
            .unwrap();
        manager.mark_deleting("b").await.unwrap();
        let files: Vec<_> = backend
            .list(Some(&Path::from("deletion/branches/b")))
            .try_collect()
            .await
            .unwrap();
        let data = files
            .into_iter()
            .find(|f| f.location.filename() != Some("metadata.json"))
            .unwrap();
        backend.delete(&data.location).await.unwrap();
        drop(manager);
        let recovered = BranchManager::open_durable(store()).await.unwrap();
        assert!(recovered.list().await.unwrap().is_empty());
        assert_eq!(recovered.store.branch_bytes("b").await.unwrap(), 0);
    }

    #[tokio::test]
    async fn durable_failed_snapshot_quota_rolls_back_intent() {
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path};
        let backend = Arc::new(InMemory::new());
        let store = || {
            Arc::new(ObjectStoreOverlayStore::new(
                backend.clone(),
                Path::from("quota"),
            ))
        };
        let manager = BranchManager::open_durable(store()).await.unwrap();
        manager
            .create(BranchMeta {
                name: "b".into(),
                parent: "main".into(),
                created_at_epoch_s: now().unwrap(),
                ttl_seconds: 3600,
                max_bytes: 512,
                mode: BranchMode::FederatedOverlay,
            })
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["one"]))],
        )
        .unwrap();
        let snapshot = TrustedMemorySnapshot::try_new(schema, vec![batch], "id".into()).unwrap();
        assert!(manager
            .commit_first_snapshot("b", "source", &snapshot, &snapshot)
            .await
            .is_err());
        drop(manager);
        let recovered = BranchManager::open_durable(store()).await.unwrap();
        assert_eq!(recovered.list().await.unwrap().len(), 1);
        assert!(recovered.snapshot_view("b", "source").await.is_err());
    }

    #[tokio::test]
    async fn durable_registry_recovers_snapshots_and_rejects_incomplete_intent() {
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path};
        let backend = Arc::new(InMemory::new());
        let store = || {
            Arc::new(ObjectStoreOverlayStore::new(
                backend.clone(),
                Path::from("durable"),
            ))
        };
        let manager = BranchManager::open_durable(store()).await.unwrap();
        manager
            .create(BranchMeta {
                name: "b".into(),
                parent: "main".into(),
                created_at_epoch_s: now().unwrap(),
                ttl_seconds: 3600,
                max_bytes: 1_000_000,
                mode: BranchMode::FederatedOverlay,
            })
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["one"]))],
        )
        .unwrap();
        let snapshot = TrustedMemorySnapshot::try_new(schema, vec![batch], "id".into()).unwrap();
        manager
            .commit_first_snapshot("b", "source", &snapshot, &snapshot)
            .await
            .unwrap();
        manager
            .create_table_from_snapshot("b", "copy", &snapshot)
            .await
            .unwrap();
        drop(manager);
        let recovered = BranchManager::open_durable(store()).await.unwrap();
        assert_eq!(recovered.list().await.unwrap().len(), 1);
        assert_eq!(
            recovered
                .snapshot_view("b", "source")
                .await
                .unwrap()
                .1
                .batches()[0]
                .num_rows(),
            1
        );
        assert_eq!(
            recovered.branch_tables("b").await.unwrap(),
            vec!["copy", "source"]
        );
        let manifest = recovered.manifests.lock().await.get("b").unwrap().clone();
        let mut interrupted = manifest.clone();
        interrupted
            .tables
            .insert("interrupted_copy".into(), ("id".into(), true));
        recovered.save_manifest(&interrupted).await.unwrap();
        drop(recovered);
        let recovered = BranchManager::open_durable(store()).await.unwrap();
        assert_eq!(
            recovered.branch_tables("b").await.unwrap(),
            vec!["copy", "source"]
        );
        let mut broken = recovered.manifests.lock().await.get("b").unwrap().clone();
        broken
            .tables
            .insert("incomplete".into(), ("id".into(), false));
        recovered.save_manifest(&broken).await.unwrap();
        drop(recovered);
        assert!(BranchManager::open_durable(store()).await.is_err());
    }

    #[tokio::test]
    async fn mutations_change_only_materialized_branch_rows() {
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path};
        let manager = BranchManager::new(Arc::new(ObjectStoreOverlayStore::new(
            Arc::new(InMemory::new()),
            Path::from("test"),
        )));
        manager
            .create(BranchMeta {
                name: "b".into(),
                parent: "main".into(),
                created_at_epoch_s: now().unwrap(),
                ttl_seconds: 3600,
                max_bytes: 1_000_000,
                mode: BranchMode::FederatedOverlay,
            })
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let batch = |id, value| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec![id])),
                    Arc::new(StringArray::from(vec![value])),
                ],
            )
            .unwrap()
        };
        let original = batch("a", "old");
        let before =
            TrustedMemorySnapshot::try_new(schema.clone(), vec![original.clone()], "id".into())
                .unwrap();
        manager
            .commit_first_snapshot("b", "t", &before, &before)
            .await
            .unwrap();
        let r = manager
            .insert_batches("b", "t", 1, batch("b", "new"))
            .await
            .unwrap();
        let r = manager
            .update_rows("b", "t", r, batch("a", "updated"))
            .await
            .unwrap();
        let r = manager
            .delete_keys("b", "t", r, vec!["s:b".into()])
            .await
            .unwrap();
        assert!(manager
            .delete_keys("b", "t", r - 1, vec!["s:a".into()])
            .await
            .is_err());
        let review = manager.review_export("b").await.unwrap();
        assert_eq!(review["executable"], false);
        assert_eq!(review["tables"][0]["before"][0]["value"], "old");
        assert_eq!(review["tables"][0]["after"][0]["value"], "updated");
        let (current_revision, snapshot) = manager.snapshot_view("b", "t").await.unwrap();
        assert_eq!(current_revision, r);
        assert_eq!(snapshot.batches()[0].num_rows(), 1);
        let changes = manager.store.load_ordered("b", "t").await.unwrap();
        let Some(igloo_storage::overlay::OrderedMutation::Replace { after }) = changes.last()
        else {
            panic!("expected snapshot");
        };
        assert_eq!(after.num_rows(), 1);
        assert_eq!(
            after
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "updated"
        );
        assert_eq!(
            original
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "old"
        );
        let diff = manager.compute_branch_diff("b").await.unwrap();
        assert_eq!(diff.tables[0].inserted_rows, 0);
        assert_eq!(diff.tables[0].deleted_rows, 0);
        assert_eq!(diff.tables[0].sample_rows[0]["value"], "updated");
    }

    #[tokio::test]
    async fn local_table_catalog_is_branch_scoped_and_quota_safe() {
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path};
        let manager = BranchManager::new(Arc::new(ObjectStoreOverlayStore::new(
            Arc::new(InMemory::new()),
            Path::from("test"),
        )));
        for (name, quota) in [("one", 1_000_000), ("two", 1)] {
            manager
                .create(BranchMeta {
                    name: name.into(),
                    parent: "main".into(),
                    created_at_epoch_s: now().unwrap(),
                    ttl_seconds: 3600,
                    max_bytes: quota,
                    mode: BranchMode::FederatedOverlay,
                })
                .await
                .unwrap();
        }
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["a"]))])
                .unwrap();
        let snapshot = TrustedMemorySnapshot::try_new(schema, vec![batch], "id".into()).unwrap();
        assert!(manager
            .create_table_from_snapshot("two", "t", &snapshot)
            .await
            .is_err());
        assert!(manager.branch_tables("two").await.unwrap().is_empty());
        manager
            .create_table_from_snapshot("one", "t", &snapshot)
            .await
            .unwrap();
        assert!(manager
            .create_table_from_snapshot("one", "t", &snapshot)
            .await
            .is_err());
        assert_eq!(manager.branch_tables("one").await.unwrap(), vec!["t"]);
        assert!(manager.branch_table_spec("two", "t").await.is_err());
        assert_eq!(manager.branch_table_spec("one", "t").await.unwrap().1, "id");
        let diff = manager.compute_branch_diff("one").await.unwrap();
        assert_eq!(diff.tables[0].schema_changes, vec!["created table"]);
        assert_eq!(diff.tables[0].inserted_rows, 1);
        manager.drop_branch("one").await.unwrap();
        assert!(manager.branch_table_spec("one", "t").await.is_err());
    }

    #[tokio::test]
    async fn expired_branch_is_reclaimed() {
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path};
        let store = Arc::new(ObjectStoreOverlayStore::new(
            Arc::new(InMemory::new()),
            Path::from("test"),
        ));
        let manager = BranchManager::new(store.clone());
        manager
            .create(BranchMeta {
                name: "expiring".into(),
                parent: "main".into(),
                created_at_epoch_s: now().unwrap(),
                ttl_seconds: 1,
                max_bytes: 1_000_000,
                mode: BranchMode::FederatedOverlay,
            })
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let snapshot = TrustedMemorySnapshot::try_new(
            schema.clone(),
            vec![
                RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["a"]))]).unwrap(),
            ],
            "id".into(),
        )
        .unwrap();
        manager
            .commit_first_snapshot("expiring", "t", &snapshot, &snapshot)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(manager.list().await.unwrap().is_empty());
        assert_eq!(store.branch_bytes("expiring").await.unwrap(), 0);
    }

    #[tokio::test]
    async fn concurrent_replacements_detect_stale_revision() {
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path};
        let store = Arc::new(ObjectStoreOverlayStore::new(
            Arc::new(InMemory::new()),
            Path::from("test"),
        ));
        let manager = BranchManager::new(store);
        manager
            .create(BranchMeta {
                name: "b".into(),
                parent: "main".into(),
                created_at_epoch_s: now().unwrap(),
                ttl_seconds: 3600,
                max_bytes: 1_000_000,
                mode: BranchMode::FederatedOverlay,
            })
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let make = |value| {
            TrustedMemorySnapshot::try_new(
                schema.clone(),
                vec![RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(StringArray::from(vec![value]))],
                )
                .unwrap()],
                "id".into(),
            )
            .unwrap()
        };
        let before = make("a");
        let first = make("b");
        manager
            .commit_first_snapshot("b", "t", &before, &first)
            .await
            .unwrap();
        let left = make("c");
        let right = make("d");
        let (a, b) = tokio::join!(
            manager.commit_snapshot("b", "t", 1, &left),
            manager.commit_snapshot("b", "t", 1, &right)
        );
        assert_ne!(a.is_ok(), b.is_ok());
        assert!(a.is_ok_and(|v| v == 2) || b.is_ok_and(|v| v == 2));
        let diff = manager.compute_branch_diff("b").await.unwrap();
        assert_eq!(diff.tables.len(), 1);
        assert_eq!(diff.tables[0].inserted_rows, 1);
        assert_eq!(diff.tables[0].deleted_rows, 1);
    }

    #[tokio::test]
    async fn initialization_requires_bound_memory_snapshot() {
        use datafusion::datasource::MemTable;
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path};
        let manager = BranchManager::new(Arc::new(ObjectStoreOverlayStore::new(
            Arc::new(InMemory::new()),
            Path::from("test"),
        )));
        manager
            .create(BranchMeta {
                name: "one".into(),
                parent: "main".into(),
                created_at_epoch_s: now().unwrap(),
                ttl_seconds: 3600,
                max_bytes: 1_000_000,
                mode: BranchMode::FederatedOverlay,
            })
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["a"]))])
                .unwrap();
        let snapshot =
            TrustedMemorySnapshot::try_new(schema.clone(), vec![batch.clone()], "id".into())
                .unwrap();
        let base = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        let untrusted = FederatedOverlayTableProvider::try_new(
            base,
            manager.clone(),
            "one".into(),
            "t".into(),
            "id".into(),
        )
        .unwrap();
        assert!(untrusted.initialize(&snapshot).await.is_err());
        let trusted = FederatedOverlayTableProvider::from_trusted_snapshot(
            snapshot.clone(),
            manager,
            "one".into(),
            "t".into(),
        )
        .unwrap();
        trusted.initialize(&snapshot).await.unwrap();
    }

    #[tokio::test]
    async fn overlay_reads_are_isolated_from_base_and_other_branch() {
        use datafusion::{datasource::MemTable, prelude::SessionContext};
        use igloo_storage::overlay::ObjectStoreOverlayStore;
        use object_store::{memory::InMemory, path::Path};
        let manager = BranchManager::new(Arc::new(ObjectStoreOverlayStore::new(
            Arc::new(InMemory::new()),
            Path::from("test"),
        )));
        for name in ["one", "two"] {
            manager
                .create(BranchMeta {
                    name: name.into(),
                    parent: "main".into(),
                    created_at_epoch_s: now().unwrap(),
                    ttl_seconds: 3600,
                    max_bytes: 1_000_000,
                    mode: BranchMode::FederatedOverlay,
                })
                .await
                .unwrap();
        }
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = |v| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec![v]))])
                .unwrap()
        };
        let base_batch = batch("base");
        let base =
            Arc::new(MemTable::try_new(schema.clone(), vec![vec![base_batch.clone()]]).unwrap());
        let before =
            TrustedMemorySnapshot::try_new(schema.clone(), vec![base_batch], "id".into()).unwrap();
        let after =
            TrustedMemorySnapshot::try_new(schema.clone(), vec![batch("branch")], "id".into())
                .unwrap();
        manager
            .commit_first_snapshot("one", "t", &before, &after)
            .await
            .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("base", base.clone()).unwrap();
        for name in ["one", "two"] {
            let provider = FederatedOverlayTableProvider::try_new(
                base.clone(),
                manager.clone(),
                name.into(),
                "t".into(),
                "id".into(),
            )
            .unwrap();
            ctx.register_table(name, Arc::new(provider)).unwrap();
        }
        for (name, expected) in [("base", "base"), ("one", "branch"), ("two", "base")] {
            let batches = ctx
                .sql(&format!("SELECT id FROM {name}"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let values = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(values.value(0), expected);
        }
    }

    #[test]
    fn diff_samples_are_bounded() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let before = RecordBatch::new_empty(schema.clone());
        let keys: Vec<String> = (0..30).map(|n| format!("key-{n}")).collect();
        let after = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(keys))]).unwrap();
        assert_eq!(changed_row_samples(&before, &after, 0).unwrap().len(), 20);
    }

    #[test]
    fn int64_keys_are_type_tagged_and_unique() {
        use datafusion::arrow::array::Int64Array;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![i64::MIN, 1]))],
        )
        .unwrap();
        assert_eq!(
            canonical_keys(&batch, 0).unwrap(),
            vec![format!("i:{}", i64::MIN), "i:1".to_owned()]
        );
        assert!(TrustedMemorySnapshot::try_new(schema, vec![batch], "id".into()).is_ok());
        let strings = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["1"]))],
        )
        .unwrap();
        assert_eq!(canonical_keys(&strings, 0).unwrap(), vec!["s:1"]);
        assert!(canonical_keys(&strings, 1).is_err());
    }

    #[test]
    fn diff_samples_preserve_integer_precision_and_nulls() {
        use datafusion::arrow::array::UInt64Array;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("n", DataType::UInt64, false),
            Field::new("optional", DataType::Utf8, true),
        ]));
        let before = RecordBatch::new_empty(schema.clone());
        let after = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["key"])),
                Arc::new(UInt64Array::from(vec![u64::MAX])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        let samples = changed_row_samples(&before, &after, 0).unwrap();
        assert_eq!(samples[0]["n"], u64::MAX.to_string());
        assert!(samples[0]["optional"].is_null());
        assert!(samples[0].as_object().unwrap().contains_key("optional"));
    }

    #[test]
    fn trusted_snapshot_rejects_duplicate_and_null_keys() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, true)]));
        let batch = |values| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(values))]).unwrap()
        };
        assert!(TrustedMemorySnapshot::try_new(
            schema.clone(),
            vec![batch(vec![Some("a"), Some("a")])],
            "id".into()
        )
        .is_err());
        assert!(TrustedMemorySnapshot::try_new(
            schema.clone(),
            vec![batch(vec![None])],
            "id".into()
        )
        .is_err());
        assert!(TrustedMemorySnapshot::try_new(
            schema.clone(),
            vec![batch(vec![Some("a"), Some("b")])],
            "id".into()
        )
        .is_ok());
    }
}

/// Read-only overlay view. Mutations are accepted only through the manager.
pub struct FederatedOverlayTableProvider {
    base: Arc<dyn datafusion::datasource::TableProvider>,
    manager: Arc<BranchManager>,
    branch: String,
    table: String,
    trusted: Option<TrustedMemorySnapshot>,
}
impl FederatedOverlayTableProvider {
    pub fn try_new(
        base: Arc<dyn datafusion::datasource::TableProvider>,
        manager: Arc<BranchManager>,
        branch: String,
        table: String,
        key_column: String,
    ) -> Result<Self> {
        use datafusion::arrow::datatypes::DataType;
        let schema = base.schema();
        let index = schema.index_of(&key_column).map_err(|_| invalid())?;
        if !matches!(
            schema.field(index).data_type(),
            DataType::Utf8 | DataType::Int64
        ) {
            return Err(invalid());
        }
        Ok(Self {
            base,
            manager,
            branch,
            table,
            trusted: None,
        })
    }
    /// Builds a provider whose immutable base is exactly the validated snapshot.
    pub fn from_trusted_snapshot(
        snapshot: TrustedMemorySnapshot,
        manager: Arc<BranchManager>,
        branch: String,
        table: String,
    ) -> Result<Self> {
        let base = Arc::new(datafusion::datasource::MemTable::try_new(
            snapshot.schema.clone(),
            vec![snapshot.batches.clone()],
        )?);
        Ok(Self {
            base,
            manager,
            branch,
            table,
            trusted: Some(snapshot),
        })
    }
    /// Initializes a branch only when its immutable base is bound to a trusted snapshot.
    pub async fn initialize(&self, after: &TrustedMemorySnapshot) -> Result<()> {
        let before = self.trusted.as_ref().ok_or_else(|| {
            DataFusionError::NotImplemented("base snapshot consistency is not established".into())
        })?;
        self.manager
            .commit_first_snapshot(&self.branch, &self.table, before, after)
            .await
    }
}
impl std::fmt::Debug for FederatedOverlayTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FederatedOverlayTableProvider")
            .finish_non_exhaustive()
    }
}
#[async_trait::async_trait]
impl datafusion::datasource::TableProvider for FederatedOverlayTableProvider {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        self.base.schema()
    }
    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }
    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let branches = self.manager.branches.lock().await;
        let meta = branches.get(&self.branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()? {
            return Err(invalid());
        }
        if !matches!(meta.mode, BranchMode::FederatedOverlay) {
            return Err(DataFusionError::NotImplemented(
                "Iceberg branch references require a branch-aware base provider".into(),
            ));
        }
        let changes = self
            .manager
            .store
            .load_ordered(&self.branch, &self.table)
            .await?;
        // The branch existence check and overlay read are complete. Do not
        // hold the global registry lock while a remote provider plans a scan.
        drop(branches);
        if changes.is_empty() {
            return self.base.scan(state, projection, filters, limit).await;
        }
        if !matches!(
            changes.first(),
            Some(igloo_storage::overlay::OrderedMutation::Initialize { .. })
        ) {
            return Err(invalid());
        }
        if changes.iter().skip(1).any(|change| {
            !matches!(
                change,
                igloo_storage::overlay::OrderedMutation::Replace { .. }
            )
        }) {
            return Err(DataFusionError::NotImplemented(
                "ordered overlay replay is not implemented".into(),
            ));
        }
        let after = match changes.last() {
            Some(igloo_storage::overlay::OrderedMutation::Initialize { after, .. })
            | Some(igloo_storage::overlay::OrderedMutation::Replace { after }) => after,
            _ => {
                return Err(DataFusionError::NotImplemented(
                    "ordered overlay replay is not implemented".into(),
                ))
            }
        };
        if after.schema() != self.base.schema() {
            return Err(invalid());
        }
        Ok(
            datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
                &[vec![after.clone()]],
                self.schema(),
                projection.cloned(),
            )?,
        )
    }
}

/// A read-only provider whose implementor attests the immutable Iceberg snapshot ID.
pub trait IcebergRefProvider: datafusion::datasource::TableProvider {
    fn snapshot_id(&self) -> i64;
}

/// Zero-copy metadata binding to an already pinned Iceberg snapshot provider.
pub struct IcebergRefTableProvider {
    base: Arc<dyn IcebergRefProvider>,
    manager: Arc<BranchManager>,
    branch: String,
}
impl IcebergRefTableProvider {
    pub fn new(
        base: Arc<dyn IcebergRefProvider>,
        manager: Arc<BranchManager>,
        branch: String,
    ) -> Self {
        Self {
            base,
            manager,
            branch,
        }
    }
}
impl std::fmt::Debug for IcebergRefTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergRefTableProvider")
            .finish_non_exhaustive()
    }
}
#[async_trait::async_trait]
impl datafusion::datasource::TableProvider for IcebergRefTableProvider {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        self.base.schema()
    }
    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }
    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let branches = self.manager.branches.lock().await;
        let meta = branches.get(&self.branch).ok_or_else(invalid)?;
        if meta.created_at_epoch_s.saturating_add(meta.ttl_seconds) <= now()? {
            return Err(invalid());
        }
        match meta.mode {
            BranchMode::IcebergRef { snapshot_id } if snapshot_id == self.base.snapshot_id() => {
                self.base.scan(state, projection, filters, limit).await
            }
            _ => Err(DataFusionError::Execution(
                "Iceberg branch snapshot mismatch".into(),
            )),
        }
    }
}

#[cfg(test)]
mod iceberg_ref_tests {
    use super::*;
    use datafusion::{
        arrow::{
            array::StringArray,
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        },
        datasource::{MemTable, TableProvider, TableType},
        prelude::SessionContext,
    };
    use igloo_storage::overlay::ObjectStoreOverlayStore;
    use object_store::{memory::InMemory, path::Path};
    #[derive(Debug)]
    struct Pinned {
        table: MemTable,
        id: i64,
    }
    #[async_trait::async_trait]
    impl TableProvider for Pinned {
        fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
            self.table.schema()
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        async fn scan(
            &self,
            state: &dyn datafusion::catalog::Session,
            projection: Option<&Vec<usize>>,
            filters: &[datafusion::logical_expr::Expr],
            limit: Option<usize>,
        ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            self.table.scan(state, projection, filters, limit).await
        }
    }
    impl IcebergRefProvider for Pinned {
        fn snapshot_id(&self) -> i64 {
            self.id
        }
    }
    #[tokio::test]
    async fn validates_pinned_snapshot_before_delegating() {
        let manager = BranchManager::new(Arc::new(ObjectStoreOverlayStore::new(
            Arc::new(InMemory::new()),
            Path::from("test"),
        )));
        manager
            .create(BranchMeta {
                name: "ice".into(),
                parent: "main".into(),
                created_at_epoch_s: now().unwrap(),
                ttl_seconds: 3600,
                max_bytes: 10_000,
                mode: BranchMode::IcebergRef { snapshot_id: 42 },
            })
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["value"]))],
        )
        .unwrap();
        let make = |id| {
            Arc::new(Pinned {
                table: MemTable::try_new(schema.clone(), vec![vec![batch.clone()]]).unwrap(),
                id,
            })
        };
        let ctx = SessionContext::new();
        ctx.register_table(
            "right",
            Arc::new(IcebergRefTableProvider::new(
                make(42),
                manager.clone(),
                "ice".into(),
            )),
        )
        .unwrap();
        ctx.register_table(
            "wrong",
            Arc::new(IcebergRefTableProvider::new(
                make(43),
                manager,
                "ice".into(),
            )),
        )
        .unwrap();
        assert_eq!(
            ctx.sql("SELECT * FROM right")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap()[0]
                .num_rows(),
            1
        );
        assert!(ctx
            .sql("SELECT * FROM wrong")
            .await
            .unwrap()
            .collect()
            .await
            .is_err());
    }
}

pub mod sqlite_promotion;
