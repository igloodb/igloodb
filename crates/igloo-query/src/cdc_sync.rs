// src/cdc_sync.rs
use std::collections::HashSet;
use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::cache_layer::{Cache, TableDependency};

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct EventFields {
    version: serde_json::Value,
    #[serde(rename = "type")]
    kind: serde_json::Value,
    table: serde_json::Value,
    commit_id: serde_json::Value,
    previous_snapshot_id: Option<serde_json::Value>,
}

// Serde's derived struct deserializer also accepts sequences; scoped events
// must be objects so legacy arrays remain global invalidation markers.
struct ObjectEvent(EventFields);

impl<'de> serde::Deserialize<'de> for ObjectEvent {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor;
        impl<'de> serde::de::Visitor<'de> for ObjectVisitor {
            type Value = ObjectEvent;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a CDC event object")
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                map: M,
            ) -> Result<Self::Value, M::Error> {
                use serde::Deserialize;
                EventFields::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(ObjectEvent)
            }
        }
        deserializer.deserialize_map(ObjectVisitor)
    }
}

impl EventFields {
    fn dependency(&self) -> Option<TableDependency> {
        if self.version.as_u64()? != 1 || self.kind.as_str()? != "table_commit" {
            return None;
        }
        let table = self.table.as_str()?;
        if table.split('.').count() != 3
            || !table.split('.').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            })
        {
            return None;
        }
        let snapshot_id = match &self.previous_snapshot_id {
            Some(value) => Some(value.as_str()?.parse().ok()?),
            None => None,
        };
        Some(TableDependency {
            table: table.into(),
            snapshot_id,
        })
    }
}

/// Watches a location for Change Data Capture (CDC) events and invalidates
/// cache entries when the underlying data changes.
///
/// For local development the location is a directory of JSON event files
/// (see `dummy_iceberg_cdc/`). Remote locations (e.g. an Iceberg table on
/// S3) are not implemented yet.
///
/// The listener processes a valid JSON event path once while it remains
/// present. Publishers should atomically rename each event to a new file name.
pub struct CdcListener {
    event_dir: PathBuf,
    processed: Mutex<HashSet<PathBuf>>,
    commits: Mutex<HashSet<(String, String)>>,
}

impl CdcListener {
    pub fn new(event_dir: &str) -> Self {
        Self {
            event_dir: PathBuf::from(event_dir),
            processed: Mutex::new(HashSet::new()),
            commits: Mutex::new(HashSet::new()),
        }
    }

    /// Processes pending (not-yet-seen) CDC events. Returns the number of
    /// new events found.
    ///
    /// Version 1 table commit events invalidate the named registered table;
    /// other events conservatively invalidate all entries. Commit IDs, when
    /// supplied, are unique per table and deduplicated within a bounded window.
    pub fn sync(&self, cache: &Cache) -> usize {
        let mut processed = self.processed.lock().expect("cdc lock poisoned");
        let events = self.read_new_local_events(&mut processed);
        if events.is_empty() {
            log::debug!("No new CDC events found in {:?}.", self.event_dir);
        } else {
            for target in &events {
                match target {
                    Some(target) => cache.invalidate_dependency(target.clone()),
                    None => cache.clear(),
                }
            }
            log::info!(
                "{} CDC event(s) processed; cache invalidated.",
                events.len()
            );
        }
        events.len()
    }

    /// Spawns a background task that syncs every `poll_interval` until the
    /// runtime shuts down. Used by `igloo serve` to keep the cache fresh.
    pub fn spawn_polling(
        self: Arc<Self>,
        cache: Arc<Cache>,
        poll_interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        log::info!(
            "CDC polling started: watching {:?} every {:?}",
            self.event_dir,
            poll_interval
        );
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(poll_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let cdc = self.clone();
                let cache = cache.clone();
                if let Err(err) = tokio::task::spawn_blocking(move || cdc.sync(&cache)).await {
                    log::error!("CDC polling stopped: {err}");
                    break;
                }
            }
        })
    }

    fn read_new_local_events(
        &self,
        processed: &mut HashSet<PathBuf>,
    ) -> Vec<Option<TableDependency>> {
        let entries = match std::fs::read_dir(&self.event_dir) {
            Ok(entries) => entries,
            Err(e) => {
                if e.kind() == std::io::ErrorKind::NotFound {
                    processed.clear();
                }
                log::warn!("Failed to read CDC directory {:?}: {e}", self.event_dir);
                return Vec::new();
            }
        };

        let mut present = HashSet::new();
        let mut complete = true;
        let mut events = Vec::new();
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(e) => {
                    complete = false;
                    log::warn!("Failed to list CDC directory {:?}: {e}", self.event_dir);
                    continue;
                }
            };
            let path = entry.path();
            if path.extension().is_none_or(|ext| ext != "json") {
                continue;
            }
            if processed.contains(&path) {
                present.insert(path);
                continue;
            }
            match entry.file_type() {
                Ok(kind) if kind.is_file() => {}
                Ok(_) => continue,
                Err(e) => {
                    log::warn!("Failed to inspect CDC event {path:?}: {e}");
                    continue;
                }
            }
            let file = match File::open(&path) {
                Ok(file) => file,
                Err(e) => {
                    log::warn!("Failed to open CDC event {path:?}: {e}");
                    continue;
                }
            };
            // Invalidation needs only a complete event marker. Validate the
            // JSON without allocating or logging the event payload.
            let event: EventFields =
                match serde_json::from_reader::<_, ObjectEvent>(BufReader::new(file)) {
                    Ok(ObjectEvent(event)) => event,
                    Err(e) => {
                        // Any complete legacy JSON value is a global invalidation.
                        if File::open(&path).ok().is_some_and(|file| {
                            serde_json::from_reader::<_, serde::de::IgnoredAny>(BufReader::new(
                                file,
                            ))
                            .is_ok()
                        }) {
                            present.insert(path);
                            events.push(None);
                        } else {
                            log::warn!("Failed to read CDC event {path:?}: {e}");
                        }
                        continue;
                    }
                };
            let target = event.dependency();
            present.insert(path);
            if let (Some(target), Some(commit)) = (
                target.as_ref(),
                event.commit_id.as_str().filter(|v| !v.is_empty()),
            ) {
                let mut commits = self.commits.lock().expect("cdc commit lock poisoned");
                // Eviction only causes extra invalidation; it cannot preserve stale data.
                if commits.len() >= 4096 {
                    commits.clear();
                }
                if !commits.insert((target.table.clone(), commit.to_owned())) {
                    continue;
                }
            }
            events.push(target);
        }
        if complete {
            *processed = present;
        } else {
            processed.extend(present);
        }
        events
    }
}

#[cfg(test)]
mod tests {
    use super::CdcListener;
    use crate::cache_layer::{Cache, CacheLookup, TableDependency};
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::Duration;

    fn test_cache() -> Cache {
        Cache::new(16, Duration::from_secs(300))
    }

    fn dependencies(table: &str, snapshot_id: Option<i64>) -> Option<HashSet<TableDependency>> {
        Some(HashSet::from([TableDependency {
            table: table.into(),
            snapshot_id,
        }]))
    }

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("igloo_cdc_test_{}_{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn sync_invalidates_cache_when_events_present() {
        let dir = temp_dir("events");
        std::fs::write(dir.join("event1.json"), r#"{"event": "update"}"#).unwrap();

        let cache = test_cache();
        cache.set("SELECT 1", Vec::new());

        let listener = CdcListener::new(dir.to_str().unwrap());
        let n = listener.sync(&cache);

        assert_eq!(n, 1);
        assert!(
            cache.is_empty(),
            "cache should be invalidated by CDC events"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn sync_processes_each_event_only_once() {
        let dir = temp_dir("dedup");
        std::fs::write(dir.join("event1.json"), r#"{"event": "update"}"#).unwrap();

        let cache = test_cache();
        let listener = CdcListener::new(dir.to_str().unwrap());
        assert_eq!(listener.sync(&cache), 1);

        // The same file must not count as a new event on the next sync, so
        // freshly cached results survive.
        cache.set("SELECT 1", Vec::new());
        assert_eq!(listener.sync(&cache), 0);
        assert_eq!(cache.len(), 1, "cache must survive an already-seen event");

        // A NEW event invalidates again.
        std::fs::write(dir.join("event2.json"), r#"{"event": "delete"}"#).unwrap();
        assert_eq!(listener.sync(&cache), 1);
        assert!(cache.is_empty());

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn removed_event_paths_can_be_reused_after_polling() {
        let dir = temp_dir("reused");
        let event = dir.join("event.json");
        let cache = test_cache();
        let listener = CdcListener::new(dir.to_str().unwrap());

        std::fs::write(&event, r#"{"event": "insert"}"#).unwrap();
        assert_eq!(listener.sync(&cache), 1);
        std::fs::remove_file(&event).unwrap();
        assert_eq!(listener.sync(&cache), 0);

        cache.set("SELECT 1", Vec::new());
        std::fs::write(&event, r#"{"event": "delete"}"#).unwrap();
        assert_eq!(listener.sync(&cache), 1);
        assert!(cache.is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn incomplete_event_is_retried_after_it_is_written() {
        let dir = temp_dir("partial");
        let event = dir.join("event.json");
        let cache = test_cache();
        cache.set("SELECT 1", Vec::new());
        let listener = CdcListener::new(dir.to_str().unwrap());

        std::fs::write(&event, r#"{"event": "#).unwrap();
        assert_eq!(listener.sync(&cache), 0);
        assert_eq!(cache.len(), 1);

        std::fs::write(&event, r#"{"event": "insert"}"#).unwrap();
        assert_eq!(listener.sync(&cache), 1);
        assert!(cache.is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn legacy_array_that_resembles_commit_invalidates_globally() {
        let dir = temp_dir("array_event");
        let cache = test_cache();
        let CacheLookup::Miss(miss) =
            cache.lookup_with_dependencies("unrelated".into(), dependencies("data.public.b", None))
        else {
            panic!("expected cache miss")
        };
        cache.fill(miss, std::sync::Arc::new(Vec::new()));
        std::fs::write(
            dir.join("event.json"),
            r#"[1,"table_commit","data.public.a","42"]"#,
        )
        .unwrap();
        let listener = CdcListener::new(dir.to_str().unwrap());
        assert_eq!(listener.sync(&cache), 1);
        assert!(cache.is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn table_commit_preserves_unrelated_entries_and_deduplicates_commit() {
        let dir = temp_dir("table_commit");
        let cache = test_cache();
        let listener = CdcListener::new(dir.to_str().unwrap());
        for (key, table) in [("a", "data.public.a"), ("b", "data.public.b")] {
            let deps = dependencies(table, None);
            let CacheLookup::Miss(miss) = cache.lookup_with_dependencies(key.to_owned(), deps)
            else {
                panic!()
            };
            cache.fill(miss, Arc::new(Vec::new()));
        }
        let event =
            r#"{"version":1,"type":"table_commit","table":"data.public.a","commit_id":"42"}"#;
        std::fs::write(dir.join("first.json"), event).unwrap();
        assert_eq!(listener.sync(&cache), 1);
        assert!(cache.get("a").is_none());
        assert!(cache.get("b").is_some());
        let CacheLookup::Miss(miss) =
            cache.lookup_with_dependencies("a".into(), dependencies("data.public.a", None))
        else {
            panic!()
        };
        cache.fill(miss, Arc::new(Vec::new()));
        std::fs::write(dir.join("second.json"), event).unwrap();
        assert_eq!(listener.sync(&cache), 0);
        assert!(cache.get("a").is_some());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn table_event_fences_inflight_fill_and_unknown_dependencies() {
        let dir = temp_dir("table_race");
        let cache = test_cache();
        let listener = CdcListener::new(dir.to_str().unwrap());
        cache.set("legacy", Vec::new());
        let CacheLookup::Miss(miss) =
            cache.lookup_with_dependencies("pending".into(), dependencies("data.public.a", None))
        else {
            panic!()
        };
        let CacheLookup::Miss(unrelated) =
            cache.lookup_with_dependencies("unrelated".into(), dependencies("data.public.b", None))
        else {
            panic!()
        };
        std::fs::write(
            dir.join("event.json"),
            r#"{"version":1,"type":"table_commit","table":"data.public.a"}"#,
        )
        .unwrap();
        assert_eq!(listener.sync(&cache), 1);
        cache.fill(miss, Arc::new(Vec::new()));
        cache.fill(unrelated, Arc::new(Vec::new()));
        assert!(cache.get("unrelated").is_some());
        assert!(cache.get("legacy").is_none());
        assert!(cache.get("pending").is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn snapshot_commit_evicts_and_fences_only_the_previous_snapshot() {
        let dir = temp_dir("snapshot_commit");
        let cache = test_cache();
        let listener = CdcListener::new(dir.to_str().unwrap());
        let table = "lake.analytics.orders";
        let old = dependencies(table, Some(41));
        let new = dependencies(table, Some(42));
        for (key, deps) in [("old", old.clone()), ("new", new.clone())] {
            let CacheLookup::Miss(miss) = cache.lookup_with_dependencies(key.into(), deps) else {
                panic!("expected empty cache");
            };
            cache.fill(miss, Arc::new(Vec::new()));
        }
        let CacheLookup::Miss(old_fill) = cache.lookup_with_dependencies("old fill".into(), old)
        else {
            panic!("expected a cache miss");
        };
        let CacheLookup::Miss(new_fill) = cache.lookup_with_dependencies("new fill".into(), new)
        else {
            panic!("expected a cache miss");
        };
        std::fs::write(
            dir.join("event.json"),
            r#"{"version":1,"type":"table_commit","table":"lake.analytics.orders","commit_id":"42","previous_snapshot_id":"41"}"#,
        )
        .unwrap();
        assert_eq!(listener.sync(&cache), 1);
        cache.fill(old_fill, Arc::new(Vec::new()));
        cache.fill(new_fill, Arc::new(Vec::new()));
        assert!(cache.get("old").is_none());
        assert!(cache.get("old fill").is_none());
        assert!(cache.get("new").is_some());
        assert!(cache.get("new fill").is_some());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn sync_keeps_cache_when_no_events() {
        let dir = temp_dir("no_events");

        let cache = test_cache();
        cache.set("SELECT 1", Vec::new());

        let listener = CdcListener::new(dir.to_str().unwrap());
        let n = listener.sync(&cache);

        assert_eq!(n, 0);
        assert_eq!(cache.len(), 1, "cache should be untouched without events");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn sync_handles_missing_directory() {
        let cache = test_cache();
        cache.set("SELECT 1", Vec::new());

        let listener = CdcListener::new("s3://some-bucket/does-not-exist");
        let n = listener.sync(&cache);

        assert_eq!(n, 0);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn sync_ignores_non_json_files() {
        let dir = temp_dir("non_json");
        std::fs::write(dir.join("notes.txt"), "not an event").unwrap();

        let cache = test_cache();
        cache.set("SELECT 1", Vec::new());

        let listener = CdcListener::new(dir.to_str().unwrap());
        let n = listener.sync(&cache);

        assert_eq!(n, 0);
        assert_eq!(cache.len(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
