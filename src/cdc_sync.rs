// src/cdc_sync.rs
use std::collections::HashSet;
use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::cache_layer::Cache;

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
}

impl CdcListener {
    pub fn new(event_dir: &str) -> Self {
        Self {
            event_dir: PathBuf::from(event_dir),
            processed: Mutex::new(HashSet::new()),
        }
    }

    /// Processes pending (not-yet-seen) CDC events. Returns the number of
    /// new events found.
    ///
    /// Any new event means the source data may have changed, so all cached
    /// results are conservatively invalidated. Finer-grained invalidation
    /// (per table / per key) is on the roadmap (F2.2).
    pub fn sync(&self, cache: &Cache) -> usize {
        let mut processed = self.processed.lock().expect("cdc lock poisoned");
        let events = self.read_new_local_events(&mut processed);
        if events == 0 {
            log::debug!("No new CDC events found in {:?}.", self.event_dir);
        } else {
            cache.clear();
            log::info!("{events} CDC event(s) processed; cache invalidated.");
        }
        events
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

    fn read_new_local_events(&self, processed: &mut HashSet<PathBuf>) -> usize {
        let entries = match std::fs::read_dir(&self.event_dir) {
            Ok(entries) => entries,
            Err(e) => {
                if e.kind() == std::io::ErrorKind::NotFound {
                    processed.clear();
                }
                log::warn!("Failed to read CDC directory {:?}: {e}", self.event_dir);
                return 0;
            }
        };

        let mut present = HashSet::new();
        let mut complete = true;
        let mut count = 0;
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
            if !path.extension().is_some_and(|ext| ext == "json") {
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
            if let Err(e) =
                serde_json::from_reader::<_, serde::de::IgnoredAny>(BufReader::new(file))
            {
                log::warn!("Failed to read CDC event {path:?}: {e}");
                continue;
            }
            present.insert(path);
            count += 1;
        }
        if complete {
            *processed = present;
        } else {
            processed.extend(present);
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::CdcListener;
    use crate::cache_layer::Cache;
    use std::time::Duration;

    fn test_cache() -> Cache {
        Cache::new(16, Duration::from_secs(300))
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
