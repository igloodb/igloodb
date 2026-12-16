//! Persistent, bounded cache for local object-store byte ranges.
use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, stream::BoxStream, StreamExt, TryStreamExt};
use object_store::{
    local::LocalFileSystem, path::Path, CopyOptions, GetOptions, GetRange, GetResult,
    GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use sha2::{Digest, Sha256};
use std::{
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    ops::Range,
    path::{Path as FsPath, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

const MAX_RANGE: u64 = 16 * 1024 * 1024;
const HEADER: u64 = 32;

#[derive(Debug, Clone, Copy, Default)]
pub struct DiskCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub disk_bytes: u64,
}

#[derive(Debug)]
struct DiskState {
    directory: PathBuf,
    max_bytes: u64,
    bytes: u64,
    _lock: File,
}
#[derive(Debug)]
pub struct DiskRangeCache {
    store: LocalFileSystem,
    max_bytes: u64,
    state: Arc<Mutex<DiskState>>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl DiskRangeCache {
    pub fn open(directory: &FsPath, max_bytes: u64) -> io::Result<Self> {
        if !cfg!(unix) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "local range cache requires Unix file version metadata",
            ));
        }
        if max_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local range cache capacity must be positive",
            ));
        }
        let directory = directory.join("igloo-parquet-ranges-v1");
        fs::create_dir_all(
            directory
                .parent()
                .ok_or_else(|| io::Error::other("invalid cache directory"))?,
        )?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            match fs::DirBuilder::new().mode(0o700).create(&directory) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
        }
        #[cfg(not(unix))]
        fs::create_dir_all(&directory)?;
        if !fs::symlink_metadata(&directory)?.file_type().is_dir() {
            return Err(io::Error::other("cache namespace is not a directory"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if fs::metadata(&directory)?.permissions().mode() & 0o077 != 0 {
                return Err(io::Error::other("cache namespace is not private"));
            }
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join(".lock"))?;
        lock.try_lock().map_err(io::Error::other)?;
        let mut state = DiskState {
            directory,
            max_bytes,
            bytes: 0,
            _lock: lock,
        };
        for entry in fs::read_dir(&state.directory)? {
            let entry = entry?;
            let name = entry.file_name();
            if name.to_string_lossy().starts_with(".igloo-tmp-") {
                fs::remove_file(entry.path())?;
                continue;
            }
            if is_entry(&name.to_string_lossy()) {
                let meta = entry.metadata()?;
                if meta.is_file() {
                    state.bytes = state.bytes.saturating_add(meta.len());
                }
            }
        }
        state.evict_to(max_bytes);
        if state.bytes > max_bytes {
            return Err(io::Error::other("unable to enforce cache capacity"));
        }
        Ok(Self {
            store: LocalFileSystem::new(),
            max_bytes,
            state: Arc::new(Mutex::new(state)),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        })
    }
    pub fn stats(&self) -> DiskCacheStats {
        DiskCacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            disk_bytes: self.state.lock().map(|s| s.bytes).unwrap_or_default(),
        }
    }
    async fn version(&self, location: &Path) -> Option<String> {
        let path = self.store.path_to_filesystem(location).ok()?;
        tokio::task::spawn_blocking(move || {
            let m = fs::metadata(path).ok()?;
            if !m.is_file() {
                return None;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                Some(format!(
                    "{}:{}:{}:{}:{}:{}:{}",
                    m.dev(),
                    m.ino(),
                    m.len(),
                    m.mtime(),
                    m.mtime_nsec(),
                    m.ctime(),
                    m.ctime_nsec()
                ))
            }
            #[cfg(not(unix))]
            {
                let _ = m;
                None
            }
        })
        .await
        .ok()
        .flatten()
    }
    async fn read_cache(&self, key: String, len: u64) -> Option<Bytes> {
        let state = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let mut state = state.lock().ok()?;
            let path = state.directory.join(key);
            let metadata = fs::symlink_metadata(&path).ok()?;
            if !metadata.file_type().is_file() || metadata.len() != len + HEADER {
                if metadata.file_type().is_file() && fs::remove_file(&path).is_ok() {
                    state.recount();
                }
                return None;
            }
            let data = fs::read(&path).ok()?;
            if data.len() as u64 == len + HEADER
                && Sha256::digest(&data[32..]).as_slice() == &data[..32]
            {
                return Some(Bytes::from(data).slice(HEADER as usize..));
            }
            if fs::remove_file(path).is_ok() {
                state.recount();
            }
            None
        })
        .await
        .ok()
        .flatten()
    }
    async fn write_cache(&self, key: String, data: Bytes) {
        let state = self.state.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let Ok(mut state) = state.lock() else {
                return;
            };
            let size = data.len() as u64 + HEADER;
            if size > state.max_bytes {
                return;
            }
            let path = state.directory.join(key);
            if path.exists() {
                return;
            }
            let target = state.max_bytes.saturating_sub(size);
            state.evict_to(target);
            if state.bytes.saturating_add(size) > state.max_bytes {
                return;
            }
            let Ok(mut temp) = tempfile::Builder::new()
                .prefix(".igloo-tmp-")
                .tempfile_in(&state.directory)
            else {
                return;
            };
            if temp
                .write_all(&Sha256::digest(&data))
                .and_then(|()| temp.write_all(&data))
                .is_err()
            {
                return;
            }
            if temp.persist_noclobber(path).is_ok() {
                state.bytes += size;
            }
        })
        .await;
    }
}
fn is_entry(name: &str) -> bool {
    name.len() == 64
        && name
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
impl DiskState {
    fn recount(&mut self) {
        let Ok(entries) = fs::read_dir(&self.directory) else {
            return;
        };
        let mut bytes = 0u64;
        for entry in entries {
            let Ok(entry) = entry else {
                return;
            };
            if !is_entry(&entry.file_name().to_string_lossy()) {
                continue;
            }
            let Ok(metadata) = entry.metadata() else {
                return;
            };
            if metadata.is_file() {
                bytes = bytes.saturating_add(metadata.len());
            }
        }
        self.bytes = bytes;
    }
    fn evict_to(&mut self, target: u64) {
        let Ok(entries) = fs::read_dir(&self.directory) else {
            return;
        };
        for entry in entries.flatten() {
            if self.bytes <= target {
                break;
            }
            if !is_entry(&entry.file_name().to_string_lossy()) {
                continue;
            }
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() && fs::remove_file(entry.path()).is_ok() {
                    self.bytes = self.bytes.saturating_sub(meta.len());
                }
            }
        }
    }
}
impl fmt::Display for DiskRangeCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "local disk range cache")
    }
}
#[async_trait]
impl ObjectStore for DiskRangeCache {
    async fn put_opts(&self, p: &Path, v: PutPayload, o: PutOptions) -> Result<PutResult> {
        self.store.put_opts(p, v, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let Some(GetRange::Bounded(range)) = options.range.clone() else {
            return self.store.get_opts(location, options).await;
        };
        if options.head
            || options.version.is_some()
            || range.start >= range.end
            || range.end - range.start > MAX_RANGE.min(self.max_bytes.saturating_sub(HEADER))
        {
            return self.store.get_opts(location, options).await;
        }
        let Some(version) = self.version(location).await else {
            return self.store.get_opts(location, options).await;
        };
        let meta = self.store.head(location).await?;
        if range.end > meta.size || meta.e_tag.is_none() {
            return self.store.get_opts(location, options).await;
        }
        options.check_preconditions(&meta)?;
        let digest = Sha256::digest(
            format!(
                "v1\0{}\0{}\0{:?}\0{}\0{}\0{}",
                location, version, meta.e_tag, meta.last_modified, range.start, range.end
            )
            .as_bytes(),
        );
        let key: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
        if let Some(data) = self.read_cache(key.clone(), range.end - range.start).await {
            if self.version(location).await.as_deref() == Some(&version) {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(GetResult {
                    payload: GetResultPayload::Stream(Box::pin(stream::once(
                        async move { Ok(data) },
                    ))),
                    meta,
                    range,
                    attributes: Default::default(),
                });
            }
            return self.store.get_opts(location, options).await;
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let mut conditional = options.clone();
        if conditional.if_match.is_none() {
            conditional.if_match = meta.e_tag.clone();
        }
        let result = match self.store.get_opts(location, conditional).await {
            Ok(v) => v,
            Err(_) => return self.store.get_opts(location, options).await,
        };
        let result_meta = result.meta.clone();
        let result_range = result.range.clone();
        let attributes = result.attributes.clone();
        let data = result.bytes().await?;
        if self.version(location).await.as_deref() == Some(&version)
            && result_meta.e_tag == meta.e_tag
            && data.len() as u64 == range.end - range.start
        {
            self.write_cache(key, data.clone()).await;
        }
        Ok(GetResult {
            payload: GetResultPayload::Stream(Box::pin(stream::once(async move { Ok(data) }))),
            meta: result_meta,
            range: result_range,
            attributes,
        })
    }
    async fn get_ranges(&self, p: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        if ranges.iter().any(|range| {
            range.start >= range.end
                || range.end - range.start > MAX_RANGE.min(self.max_bytes.saturating_sub(HEADER))
        }) {
            return self.store.get_ranges(p, ranges).await;
        }
        let Some(version) = self.version(p).await else {
            return self.store.get_ranges(p, ranges).await;
        };
        let cached = stream::iter(ranges.iter().cloned())
            .map(|range| self.get_range(p, range))
            .buffered(4)
            .try_collect()
            .await;
        if let Ok(data) = cached {
            if self.version(p).await.as_deref() == Some(&version) {
                return Ok(data);
            }
        }
        self.store.get_ranges(p, ranges).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.store.delete_stream(paths)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.store.list(p)
    }
    fn list_with_offset(
        &self,
        p: Option<&Path>,
        o: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.store.list_with_offset(p, o)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.store.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
        self.store.copy_opts(a, b, o).await
    }
    async fn rename_opts(&self, a: &Path, b: &Path, o: RenameOptions) -> Result<()> {
        self.store.rename_opts(a, b, o).await
    }
}
