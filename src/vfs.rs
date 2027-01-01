use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions as FsOpenOptions};
use std::io::{Error, ErrorKind};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use moka::sync::Cache;
use parking_lot::{Mutex, RwLock};
use sqlite_vfs::{DatabaseHandle, LockKind, OpenAccess, OpenOptions, Vfs, WalDisabled};

/// Fixed 16KB page size for L1 RAM cache, L2 NVMe backing, and future R2 segments.
pub const PAGE_SIZE: usize = 16 * 1024;

type PageData = [u8; PAGE_SIZE];

#[derive(Debug, Default)]
struct FileLockTable {
    shared_count: usize,
    reserved: bool,
    pending: bool,
    exclusive: bool,
}

/// Shared state for a single logical file (e.g. `tenant_a.db` or `tenant_a.db-journal`).
struct FileState {
    db_name: String,
    file: File,
    logical_size: u64,
    dirty_pages: BTreeMap<u64, PageData>,
    locks: FileLockTable,
}

/// Custom SQLite VFS backed by a two-tier 16KB page store:
/// - L1: Shared `moka` LRU cache in RAM (`(db_name, page_idx) -> Arc<PageData>`)
/// - L2: Local NVMe files under `nvme_dir`
#[derive(Clone)]
pub struct WaveVfs {
    nvme_dir: PathBuf,
    page_cache: Cache<(String, u64), Arc<PageData>>,
    files: Arc<Mutex<HashMap<String, Arc<RwLock<FileState>>>>>,
    temp_counter: Arc<AtomicU64>,
}

impl WaveVfs {
    /// Create a new `WaveVfs` storing L2 files in `nvme_dir` and caching up to `max_cached_pages`
    /// 16KB pages in L1 RAM.
    pub fn new(nvme_dir: impl AsRef<Path>, max_cached_pages: u64) -> Result<Self, Error> {
        let nvme_dir = nvme_dir.as_ref().to_path_buf();
        fs::create_dir_all(&nvme_dir)?;

        let page_cache = Cache::builder()
            .max_capacity(max_cached_pages)
            .build();

        Ok(Self {
            nvme_dir,
            page_cache,
            files: Arc::new(Mutex::new(HashMap::new())),
            temp_counter: Arc::new(AtomicU64::new(1)),
        })
    }

    fn resolve_nvme_path(&self, db: &str) -> PathBuf {
        let sanitized = db
            .trim_start_matches('/')
            .replace(['/', '\\'], "__")
            .replace("..", "_");
        self.nvme_dir.join(sanitized)
    }

    /// Return L1 cache entry count (useful for observability & tests).
    pub fn cached_page_count(&self) -> u64 {
        self.page_cache.entry_count()
    }
}

impl Vfs for WaveVfs {
    type Handle = WaveFileHandle;

    fn open(&self, db: &str, opts: OpenOptions) -> Result<Self::Handle, Error> {
        let nvme_path = self.resolve_nvme_path(db);
        let mut files = self.files.lock();

        let state = if let Some(existing) = files.get(db) {
            if opts.access == OpenAccess::CreateNew {
                return Err(Error::new(ErrorKind::AlreadyExists, "database already exists"));
            }
            Arc::clone(existing)
        } else {
            let mut fs_opts = FsOpenOptions::new();
            fs_opts.read(true);
            match opts.access {
                OpenAccess::Read => {
                    fs_opts.write(false);
                }
                OpenAccess::Write => {
                    fs_opts.write(true);
                }
                OpenAccess::Create => {
                    fs_opts.write(true).create(true);
                }
                OpenAccess::CreateNew => {
                    fs_opts.write(true).create_new(true);
                }
            }

            let file = fs_opts.open(&nvme_path)?;
            let logical_size = file.metadata()?.len();

            let state = Arc::new(RwLock::new(FileState {
                db_name: db.to_string(),
                file,
                logical_size,
                dirty_pages: BTreeMap::new(),
                locks: FileLockTable::default(),
            }));
            files.insert(db.to_string(), Arc::clone(&state));
            state
        };

        Ok(WaveFileHandle {
            state,
            page_cache: self.page_cache.clone(),
            current_lock: LockKind::None,
        })
    }

    fn delete(&self, db: &str) -> Result<(), Error> {
        let nvme_path = self.resolve_nvme_path(db);
        let mut files = self.files.lock();
        if let Some(state) = files.remove(db) {
            let guard = state.read();
            let num_pages = guard.logical_size.div_ceil(PAGE_SIZE as u64);
            for page_idx in 0..num_pages {
                self.page_cache.invalidate(&(db.to_string(), page_idx));
            }
        }
        match fs::remove_file(&nvme_path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn exists(&self, db: &str) -> Result<bool, Error> {
        let nvme_path = self.resolve_nvme_path(db);
        Ok(nvme_path.exists())
    }

    fn temporary_name(&self) -> String {
        let id = self.temp_counter.fetch_add(1, Ordering::Relaxed);
        format!("wave_tmp_{id}.db")
    }

    fn random(&self, buffer: &mut [i8]) {
        // Simple xorshift64* PRNG seeded from stack address + counter for VFS entropy.
        let mut seed = self.temp_counter.fetch_add(1, Ordering::Relaxed)
            ^ (buffer.as_ptr() as u64)
            ^ 0x9E37_79B9_7F4A_7C15;
        for byte in buffer.iter_mut() {
            seed ^= seed >> 12;
            seed ^= seed << 25;
            seed ^= seed >> 27;
            let val = seed.wrapping_mul(0x2545_F491_4F6C_DD1D);
            *byte = (val & 0xFF) as i8;
        }
    }

    fn sleep(&self, duration: Duration) -> Duration {
        std::thread::sleep(duration);
        duration
    }
}

pub struct WaveFileHandle {
    state: Arc<RwLock<FileState>>,
    page_cache: Cache<(String, u64), Arc<PageData>>,
    current_lock: LockKind,
}

impl WaveFileHandle {
    /// Load a 16KB page from dirty buffer -> L1 `moka` cache -> L2 NVMe -> zeroed page.
    fn load_page(
        state: &FileState,
        page_cache: &Cache<(String, u64), Arc<PageData>>,
        page_idx: u64,
    ) -> Result<PageData, Error> {
        if let Some(dirty) = state.dirty_pages.get(&page_idx) {
            return Ok(*dirty);
        }

        let cache_key = (state.db_name.clone(), page_idx);
        if let Some(cached) = page_cache.get(&cache_key) {
            return Ok(*cached);
        }

        let mut page = [0u8; PAGE_SIZE];
        let offset = page_idx * PAGE_SIZE as u64;
        let nvme_len = state.file.metadata()?.len();
        if offset < nvme_len {
            let to_read = ((nvme_len - offset) as usize).min(PAGE_SIZE);
            read_exact_at_file(&state.file, &mut page[..to_read], offset)?;
        }

        page_cache.insert(cache_key, Arc::new(page));
        Ok(page)
    }
}

fn read_exact_at_file(file: &File, mut buf: &mut [u8], mut offset: u64) -> Result<(), Error> {
    while !buf.is_empty() {
        match file.read_at(buf, offset) {
            Ok(0) => break,
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn write_all_at_file(file: &File, mut buf: &[u8], mut offset: u64) -> Result<(), Error> {
    while !buf.is_empty() {
        match file.write_at(buf, offset) {
            Ok(0) => return Err(Error::new(ErrorKind::WriteZero, "failed to write to NVMe file")),
            Ok(n) => {
                buf = &buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

impl DatabaseHandle for WaveFileHandle {
    type WalIndex = WalDisabled;

    fn size(&self) -> Result<u64, Error> {
        Ok(self.state.read().logical_size)
    }

    fn read_exact_at(&mut self, buf: &mut [u8], offset: u64) -> Result<(), Error> {
        let state = self.state.read();
        if offset >= state.logical_size {
            buf.fill(0);
            return Err(Error::from(ErrorKind::UnexpectedEof));
        }

        let available = (state.logical_size - offset) as usize;
        let to_read = buf.len().min(available);

        let mut pos = 0usize;
        while pos < to_read {
            let abs_off = offset + pos as u64;
            let page_idx = abs_off / PAGE_SIZE as u64;
            let page_off = (abs_off % PAGE_SIZE as u64) as usize;
            let chunk = (to_read - pos).min(PAGE_SIZE - page_off);

            let page = Self::load_page(&state, &self.page_cache, page_idx)?;
            buf[pos..pos + chunk].copy_from_slice(&page[page_off..page_off + chunk]);
            pos += chunk;
        }

        if to_read < buf.len() {
            buf[to_read..].fill(0);
            return Err(Error::from(ErrorKind::UnexpectedEof));
        }

        Ok(())
    }

    fn write_all_at(&mut self, buf: &[u8], offset: u64) -> Result<(), Error> {
        let mut state = self.state.write();
        let mut pos = 0usize;

        while pos < buf.len() {
            let abs_off = offset + pos as u64;
            let page_idx = abs_off / PAGE_SIZE as u64;
            let page_off = (abs_off % PAGE_SIZE as u64) as usize;
            let chunk = (buf.len() - pos).min(PAGE_SIZE - page_off);

            let mut page = if state.dirty_pages.contains_key(&page_idx) {
                state.dirty_pages[&page_idx]
            } else if page_off == 0 && chunk == PAGE_SIZE {
                [0u8; PAGE_SIZE]
            } else {
                Self::load_page(&state, &self.page_cache, page_idx)?
            };

            page[page_off..page_off + chunk].copy_from_slice(&buf[pos..pos + chunk]);
            state.dirty_pages.insert(page_idx, page);
            self.page_cache
                .insert((state.db_name.clone(), page_idx), Arc::new(page));

            pos += chunk;
        }

        let end_offset = offset + buf.len() as u64;
        if end_offset > state.logical_size {
            state.logical_size = end_offset;
        }

        Ok(())
    }

    fn sync(&mut self, data_only: bool) -> Result<(), Error> {
        let mut state = self.state.write();
        let logical_size = state.logical_size;
        let dirty = std::mem::take(&mut state.dirty_pages);

        for (page_idx, page) in dirty {
            let offset = page_idx * PAGE_SIZE as u64;
            if offset >= logical_size {
                continue;
            }
            let valid_len = ((logical_size - offset) as usize).min(PAGE_SIZE);
            write_all_at_file(&state.file, &page[..valid_len], offset)?;
            self.page_cache
                .insert((state.db_name.clone(), page_idx), Arc::new(page));
        }

        state.file.set_len(logical_size)?;
        if data_only {
            state.file.sync_data()?;
        } else {
            state.file.sync_all()?;
        }

        Ok(())
    }

    fn set_len(&mut self, size: u64) -> Result<(), Error> {
        let mut state = self.state.write();
        let old_size = state.logical_size;
        state.logical_size = size;

        if size < old_size {
            let first_dropped_page = size.div_ceil(PAGE_SIZE as u64);
            let old_pages = old_size.div_ceil(PAGE_SIZE as u64);

            state.dirty_pages.split_off(&first_dropped_page);
            for page_idx in first_dropped_page..old_pages {
                self.page_cache
                    .invalidate(&(state.db_name.clone(), page_idx));
            }

            let tail = (size % PAGE_SIZE as u64) as usize;
            if tail > 0 {
                let last_page_idx = size / PAGE_SIZE as u64;
                if let Some(page) = state.dirty_pages.get_mut(&last_page_idx) {
                    page[tail..].fill(0);
                }
                self.page_cache
                    .invalidate(&(state.db_name.clone(), last_page_idx));
            }
        }

        state.file.set_len(size)?;
        Ok(())
    }

    fn lock(&mut self, lock: LockKind) -> Result<bool, Error> {
        if self.current_lock == lock {
            return Ok(true);
        }

        let mut state = self.state.write();
        let t = &mut state.locks;

        let acquired = match (self.current_lock, lock) {
            (LockKind::None, LockKind::Shared) => {
                if t.pending || t.exclusive {
                    false
                } else {
                    t.shared_count += 1;
                    true
                }
            }
            (LockKind::Shared, LockKind::Reserved) => {
                if t.reserved || t.exclusive {
                    false
                } else {
                    t.reserved = true;
                    true
                }
            }
            (LockKind::Shared | LockKind::Reserved, LockKind::Pending) => {
                t.pending = true;
                true
            }
            (LockKind::Shared | LockKind::Reserved | LockKind::Pending, LockKind::Exclusive) => {
                if t.shared_count > 1 || t.exclusive {
                    t.pending = true;
                    false
                } else {
                    t.shared_count = 0;
                    t.reserved = false;
                    t.pending = false;
                    t.exclusive = true;
                    true
                }
            }
            (_, LockKind::None) => {
                match self.current_lock {
                    LockKind::Shared => t.shared_count = t.shared_count.saturating_sub(1),
                    LockKind::Reserved => {
                        t.shared_count = t.shared_count.saturating_sub(1);
                        t.reserved = false;
                    }
                    LockKind::Pending => {
                        t.shared_count = t.shared_count.saturating_sub(1);
                        t.reserved = false;
                        t.pending = false;
                    }
                    LockKind::Exclusive => t.exclusive = false,
                    LockKind::None => {}
                }
                true
            }
            (LockKind::Exclusive | LockKind::Pending | LockKind::Reserved, LockKind::Shared) => {
                if self.current_lock == LockKind::Exclusive {
                    t.exclusive = false;
                    t.shared_count += 1;
                }
                t.reserved = false;
                t.pending = false;
                true
            }
            _ => false,
        };

        if acquired {
            self.current_lock = lock;
        }
        Ok(acquired)
    }

    fn reserved(&mut self) -> Result<bool, Error> {
        let state = self.state.read();
        Ok(state.locks.reserved || state.locks.pending || state.locks.exclusive)
    }

    fn current_lock(&self) -> Result<LockKind, Error> {
        Ok(self.current_lock)
    }

    fn wal_index(&self, _readonly: bool) -> Result<Self::WalIndex, Error> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "WAL index disabled in Milestone 1; using rollback journal",
        ))
    }
}

impl Drop for WaveFileHandle {
    fn drop(&mut self) {
        let _ = self.lock(LockKind::None);
    }
}
