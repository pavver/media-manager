use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{RwLock, mpsc};

use crate::types::{DownloadCommand, MediaCacheEntry};

pub struct RamCache {
    pub(crate) entries: Arc<RwLock<HashMap<String, MediaCacheEntry>>>,
    pub(crate) gc_active: Arc<AtomicBool>,
}

impl Default for RamCache {
    fn default() -> Self {
        Self::new()
    }
}

impl RamCache {
    pub fn new() -> Self {
        Self {
            entries: Arc::new(RwLock::new(HashMap::new())),
            gc_active: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Insert or update an entry in the RAM cache and ensure the background GC task is running.
    pub async fn insert(
        &self,
        file_id: String,
        entry: MediaCacheEntry,
        download_cancers: Arc<Mutex<HashMap<String, mpsc::Sender<DownloadCommand>>>>,
    ) {
        {
            let mut lock = self.entries.write().await;
            lock.insert(file_id, entry);
        }
        self.ensure_gc_running(download_cancers);
    }

    /// Retrieve an entry strictly from the RAM cache and update its last accessed time.
    pub async fn get(&self, file_id: &str) -> Option<MediaCacheEntry> {
        let mut lock = self.entries.write().await;
        if let Some(entry) = lock.get_mut(file_id) {
            entry.last_accessed_at = chrono::Utc::now().timestamp_millis() as u64;
            Some(entry.clone())
        } else {
            None
        }
    }

    /// Manually evict an entry from the RAM cache.
    pub async fn remove(&self, file_id: &str) {
        let mut lock = self.entries.write().await;
        lock.remove(file_id);
    }

    /// Returns a copy of all cached entries for testing or inspection.
    pub async fn get_all(&self) -> HashMap<String, MediaCacheEntry> {
        let lock = self.entries.read().await;
        lock.clone()
    }

    /// Clear all entries from the RAM cache.
    pub async fn clear(&self) {
        let mut lock = self.entries.write().await;
        lock.clear();
        self.gc_active.store(false, Ordering::SeqCst);
    }

    /// Checks if the RAM cache is completely empty.
    pub async fn is_empty(&self) -> bool {
        let lock = self.entries.read().await;
        lock.is_empty()
    }

    /// Artificially age a cached entry for testing GC eviction.
    pub async fn age_entry_for_test(&self, file_id: &str, age_ms: u64) {
        let mut lock = self.entries.write().await;
        if let Some(entry) = lock.get_mut(file_id) {
            entry.last_accessed_at = entry.last_accessed_at.saturating_sub(age_ms);
        }
    }

    /// Checks if the GC thread loop is currently active.
    pub fn is_gc_active(&self) -> bool {
        self.gc_active.load(Ordering::SeqCst)
    }

    /// Ensure the background eviction task is active.
    /// Wakes up every 20 seconds. Suspends execution when the cache becomes empty.
    fn ensure_gc_running(
        &self,
        download_cancers: Arc<Mutex<HashMap<String, mpsc::Sender<DownloadCommand>>>>,
    ) {
        if self
            .gc_active
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            let entries_clone = Arc::clone(&self.entries);
            let gc_active_clone = Arc::clone(&self.gc_active);
            let cancers_clone = Arc::clone(&download_cancers);

            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(tokio::time::Duration::from_secs(20)).await;

                    let now = chrono::Utc::now().timestamp_millis() as u64;
                    let mut to_remove = Vec::new();

                    {
                        let entries = entries_clone.read().await;
                        if entries.is_empty() {
                            gc_active_clone.store(false, Ordering::SeqCst);
                            return;
                        }

                        let cancers = cancers_clone.lock().unwrap();

                        for (file_id, entry) in entries.iter() {
                            let is_downloading = cancers.contains_key(file_id);
                            // If not currently downloading, not currently recording, and last accessed more than 30 seconds ago
                            if !is_downloading
                                && !entry.is_recording
                                && (now - entry.last_accessed_at > 30_000)
                            {
                                to_remove.push(file_id.clone());
                            }
                        }
                    }

                    if !to_remove.is_empty() {
                        let mut entries = entries_clone.write().await;
                        for id in to_remove {
                            entries.remove(&id);
                        }
                    }

                    // Check if cache became completely empty after eviction
                    {
                        let entries = entries_clone.read().await;
                        if entries.is_empty() {
                            gc_active_clone.store(false, Ordering::SeqCst);
                            return;
                        }
                    }
                }
            });
        }
    }
}
