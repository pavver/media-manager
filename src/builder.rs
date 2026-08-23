use std::path::PathBuf;
use std::sync::Arc;

use crate::db::MediaManager;
use crate::types::{MediaCacheEntry, MediaCategory, MediaSourceType};

pub struct MediaRegisterBuilder {
    manager: Arc<MediaManager>,
    file_id: String,
    category: MediaCategory,
    source_type: MediaSourceType,
    source_id: Option<String>,
    keep_forever: bool,
    url: Option<String>,
    meta_json: Option<String>,
}

impl MediaRegisterBuilder {
    pub fn new(manager: Arc<MediaManager>, file_id: String, category: MediaCategory) -> Self {
        Self {
            manager,
            file_id,
            category,
            source_type: MediaSourceType::Other,
            source_id: None,
            keep_forever: false,
            url: None,
            meta_json: None,
        }
    }

    pub fn source_type(mut self, source_type: MediaSourceType) -> Self {
        self.source_type = source_type;
        self
    }

    pub fn source_id(mut self, source_id: String) -> Self {
        self.source_id = Some(source_id);
        self
    }

    pub fn keep_forever(mut self, keep_forever: bool) -> Self {
        self.keep_forever = keep_forever;
        self
    }

    pub fn url(mut self, url: String) -> Self {
        self.url = Some(url);
        self
    }

    pub fn meta_json(mut self, meta_json: String) -> Self {
        self.meta_json = Some(meta_json);
        self
    }

    /// Registers an already existing file in the storage under management.
    /// Returns error if the file does not physically exist.
    pub async fn register_local_file(self, file_path: PathBuf) -> Result<MediaCacheEntry, String> {
        if !file_path.exists() {
            return Err(format!("File does not exist at path: {:?}", file_path));
        }

        let metadata = tokio::fs::metadata(&file_path)
            .await
            .map_err(|e| format!("Failed to read file metadata: {}", e))?;

        let total_size = metadata.len();

        let entry = MediaCacheEntry {
            file_id: self.file_id.clone(),
            url: self.url,
            file_path: file_path.to_string_lossy().to_string(),
            total_size,
            category: self.category,
            source_type: self.source_type,
            source_id: self.source_id,
            created_at: chrono::Utc::now().timestamp_millis() as u64,
            last_accessed_at: chrono::Utc::now().timestamp_millis() as u64,
            keep_forever: self.keep_forever,
            is_fully_loaded: true,
            is_recording: false,
            meta_json: self.meta_json,
            loaded_ranges: vec![(0, total_size)],
        };

        self.manager.save_entry_to_db(&entry).await;

        self.manager
            .entries
            .insert(
                self.file_id.clone(),
                entry.clone(),
                self.manager.download_cancers.clone(),
            )
            .await;

        Ok(entry)
    }

    /// Saves the provided raw bytes as a new file in data directory and registers it.
    pub async fn save_bytes(self, bytes: Vec<u8>) -> Result<MediaCacheEntry, String> {
        let file_path = self
            .manager
            .data_dir
            .join(format!("media_{}", self.file_id));

        tokio::fs::write(&file_path, &bytes)
            .await
            .map_err(|e| format!("Failed to write file bytes to disk: {}", e))?;

        let total_size = bytes.len() as u64;

        let entry = MediaCacheEntry {
            file_id: self.file_id.clone(),
            url: self.url,
            file_path: file_path.to_string_lossy().to_string(),
            total_size,
            category: self.category,
            source_type: self.source_type,
            source_id: self.source_id,
            created_at: chrono::Utc::now().timestamp_millis() as u64,
            last_accessed_at: chrono::Utc::now().timestamp_millis() as u64,
            keep_forever: self.keep_forever,
            is_fully_loaded: true,
            is_recording: false,
            meta_json: self.meta_json,
            loaded_ranges: vec![(0, total_size)],
        };

        self.manager.save_entry_to_db(&entry).await;

        self.manager
            .entries
            .insert(
                self.file_id.clone(),
                entry.clone(),
                self.manager.download_cancers.clone(),
            )
            .await;

        Ok(entry)
    }
}
