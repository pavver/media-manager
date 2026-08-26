use once_cell::sync::Lazy;
use sea_orm::ConnectionTrait;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::{Notify, RwLock, mpsc};
use uuid::Uuid;

use crate::ram_cache::RamCache;
use crate::types::{
    DownloadCommand, MediaCacheEntry, MediaCategory, MediaSourceType, get_available_bytes_from,
};

pub struct MediaManager {
    pub(crate) data_dir: PathBuf,
    pub(crate) db_conn: sea_orm::DatabaseConnection,
    pub entries: RamCache,
    pub(crate) listeners: Mutex<HashMap<Uuid, Arc<dyn crate::types::MediaDownloadCallback>>>,
    pub(crate) write_notifiers: Mutex<HashMap<String, Arc<Notify>>>,
    pub(crate) download_cancers: Arc<Mutex<HashMap<String, mpsc::Sender<DownloadCommand>>>>,
    pub(crate) local_port: Arc<RwLock<Option<u16>>>,
}

static MEDIA_MANAGER: Lazy<Arc<RwLock<Option<Arc<MediaManager>>>>> =
    Lazy::new(|| Arc::new(RwLock::new(None)));

impl MediaManager {
    pub async fn init(data_dir: PathBuf) -> Result<Arc<Self>, String> {
        let db_path = data_dir.join("media_cache.db");
        let conn_str = format!("sqlite://{}?mode=rwc", db_path.to_string_lossy());
        let db = sea_orm::Database::connect(&conn_str)
            .await
            .map_err(|e| format!("Failed to connect to SQLite: {}", e))?;

        Self::init_with_connection(db, data_dir).await
    }

    pub async fn init_with_connection(
        db: sea_orm::DatabaseConnection,
        data_dir: PathBuf,
    ) -> Result<Arc<Self>, String> {
        let builder = db.get_database_backend();
        let schema = sea_orm::Schema::new(builder);

        let stmt_media = schema.create_table_from_entity(crate::entities::media_entry::Entity);
        let _ = db.execute(&stmt_media).await;

        let stmt_ranges = schema.create_table_from_entity(crate::entities::loaded_range::Entity);
        let _ = db.execute(&stmt_ranges).await;

        let manager = Arc::new(Self {
            data_dir,
            db_conn: db,
            entries: RamCache::new(),
            listeners: Mutex::new(HashMap::new()),
            write_notifiers: Mutex::new(HashMap::new()),
            download_cancers: Arc::new(Mutex::new(HashMap::new())),
            local_port: Arc::new(RwLock::new(None)),
        });

        // Reconcile and recover any interrupted recordings (e.g. after sudden power loss)
        manager.recover_incomplete_recordings().await;

        let mut lock = MEDIA_MANAGER.write().await;
        *lock = Some(Arc::clone(&manager));

        Ok(manager)
    }

    pub async fn get_global() -> Option<Arc<Self>> {
        MEDIA_MANAGER.read().await.as_ref().cloned()
    }

    /// Reconciles entries left in is_recording state after an unexpected termination (crash/power loss).
    pub async fn recover_incomplete_recordings(&self) {
        use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set};

        let stale_records = match crate::entities::media_entry::Entity::find()
            .filter(crate::entities::media_entry::Column::IsRecording.eq(true))
            .all(&self.db_conn)
            .await
        {
            Ok(records) => records,
            Err(_) => return,
        };

        for record in stale_records {
            let path = PathBuf::from(&record.file_path);
            if path.exists()
                && let Ok(meta) = tokio::fs::metadata(&path).await
            {
                let len = meta.len();
                if len > 0 {
                    let file_id = record.file_id.clone();
                    let mut active: crate::entities::media_entry::ActiveModel = record.into();
                    active.is_recording = Set(false);
                    active.is_fully_loaded = Set(true);
                    active.total_size = Set(len as i64);
                    active.last_accessed_at = Set(chrono::Utc::now().timestamp_millis());
                    let _ = active.update(&self.db_conn).await;

                    let _ = crate::entities::loaded_range::Entity::delete_many()
                        .filter(crate::entities::loaded_range::Column::FileId.eq(file_id.clone()))
                        .exec(&self.db_conn)
                        .await;

                    let range = crate::entities::loaded_range::ActiveModel {
                        file_id: Set(file_id),
                        start_offset: Set(0),
                        end_offset: Set(len as i64),
                    };
                    let _ = crate::entities::loaded_range::Entity::insert(range)
                        .exec(&self.db_conn)
                        .await;
                    continue;
                }
            }

            // Cleanup invalid/empty interrupted record
            let _ = crate::entities::media_entry::Entity::delete_by_id(record.file_id)
                .exec(&self.db_conn)
                .await;
        }
    }

    /// Retrieve entry strictly from RAM cache and update its last_accessed_at timestamp
    pub async fn get_cached_entry(&self, file_id: &str) -> Option<MediaCacheEntry> {
        self.entries.get(file_id).await
    }

    pub async fn get_or_load_entry(&self, file_id: &str) -> Option<MediaCacheEntry> {
        if let Some(entry) = self.entries.get(file_id).await {
            return Some(entry);
        }

        use sea_orm::{EntityTrait, ModelTrait};
        let db_entry = crate::entities::media_entry::Entity::find_by_id(file_id.to_string())
            .one(&self.db_conn)
            .await
            .ok()??;

        let db_ranges = db_entry
            .find_related(crate::entities::loaded_range::Entity)
            .all(&self.db_conn)
            .await
            .unwrap_or_default();

        let loaded_ranges = db_ranges
            .into_iter()
            .map(|r| (r.start_offset as u64, r.end_offset as u64))
            .collect::<Vec<_>>();

        let category = MediaCategory::from_u8(db_entry.category);
        let source_type = MediaSourceType::from_u8(db_entry.source_type);

        let mut entry = MediaCacheEntry {
            file_id: db_entry.file_id,
            url: db_entry.url,
            file_path: db_entry.file_path,
            total_size: db_entry.total_size as u64,
            category,
            source_type,
            source_id: db_entry.source_id,
            created_at: db_entry.created_at as u64,
            last_accessed_at: db_entry.last_accessed_at as u64,
            keep_forever: db_entry.keep_forever,
            is_fully_loaded: db_entry.is_fully_loaded,
            is_recording: db_entry.is_recording,
            meta_json: db_entry.meta_json,
            loaded_ranges,
        };

        entry.last_accessed_at = chrono::Utc::now().timestamp_millis() as u64;
        self.save_metadata_only(&entry).await;

        self.entries
            .insert(
                file_id.to_string(),
                entry.clone(),
                self.download_cancers.clone(),
            )
            .await;

        Some(entry)
    }

    pub(crate) async fn save_metadata_only(&self, entry: &MediaCacheEntry) {
        use sea_orm::ActiveValue::Set;
        use sea_orm::EntityTrait;

        let active_model = crate::entities::media_entry::ActiveModel {
            file_id: Set(entry.file_id.clone()),
            url: Set(entry.url.clone()),
            file_path: Set(entry.file_path.clone()),
            total_size: Set(entry.total_size as i64),
            category: Set(entry.category.to_u8()),
            source_type: Set(entry.source_type.to_u8()),
            source_id: Set(entry.source_id.clone()),
            created_at: Set(entry.created_at as i64),
            last_accessed_at: Set(entry.last_accessed_at as i64),
            keep_forever: Set(entry.keep_forever),
            is_fully_loaded: Set(entry.is_fully_loaded),
            is_recording: Set(entry.is_recording),
            meta_json: Set(entry.meta_json.clone()),
        };

        let _ = crate::entities::media_entry::Entity::insert(active_model)
            .on_conflict(
                sea_orm::sea_query::OnConflict::column(
                    crate::entities::media_entry::Column::FileId,
                )
                .update_columns([
                    crate::entities::media_entry::Column::Url,
                    crate::entities::media_entry::Column::FilePath,
                    crate::entities::media_entry::Column::TotalSize,
                    crate::entities::media_entry::Column::Category,
                    crate::entities::media_entry::Column::SourceType,
                    crate::entities::media_entry::Column::SourceId,
                    crate::entities::media_entry::Column::CreatedAt,
                    crate::entities::media_entry::Column::LastAccessedAt,
                    crate::entities::media_entry::Column::KeepForever,
                    crate::entities::media_entry::Column::IsFullyLoaded,
                    crate::entities::media_entry::Column::IsRecording,
                    crate::entities::media_entry::Column::MetaJson,
                ])
                .to_owned(),
            )
            .exec(&self.db_conn)
            .await;
    }

    pub(crate) async fn save_entry_to_db(&self, entry: &MediaCacheEntry) {
        self.save_metadata_only(entry).await;
        self.entries
            .insert(
                entry.file_id.clone(),
                entry.clone(),
                self.download_cancers.clone(),
            )
            .await;

        use sea_orm::ActiveValue::Set;
        use sea_orm::ColumnTrait;
        use sea_orm::EntityTrait;
        use sea_orm::QueryFilter;

        let _ = crate::entities::loaded_range::Entity::delete_many()
            .filter(crate::entities::loaded_range::Column::FileId.eq(entry.file_id.clone()))
            .exec(&self.db_conn)
            .await;

        let active_ranges: Vec<crate::entities::loaded_range::ActiveModel> = entry
            .loaded_ranges
            .iter()
            .map(|&(start, end)| crate::entities::loaded_range::ActiveModel {
                file_id: Set(entry.file_id.clone()),
                start_offset: Set(start as i64),
                end_offset: Set(end as i64),
            })
            .collect();

        if !active_ranges.is_empty() {
            let _ = crate::entities::loaded_range::Entity::insert_many(active_ranges)
                .exec(&self.db_conn)
                .await;
        }
    }

    /// Allocates storage and registers an in-progress live recording.
    pub async fn start_live_recording(
        &self,
        file_id: String,
        category: MediaCategory,
        source_type: MediaSourceType,
        source_id: Option<String>,
        extension: Option<String>,
    ) -> Result<PathBuf, String> {
        let ext = extension.unwrap_or_else(|| "mp4".to_string());
        let file_path = self.data_dir.join(format!("{}.{}", file_id, ext));

        if let Some(parent) = file_path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| format!("Failed to create recording directory: {}", e))?;
        }

        let now = chrono::Utc::now().timestamp_millis() as u64;
        let entry = MediaCacheEntry {
            file_id: file_id.clone(),
            url: None,
            file_path: file_path.to_string_lossy().to_string(),
            total_size: 0,
            category,
            source_type,
            source_id,
            created_at: now,
            last_accessed_at: now,
            keep_forever: true,
            is_fully_loaded: false,
            is_recording: true,
            meta_json: None,
            loaded_ranges: Vec::new(),
        };

        self.save_metadata_only(&entry).await;
        self.entries
            .insert(file_id, entry, self.download_cancers.clone())
            .await;

        Ok(file_path)
    }

    /// Notifies readers about new bytes written to an active recording.
    pub async fn notify_bytes_written(&self, file_id: &str, current_size: u64) {
        {
            let mut lock = self.entries.entries.write().await;
            if let Some(entry) = lock.get_mut(file_id) {
                entry.total_size = current_size;
                entry.loaded_ranges = vec![(0, current_size)];
                entry.last_accessed_at = chrono::Utc::now().timestamp_millis() as u64;
            }
        }

        let notifier = {
            let lock = self.write_notifiers.lock().unwrap();
            lock.get(file_id).cloned()
        };

        if let Some(notif) = notifier {
            notif.notify_waiters();
        }
    }

    /// Finalizes an active live recording with final metadata and saves to database.
    pub async fn finish_live_recording(
        &self,
        file_id: &str,
        final_size: u64,
        meta_json: Option<String>,
    ) -> Result<MediaCacheEntry, String> {
        let mut entry = match self.entries.get(file_id).await {
            Some(e) => e,
            None => self
                .get_or_load_entry(file_id)
                .await
                .ok_or_else(|| format!("Recording entry not found: {}", file_id))?,
        };

        entry.is_recording = false;
        entry.is_fully_loaded = true;
        entry.total_size = final_size;
        entry.loaded_ranges = vec![(0, final_size)];
        entry.last_accessed_at = chrono::Utc::now().timestamp_millis() as u64;
        if meta_json.is_some() {
            entry.meta_json = meta_json;
        }

        self.save_entry_to_db(&entry).await;

        let notifier = {
            let lock = self.write_notifiers.lock().unwrap();
            lock.get(file_id).cloned()
        };

        if let Some(notif) = notifier {
            notif.notify_waiters();
        }

        Ok(entry)
    }

    pub async fn evict_from_ram(&self, file_id: &str) {
        let is_downloading = {
            let cancers = self.download_cancers.lock().unwrap();
            cancers.contains_key(file_id)
        };

        if !is_downloading {
            self.entries.remove(file_id).await;
        }
    }

    /// Reads a downloaded chunk of a file. Returns empty vector if the requested chunk offset is not yet downloaded.
    pub async fn read_chunk(
        &self,
        file_id: &str,
        offset: u64,
        length: u32,
    ) -> Result<Vec<u8>, String> {
        let entry = self
            .get_or_load_entry(file_id)
            .await
            .ok_or_else(|| format!("Media file not found: {}", file_id))?;

        if offset >= entry.total_size {
            return Ok(Vec::new());
        }

        let mut file = tokio::fs::File::open(&entry.file_path)
            .await
            .map_err(|e| format!("Failed to open media file: {}", e))?;

        let available = {
            if entry.is_fully_loaded {
                entry.total_size - offset
            } else {
                get_available_bytes_from(&entry.loaded_ranges, offset)
            }
        };

        if available == 0 {
            return Ok(Vec::new());
        }

        let to_read = std::cmp::min(length as u64, available) as usize;
        let mut buffer = vec![0; to_read];

        file.seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(|e| format!("Failed to seek media file: {}", e))?;

        file.read_exact(&mut buffer)
            .await
            .map_err(|e| format!("Failed to read media chunk: {}", e))?;

        Ok(buffer)
    }

    /// Lists media entries filtered by source type, optional source ID, and optional category.
    pub async fn list_entries_by_source(
        &self,
        source_type: MediaSourceType,
        source_id: Option<&str>,
        category: Option<MediaCategory>,
    ) -> Result<Vec<MediaCacheEntry>, String> {
        use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder};

        let mut query = crate::entities::media_entry::Entity::find()
            .filter(crate::entities::media_entry::Column::SourceType.eq(source_type.to_u8()));

        if let Some(src_id) = source_id {
            query = query.filter(crate::entities::media_entry::Column::SourceId.eq(src_id));
        }

        if let Some(cat) = category {
            query = query.filter(crate::entities::media_entry::Column::Category.eq(cat.to_u8()));
        }

        query = query.order_by_desc(crate::entities::media_entry::Column::CreatedAt);

        let records = query
            .all(&self.db_conn)
            .await
            .map_err(|e| format!("Failed to query media entries: {}", e))?;

        let mut result = Vec::with_capacity(records.len());
        for rec in records {
            let cat = MediaCategory::from_u8(rec.category);
            let st = MediaSourceType::from_u8(rec.source_type);
            result.push(MediaCacheEntry {
                file_id: rec.file_id,
                url: rec.url,
                file_path: rec.file_path,
                total_size: rec.total_size as u64,
                category: cat,
                source_type: st,
                source_id: rec.source_id,
                created_at: rec.created_at as u64,
                last_accessed_at: rec.last_accessed_at as u64,
                keep_forever: rec.keep_forever,
                is_fully_loaded: rec.is_fully_loaded,
                is_recording: rec.is_recording,
                meta_json: rec.meta_json,
                loaded_ranges: Vec::new(),
            });
        }

        Ok(result)
    }
}
