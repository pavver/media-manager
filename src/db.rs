use once_cell::sync::Lazy;
use sea_orm::ConnectionTrait;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::{Notify, RwLock, mpsc};
use uuid::Uuid;

use crate::types::{DownloadCommand, MediaCacheEntry, MediaCategory, MediaSourceType, get_available_bytes_from};

pub struct MediaManager {
    pub(crate) data_dir: PathBuf,
    pub(crate) db_conn: sea_orm::DatabaseConnection,
    pub(crate) entries: Arc<RwLock<HashMap<String, MediaCacheEntry>>>,
    pub(crate) listeners: Mutex<HashMap<Uuid, Arc<dyn crate::types::MediaDownloadCallback>>>,
    pub(crate) write_notifiers: Mutex<HashMap<String, Arc<Notify>>>,
    pub(crate) download_cancers: Mutex<HashMap<String, mpsc::Sender<DownloadCommand>>>,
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
        let _ = db.execute(builder.build(&stmt_media)).await;

        let stmt_ranges = schema.create_table_from_entity(crate::entities::loaded_range::Entity);
        let _ = db.execute(builder.build(&stmt_ranges)).await;

        let manager = Arc::new(Self {
            data_dir,
            db_conn: db,
            entries: Arc::new(RwLock::new(HashMap::new())),
            listeners: Mutex::new(HashMap::new()),
            write_notifiers: Mutex::new(HashMap::new()),
            download_cancers: Mutex::new(HashMap::new()),
            local_port: Arc::new(RwLock::new(None)),
        });

        let mut lock = MEDIA_MANAGER.write().await;
        *lock = Some(Arc::clone(&manager));

        Ok(manager)
    }

    pub async fn get_global() -> Option<Arc<Self>> {
        MEDIA_MANAGER.read().await.as_ref().cloned()
    }

    /// Retrieve entry strictly from RAM cache without querying database
    pub async fn get_cached_entry(&self, file_id: &str) -> Option<MediaCacheEntry> {
        let entries = self.entries.read().await;
        entries.get(file_id).cloned()
    }

    pub async fn get_or_load_entry(&self, file_id: &str) -> Option<MediaCacheEntry> {
        {
            let entries = self.entries.read().await;
            if let Some(entry) = entries.get(file_id) {
                return Some(entry.clone());
            }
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
            meta_json: db_entry.meta_json,
            loaded_ranges,
        };

        entry.last_accessed_at = chrono::Utc::now().timestamp_millis() as u64;
        self.save_metadata_only(&entry).await;

        let mut entries = self.entries.write().await;
        entries.insert(file_id.to_string(), entry.clone());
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
                    crate::entities::media_entry::Column::MetaJson,
                ])
                .to_owned(),
            )
            .exec(&self.db_conn)
            .await;
    }

    pub(crate) async fn save_entry_to_db(&self, entry: &MediaCacheEntry) {
        self.save_metadata_only(entry).await;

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

    pub async fn evict_from_ram(&self, file_id: &str) {
        let is_downloading = {
            let cancers = self.download_cancers.lock().unwrap();
            cancers.contains_key(file_id)
        };

        if !is_downloading {
            let mut entries = self.entries.write().await;
            entries.remove(file_id);
        }
    }

    /// Reads a downloaded chunk of a file. Returns empty vector if the requested chunk offset is not yet downloaded.
    pub async fn read_chunk(&self, file_id: &str, offset: u64, length: u32) -> Result<Vec<u8>, String> {
        let entry = self.get_or_load_entry(file_id).await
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
}
