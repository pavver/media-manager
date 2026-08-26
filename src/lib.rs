pub mod builder;
pub mod db;
pub mod downloader;
pub mod entities;
pub mod ram_cache;
pub mod server;
pub mod types;

// Re-exports
pub use builder::MediaRegisterBuilder;
pub use db::MediaManager;
pub use downloader::{start_download, stop_download};
pub use server::start_local_http_server;
pub use types::{
    DownloadEvent, MediaCacheEntry, MediaCategory, MediaDownloadCallback, MediaSourceType,
};

use std::path::PathBuf;
use std::sync::Arc;
use uuid::Uuid;

pub async fn get_media_file_path(
    manager: Arc<MediaManager>,
    file_id: String,
) -> Result<Option<String>, String> {
    if let Some(entry) = manager.get_or_load_entry(&file_id).await
        && entry.is_fully_loaded
    {
        return Ok(Some(entry.file_path));
    }
    Ok(None)
}

pub async fn get_local_media_url(
    manager: Arc<MediaManager>,
    file_id: String,
) -> Result<Option<String>, String> {
    let port_lock = manager.local_port.read().await;
    if let Some(port) = *port_lock
        && manager.get_or_load_entry(&file_id).await.is_some()
    {
        return Ok(Some(format!("http://127.0.0.1:{}/media/{}", port, file_id)));
    }
    Ok(None)
}

pub async fn evict_from_memory(manager: Arc<MediaManager>, file_id: String) -> Result<(), String> {
    manager.evict_from_ram(&file_id).await;
    Ok(())
}

pub async fn read_chunk(
    manager: Arc<MediaManager>,
    file_id: String,
    offset: u64,
    length: u32,
) -> Result<Vec<u8>, String> {
    manager.read_chunk(&file_id, offset, length).await
}

pub async fn delete_media_file(manager: Arc<MediaManager>, file_id: String) -> Result<(), String> {
    let _ = stop_download(manager.clone(), file_id.clone()).await;

    let (file_path, exists, meta_json) = {
        if let Some(entry) = manager.get_or_load_entry(&file_id).await {
            (Some(PathBuf::from(entry.file_path)), true, entry.meta_json)
        } else {
            (None, false, None)
        }
    };

    if exists {
        if let Some(ref meta) = meta_json
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(meta)
        {
            if let Some(thumb_id) = val.get("thumbnail_file_id").and_then(|v| v.as_str()) {
                let _ = Box::pin(delete_media_file(manager.clone(), thumb_id.to_string())).await;
            }
            if let Some(screen_id) = val.get("screenshot_file_id").and_then(|v| v.as_str()) {
                let _ = Box::pin(delete_media_file(manager.clone(), screen_id.to_string())).await;
            }
        }

        if let Some(path) = file_path
            && path.exists()
        {
            let _ = tokio::fs::remove_file(path).await;
        }

        use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
        let _ = crate::entities::loaded_range::Entity::delete_many()
            .filter(crate::entities::loaded_range::Column::FileId.eq(file_id.clone()))
            .exec(&manager.db_conn)
            .await;

        let _ = crate::entities::media_entry::Entity::delete_by_id(file_id.clone())
            .exec(&manager.db_conn)
            .await;

        manager.entries.remove(&file_id).await;
    }

    Ok(())
}

pub async fn list_media_entries_by_source(
    manager: Arc<MediaManager>,
    source_type: MediaSourceType,
    source_id: Option<&str>,
    category: Option<MediaCategory>,
) -> Result<Vec<MediaCacheEntry>, String> {
    manager
        .list_entries_by_source(source_type, source_id, category)
        .await
}

pub async fn watch_downloads(
    manager: Arc<MediaManager>,
    cb: Box<dyn MediaDownloadCallback>,
) -> Result<String, String> {
    let sub_id = Uuid::new_v4();
    manager
        .listeners
        .lock()
        .unwrap()
        .insert(sub_id, Arc::from(cb));
    Ok(sub_id.to_string())
}

pub async fn unwatch_downloads(manager: Arc<MediaManager>, sub_id: String) -> Result<(), String> {
    let uuid = Uuid::parse_str(&sub_id).map_err(|e| format!("Invalid UUID: {}", e))?;
    manager.listeners.lock().unwrap().remove(&uuid);
    Ok(())
}
