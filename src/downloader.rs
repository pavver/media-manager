use std::io::SeekFrom;
use std::sync::Arc;
use tokio::fs::OpenOptions;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::mpsc;
use uuid::Uuid;

use notifiapp_protocol::client::NotifiClient;

use crate::db::MediaManager;
use crate::types::{
    DownloadCommand, DownloadEvent, MediaCacheEntry, MediaCategory, MediaSourceType,
    is_byte_loaded, merge_ranges,
};

#[allow(clippy::too_many_arguments)]
pub async fn start_download(
    manager: Arc<MediaManager>,
    rt: &tokio::runtime::Handle,
    client_ws: Option<Arc<NotifiClient>>,
    file_id: String,
    total_size_param: u64,
    category: MediaCategory,
    source_type: MediaSourceType,
    source_id: Option<String>,
    keep_forever: bool,
    url: Option<String>,
) -> Result<(), String> {
    // Stop active download first
    let _ = stop_download(manager.clone(), file_id.clone()).await;

    // Load or create entry
    let file_path = manager.data_dir.join(format!("media_{}", file_id));
    let mut entry = match manager.get_or_load_entry(&file_id).await {
        Some(e) => e,
        None => MediaCacheEntry {
            file_id: file_id.clone(),
            url: url.clone(),
            file_path: file_path.to_string_lossy().to_string(),
            total_size: total_size_param,
            category,
            source_type,
            source_id,
            created_at: chrono::Utc::now().timestamp_millis() as u64,
            last_accessed_at: chrono::Utc::now().timestamp_millis() as u64,
            keep_forever,
            is_fully_loaded: false,
            meta_json: None,
            loaded_ranges: Vec::new(),
        },
    };

    if entry.is_fully_loaded {
        return Ok(());
    }

    // Setup cancellation / control channel
    let (canceller_tx, mut canceller_rx) = mpsc::channel::<DownloadCommand>(16);
    manager
        .download_cancers
        .lock()
        .unwrap()
        .insert(file_id.clone(), canceller_tx);

    let manager_clone = Arc::clone(&manager);
    let file_id_clone = file_id.clone();

    // Spawn download runner
    rt.spawn(async move {
        let mut total_size = entry.total_size;

        let http_client = if entry.url.is_some() {
            match reqwest::Client::builder()
                .danger_accept_invalid_certs(true)
                .build()
            {
                Ok(c) => Some(c),
                Err(e) => {
                    manager_clone
                        .notify_failed(file_id_clone, e.to_string())
                        .await;
                    return;
                }
            }
        } else {
            None
        };

        if let (Some(url_str), Some(http)) = (&entry.url, &http_client) {
            if total_size == 0 {
                // Try HEAD request
                if let Ok(res) = http.head(url_str).send().await {
                    if let Some(len) = res
                        .headers()
                        .get(reqwest::header::CONTENT_LENGTH)
                        .and_then(|h| h.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok())
                    {
                        total_size = len;
                    }
                }

                // Try GET Range bytes=0-0 fallback
                if total_size == 0 {
                    if let Ok(res) = http.get(url_str).header("Range", "bytes=0-0").send().await {
                        if let Some(content_range) =
                            res.headers().get(reqwest::header::CONTENT_RANGE)
                        {
                            if let Some(cr_str) = content_range.to_str().ok() {
                                if let Some(slash_idx) = cr_str.rfind('/') {
                                    if let Ok(len) = cr_str[slash_idx + 1..].parse::<u64>() {
                                        total_size = len;
                                    }
                                }
                            }
                        }
                    }
                }

                if total_size == 0 {
                    manager_clone
                        .notify_failed(file_id_clone, "Unknown content size".to_string())
                        .await;
                    return;
                }

                entry.total_size = total_size;
                manager_clone.save_metadata_only(&entry).await;
            }
        }

        // Open/create file
        let mut file = match OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&file_path)
            .await
        {
            Ok(f) => f,
            Err(e) => {
                manager_clone
                    .notify_failed(file_id_clone, e.to_string())
                    .await;
                return;
            }
        };

        if let Err(e) = file.set_len(total_size).await {
            manager_clone
                .notify_failed(file_id_clone, e.to_string())
                .await;
            return;
        }

        let chunk_size = 512 * 1024;
        let mut current_offset = 0;

        loop {
            // Check command channel for Stop or Seek priority requests
            while let Ok(cmd) = canceller_rx.try_recv() {
                match cmd {
                    DownloadCommand::Stop => {
                        return; // Stop thread execution
                    }
                    DownloadCommand::SeekPriority(offset) => {
                        current_offset = offset;
                    }
                }
            }

            // Find next unloaded chunk offset
            while current_offset < total_size {
                if is_byte_loaded(&entry.loaded_ranges, current_offset) {
                    current_offset += 1;
                } else {
                    break;
                }
            }

            if current_offset >= total_size {
                // Check if there are any skipped holes at the beginning of the file
                let mut found_hole = false;
                let mut check_offset = 0;
                while check_offset < total_size {
                    if !is_byte_loaded(&entry.loaded_ranges, check_offset) {
                        current_offset = check_offset;
                        found_hole = true;
                        break;
                    }
                    check_offset += 1;
                }
                if !found_hole {
                    break; // Truly completed!
                }
            }

            let remaining = total_size - current_offset;
            let request_len = std::cmp::min(chunk_size, remaining);

            let start_time = std::time::Instant::now();

            let data_res = if let (Some(url_str), Some(http)) = (&entry.url, &http_client) {
                // HTTP download path
                match http
                    .get(url_str)
                    .header(
                        "Range",
                        format!(
                            "bytes={}-{}",
                            current_offset,
                            current_offset + request_len - 1
                        ),
                    )
                    .send()
                    .await
                {
                    Ok(resp) => {
                        if resp.status().is_success() {
                            match resp.bytes().await {
                                Ok(b) => Ok(b.to_vec()),
                                Err(e) => Err(e.to_string()),
                            }
                        } else {
                            Err(format!("HTTP error status: {}", resp.status()))
                        }
                    }
                    Err(e) => Err(e.to_string()),
                }
            } else if let Some(ref ws) = client_ws {
                // WebSocket download path
                let file_uuid = Uuid::parse_str(&file_id_clone).map_err(|e| e.to_string());

                match file_uuid {
                    Ok(uuid) => {
                        match ws
                            .get_media_chunk(uuid, current_offset, request_len as u32)
                            .await
                        {
                            Ok((_, data)) => Ok(data),
                            Err(e) => Err(format!("{:?}", e)),
                        }
                    }
                    Err(e) => Err(e),
                }
            } else {
                Err("No WebSocket or HTTP client configuration available".to_string())
            };

            let data = match data_res {
                Ok(d) => d,
                Err(err_msg) => {
                    manager_clone
                        .notify_failed(file_id_clone.clone(), err_msg)
                        .await;
                    return;
                }
            };

            if data.is_empty() {
                manager_clone
                    .notify_failed(file_id_clone.clone(), "Empty chunk".to_string())
                    .await;
                return;
            }

            if file.seek(SeekFrom::Start(current_offset)).await.is_err() {
                manager_clone
                    .notify_failed(file_id_clone.clone(), "Seek error".to_string())
                    .await;
                return;
            }
            if file.write_all(&data).await.is_err() {
                manager_clone
                    .notify_failed(file_id_clone.clone(), "Write error".to_string())
                    .await;
                return;
            }

            let elapsed = start_time.elapsed().as_secs_f64();
            let bytes_per_second = if elapsed > 0.0 {
                (data.len() as f64 / elapsed) as u64
            } else {
                0
            };

            let len = data.len() as u64;
            merge_ranges(
                &mut entry.loaded_ranges,
                (current_offset, current_offset + len),
            );

            let loaded_sum: u64 = entry.loaded_ranges.iter().map(|r| r.1 - r.0).sum();
            if loaded_sum >= total_size {
                entry.is_fully_loaded = true;
                entry.loaded_ranges = vec![(0, total_size)];
            }

            manager_clone.save_entry_to_db(&entry).await;

            manager_clone
                .notify_progress(
                    file_id_clone.clone(),
                    loaded_sum,
                    total_size,
                    bytes_per_second,
                )
                .await;

            let notifier_opt = {
                let lock = manager_clone.write_notifiers.lock().unwrap();
                lock.get(&file_id_clone).cloned()
            };
            if let Some(n) = notifier_opt {
                n.notify_waiters();
            }

            if entry.is_fully_loaded {
                manager_clone
                    .notify_completed(file_id_clone.clone(), entry.file_path.clone())
                    .await;
                manager_clone.evict_from_ram(&file_id_clone).await;
                break;
            }

            current_offset += len;
        }

        manager_clone
            .download_cancers
            .lock()
            .unwrap()
            .remove(&file_id_clone);
    });

    Ok(())
}

pub async fn stop_download(manager: Arc<MediaManager>, file_id: String) -> Result<(), String> {
    let canceller = manager.download_cancers.lock().unwrap().remove(&file_id);
    if let Some(c) = canceller {
        let _ = c.send(DownloadCommand::Stop).await;
    }
    Ok(())
}

impl MediaManager {
    pub(crate) async fn notify_progress(
        &self,
        file_id: String,
        loaded_bytes: u64,
        total_bytes: u64,
        bytes_per_second: u64,
    ) {
        let active_listeners: Vec<Arc<dyn crate::types::MediaDownloadCallback>> = {
            let lock = self.listeners.lock().unwrap();
            lock.values().cloned().collect()
        };
        for listener in active_listeners {
            listener.on_download_event(DownloadEvent::Progress {
                file_id: file_id.clone(),
                loaded_bytes,
                total_bytes,
                bytes_per_second,
            });
        }
    }

    pub(crate) async fn notify_completed(&self, file_id: String, file_path: String) {
        let active_listeners: Vec<Arc<dyn crate::types::MediaDownloadCallback>> = {
            let lock = self.listeners.lock().unwrap();
            lock.values().cloned().collect()
        };
        for listener in active_listeners {
            listener.on_download_event(DownloadEvent::Completed {
                file_id: file_id.clone(),
                file_path: file_path.clone(),
            });
        }
    }

    pub(crate) async fn notify_failed(&self, file_id: String, error: String) {
        let active_listeners: Vec<Arc<dyn crate::types::MediaDownloadCallback>> = {
            let lock = self.listeners.lock().unwrap();
            lock.values().cloned().collect()
        };
        for listener in active_listeners {
            listener.on_download_event(DownloadEvent::Failed {
                file_id: file_id.clone(),
                error: error.clone(),
            });
        }
    }
}
