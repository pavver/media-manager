use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use crate::db::MediaManager;
use crate::types::{DownloadCommand, get_available_bytes_from};

pub async fn start_local_http_server(manager: Arc<MediaManager>) {
    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(l) => l,
        Err(_) => return,
    };

    let port = match listener.local_addr() {
        Ok(addr) => addr.port(),
        Err(_) => return,
    };

    {
        let mut lock = manager.local_port.write().await;
        *lock = Some(port);
    }

    loop {
        match listener.accept().await {
            Ok((mut socket, _)) => {
                let manager_clone = Arc::clone(&manager);
                tokio::spawn(async move {
                    let mut buffer = vec![0; 4096];
                    let bytes_read = match socket.read(&mut buffer).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };

                    let request_str = String::from_utf8_lossy(&buffer[..bytes_read]);
                    let mut lines = request_str.lines();
                    let first_line = match lines.next() {
                        Some(l) => l,
                        None => return,
                    };

                    let parts: Vec<&str> = first_line.split_whitespace().collect();
                    if parts.len() < 2 || parts[0] != "GET" {
                        let _ = socket
                            .write_all(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
                            .await;
                        return;
                    }

                    let path = parts[1];
                    let file_id = match path.strip_prefix("/media/") {
                        Some(id) => id.to_string(),
                        None => {
                            let _ = socket
                                .write_all(b"HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n")
                                .await;
                            return;
                        }
                    };

                    let mut range_start = 0u64;
                    for line in lines {
                        if line.to_lowercase().starts_with("range:") {
                            if let Some(eq_idx) = line.find('=') {
                                let range_val = &line[eq_idx + 1..];
                                if let Some(dash_idx) = range_val.find('-') {
                                    if let Ok(start) = range_val[..dash_idx].trim().parse::<u64>() {
                                        range_start = start;
                                    }
                                }
                            }
                        }
                    }

                    // Forward SeekPriority command to active downloader if range starts past 0
                    if range_start > 0 {
                        let sender_opt = {
                            let lock = manager_clone.download_cancers.lock().unwrap();
                            lock.get(&file_id).cloned()
                        };
                        if let Some(sender) = sender_opt {
                            let _ = sender
                                .send(DownloadCommand::SeekPriority(range_start))
                                .await;
                        }
                    }

                    let entry_opt = manager_clone.get_or_load_entry(&file_id).await;
                    let (file_path, total_size) = match entry_opt {
                        Some(entry) => (PathBuf::from(&entry.file_path), entry.total_size),
                        None => {
                            let _ = socket
                                .write_all(b"HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n")
                                .await;
                            return;
                        }
                    };

                    let mut file = match File::open(&file_path).await {
                        Ok(f) => f,
                        Err(_) => {
                            let _ = socket
                                .write_all(
                                    b"HTTP/1.1 500 Internal Error\r\nConnection: close\r\n\r\n",
                                )
                                .await;
                            return;
                        }
                    };

                    let response_len = total_size - range_start;
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\n\
                         Content-Type: video/mp4\r\n\
                         Content-Range: bytes {}-{}/{}\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n",
                        range_start,
                        total_size - 1,
                        total_size,
                        response_len
                    );

                    if socket.write_all(header.as_bytes()).await.is_err() {
                        return;
                    }

                    let notifier = {
                        let mut lock = manager_clone.write_notifiers.lock().unwrap();
                        lock.entry(file_id.clone())
                            .or_insert_with(|| Arc::new(Notify::new()))
                            .clone()
                    };

                    let mut current_pos = range_start;
                    let mut read_buf = vec![0; 64 * 1024];

                    while current_pos < total_size {
                        let available = {
                            match manager_clone.get_or_load_entry(&file_id).await {
                                Some(entry) => {
                                    if entry.is_fully_loaded {
                                        total_size - current_pos
                                    } else {
                                        get_available_bytes_from(&entry.loaded_ranges, current_pos)
                                    }
                                }
                                None => 0,
                            }
                        };

                        if available > 0 {
                            let to_read = std::cmp::min(read_buf.len() as u64, available) as usize;
                            if file.seek(SeekFrom::Start(current_pos)).await.is_err() {
                                break;
                            }
                            match file.read_exact(&mut read_buf[..to_read]).await {
                                Ok(_) => {
                                    if socket.write_all(&read_buf[..to_read]).await.is_err() {
                                        break;
                                    }
                                    current_pos += to_read as u64;
                                }
                                Err(_) => {
                                    break;
                                }
                            }
                        } else {
                            let is_completed = {
                                manager_clone
                                    .get_or_load_entry(&file_id)
                                    .await
                                    .map(|e| e.is_fully_loaded)
                                    .unwrap_or(false)
                            };

                            if is_completed {
                                break;
                            }

                            notifier.notified().await;
                        }
                    }

                    // Avoid memory leak by removing Notify once player finishes streaming segment
                    {
                        let mut lock = manager_clone.write_notifiers.lock().unwrap();
                        lock.remove(&file_id);
                    }

                    manager_clone.evict_from_ram(&file_id).await;
                });
            }
            Err(_) => {}
        }
    }
}
