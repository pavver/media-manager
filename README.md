# Media Manager

High-performance Rust library designed to manage, download, stream, and cache media assets locally.

## Features

- **Local HTTP Loopback Server**: Integrates with mobile video players (e.g., ExoPlayer) by serving requested video/audio ranges using `206 Partial Content` HTTP status.
- **Sparse/Progressive Downloader**: Supports chunked download of files over WebSocket or HTTP Range queries with automatic connection retry logic.
- **Seek Priority Streaming**: When a video player seeks to a future offset, the local server signals the downloader to prioritize downloading bytes starting at that offset. The downloader satisfies the player request immediately and subsequently resumes downloading skipped chunks in the background.
- **RAM Eviction**: Unused media metadata is dynamically unloaded from RAM once active streaming/downloading tasks finish.
- **Sea-ORM Database Caching**: Backed by SQLite, PostgreSQL, or MySQL via Sea-ORM, storing byte segment maps to allow seamless resumes.
- **Flexible Retention Metadata**: Supports tagging downloads with source types (`Chat`, `Channel`, `Camera`, `System`, etc.) and a `keep_forever` flag to allow custom garbage collection policies.

---

## Architecture Overview

```mermaid
graph TD
    Player[ExoPlayer / Video Player] -->|HTTP GET Range| HttpServer[Local HTTP Server]
    HttpServer -->|Verify Loaded Ranges| DB[(SQLite / Database)]
    HttpServer -->|1. SeekPriority Signal| Downloader[Progressive Downloader]
    HttpServer -->|2. Await chunk notify| Downloader
    Downloader -->|3. Fetch chunk| Remote[HTTP server / WS Server]
    Downloader -->|4. Write chunk| Disk[(Local Disk Storage)]
    Downloader -->|5. Save range| DB
    Downloader -->|6. Trigger notify| HttpServer
    HttpServer -->|Read from disk| Player
```

---

## Database Schema

Managed dynamically via Sea-ORM. The database contains two tables:

### 1. `media_entries`
Stores global metadata about each file in the cache.

| Field | Type | Description |
|---|---|---|
| `file_id` | `Text` (PK) | Unique identifier of the file (UUID/Hash). |
| `url` | `Text` (Nullable) | Original download URL. |
| `file_path` | `Text` | Destination file path on local storage. |
| `total_size` | `Integer` | Total size of the file in bytes. |
| `category` | `Integer` | Media category type mapped to `u8`. |
| `source_type` | `Integer` | Source type (e.g. Chat, Channel, Camera) mapped to `u8`. |
| `source_id` | `Text` (Nullable) | Associated source instance ID (e.g. Chat ID or Camera ID). |
| `created_at` | `Integer` | Unix timestamp of record creation. |
| `last_accessed_at` | `Integer` | Unix timestamp of last stream/read request. |
| `keep_forever` | `Boolean` | Flag indicating the file should bypass automatic garbage collection. |
| `is_fully_loaded` | `Boolean` | Flag indicating whether 100% of bytes are cached locally. |

### 2. `loaded_ranges`
Stores indices of byte segments stored on disk. Cascades deletion when a `media_entries` record is removed.

| Field | Type | Description |
|---|---|---|
| `file_id` | `Text` (PK, FK) | Foreign key pointing to `media_entries.file_id`. |
| `start_offset` | `Integer` (PK) | Starting byte position of the downloaded segment. |
| `end_offset` | `Integer` | Ending byte position of the downloaded segment. |

---

## API Reference

### Initialization
```rust
// Initialize with a standalone SQLite database path
pub async fn init(data_dir: PathBuf) -> Result<Arc<MediaManager>, String>;

// Or share an existing Sea-ORM database connection pool (e.g. inside a server process)
pub async fn init_with_connection(db: DatabaseConnection, data_dir: PathBuf) -> Result<Arc<MediaManager>, String>;
```

### Downloads Control
```rust
// Spawns a background task to download a file, supporting WebSocket or HTTP sources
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
) -> Result<(), String>;

// Instantly cancels an ongoing download task
pub async fn stop_download(manager: Arc<MediaManager>, file_id: String) -> Result<(), String>;
```

### Path & URL Query
```rust
// Returns the local file path if the file is fully downloaded
pub async fn get_media_file_path(manager: Arc<MediaManager>, file_id: String) -> Result<Option<String>, String>;

// Returns a loopback URL (e.g. http://127.0.0.1:54321/media/uuid) to pass to ExoPlayer
pub async fn get_local_media_url(manager: Arc<MediaManager>, file_id: String) -> Result<Option<String>, String>;
```

### Local Media Registration (Builder Pattern)
Allows registering already existing files or saving raw in-memory bytes into cache storage.
```rust
// Initialize the builder
let builder = MediaRegisterBuilder::new(manager, file_id, category)
    .source_type(MediaSourceType::Camera)
    .source_id("camera_uuid".to_string())
    .keep_forever(true);

// Option A: Register an existing local file on disk
let entry = builder.register_local_file(PathBuf::from("/path/to/file.mp4")).await?;

// Option B: Save raw bytes to local data directory and register
let entry = builder.save_bytes(raw_mp3_data).await?;
```
