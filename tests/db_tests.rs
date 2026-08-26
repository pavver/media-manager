use media_manager::{
    MediaCategory, MediaManager, MediaRegisterBuilder, MediaSourceType, delete_media_file,
    read_chunk,
};
use sea_orm::ConnectionTrait;

#[tokio::test]
async fn test_builder_save_bytes_in_memory_sqlite() {
    // In-memory SQLite connection acts as a 100% mock of physical DB file
    let db = sea_orm::Database::connect("sqlite::memory:")
        .await
        .expect("Failed to create in-memory SQLite database");

    let temp_dir = std::env::temp_dir().join("media_manager_test_sqlite_memory");
    let _ = std::fs::create_dir_all(&temp_dir);

    let manager = MediaManager::init_with_connection(db, temp_dir.clone())
        .await
        .expect("Failed to initialize manager with memory DB");

    let builder = MediaRegisterBuilder::new(
        manager.clone(),
        "test_bytes_123".to_string(),
        MediaCategory::Image,
    )
    .source_type(MediaSourceType::Chat)
    .source_id("source_123".to_string());

    let entry_res = builder.save_bytes(vec![1, 2, 3, 4, 5]).await;
    assert!(entry_res.is_ok(), "Expected builder save_bytes to succeed");

    let entry = entry_res.unwrap();
    assert_eq!(entry.file_id, "test_bytes_123");
    assert_eq!(entry.total_size, 5);
    assert!(entry.is_fully_loaded);
    assert_eq!(entry.source_id, Some("source_123".to_string()));

    // Verify record exists in DB using get_or_load_entry
    let loaded_entry = manager.get_or_load_entry("test_bytes_123").await;
    assert!(loaded_entry.is_some());
    let loaded = loaded_entry.unwrap();
    assert_eq!(loaded.total_size, 5);

    // Cleanup generated file on disk
    let _ = std::fs::remove_file(entry.file_path);
    let _ = std::fs::remove_dir_all(temp_dir);
}

#[tokio::test]
async fn test_builder_register_local_file_in_memory_sqlite() {
    let db = sea_orm::Database::connect("sqlite::memory:")
        .await
        .expect("Failed to create in-memory SQLite database");

    let temp_dir = std::env::temp_dir().join("media_manager_test_sqlite_memory_file");
    let _ = std::fs::create_dir_all(&temp_dir);

    let test_file = temp_dir.join("existing_file.mp4");
    std::fs::write(&test_file, b"testdata12").unwrap();

    let manager = MediaManager::init_with_connection(db, temp_dir.clone())
        .await
        .expect("Failed to initialize manager with memory DB");

    let builder = MediaRegisterBuilder::new(
        manager.clone(),
        "test_local_file".to_string(),
        MediaCategory::Video,
    )
    .source_type(MediaSourceType::Camera)
    .source_id("camera_1".to_string())
    .keep_forever(true);

    let entry_res = builder.register_local_file(test_file.clone()).await;
    assert!(
        entry_res.is_ok(),
        "Expected builder register_local_file to succeed"
    );

    let entry = entry_res.unwrap();
    assert_eq!(entry.file_id, "test_local_file");
    assert_eq!(entry.total_size, 10);
    assert!(entry.keep_forever);

    // Verify metadata was loaded successfully
    let loaded = manager.get_or_load_entry("test_local_file").await.unwrap();
    assert_eq!(loaded.total_size, 10);
    assert!(loaded.keep_forever);

    let _ = std::fs::remove_file(test_file);
    let _ = std::fs::remove_dir_all(temp_dir);
}

#[tokio::test]
async fn test_recursive_deletion_in_memory_sqlite() {
    let db = sea_orm::Database::connect("sqlite::memory:")
        .await
        .expect("Failed to create in-memory SQLite database");

    let temp_dir = std::env::temp_dir().join("media_manager_test_sqlite_memory_delete");
    let _ = std::fs::create_dir_all(&temp_dir);

    // Create mock files on disk to verify physical deletion
    let video_path = temp_dir.join("video_1.mp4");
    let thumb_path = temp_dir.join("video_1_thumb.jpg");
    let screen_path = temp_dir.join("video_1_screen.jpg");

    std::fs::write(&video_path, b"video_data").unwrap();
    std::fs::write(&thumb_path, b"thumb_data").unwrap();
    std::fs::write(&screen_path, b"screen_data").unwrap();

    let manager = MediaManager::init_with_connection(db, temp_dir.clone())
        .await
        .expect("Failed to initialize manager with memory DB");

    // Register thumbnail file in MediaManager
    let thumb_entry = MediaRegisterBuilder::new(
        manager.clone(),
        "video_1_thumb".to_string(),
        MediaCategory::Image,
    )
    .source_type(MediaSourceType::Camera)
    .source_id("camera_1".to_string())
    .register_local_file(thumb_path.clone())
    .await
    .expect("Failed to register thumbnail file");

    // Register screenshot file in MediaManager
    let screen_entry = MediaRegisterBuilder::new(
        manager.clone(),
        "video_1_screen".to_string(),
        MediaCategory::Image,
    )
    .source_type(MediaSourceType::Camera)
    .source_id("camera_1".to_string())
    .register_local_file(screen_path.clone())
    .await
    .expect("Failed to register screenshot file");

    // Register primary video with meta_json pointing to thumbnail and screenshot IDs
    let meta_json_val = serde_json::json!({
        "thumbnail_file_id": thumb_entry.file_id,
        "screenshot_file_id": screen_entry.file_id
    })
    .to_string();

    let video_entry =
        MediaRegisterBuilder::new(manager.clone(), "video_1".to_string(), MediaCategory::Video)
            .source_type(MediaSourceType::Camera)
            .source_id("camera_1".to_string())
            .meta_json(meta_json_val)
            .register_local_file(video_path.clone())
            .await
            .expect("Failed to register video file");

    // Assert files exist on disk before deletion
    assert!(video_path.exists());
    assert!(thumb_path.exists());
    assert!(screen_path.exists());

    // Execute recursive deletion
    let delete_res = delete_media_file(manager.clone(), video_entry.file_id.clone()).await;
    assert!(delete_res.is_ok(), "Expected recursive deletion to succeed");

    // Verify all associated files on disk are physically deleted!
    assert!(!video_path.exists(), "Primary video file should be deleted");
    assert!(
        !thumb_path.exists(),
        "Associated thumbnail file should be deleted recursively"
    );
    assert!(
        !screen_path.exists(),
        "Associated screenshot file should be deleted recursively"
    );

    // Verify database entries are deleted
    assert!(manager.get_or_load_entry("video_1").await.is_none());
    assert!(manager.get_or_load_entry("video_1_thumb").await.is_none());
    assert!(manager.get_or_load_entry("video_1_screen").await.is_none());

    let _ = std::fs::remove_dir_all(temp_dir);
}

#[tokio::test]
async fn test_read_chunk_in_memory_sqlite() {
    let db = sea_orm::Database::connect("sqlite::memory:")
        .await
        .expect("Failed to create in-memory SQLite database");

    let temp_dir = std::env::temp_dir().join("media_manager_test_sqlite_memory_read");
    let _ = std::fs::create_dir_all(&temp_dir);

    let manager = MediaManager::init_with_connection(db, temp_dir.clone())
        .await
        .expect("Failed to initialize manager with memory DB");

    // Save test bytes "hello world" (11 bytes)
    let entry = MediaRegisterBuilder::new(
        manager.clone(),
        "test_read".to_string(),
        MediaCategory::Document,
    )
    .save_bytes(b"hello world".to_vec())
    .await
    .expect("Failed to save bytes");

    // Read full file
    let chunk_full = read_chunk(manager.clone(), "test_read".to_string(), 0, 20).await;
    assert!(chunk_full.is_ok());
    assert_eq!(chunk_full.unwrap(), b"hello world");

    // Read partial chunk
    let chunk_part = read_chunk(manager.clone(), "test_read".to_string(), 6, 5).await;
    assert!(chunk_part.is_ok());
    assert_eq!(chunk_part.unwrap(), b"world");

    // Read offset out of bounds
    let chunk_empty = read_chunk(manager.clone(), "test_read".to_string(), 15, 5).await;
    assert!(chunk_empty.is_ok());
    assert!(chunk_empty.unwrap().is_empty());

    let _ = std::fs::remove_file(entry.file_path);
    let _ = std::fs::remove_dir_all(temp_dir);
}

#[tokio::test]
async fn test_ram_gc_inactivity_timeout() {
    let db = sea_orm::Database::connect("sqlite::memory:")
        .await
        .expect("Failed to create in-memory SQLite database");

    let temp_dir = std::env::temp_dir().join("media_manager_test_gc");
    let _ = std::fs::create_dir_all(&temp_dir);

    let manager = MediaManager::init_with_connection(db, temp_dir.clone())
        .await
        .expect("Failed to initialize manager");

    // Starts GC because item is inserted in entries RAM map
    let entry =
        MediaRegisterBuilder::new(manager.clone(), "test_gc".to_string(), MediaCategory::Image)
            .save_bytes(b"data".to_vec())
            .await
            .expect("Failed to save bytes");

    // 1. Verify entry is present
    assert!(manager.get_cached_entry("test_gc").await.is_some());

    // 2. Artificially age the entry by 35 seconds to simulate inactivity
    manager.entries.age_entry_for_test("test_gc", 35_000).await;

    // 3. Pause tokio time to virtually control GC sleep cycle without blocking
    tokio::time::pause();

    // Advance time by 20 seconds to trigger background GC sleep wakeup
    tokio::time::advance(tokio::time::Duration::from_secs(20)).await;

    // Resume tokio time and yield execution to let the GC thread run its task
    tokio::time::resume();
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // 4. Verify the entry has been evicted
    let cached = manager.entries.get_all().await;
    assert!(
        !cached.contains_key("test_gc"),
        "Should be evicted from RAM cache"
    );

    // 5. Verify GC suspended itself since RAM cache became empty
    assert!(!manager.entries.is_gc_active(), "GC should suspend");

    let _ = std::fs::remove_file(entry.file_path);
    let _ = std::fs::remove_dir_all(temp_dir);
}

#[tokio::test]
async fn test_live_recording_flow_and_streaming() {
    let db = sea_orm::Database::connect("sqlite::memory:")
        .await
        .expect("Failed to create in-memory SQLite database");

    let temp_dir = std::env::temp_dir().join("media_manager_test_live_rec");
    let _ = std::fs::create_dir_all(&temp_dir);

    let manager = MediaManager::init_with_connection(db, temp_dir.clone())
        .await
        .expect("Failed to initialize manager");

    let rec_id = "live_test_rec_1".to_string();
    let file_path = manager
        .start_live_recording(
            rec_id.clone(),
            MediaCategory::Video,
            MediaSourceType::Camera,
            Some("cam_1".to_string()),
            Some("mp4".to_string()),
        )
        .await
        .expect("start_live_recording failed");

    assert!(file_path.ends_with("live_test_rec_1.mp4"));

    // Check entry is registered as recording
    let entry = manager
        .get_cached_entry(&rec_id)
        .await
        .expect("Entry should be in cache");
    assert!(entry.is_recording);
    assert!(!entry.is_fully_loaded);

    // Simulate appending data
    tokio::fs::write(&file_path, b"moov_header_chunk")
        .await
        .expect("write failed");
    manager.notify_bytes_written(&rec_id, 17).await;

    let updated = manager
        .get_cached_entry(&rec_id)
        .await
        .expect("Entry should be in cache");
    assert_eq!(updated.total_size, 17);

    // Finalize recording
    let finished = manager
        .finish_live_recording(&rec_id, 17, None)
        .await
        .expect("finish_live_recording failed");

    assert!(!finished.is_recording);
    assert!(finished.is_fully_loaded);
    assert_eq!(finished.total_size, 17);

    let _ = std::fs::remove_file(file_path);
    let _ = std::fs::remove_dir_all(temp_dir);
}

#[tokio::test]
async fn test_crash_recovery_for_interrupted_recordings() {
    let db = sea_orm::Database::connect("sqlite::memory:")
        .await
        .expect("Failed to create in-memory SQLite database");

    let temp_dir = std::env::temp_dir().join("media_manager_test_recovery");
    let _ = std::fs::create_dir_all(&temp_dir);

    let test_file = temp_dir.join("interrupted_video.mp4");
    let test_data = b"valid_fmp4_data_before_power_loss";
    tokio::fs::write(&test_file, test_data)
        .await
        .expect("Failed to write mock file");

    let file_len = test_data.len() as u64;

    // Manually insert an interrupted recording into the DB
    {
        let builder = db.get_database_backend();
        let schema = sea_orm::Schema::new(builder);
        let stmt_media =
            schema.create_table_from_entity(media_manager::entities::media_entry::Entity);
        let _ = db.execute(&stmt_media).await;
        let stmt_ranges =
            schema.create_table_from_entity(media_manager::entities::loaded_range::Entity);
        let _ = db.execute(&stmt_ranges).await;

        use sea_orm::{ActiveModelTrait, Set};
        let interrupted_model = media_manager::entities::media_entry::ActiveModel {
            file_id: Set("interrupted_1".to_string()),
            url: Set(None),
            file_path: Set(test_file.to_string_lossy().to_string()),
            total_size: Set(0),
            category: Set(MediaCategory::Video.to_u8()),
            source_type: Set(MediaSourceType::Camera.to_u8()),
            source_id: Set(Some("cam_test".to_string())),
            created_at: Set(1000),
            last_accessed_at: Set(1000),
            keep_forever: Set(true),
            is_fully_loaded: Set(false),
            is_recording: Set(true),
            meta_json: Set(None),
        };
        interrupted_model
            .insert(&db)
            .await
            .expect("Failed to insert mock interrupted record");
    }

    // Now initialize manager (which triggers recover_incomplete_recordings)
    let manager = MediaManager::init_with_connection(db.clone(), temp_dir.clone())
        .await
        .expect("Failed to init manager");

    let recovered = manager
        .get_or_load_entry("interrupted_1")
        .await
        .expect("Recovered entry should exist");

    assert!(
        !recovered.is_recording,
        "Should not be in is_recording state after recovery"
    );
    assert!(recovered.is_fully_loaded, "Should be marked fully loaded");
    assert_eq!(
        recovered.total_size, file_len,
        "Size should match actual file length on disk"
    );

    let _ = std::fs::remove_file(test_file);
    let _ = std::fs::remove_dir_all(temp_dir);
}

#[tokio::test]
async fn test_list_entries_by_source_filter_and_order() {
    let db = sea_orm::Database::connect("sqlite::memory:")
        .await
        .expect("Failed to create in-memory SQLite database");

    let temp_dir = std::env::temp_dir().join("media_manager_test_list_entries");
    let _ = std::fs::create_dir_all(&temp_dir);

    let manager = MediaManager::init_with_connection(db, temp_dir.clone())
        .await
        .expect("Failed to initialize manager with memory DB");

    // Add entry for camera 1 (Video)
    let _ = MediaRegisterBuilder::new(
        manager.clone(),
        "video_cam1_1".to_string(),
        MediaCategory::Video,
    )
    .source_type(MediaSourceType::Camera)
    .source_id("cam1".to_string())
    .save_bytes(vec![1, 2, 3])
    .await
    .expect("Save failed");

    // Add another entry for camera 1 (Image/Thumb)
    let _ = MediaRegisterBuilder::new(
        manager.clone(),
        "thumb_cam1_1".to_string(),
        MediaCategory::Image,
    )
    .source_type(MediaSourceType::Camera)
    .source_id("cam1".to_string())
    .save_bytes(vec![4, 5])
    .await
    .expect("Save failed");

    // Add entry for camera 2 (Video)
    let _ = MediaRegisterBuilder::new(
        manager.clone(),
        "video_cam2_1".to_string(),
        MediaCategory::Video,
    )
    .source_type(MediaSourceType::Camera)
    .source_id("cam2".to_string())
    .save_bytes(vec![6, 7, 8])
    .await
    .expect("Save failed");

    // Add entry for chat 1 (Video)
    let _ = MediaRegisterBuilder::new(
        manager.clone(),
        "video_chat1".to_string(),
        MediaCategory::Video,
    )
    .source_type(MediaSourceType::Chat)
    .source_id("chat1".to_string())
    .save_bytes(vec![9])
    .await
    .expect("Save failed");

    // 1. List all camera videos
    let cam_videos = manager
        .list_entries_by_source(MediaSourceType::Camera, None, Some(MediaCategory::Video))
        .await
        .expect("Query failed");
    assert_eq!(cam_videos.len(), 2);
    let ids: Vec<_> = cam_videos.iter().map(|e| e.file_id.as_str()).collect();
    assert!(ids.contains(&"video_cam1_1"));
    assert!(ids.contains(&"video_cam2_1"));

    // 2. List cam1 videos only
    let cam1_videos = manager
        .list_entries_by_source(
            MediaSourceType::Camera,
            Some("cam1"),
            Some(MediaCategory::Video),
        )
        .await
        .expect("Query failed");
    assert_eq!(cam1_videos.len(), 1);
    assert_eq!(cam1_videos[0].file_id, "video_cam1_1");

    // 3. List all cam1 entries (Video + Image)
    let cam1_all = manager
        .list_entries_by_source(MediaSourceType::Camera, Some("cam1"), None)
        .await
        .expect("Query failed");
    assert_eq!(cam1_all.len(), 2);

    let _ = std::fs::remove_dir_all(temp_dir);
}
