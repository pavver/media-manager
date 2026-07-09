use media_manager::{
    MediaManager, MediaRegisterBuilder, MediaCategory, MediaSourceType,
    delete_media_file, read_chunk
};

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

    let builder = MediaRegisterBuilder::new(manager.clone(), "test_bytes_123".to_string(), MediaCategory::Image)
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

    let builder = MediaRegisterBuilder::new(manager.clone(), "test_local_file".to_string(), MediaCategory::Video)
        .source_type(MediaSourceType::Camera)
        .source_id("camera_1".to_string())
        .keep_forever(true);

    let entry_res = builder.register_local_file(test_file.clone()).await;
    assert!(entry_res.is_ok(), "Expected builder register_local_file to succeed");
    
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
    let thumb_entry = MediaRegisterBuilder::new(manager.clone(), "video_1_thumb".to_string(), MediaCategory::Image)
        .source_type(MediaSourceType::Camera)
        .source_id("camera_1".to_string())
        .register_local_file(thumb_path.clone())
        .await
        .expect("Failed to register thumbnail file");

    // Register screenshot file in MediaManager
    let screen_entry = MediaRegisterBuilder::new(manager.clone(), "video_1_screen".to_string(), MediaCategory::Image)
        .source_type(MediaSourceType::Camera)
        .source_id("camera_1".to_string())
        .register_local_file(screen_path.clone())
        .await
        .expect("Failed to register screenshot file");

    // Register primary video with meta_json pointing to thumbnail and screenshot IDs
    let meta_json_val = serde_json::json!({
        "thumbnail_file_id": thumb_entry.file_id,
        "screenshot_file_id": screen_entry.file_id
    }).to_string();

    let video_entry = MediaRegisterBuilder::new(manager.clone(), "video_1".to_string(), MediaCategory::Video)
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
    assert!(!thumb_path.exists(), "Associated thumbnail file should be deleted recursively");
    assert!(!screen_path.exists(), "Associated screenshot file should be deleted recursively");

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
    let entry = MediaRegisterBuilder::new(manager.clone(), "test_read".to_string(), MediaCategory::Document)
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
    let entry = MediaRegisterBuilder::new(manager.clone(), "test_gc".to_string(), MediaCategory::Image)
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
    assert!(cached.get("test_gc").is_none(), "Should be evicted from RAM cache");

    // 5. Verify GC suspended itself since RAM cache became empty
    assert!(!manager.entries.is_gc_active(), "GC should suspend");

    let _ = std::fs::remove_file(entry.file_path);
    let _ = std::fs::remove_dir_all(temp_dir);
}


