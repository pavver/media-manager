# store

The engine. Owns the directory of the store and its tables; everything else goes through `Store`.
Rule for every change: the index row appears before the file and goes after it, and the index
promises only bytes that are already synced.

- `batch.rs` - operations on every file that matches a filter, and how much they take
- `builder.rs` - settings of a store and opening it
- `catalog.rs` - adds and finds files, with the state of those in use
- `cleaner.rs` - runs the cleanup rules in the background and on request
- `disk.rs` - the directory: lock, identity mark, durable file operations, orphans
- `download.rs` - fetches a file from its source: order, retries, pauses, limits
- `entity.rs` - Sea-ORM tables
- `event.rs` - events for the application
- `index.rs` - every database query, and rows to types and back
- `live.rs` - shared state of a file in use: progress, the one writer, positions of readers
- `mod.rs` - `Store` and the state its parts share
- `reader.rs` - reads a file, waiting for bytes on their way
- `recover.rs` - mends what a crash left, when the store is opened
- `remove.rs` - deletion in steps that survive a crash
- `sink.rs` - the only place that writes managed files and saves progress
- `writer.rs` - files written by the application: generated, uploads, recordings
