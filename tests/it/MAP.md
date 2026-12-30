# tests/it

Integration tests through the public API, in one binary. `support.rs` has the fake source.

- `batch.rs` - flags, deletion and statistics by a filter
- `cleanup.rs` - rules at work on a real store
- `crash.rs` - kills a busy process and checks the store it leaves
- `databases.rs` - PostgreSQL and MySQL, when their URLs are set
- `download.rs` - reading while loading, seeking, failures, changed content
- `files.rs` - adding, reading, locking, deleting, listing
- `http_answer.rs` - serving over HTTP: ranges, links, growing files
- `http_source.rs` - downloads by URL against local servers
- `link.rs` - the protocol: a caching phone, uploads, rights
- `link_support.rs` - a server and clients over a real connection
- `live_list.rs` - the live list of files: rights, filters, windows
- `main.rs` - module tree
- `mobile_network.rs` - long outages and a slow connection between a phone and the server
- `read_ahead.rs` - downloads that stay only so far ahead of the readers
- `recovery.rs` - each state a crash can leave, made by hand
- `stress.rs` - many tasks at once, with calls abandoned in the middle
- `support.rs` - temporary stores and a source that misbehaves on request
