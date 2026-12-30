# source

The `Source` trait and the sources that come with the crate. Retries and storage are not here:
the engine does them (`store/download.rs`).

- `address.rs` - tells public internet addresses from local ones
- `http.rs` - downloads by URL, with limits and protection of the inner network
- `mod.rs` - the `Source` trait, its answers and errors
