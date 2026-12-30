# link

The files of a server over a `pv_link` connection. Everything but `remote.rs` and `server/` builds for
wasm. The connection, the users and their rights belong to the application.

- `server/` - answers the protocol from a store
- `mod.rs` - module tree and re-exports
- `remote.rs` - the server as a source, which makes the store of a phone a cache
- `upload.rs` - sends a file piece by piece and goes on after a broken connection
- `wire.rs` - requests, answers and the version of the protocol
