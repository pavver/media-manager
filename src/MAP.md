# src

The public surface of the crate. The plain types and the cleanup rules build everywhere, wasm included;
the rest needs the `store` feature.

- `cleanup/` - the rules of automatic deletion and the choice of what to delete
- `http/` - serves files over HTTP and signs temporary links
- `link/` - the files of a server over a `pv_link` connection
- `source/` - where files are fetched from
- `store/` - the engine: disk, index, readers, writers, downloads
- `error.rs` - the one error type of the store
- `lib.rs` - module tree and re-exports
- `ranges.rs` - byte ranges and the set of ranges on the disk
- `types.rs` - plain types that describe a file: id, category, state, origin, attributes
