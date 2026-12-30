# media-manager

An embeddable file store for Rust.
It keeps files of any type, fetches them from sources and serves them before the download is over.
It is not an application: users, rights and the HTTP server belong to the application that embeds it.

The reasons behind its behavior are in [docs/design.md](docs/design.md), the map of the code starts at [MAP.md](MAP.md).

## What it does

- **Reading while loading.** A seek forward moves the download to that place at once.
- **One download per file**, whatever the number of readers, with resuming, retries and a limit of downloads at once.
- **Saving mobile traffic**: load only a window ahead of the reader.
- **Your own sources** through the `Source` trait; the one for URLs keeps the internal network closed.
- **Uploads, generated files and live recordings**, which can be watched while they go on.
- **Flexible cleanup**: filters, limits, ages, order of deletion, criteria of the application.
- **Protected files**: a `locked` file cannot be deleted at all, a `sole_copy` only by rules that say so.
- **Operations by a filter**: lock, mark as listened to, delete, count the space taken.
- **Crash safety**: interrupted downloads, recordings and deletions are mended when the store is opened.
- **A protocol over `pv_link`**: the phone caches files of the server, uploads resume, the list of files is live.
- **HTTP Range** and temporary signed links for browsers.

## Features

| Feature | What it turns on |
|---|---|
| (none) | types and cleanup rules; builds for wasm |
| `sqlite`, `postgres`, `mysql` | the store with its index in that database |
| `source-http` | downloads by URL |
| `tls-webpki-roots` | built-in root certificates for `https://` and `wss://`; Android needs it |
| `http` | answers with Range, and temporary links |
| `link-client` | calls of the protocol and uploads, builds for wasm; with a store also the source "our server" |
| `link-server` | answers to these calls from a store |

Usual sets:

- server: `sqlite` or `postgres`, `source-http`, `link-server`;
- phone: `sqlite`, `link-client`, on Android also `tls-webpki-roots`;
- browser: `link-client`.

## Example

```rust
let db = connect_sqlite("data/index.db").await?;
let store = Store::builder("data/store", db)
    .source("http", HttpSource::new(HttpConfig::default())?)
    .cleanup(policy)
    .auto_resume(true)
    .build()
    .await?;

let book = store.fetch(Origin::new("http", url), FileAttrs::default()).await?;
let mut reader = store.read(book.id, 1_000_000..).await?;
while let Some(bytes) = reader.next().await? {
    // the bytes come as they are loaded
}
store.set_consumed(book.id, true).await?;
```

The rule "at most 10 GB of audio, the least recently used goes first":

```rust
Rule {
    name: "audio".into(),
    select: Filter::Category(Category::Audio),
    copies: Copies::Replaceable,
    trigger: Trigger::TotalBytes(10 << 30),
    order: vec![OrderBy::LeastRecentlyUsed],
    guard: Guard::default(),
}
```

Playing in a browser during the download:

```sh
cargo run --example audiobook --features sqlite,source-http,http -- <URL>
```

## Protocol

The application includes `MediaService` in its own `protocol!` and mixes `wire_version()` into the version of its protocol.

The server decides who may do what through the `Access` trait:

```rust
let media = MediaServer::new(store, MyAccess).links(signer, Duration::from_secs(3600));
hub.register::<Files, _>(media.clone());
tokio::spawn(media.clone().publish(hub.clone()));

delegate_handlers!(Host, User, |host| &host.media,
    requests: [
        GetFile, FetchFile, RemoveFile, CreateLink, StatFile, CreateUpload, MissingParts, WritePart,
    ],
    streams: [PlayFile, DownloadFile],
);
```

The phone registers the server as a source of its own store and gets a cache:

```rust
let phone = Store::builder(dir, db).source("server", RemoteFiles::new(client.clone())).build().await?;
let (origin, attrs) = view.for_cache("server");
let book = phone.fetch(origin, attrs).await?;
```

An upload; another call sends only what is missing:

```rust
let file = client.call(CreateUpload { attrs, size }).await?;
upload_file(&client, file.id, path).await?;
```

Without a connection downloads and uploads wait.
For quick seeks on a mobile network set `queue_capacity = 16` in the `ServerConfig` of `pv_link`; the measurements are in the design.

## Conditions of use

- A store takes one directory and one database (on a shared PostgreSQL server, a schema of its own).
- Call `Store::build` inside tokio.
- Call `Store::close` before the program ends, to save the last loaded bytes.

## Checks

```sh
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo check --target wasm32-unknown-unknown
```

The tests of PostgreSQL and MySQL run when `TEST_POSTGRES_URL` and `TEST_MYSQL_URL` name empty databases.
Without them these tests check nothing.
