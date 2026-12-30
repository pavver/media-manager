//! Fetches a file by URL and plays it in the browser while it is still loading.
//!
//! cargo run --example audiobook --features sqlite,source-http,http -- <URL> [directory]

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, Response};
use axum::response::Html;
use axum::routing::get;
use media_manager::http::{Disposition, LinkSigner, serve_link};
use media_manager::source::{HttpConfig, HttpSource};
use media_manager::{Event, FileAttrs, FileId, Origin, Store, connect_sqlite};
use std::error::Error;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone)]
struct App {
    store: Store,
    links: LinkSigner,
    book: FileId,
}

async fn page(State(app): State<App>) -> Html<String> {
    let hour = Duration::from_secs(3600);
    let token = app.links.sign(app.book, Disposition::Inline, hour);
    Html(format!(
        "<!doctype html><title>Audiobook</title><audio controls src=\"/media/{token}\"></audio>"
    ))
}

async fn media(
    State(app): State<App>,
    Path(token): Path<String>,
    method: Method,
    headers: HeaderMap,
) -> Response<Body> {
    let answer = serve_link(&app.store, &app.links, &token, &method, &headers).await;
    answer.map(Body::new)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let url = args.next().ok_or("usage: audiobook <URL> [directory]")?;
    let dir = args
        .next()
        .map_or_else(|| PathBuf::from("audiobook-data"), PathBuf::from);
    std::fs::create_dir_all(&dir)?;

    // The person who starts the example gives the URL, so an address of the local network is fine.
    let http = HttpSource::new(HttpConfig {
        allow_private: true,
        ..Default::default()
    })?;
    let db = connect_sqlite(dir.join("index.db")).await?;
    let store = Store::builder(dir.join("store"), db)
        .source("http", http)
        .build()
        .await?;
    let mut events = store.events();
    let book = store
        .fetch(Origin::new("http", url), FileAttrs::default())
        .await?
        .id;
    tokio::spawn(async move {
        while let Ok(event) = events.recv().await {
            if let Event::Progress { loaded, size, .. } = event {
                println!("loaded {loaded} of {size:?}");
            } else {
                println!("{event:?}");
            }
        }
    });

    // Real applications keep the secret; with this one the links die with the process.
    let mut secret = [0; 32];
    secret[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    secret[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let app = App {
        store,
        links: LinkSigner::new(&secret),
        book,
    };
    let router = Router::new()
        .route("/", get(page))
        .route("/media/{token}", get(media))
        .with_state(app);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    println!("open http://{}", listener.local_addr()?);
    axum::serve(listener, router).await?;
    Ok(())
}
