//! The HTTP source against real servers on this machine.

use crate::support::*;
use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use media_manager::source::{HttpConfig, HttpSource, Source, SourceError};
use media_manager::{ByteRange, Category, FileAttrs, FileState, Origin};
use tempfile::TempDir;

const SIZE: usize = 2 * MB;

/// A server that knows ranges, one that ignores them, and one that sends no size.
async fn serve() -> String {
    let app = Router::new()
        .route(
            "/ranged",
            get(|request: Request| async move { ranged(request.headers(), "\"a\"") }),
        )
        .route(
            "/plain",
            get(|| async { ([(header::CONTENT_TYPE, "video/mp4")], content(SIZE)) }),
        )
        .route(
            "/unsized",
            get(|| async {
                let pieces = content(SIZE)
                    .chunks(100_000)
                    .map(|c| Ok::<_, std::io::Error>(c.to_vec()))
                    .collect::<Vec<_>>();
                Body::from_stream(futures_util::stream::iter(pieces))
            }),
        )
        .route(
            "/nameless",
            get(|request: Request| async move {
                let mut response = ranged(request.headers(), "\"a\"");
                response.headers_mut().remove(header::ETAG);
                response
            }),
        )
        .route("/empty", get(|| async { "" }))
        .route("/gone", get(|| async { StatusCode::NOT_FOUND }))
        .route("/busy", get(|| async { StatusCode::SERVICE_UNAVAILABLE }))
        .route(
            "/redirect",
            get(|| async { Redirect::temporary("/ranged") }),
        )
        .route(
            "/to-file",
            get(|| async { Redirect::temporary("file:///etc/passwd") }),
        )
        .route("/loop", get(|| async { Redirect::temporary("/loop") }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

fn ranged(headers: &HeaderMap, tag: &str) -> Response {
    let bytes = content(SIZE);
    let wanted = headers.get(header::IF_RANGE).is_none_or(|v| v == tag);
    let range = headers.get(header::RANGE).filter(|_| wanted);
    let Some(range) = range else {
        return ([(header::ETAG, tag)], bytes).into_response();
    };
    let (start, end) = range.to_str().unwrap()["bytes=".len()..]
        .split_once('-')
        .unwrap();
    let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
    let place = format!("bytes {start}-{end}/{SIZE}");
    let headers = [
        (header::ETAG, tag),
        (header::CONTENT_TYPE, "audio/mpeg"),
        (header::CONTENT_RANGE, place.as_str()),
    ];
    (
        StatusCode::PARTIAL_CONTENT,
        headers,
        bytes[start..=end].to_vec(),
    )
        .into_response()
}

fn local() -> HttpSource {
    let config = HttpConfig {
        allow_private: true,
        ..Default::default()
    };
    HttpSource::new(config).unwrap()
}

#[tokio::test]
async fn files_of_every_kind_of_server_arrive_whole() {
    let base = serve().await;
    let dir = TempDir::new().unwrap();
    let builder = builder(dir.path()).await.source("http", local());
    let store = builder.build().await.unwrap();
    for (path, size, category) in [
        ("ranged", SIZE, Category::Audio),
        ("redirect", SIZE, Category::Audio),
        ("plain", SIZE, Category::Video),
        ("unsized", SIZE, Category::Other),
        ("empty", 0, Category::Document),
    ] {
        let origin = Origin::new("http", format!("{base}/{path}"));
        let info = store.fetch(origin, FileAttrs::default()).await.unwrap();
        let got = read_all(store.read(info.id, ..).await.unwrap())
            .await
            .unwrap();
        assert!(got == content(size), "{path}");
        let info = wait_until(&store, info.id, |i| i.state == FileState::Complete).await;
        assert_eq!(info.attrs.category, category, "{path}");
    }
}

#[tokio::test]
async fn an_answer_that_is_not_the_asked_range_is_refused() {
    let base = serve().await;
    let source = local();
    let range = Some(ByteRange::new(100, 200));
    let open = async |path: &str, version| {
        source
            .open(&format!("{base}/{path}"), range, version)
            .await
            .map(drop)
    };
    open("ranged", Some("\"a\"")).await.unwrap();
    assert_eq!(
        open("ranged", Some("\"b\"")).await,
        Err(SourceError::Changed)
    );
    assert_eq!(open("plain", None).await, Err(SourceError::Changed));
    // Without a named version, another size still gives the change away.
    let version = source
        .probe(&format!("{base}/nameless"))
        .await
        .unwrap()
        .version;
    open("nameless", version.as_deref()).await.unwrap();
    assert_eq!(
        open("nameless", Some("size 5")).await,
        Err(SourceError::Changed)
    );
    // The server has checked the version and does not repeat it.
    open("nameless", Some("\"a\"")).await.unwrap();
}

#[tokio::test]
async fn failures_are_told_apart() {
    let base = serve().await;
    let source = local();
    let probe = async |url: String| source.probe(&url).await.unwrap_err();
    let permanent = |e: SourceError| matches!(e, SourceError::Permanent(_));
    assert!(permanent(probe(format!("{base}/gone")).await));
    assert!(permanent(probe(format!("{base}/loop")).await));
    assert!(permanent(probe(format!("{base}/to-file")).await));
    assert!(permanent(probe("file:///etc/passwd".into()).await));
    assert!(permanent(probe("not a url".into()).await));
    assert!(!permanent(probe(format!("{base}/busy")).await));
    assert!(!permanent(probe("http://127.0.0.1:1/".into()).await));
}

#[tokio::test]
async fn too_large_files_are_refused_even_without_a_declared_size() {
    let base = serve().await;
    let config = HttpConfig {
        allow_private: true,
        max_size: Some(MB as u64),
        ..Default::default()
    };
    let dir = TempDir::new().unwrap();
    let builder = builder(dir.path()).await;
    let builder = builder.source("http", HttpSource::new(config).unwrap());
    let store = builder.build().await.unwrap();
    for path in ["ranged", "plain", "unsized"] {
        let origin = Origin::new("http", format!("{base}/{path}"));
        let info = store.fetch(origin, FileAttrs::default()).await.unwrap();
        let info = wait_until(&store, info.id, |i| i.state == FileState::Failed).await;
        assert!(
            info.last_error.unwrap().contains("over the limit"),
            "{path}"
        );
        assert!(info.loaded <= MB as u64);
    }
}

#[tokio::test]
async fn private_addresses_are_refused_by_number_and_by_name() {
    let base = serve().await;
    let port = base.rsplit(':').next().unwrap().to_owned();
    let source = HttpSource::new(HttpConfig::default()).unwrap();
    for url in [
        format!("{base}/ranged"),
        format!("http://localhost:{port}/ranged"),
        format!("http://[::ffff:127.0.0.1]:{port}/ranged"),
        format!("http://2130706433:{port}/ranged"),
        format!("http://0x7f.1:{port}/ranged"),
    ] {
        let error = source.probe(&url).await.unwrap_err();
        let refused =
            matches!(&error, SourceError::Permanent(why) if why.contains("public internet"));
        assert!(refused, "{url}: {error}");
    }
}
