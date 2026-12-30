//! The HTTP source against real servers on this machine.

use crate::support::*;
use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use futures_util::StreamExt;
use media_manager::source::{Headers, HttpConfig, HttpSource, Request, Source, SourceError};
use media_manager::{Category, FileAttrs, FileState, Origin};
use tempfile::TempDir;

const SIZE: usize = 2 * MB;

/// A server that knows ranges, one that ignores them, and one that sends no size.
async fn serve() -> String {
    let app = Router::new()
        .route(
            "/ranged",
            get(
                |request: axum::extract::Request| async move { ranged(request.headers(), "\"a\"") },
            ),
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
            get(|request: axum::extract::Request| async move {
                let mut response = ranged(request.headers(), "\"a\"");
                response.headers_mut().remove(header::ETAG);
                response
            }),
        )
        .route("/weak", get(|| async { weak(None) }))
        .route("/dated", get(|| async { weak(Some(DATE)) }))
        .route(
            "/empty-ranged",
            get(|| async {
                let place = [(header::CONTENT_RANGE, "bytes */0")];
                (StatusCode::RANGE_NOT_SATISFIABLE, place)
            }),
        )
        .route(
            "/broken-ranged",
            get(|| async { StatusCode::RANGE_NOT_SATISFIABLE }),
        )
        .route(
            "/too-often",
            get(|| async { StatusCode::TOO_MANY_REQUESTS }),
        )
        .route("/too-slow", get(|| async { StatusCode::REQUEST_TIMEOUT }))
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

const DATE: &str = "Wed, 30 Dec 2026 10:00:00 GMT";

/// An answer whose tag does not promise equal bytes.
fn weak(date: Option<&'static str>) -> Response {
    let mut response = ([(header::ETAG, "W/\"a\"")], "x").into_response();
    if let Some(date) = date.map(HeaderValue::from_static) {
        response.headers_mut().insert(header::LAST_MODIFIED, date);
    }
    response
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
    let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap_or(SIZE - 1));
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

fn plain(url: impl Into<String>) -> Request {
    Request::new(url, Headers::default())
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
        ("empty-ranged", 0, Category::Other),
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
    let open = async |path: &str, version| {
        source
            .open(&plain(format!("{base}/{path}")), 100, Some(200), version)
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
        .probe(&plain(format!("{base}/nameless")))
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
    let probe = async |url: String| source.probe(&plain(url)).await.unwrap_err();
    let permanent = |e: SourceError| matches!(e, SourceError::Permanent(_));
    assert!(permanent(probe(format!("{base}/gone")).await));
    assert!(permanent(probe(format!("{base}/loop")).await));
    assert!(permanent(probe(format!("{base}/to-file")).await));
    assert!(permanent(probe("file:///etc/passwd".into()).await));
    assert!(permanent(probe("not a url".into()).await));
    assert!(permanent(probe(format!("{base}/broken-ranged")).await));
    for passing in ["busy", "too-often", "too-slow"] {
        assert!(!permanent(probe(format!("{base}/{passing}")).await));
    }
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
        let error = source.probe(&plain(&url)).await.unwrap_err();
        let refused =
            matches!(&error, SourceError::Permanent(why) if why.contains("public internet"));
        assert!(refused, "{url}: {error}");
    }
}

#[tokio::test]
async fn a_probe_tells_the_size_and_the_strongest_version() {
    let base = serve().await;
    let source = local();
    for (path, size, version, ranges) in [
        ("ranged", Some(SIZE as u64), Some("\"a\""), true),
        ("plain", Some(SIZE as u64), Some("size 2097152"), false),
        ("unsized", None, None, false),
        ("weak", Some(1), Some("W/\"a\""), false),
        ("dated", Some(1), Some(DATE), false),
        ("empty-ranged", Some(0), None, true),
    ] {
        let info = source
            .probe(&plain(format!("{base}/{path}")))
            .await
            .unwrap();
        assert_eq!((info.size, info.ranges), (size, ranges), "{path}");
        if version.is_some() || size.is_none() {
            assert_eq!(info.version.as_deref(), version, "{path}");
        }
    }
}

#[tokio::test]
async fn the_rest_of_a_file_can_be_asked_without_its_end() {
    let base = serve().await;
    let source = local();
    let url = format!("{base}/ranged");
    let url = plain(url);
    let rest = source.open(&url, 2_000_000, None, Some("\"a\""));
    let rest: Vec<_> = rest.await.unwrap().collect().await;
    let rest: Vec<u8> = rest.into_iter().flat_map(Result::unwrap).collect();
    assert!(rest == content(SIZE)[2_000_000..]);
    for refusing in ["plain", "empty-ranged"] {
        let url = format!("{base}/{refusing}");
        let url = plain(url);
        let refused = source.open(&url, 100, None, None);
        assert_eq!(refused.await.map(drop), Err(SourceError::Changed));
    }
}

#[tokio::test]
async fn a_file_of_exactly_the_largest_size_is_taken() {
    let base = serve().await;
    let with_most = |max_size| {
        let config = HttpConfig {
            allow_private: true,
            max_size: Some(max_size),
            ..Default::default()
        };
        HttpSource::new(config).unwrap()
    };
    let exact = with_most(SIZE as u64);
    for path in ["ranged", "plain", "unsized"] {
        let url = format!("{base}/{path}");
        let version = exact.probe(&plain(&url)).await.unwrap().version;
        let body = exact
            .open(&plain(url), 0, None, version.as_deref())
            .await
            .unwrap();
        assert!(body.collect::<Vec<_>>().await.iter().all(Result::is_ok));
    }
    let less = with_most(SIZE as u64 - 1);
    // Known at once, before a byte is taken.
    let refused = less.probe(&plain(format!("{base}/plain"))).await;
    assert!(matches!(refused, Err(SourceError::Permanent(_))));
}

const HEADERS: [(&str, &str); 4] = [
    ("Referer", "https://books.example/1"),
    ("Cookie", "session=1"),
    ("Authorization", "Bearer 1"),
    // Only the source may say which bytes it wants.
    ("Range", "bytes=5-6"),
];

/// Answers with the headers it got, one on a line, and sends `/away` to `elsewhere`.
async fn mirror(elsewhere: String) -> String {
    let app = Router::new()
        .route(
            "/",
            get(|headers: HeaderMap| async move {
                let line = |(name, value): (&header::HeaderName, &HeaderValue)| {
                    format!("{name}: {}\n", value.to_str().unwrap())
                };
                headers.iter().map(line).collect::<String>()
            }),
        )
        .route(
            "/away",
            get(|| async move { Redirect::temporary(&elsewhere) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}/")
}

#[tokio::test]
async fn headers_reach_the_server_but_secrets_do_not_follow_a_redirect_to_another() {
    let elsewhere = mirror(String::new()).await;
    let base = mirror(elsewhere).await;
    let config = HttpConfig {
        allow_private: true,
        user_agent: Some("books/1".into()),
        default_headers: [("X-App", "books"), ("Referer", "https://books.example/")].into(),
        ..Default::default()
    };
    let source = HttpSource::new(config).unwrap();
    let seen = async |url: String| {
        let request = Request::new(url, HEADERS.into());
        let body = source.open(&request, 0, None, None).await.unwrap();
        let body: Vec<_> = body.map(|chunk| chunk.unwrap().to_vec()).collect().await;
        String::from_utf8(body.concat()).unwrap()
    };
    let here = seen(base.clone()).await;
    for line in [
        "referer: https://books.example/1\n",
        "cookie: session=1\n",
        "authorization: Bearer 1\n",
        "user-agent: books/1\n",
        "x-app: books\n",
        "accept-encoding: identity\n",
    ] {
        assert!(here.contains(line), "{line} is not in {here}");
    }
    assert!(!here.contains("range:"), "{here}");
    let there = seen(format!("{base}away")).await;
    assert!(there.contains("x-app: books\n"), "{there}");
    assert!(
        there.contains("referer: https://books.example/1\n"),
        "{there}"
    );
    assert!(
        !there.contains("cookie") && !there.contains("authorization"),
        "{there}"
    );
}

#[tokio::test]
async fn a_bad_header_is_refused_without_telling_its_value() {
    let source = local();
    let request = Request::new("http://127.0.0.1:1/", [("Cookie", "secret\n")].into());
    let error = source.probe(&request).await.unwrap_err();
    assert!(matches!(&error, SourceError::Permanent(why) if why.contains("Cookie")));
    assert!(!format!("{error:?} {request:?}").contains("secret"));
}
