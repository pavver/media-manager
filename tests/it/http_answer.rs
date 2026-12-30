//! Serving over HTTP, through a real server and client.

use crate::support::*;
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, Response};
use axum::routing::any;
use media_manager::http::{Disposition, FileBody, LinkSigner, serve_link};
use media_manager::{CopyKind, FileAttrs, FileId, FileState, Origin, Store};
use reqwest::{Client, StatusCode};
use std::time::Duration;
use tempfile::TempDir;

#[derive(Clone)]
struct App {
    store: Store,
    links: LinkSigner,
}

async fn media(
    State(app): State<App>,
    Path(token): Path<String>,
    method: Method,
    headers: HeaderMap,
) -> Response<Body> {
    let answer: Response<FileBody> =
        serve_link(&app.store, &app.links, &token, &method, &headers).await;
    answer.map(Body::new)
}

struct Server {
    base: String,
    links: LinkSigner,
    client: Client,
}

impl Server {
    async fn start(store: &Store) -> Self {
        let links = LinkSigner::new(&[7; 32]);
        let app = App {
            store: store.clone(),
            links: links.clone(),
        };
        let app = Router::new().route("/{token}", any(media)).with_state(app);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            base,
            links,
            client: Client::new(),
        }
    }

    fn url(&self, id: FileId) -> String {
        let hour = Duration::from_secs(3600);
        format!(
            "{}/{}",
            self.base,
            self.links.sign(id, Disposition::Inline, hour)
        )
    }

    async fn get(&self, id: FileId, headers: &[(&'static str, &str)]) -> reqwest::Response {
        let mut request = self.client.get(self.url(id));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        request.send().await.unwrap()
    }
}

fn header<'a>(response: &'a reqwest::Response, name: &str) -> &'a str {
    response
        .headers()
        .get(name)
        .map_or("", |v| v.to_str().unwrap())
}

fn attrs(mime: &str) -> FileAttrs {
    FileAttrs {
        mime: Some(mime.into()),
        name: Some("Розділ 1.mp3".into()),
        ..Default::default()
    }
}

#[tokio::test]
async fn whole_files_and_ranges_are_served() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let bytes = content(MB);
    let info = put(&store, attrs("audio/mpeg"), CopyKind::Sole, &bytes).await;
    let server = Server::start(&store).await;

    let whole = server.get(info.id, &[]).await;
    assert_eq!(whole.status(), StatusCode::OK);
    assert_eq!(header(&whole, "accept-ranges"), "bytes");
    assert_eq!(header(&whole, "content-type"), "audio/mpeg");
    assert_eq!(header(&whole, "content-length"), MB.to_string());
    let name = "inline; filename*=UTF-8''%D0%A0%D0%BE%D0%B7%D0%B4%D1%96%D0%BB%201.mp3";
    assert_eq!(header(&whole, "content-disposition"), name);
    let tag = header(&whole, "etag").to_owned();
    assert!(whole.bytes().await.unwrap() == bytes);

    let part = server.get(info.id, &[("range", "bytes=1000-200999")]).await;
    assert_eq!(part.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        header(&part, "content-range"),
        format!("bytes 1000-200999/{MB}")
    );
    assert_eq!(header(&part, "content-length"), "200000");
    assert!(part.bytes().await.unwrap() == bytes[1000..201_000]);
    let tail = server.get(info.id, &[("range", "bytes=-10")]).await;
    assert!(tail.bytes().await.unwrap() == bytes[MB - 10..]);

    let past = server.get(info.id, &[("range", "bytes=1048576-")]).await;
    assert_eq!(past.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(header(&past, "content-range"), format!("bytes */{MB}"));

    let range = ("range", "bytes=0-9");
    let same = server.get(info.id, &[range, ("if-range", &tag)]).await;
    assert_eq!(same.status(), StatusCode::PARTIAL_CONTENT);
    let other = server.get(info.id, &[range, ("if-range", "\"old\"")]).await;
    assert_eq!(other.status(), StatusCode::OK);
    let known = server.get(info.id, &[("if-none-match", &tag)]).await;
    assert_eq!(known.status(), StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn head_and_wrong_methods_get_no_body() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let info = put(&store, attrs("audio/mpeg"), CopyKind::Sole, &[1; 500]).await;
    let server = Server::start(&store).await;
    let head = server
        .client
        .head(server.url(info.id))
        .send()
        .await
        .unwrap();
    assert_eq!(
        (head.status(), header(&head, "content-length")),
        (StatusCode::OK, "500")
    );
    assert!(head.bytes().await.unwrap().is_empty());
    let post = server
        .client
        .post(server.url(info.id))
        .send()
        .await
        .unwrap();
    assert_eq!(post.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(header(&post, "allow"), "GET, HEAD");
}

#[tokio::test]
async fn bad_links_and_deleted_files_are_refused() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let info = put(&store, attrs("audio/mpeg"), CopyKind::Sole, b"x").await;
    let server = Server::start(&store).await;
    let status = async |token: &str| {
        let url = format!("{}/{token}", server.base);
        server.client.get(url).send().await.unwrap().status()
    };
    let expired = server
        .links
        .sign(info.id, Disposition::Inline, Duration::ZERO);
    assert_eq!(status(&expired).await, StatusCode::GONE);
    assert_eq!(status(&info.id.to_string()).await, StatusCode::NOT_FOUND);
    store.remove(info.id).await.unwrap();
    assert_eq!(
        server.get(info.id, &[]).await.status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn pages_and_pictures_with_scripts_are_never_shown_inline() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = Server::start(&store).await;
    for (mime, shown) in [
        ("image/png", "inline"),
        ("application/pdf", "inline"),
        ("image/svg+xml", "attachment"),
        ("text/html; charset=utf-8", "attachment"),
        ("application/xhtml+xml", "attachment"),
    ] {
        let info = put(&store, attrs(mime), CopyKind::Sole, b"x").await;
        let answer = server.get(info.id, &[]).await;
        assert!(
            header(&answer, "content-disposition").starts_with(shown),
            "{mime}"
        );
        assert_eq!(header(&answer, "x-content-type-options"), "nosniff");
    }
}

#[tokio::test]
async fn a_player_can_seek_in_a_file_that_is_still_loading() {
    let dir = TempDir::new().unwrap();
    let bytes = content(20 * MB);
    let source = Fake::new(bytes.clone());
    source.allow(2 * MB);
    let store = open_with(&dir, &source).await;
    let server = Server::start(&store).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    let mut start = server.get(info.id, &[("range", "bytes=0-")]).await;
    assert_eq!(header(&start, "content-type"), "audio/mpeg");
    assert_eq!(
        header(&start, "content-range"),
        format!("bytes 0-{}/{}", 20 * MB - 1, 20 * MB)
    );
    assert!(bytes.starts_with(&start.chunk().await.unwrap().unwrap()));
    drop(start);
    let at = 15 * MB;
    let seek = server
        .get(
            info.id,
            &[("range", &format!("bytes={at}-{}", at + 99_999))],
        )
        .await;
    assert_eq!(seek.status(), StatusCode::PARTIAL_CONTENT);
    let got = tokio::time::timeout(Duration::from_secs(5), seek.bytes()).await;
    assert!(got.unwrap().unwrap() == bytes[at..at + 100_000]);
}

#[tokio::test]
async fn a_recording_is_followed_and_can_be_seeked() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = Server::start(&store).await;
    let bytes = content(300_000);
    let mut writer = store
        .record(attrs("video/mp4"), CopyKind::Sole)
        .await
        .unwrap();
    let id = writer.id();
    writer.write(&bytes[..100_000]).await.unwrap();
    let live = server.get(id, &[("range", "bytes=0-")]).await;
    assert_eq!(
        (live.status(), header(&live, "content-length")),
        (StatusCode::OK, "")
    );
    let middle = server.get(id, &[("range", "bytes=40000-")]).await;
    assert_eq!(middle.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(header(&middle, "content-range"), "bytes 40000-99999/*");
    assert!(middle.bytes().await.unwrap() == bytes[40_000..100_000]);
    let bounded = server.get(id, &[("range", "bytes=40000-49999")]).await;
    assert_eq!(header(&bounded, "content-range"), "bytes 40000-49999/*");
    assert!(bounded.bytes().await.unwrap() == bytes[40_000..50_000]);
    let beyond = server.get(id, &[("range", "bytes=40000-999999")]).await;
    assert_eq!(header(&beyond, "content-range"), "bytes 40000-99999/*");
    // At the live edge the answer comes with the next bytes.
    let edge = server.get(id, &[("range", "bytes=100000-")]);
    let (edge, ()) = tokio::join!(edge, async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        writer.write(&bytes[100_000..]).await.unwrap();
    });
    assert!(edge.bytes().await.unwrap() == bytes[100_000..]);
    writer.finish().await.unwrap();
    assert!(live.bytes().await.unwrap() == bytes);
}

#[tokio::test]
async fn a_failed_download_is_a_bad_gateway() {
    let dir = TempDir::new().unwrap();
    let refuse = || Fault::Refuse(media_manager::source::SourceError::Permanent("no".into()));
    let source = Fake::new(content(MB)).fault(refuse()).fault(refuse());
    let store = open_with(&dir, &source.describe(|info| info.size = None)).await;
    let server = Server::start(&store).await;
    let info = store.fetch(origin(), FileAttrs::default()).await.unwrap();
    assert_eq!(
        server.get(info.id, &[]).await.status(),
        StatusCode::BAD_GATEWAY
    );
}

#[tokio::test]
async fn a_list_of_types_is_not_passed_on() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let server = Server::start(&store).await;
    for mime in [
        "image/png, text/html",
        "image/png;a=b, text/html",
        "image",
        "image/p ng",
    ] {
        let info = put(&store, attrs(mime), CopyKind::Sole, b"x").await;
        let answer = server.get(info.id, &[]).await;
        assert_eq!(
            header(&answer, "content-type"),
            "application/octet-stream",
            "{mime}"
        );
        assert!(header(&answer, "content-disposition").starts_with("attachment"));
    }
}

#[tokio::test]
async fn bytes_that_cannot_come_are_refused_before_the_answer_begins() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("external");
    std::fs::write(&path, b"external").unwrap();
    let store = open(&dir).await;
    let gone = store
        .import(&path, attrs("audio/mpeg"), CopyKind::Sole)
        .await
        .unwrap();
    let upload = store
        .create(attrs("audio/mpeg"), CopyKind::Sole, Some(100))
        .await;
    let mut upload = upload.unwrap();
    upload.write(&[1; 50]).await.unwrap();
    let id = upload.id();
    drop(upload);
    store.close().await;
    std::fs::remove_file(&path).unwrap();
    let store = open(&dir).await;
    let server = Server::start(&store).await;
    assert_eq!(
        server.get(gone.id, &[]).await.status(),
        StatusCode::NOT_FOUND
    );
    let there = server.get(id, &[("range", "bytes=10-49")]).await;
    assert_eq!(there.bytes().await.unwrap(), [1; 40][..]);
    let missing = server.get(id, &[("range", "bytes=60-")]).await;
    assert_eq!(missing.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn an_empty_file_is_served_even_when_a_range_is_asked() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir).await;
    let empty = put(&store, attrs("audio/mpeg"), CopyKind::Sole, b"").await;
    let server = Server::start(&store).await;
    let answer = server.get(empty.id, &[("range", "bytes=0-")]).await;
    assert_eq!(answer.status(), StatusCode::OK);
    assert_eq!(header(&answer, "content-length"), "0");
}

#[tokio::test]
async fn a_tag_names_the_bytes_and_is_left_out_when_they_may_change() {
    let dir = TempDir::new().unwrap();
    let source = Fake::new(content(1000));
    let store = open_with(&dir, &source).await;
    let server = Server::start(&store).await;
    let tag = async |id| header(&server.get(id, &[]).await, "etag").to_owned();

    let fetch = async |key| {
        let origin = Origin::new("fake", key);
        let id = store.fetch(origin, attrs("audio/mpeg")).await.unwrap().id;
        wait_until(&store, id, |i| i.state == FileState::Complete).await;
        id
    };
    let first = tag(fetch("1").await).await;
    let written = put(&store, attrs("audio/mpeg"), CopyKind::Sole, b"x").await;
    let written = tag(written.id).await;
    assert!(!first.is_empty() && !written.is_empty() && first != written);

    let outside = dir.path().join("outside");
    std::fs::write(&outside, b"x").unwrap();
    let copy = CopyKind::Sole;
    let outside = store.import(&outside, attrs("audio/mpeg"), copy).await;
    assert_eq!(tag(outside.unwrap().id).await, "");
    let mut writer = store
        .create(attrs("audio/mpeg"), copy, Some(2))
        .await
        .unwrap();
    writer.write(b"x").await.unwrap();
    assert_eq!(tag(writer.id()).await, "");
}
