//! Fetches files by URL. The key of an origin is the URL itself.

use super::address::is_public;
use super::{ByteStream, Headers, Request, Source, SourceError, SourceInfo};
use async_trait::async_trait;
use futures_util::{Stream, StreamExt};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{
    ACCEPT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG, HeaderMap, HeaderName,
    HeaderValue, IF_RANGE, LAST_MODIFIED, RANGE,
};
use reqwest::{Client, Response, StatusCode, Url, redirect};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

const MAX_REDIRECTS: usize = 10;
const WEAK: &str = "W/";
const SIZE_VERSION: &str = "size ";

#[derive(Clone, Debug)]
pub struct HttpConfig {
    /// Allow addresses of this machine and its networks. Leave it off when users supply the URLs:
    /// otherwise they can reach services meant only for the inside.
    pub allow_private: bool,
    /// Largest file to accept, in bytes.
    pub max_size: Option<u64>,
    pub connect_timeout: Duration,
    /// Longest silence of the server in the middle of an answer.
    pub read_timeout: Duration,
    pub user_agent: Option<String>,
    /// Sent with every request; the headers of a file go before them.
    pub default_headers: Headers,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            allow_private: false,
            max_size: None,
            connect_timeout: Duration::from_secs(10),
            read_timeout: Duration::from_secs(30),
            user_agent: None,
            default_headers: Headers::default(),
        }
    }
}

pub struct HttpSource {
    client: Client,
    allow_private: bool,
    max_size: Option<u64>,
}

impl HttpSource {
    pub fn new(config: HttpConfig) -> Result<Self, SourceError> {
        let allow_private = config.allow_private;
        let follow = redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() > MAX_REDIRECTS {
                return attempt.error("too many redirects");
            }
            match check_url(attempt.url(), allow_private) {
                Ok(()) => attempt.follow(),
                Err(error) => attempt.error(error),
            }
        });
        let mut builder = Client::builder()
            .redirect(follow)
            // On a redirect it would replace the one of the application.
            .referer(false)
            .connect_timeout(config.connect_timeout)
            .read_timeout(config.read_timeout)
            .default_headers(header_map(&config.default_headers)?);
        #[cfg(feature = "tls-webpki-roots")]
        {
            builder = builder.tls_backend_preconfigured(tls_config());
        }
        if let Some(name) = config.user_agent {
            builder = builder.user_agent(name);
        }
        if !allow_private {
            // A proxy would resolve names itself, past the check.
            builder = builder.no_proxy().dns_resolver(PublicOnly);
        }
        let client = builder
            .build()
            .map_err(|e| SourceError::Permanent(describe(&e)))?;
        Ok(Self {
            client,
            allow_private,
            max_size: config.max_size,
        })
    }

    /// `headers` are those of this crate, so they win over the ones of the file.
    async fn get(&self, request: &Request, headers: HeaderMap) -> Result<Response, SourceError> {
        let url = Url::parse(&request.key)
            .map_err(|e| SourceError::Permanent(format!("bad URL: {e}")))?;
        check_url(&url, self.allow_private)?;
        let sent = self
            .client
            .get(url)
            .headers(header_map(&request.headers)?)
            .headers(headers)
            .header(ACCEPT_ENCODING, "identity")
            .send()
            .await;
        sent.map_err(|e| {
            let refused = e.is_redirect() || e.is_builder() || caused_by_private_address(&e);
            if refused {
                SourceError::Permanent(describe(&e))
            } else {
                SourceError::Transient(describe(&e))
            }
        })
    }

    fn check_size(&self, size: Option<u64>) -> Result<(), SourceError> {
        match (size, self.max_size) {
            (Some(size), Some(max)) if size > max => Err(too_large(max)),
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl Source for HttpSource {
    async fn probe(&self, request: &Request) -> Result<SourceInfo, SourceError> {
        // Many servers answer HEAD differently or not at all; one byte of GET is reliable.
        let response = self.get(request, range_header("bytes=0-0")?).await?;
        let status = response.status();
        let headers = response.headers();
        let (size, ranges) = match status {
            StatusCode::PARTIAL_CONTENT => (content_range(headers).and_then(|r| r.1), true),
            // An empty file has no first byte to give.
            StatusCode::RANGE_NOT_SATISFIABLE if unsatisfied_size(headers) == Some(0) => {
                (Some(0), true)
            }
            _ if status.is_success() => (number(headers, CONTENT_LENGTH), false),
            _ => return Err(bad_status(status)),
        };
        self.check_size(size)?;
        Ok(SourceInfo {
            size,
            mime: text(headers, CONTENT_TYPE),
            version: version(headers),
            ranges: ranges && size.is_some(),
        })
    }

    async fn open(
        &self,
        request: &Request,
        start: u64,
        end: Option<u64>,
        expected: Option<&str>,
    ) -> Result<ByteStream, SourceError> {
        let mut headers = HeaderMap::new();
        let mut validated = false;
        let is_part = start > 0 || end.is_some();
        if is_part {
            let last = end.map_or_else(String::new, |end| (end - 1).to_string());
            headers = range_header(&format!("bytes={start}-{last}"))?;
            let known = expected.filter(|version| is_validator(version));
            if let Some(Ok(known)) = known.map(str::parse) {
                headers.insert(IF_RANGE, known);
                validated = true;
            }
        }
        let response = self.get(request, headers).await?;
        let status = response.status();
        let is_expected = match status {
            // Anything but the asked range must not be written at its offset.
            StatusCode::PARTIAL_CONTENT if is_part => {
                content_range(response.headers()).is_some_and(|(first, _)| first == start)
            }
            _ if is_part
                && (status.is_success() || status == StatusCode::RANGE_NOT_SATISFIABLE) =>
            {
                false
            }
            StatusCode::OK => true,
            _ => return Err(bad_status(status)),
        };
        let headers = response.headers();
        // A server that has checked `If-Range` may leave the version out of its answer.
        let is_same = (validated && named_version(headers).is_none())
            || expected.is_none()
            || version(headers).as_deref() == expected;
        if !is_expected || !is_same {
            return Err(SourceError::Changed);
        }
        Ok(limited(response, start, self.max_size))
    }
}

/// TLS that trusts only the roots built into the binary. The usual one of reqwest asks the system,
/// which on Android works only after a call from Java.
#[cfg(feature = "tls-webpki-roots")]
fn tls_config() -> rustls::ClientConfig {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let roots = webpki_roots::TLS_SERVER_ROOTS.iter().cloned();
    rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(provider))
        .with_safe_default_protocol_versions()
        .expect("aws-lc-rs supports the default protocol versions of rustls")
        .with_root_certificates(roots.collect::<rustls::RootCertStore>())
        .with_no_client_auth()
}

/// The body from `start` on, cut off with an error once the file is over the limit.
fn limited(response: Response, start: u64, max_size: Option<u64>) -> ByteStream {
    let mut end = start;
    let body = response.bytes_stream();
    let checked = body.map(move |chunk| {
        let chunk = chunk.map_err(|e| SourceError::Transient(describe(&e)))?;
        end += chunk.len() as u64;
        match max_size {
            Some(max) if end > max => Err(too_large(max)),
            _ => Ok(chunk),
        }
    });
    let stream: std::pin::Pin<Box<dyn Stream<Item = _> + Send>> = Box::pin(checked);
    stream
}

fn too_large(max: u64) -> SourceError {
    SourceError::Permanent(format!("the file is over the limit of {max} bytes"))
}

fn bad_status(status: StatusCode) -> SourceError {
    let message = format!("the server answered {status}");
    let passing = status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT;
    if passing {
        SourceError::Transient(message)
    } else {
        SourceError::Permanent(message)
    }
}

fn range_header(value: &str) -> Result<HeaderMap, SourceError> {
    let value = value
        .parse()
        .map_err(|_| SourceError::Permanent(format!("bad range {value}")))?;
    Ok(HeaderMap::from_iter([(RANGE, value)]))
}

fn header_map(headers: &Headers) -> Result<HeaderMap, SourceError> {
    let mut map = HeaderMap::new();
    for (name, value) in headers.iter() {
        // The value may be a secret, and this text goes to the logs and the index.
        let bad = || SourceError::Permanent(format!("bad header {name:?}"));
        let parsed = HeaderName::from_bytes(name.as_bytes()).map_err(|_| bad())?;
        let mut value: HeaderValue = value.parse().map_err(|_| bad())?;
        value.set_sensitive(true);
        map.append(parsed, value);
    }
    // Which bytes to send and in what form only this source decides.
    for own in [RANGE, IF_RANGE, ACCEPT_ENCODING] {
        map.remove(own);
    }
    Ok(map)
}

fn text(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    headers.get(name)?.to_str().ok().map(str::to_owned)
}

fn number(headers: &HeaderMap, name: HeaderName) -> Option<u64> {
    headers.get(name)?.to_str().ok()?.trim().parse().ok()
}

/// First byte and total size from `Content-Range: bytes 0-99/1234`.
fn content_range(headers: &HeaderMap) -> Option<(u64, Option<u64>)> {
    let value = headers.get(CONTENT_RANGE)?.to_str().ok()?;
    let (range, size) = value.trim().strip_prefix("bytes ")?.split_once('/')?;
    let (start, _) = range.split_once('-')?;
    Some((start.trim().parse().ok()?, size.trim().parse().ok()))
}

/// Total size from `Content-Range: bytes */1234`.
fn unsatisfied_size(headers: &HeaderMap) -> Option<u64> {
    let value = headers.get(CONTENT_RANGE)?.to_str().ok()?;
    value.trim().strip_prefix("bytes */")?.trim().parse().ok()
}

/// What tells one content from another: the version the server names, or at least the size, so that
/// ranges of two different files are not put together.
fn version(headers: &HeaderMap) -> Option<String> {
    let size = || match content_range(headers) {
        Some((_, size)) => size,
        None => number(headers, CONTENT_LENGTH),
    };
    named_version(headers).or_else(|| size().map(|size| format!("{SIZE_VERSION}{size}")))
}

/// A strong ETag, the date, or a weak ETag, which does not promise equal bytes.
fn named_version(headers: &HeaderMap) -> Option<String> {
    let tag = text(headers, ETAG);
    let strong = tag.clone().filter(|tag| !tag.starts_with(WEAK));
    strong.or_else(|| text(headers, LAST_MODIFIED)).or(tag)
}

/// Whether the version can be sent in `If-Range`.
fn is_validator(version: &str) -> bool {
    !version.starts_with(WEAK) && !version.starts_with(SIZE_VERSION)
}

fn check_url(url: &Url, allow_private: bool) -> Result<(), SourceError> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err(SourceError::Permanent(format!(
            "scheme {} is not supported",
            url.scheme()
        )));
    }
    let host = url.host_str().unwrap_or_default();
    // A name is checked when it is resolved; an address never gets to the resolver.
    let address: Option<IpAddr> = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse()
        .ok();
    match address {
        Some(address) if !allow_private && !is_public(address) => {
            Err(SourceError::Permanent(PrivateAddress.to_string()))
        }
        _ => Ok(()),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the address is not on the public internet")]
struct PrivateAddress;

/// Resolves names and drops every address that is not public, at the moment of connecting: a
/// check made earlier could be fooled by a name that changes its address.
struct PublicOnly;

impl Resolve for PublicOnly {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let found = tokio::net::lookup_host((name.as_str(), 0)).await?;
            let public: Vec<SocketAddr> = found.filter(|a| is_public(a.ip())).collect();
            if public.is_empty() {
                return Err(PrivateAddress.into());
            }
            let addresses: Addrs = Box::new(public.into_iter());
            Ok(addresses)
        })
    }
}

fn causes(error: &reqwest::Error) -> impl Iterator<Item = &(dyn std::error::Error + 'static)> {
    std::iter::successors(std::error::Error::source(error), |e| e.source())
}

fn caused_by_private_address(error: &reqwest::Error) -> bool {
    causes(error).any(|cause| cause.is::<PrivateAddress>())
}

/// The error with its causes; reqwest itself prints only the outer one.
fn describe(error: &reqwest::Error) -> String {
    let mut text = error.to_string();
    for cause in causes(error) {
        text.push_str(": ");
        text.push_str(&cause.to_string());
    }
    text
}
