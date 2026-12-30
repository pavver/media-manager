//! A server and its clients over a real connection.

use async_trait::async_trait;
use media_manager::http::LinkSigner;
use media_manager::link::{
    Access, Action, CreateLink, CreateUpload, DownloadFile, FetchFile, FileView, Files, GetFile,
    MediaServer, MediaService, MissingParts, NewContent, NewFile, PlayFile, RemoteFiles,
    RemoveFile, StatFile, WritePart,
};
use media_manager::source::{ByteStream, Request, Source, SourceError, SourceInfo};
use media_manager::{DownloadConfig, FileAttrs, Store};
use pv_link::auth::{AuthDecision, ClientAuth, ServerAuth};
use pv_link::client::{ConstantBackoff, Endpoint, EndpointId, EndpointKind, ServerProfile};
use pv_link::crypto::{Keypair, MemoryKeyStore, PublicKey};
use pv_link::{ClientConfig, CloseReason, ConnectionHandle, ServerConfig, TransportClient, accept};
use pv_protocol_core::server::{HubConfig, Server, ServerOptions, SubscriptionHub};
use pv_protocol_core::{CoreError, ProtocolClient, delegate_handlers, protocol};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinSet;

use crate::support::builder;

pub const SECRET: [u8; 32] = [7; 32];
pub const LONGEST_LINK: Duration = Duration::from_secs(60);

protocol! {
    pub App => AppRequest {
        name: "MEDIA-TEST",
        services: [Media(MediaService)],
    }
}

/// The name of the user, as the device says it.
pub type User = String;

/// Everybody has the files of their own; what is public everybody may see and read.
pub struct Owners;

impl Access<User> for Owners {
    fn allows(&self, user: &User, action: Action, file: &FileView) -> bool {
        let is_public = file.attrs.tags.iter().any(|tag| tag == "public");
        file.attrs.owner.as_ref() == Some(user)
            || is_public && matches!(action, Action::See | Action::Read)
    }

    fn admit(&self, user: &User, new: &mut NewFile) -> Result<(), CoreError> {
        if matches!(new.content, NewContent::Uploaded { size } if size > 1 << 30) {
            return Err(CoreError::AccessDenied);
        }
        new.attrs.owner = Some(user.clone());
        Ok(())
    }
}

struct Host {
    media: MediaServer<Owners>,
}

delegate_handlers!(Host, User, |host| &host.media,
    requests: [
        GetFile, FetchFile, RemoveFile, CreateLink, StatFile, CreateUpload, MissingParts, WritePart,
    ],
    streams: [PlayFile, DownloadFile],
);

/// Attributes of a public file.
pub fn attrs(name: &str) -> FileAttrs {
    FileAttrs {
        name: Some(name.into()),
        tags: vec!["public".into()],
        meta: serde_json::json!({ "chapters": [1, 2.5, null], "author": "Леся" }),
        ..Default::default()
    }
}

struct AnyName;

#[async_trait]
impl ServerAuth for AnyName {
    async fn on_hello(&self, _peer: &PublicKey, hello: &[u8]) -> AuthDecision {
        AuthDecision::Accepted {
            payload: hello.to_vec(),
        }
    }

    async fn on_credentials(&self, _peer: &PublicKey, _credentials: &[u8]) -> AuthDecision {
        AuthDecision::Rejected { reason: Vec::new() }
    }
}

struct Name(&'static str);

#[async_trait]
impl ClientAuth for Name {
    async fn hello(&self) -> Vec<u8> {
        self.0.into()
    }
    async fn credentials(&self) -> Option<Vec<u8>> {
        None
    }
    async fn on_accepted(&self, _payload: &[u8]) {}
    async fn on_rejected(&self, _reason: &[u8]) {}
}

pub struct TestServer {
    addr: SocketAddr,
    key: PublicKey,
    connections: Arc<Mutex<Vec<ConnectionHandle>>>,
    /// Its tasks, stopped on drop.
    _tasks: JoinSet<()>,
}

impl TestServer {
    pub async fn start(store: &Store) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let keypair = Keypair::generate().unwrap();
        let key = keypair.public;
        let config = Arc::new(ServerConfig::new("MEDIA-TEST", "1", keypair).unwrap());

        let media = MediaServer::new(store.clone(), Owners);
        let media = media.links(LinkSigner::new(&SECRET), LONGEST_LINK);
        let hub = SubscriptionHub::new(HubConfig::default());
        hub.register::<Files, _>(media.clone());
        let mut tasks = JoinSet::new();
        tasks.spawn(media.clone().publish(hub.clone()));
        let host = Arc::new(Host { media });
        let server = Server::<App, Host, User>::new(host, hub, ServerOptions::default());
        let server = Arc::new(server.unwrap());

        let connections = Arc::new(Mutex::new(Vec::new()));
        let accepted = Arc::clone(&connections);
        tasks.spawn(async move {
            let mut served = JoinSet::new();
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let (config, server) = (Arc::clone(&config), Arc::clone(&server));
                let accepted = Arc::clone(&accepted);
                served.spawn(async move {
                    let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
                    let Ok(conn) = accept(ws, config, Arc::new(AnyName)).await else {
                        return;
                    };
                    let user = String::from_utf8(conn.auth_payload.clone()).unwrap();
                    accepted.lock().unwrap().push(conn.handle.clone());
                    server.serve(conn, user).await;
                });
            }
        });
        Self {
            addr,
            key,
            connections,
            _tasks: tasks,
        }
    }

    /// Break every connection; the clients connect again by themselves.
    pub fn disconnect(&self) -> usize {
        let connections: Vec<_> = self.connections.lock().unwrap().drain(..).collect();
        for connection in &connections {
            connection.close(CloseReason::Shutdown);
        }
        connections.len()
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn connect(&self, user: &'static str) -> Arc<ProtocolClient<App>> {
        self.connect_by(self.addr, user, Duration::from_secs(5))
    }

    /// Connect to something at `addr` that passes the bytes on to the server.
    pub fn connect_by(
        &self,
        addr: SocketAddr,
        user: &'static str,
        request_timeout: Duration,
    ) -> Arc<ProtocolClient<App>> {
        let mut config = ClientConfig::new("MEDIA-TEST", "1").unwrap();
        config.backoff = Arc::new(ConstantBackoff::new(Duration::from_millis(20)));
        config.request_timeout = request_timeout;
        let keys = Arc::new(MemoryKeyStore::new());
        let transport = Arc::new(TransportClient::new(config, Arc::new(Name(user)), keys));
        let endpoint = Endpoint {
            id: EndpointId::new("local"),
            url: format!("ws://{addr}"),
            kind: EndpointKind::Remote,
            enabled: true,
        };
        let profile = ServerProfile {
            id: "server".into(),
            endpoints: vec![endpoint],
            server_key: Some(self.key),
            forced_endpoint: None,
        };
        transport.set_profile(profile).unwrap();
        Arc::new(ProtocolClient::new(transport))
    }
}

/// The server as a source that remembers from which byte it was asked.
pub struct Asked {
    server: RemoteFiles<App>,
    starts: Arc<Mutex<Vec<u64>>>,
}

#[async_trait]
impl Source for Asked {
    async fn probe(&self, request: &Request) -> Result<SourceInfo, SourceError> {
        self.server.probe(request).await
    }

    async fn open(
        &self,
        request: &Request,
        start: u64,
        end: Option<u64>,
        version: Option<&str>,
    ) -> Result<ByteStream, SourceError> {
        self.starts.lock().unwrap().push(start);
        self.server.open(request, start, end, version).await
    }
}

/// The store of a phone, with the server as its source.
pub async fn phone(dir: &Path, client: &Arc<ProtocolClient<App>>) -> Store {
    asking_phone(dir, client, &Arc::default()).await
}

/// The same, noting from which byte every download starts. The directory may be of an earlier run.
pub async fn asking_phone(
    dir: &Path,
    client: &Arc<ProtocolClient<App>>,
    starts: &Arc<Mutex<Vec<u64>>>,
) -> Store {
    std::fs::create_dir_all(dir).unwrap();
    let quick = DownloadConfig {
        first_pause: Duration::from_millis(5),
        ..Default::default()
    };
    let builder = builder(dir).await.downloads(quick);
    let server = Asked {
        server: RemoteFiles::new(Arc::clone(client)),
        starts: Arc::clone(starts),
    };
    let builder = builder.source("server", server);
    builder.build().await.unwrap()
}
