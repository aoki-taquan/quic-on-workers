//! Sans-IO QUIC + HTTP/3 server for a single UDP flow.
//!
//! The host (a Worker `connect()` handler, or a plain UDP socket in tests)
//! feeds datagrams and timer expirations in, and drains datagrams, timer
//! deadlines and HTTP requests out. Nothing in here touches I/O or JS.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use futures::channel::mpsc;
use futures::executor::{LocalPool, LocalSpawner};
use futures::task::LocalSpawnExt;
use futures::StreamExt;
use h3::error::Code;
use http::{HeaderName, HeaderValue, Response, StatusCode};
use quinn_proto::crypto::rustls::QuicServerConfig;
use quinn_proto::{
    ConnectionHandle, ConnectionId, ConnectionIdGenerator, DatagramEvent, Endpoint, EndpointConfig,
    Event, IdleTimeout, MtuDiscoveryConfig, ServerConfig, TransportConfig, VarInt,
};
use ring::rand::{SecureRandom, SystemRandom};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use web_time::Instant;

use crate::h3quic::{self, H3Conn, Shared};

/// Every connection starts at the QUIC minimum datagram size, which is safe on
/// any path (Spectrum drops fragmented UDP).
const INITIAL_DATAGRAM: u16 = 1200;
/// Path MTU discovery probes upward from there, to at most this size
/// (a 1500-byte Ethernet MTU minus IPv6 and UDP headers).
const MAX_DATAGRAM: u16 = 1452;
/// Request bodies are buffered in memory before being handed to the app.
const MAX_REQUEST_BODY: usize = 8 * 1024 * 1024;
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Headers that are meaningless (and forbidden) in HTTP/3.
const HOP_BY_HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "transfer-encoding",
    "upgrade",
];

pub struct TlsIdentity {
    pub certs: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
}

impl TlsIdentity {
    pub fn from_pem(cert_pem: &str, key_pem: &str) -> Result<Self, String> {
        let certs = rustls_pemfile::certs(&mut cert_pem.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("invalid certificate PEM: {e}"))?;
        if certs.is_empty() {
            return Err("certificate PEM contains no certificates".into());
        }
        let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())
            .map_err(|e| format!("invalid private key PEM: {e}"))?
            .ok_or("private key PEM contains no key")?;
        Ok(Self { certs, key })
    }

    /// Throwaway certificate for local development.
    pub fn self_signed(names: Vec<String>) -> Result<Self, String> {
        let cert = rcgen::generate_simple_self_signed(names).map_err(|e| e.to_string())?;
        let key =
            PrivateKeyDer::try_from(cert.key_pair.serialize_der()).map_err(|e| e.to_string())?;
        Ok(Self {
            certs: vec![cert.cert.der().clone()],
            key,
        })
    }
}

/// Build the (expensive, reusable) QUIC server configuration.
pub fn server_config(identity: TlsIdentity) -> Result<Arc<ServerConfig>, String> {
    #[allow(deprecated)] // ring is the only provider that builds for wasm32-unknown-unknown
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(identity.certs, identity.key)
        .map_err(|e| e.to_string())?;
    tls.alpn_protocols = vec![b"h3".to_vec()];

    let crypto = QuicServerConfig::try_from(tls).map_err(|e| e.to_string())?;
    let mut config = ServerConfig::with_crypto(Arc::new(crypto));
    // Packets are routed to this server by connection ID, not by client
    // address, so clients may change address mid-connection.
    config.migration(true);

    let mut transport = TransportConfig::default();
    transport
        .max_concurrent_bidi_streams(VarInt::from_u32(100))
        .max_concurrent_uni_streams(VarInt::from_u32(16))
        .max_idle_timeout(Some(IdleTimeout::try_from(IDLE_TIMEOUT).unwrap()))
        .initial_mtu(INITIAL_DATAGRAM)
        .min_mtu(INITIAL_DATAGRAM);
    // A probe is only adopted once the client acknowledges it, and a later
    // black hole drops the connection back to the minimum, so a path that
    // cannot carry larger datagrams just stays at 1200.
    let mut mtu_discovery = MtuDiscoveryConfig::default();
    mtu_discovery.upper_bound(MAX_DATAGRAM);
    transport.mtu_discovery_config(Some(mtu_discovery));
    config.transport_config(Arc::new(transport));
    Ok(Arc::new(config))
}

/// A complete HTTP request waiting for the application to answer it.
pub struct Request {
    pub id: u32,
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, Vec<u8>)>,
    pub body: Bytes,
}

enum ResponsePart {
    Head(Response<()>),
    Data(Bytes),
    End,
    Abort,
}

struct Responder {
    tx: mpsc::UnboundedSender<ResponsePart>,
    /// Body bytes accepted from the app but not yet written to the stream.
    backlog: Rc<Cell<usize>>,
}

#[derive(Default)]
struct App {
    next_id: u32,
    requests: VecDeque<Request>,
    responders: HashMap<u32, Responder>,
}

type SharedApp = Rc<RefCell<App>>;

/// Length of the routing prefix at the start of every connection ID.
pub const CID_PREFIX_LEN: usize = 8;
/// Total connection ID length: routing prefix plus random bytes.
pub const CID_LEN: usize = 16;

/// Issues connection IDs that all start with the same prefix, so that whoever
/// sits in front of this server can route a packet to it by looking only at
/// the destination connection ID, whatever address the packet came from.
struct PrefixedCidGenerator {
    prefix: [u8; CID_PREFIX_LEN],
}

impl ConnectionIdGenerator for PrefixedCidGenerator {
    fn generate_cid(&mut self) -> ConnectionId {
        let mut cid = [0u8; CID_LEN];
        cid[..CID_PREFIX_LEN].copy_from_slice(&self.prefix);
        SystemRandom::new()
            .fill(&mut cid[CID_PREFIX_LEN..])
            .expect("system randomness");
        ConnectionId::new(&cid)
    }

    fn cid_len(&self) -> usize {
        CID_LEN
    }

    fn cid_lifetime(&self) -> Option<Duration> {
        None
    }
}

pub struct Server {
    endpoint: Endpoint,
    conns: HashMap<ConnectionHandle, Shared>,
    /// Datagrams produced by the endpoint itself (version negotiation, refusals).
    outbox: VecDeque<(SocketAddr, Vec<u8>)>,
    pool: LocalPool,
    spawner: LocalSpawner,
    app: SharedApp,
    accepted: u64,
}

impl Server {
    /// `cid_prefix` is the routing prefix put on every connection ID.
    pub fn new(config: Arc<ServerConfig>, cid_prefix: [u8; CID_PREFIX_LEN]) -> Self {
        let mut endpoint_config = EndpointConfig::default();
        endpoint_config
            .max_udp_payload_size(MAX_DATAGRAM)
            .expect("valid payload size");
        endpoint_config
            .cid_generator(move || Box::new(PrefixedCidGenerator { prefix: cid_prefix }));
        let endpoint = Endpoint::new(Arc::new(endpoint_config), Some(config), true, None);
        let pool = LocalPool::new();
        let spawner = pool.spawner();
        Self {
            endpoint,
            conns: HashMap::new(),
            outbox: VecDeque::new(),
            pool,
            spawner,
            app: SharedApp::default(),
            accepted: 0,
        }
    }

    /// Feed one UDP datagram received from `remote`.
    pub fn recv(&mut self, remote: SocketAddr, data: &[u8]) {
        let now = Instant::now();
        let mut buf = Vec::new();
        let event = self
            .endpoint
            .handle(now, remote, None, None, BytesMut::from(data), &mut buf);
        match event {
            Some(DatagramEvent::ConnectionEvent(handle, event)) => {
                if let Some(shared) = self.conns.get(&handle) {
                    shared.borrow_mut().conn.handle_event(event);
                }
            }
            Some(DatagramEvent::NewConnection(incoming)) => {
                match self.endpoint.accept(incoming, now, &mut buf, None) {
                    Ok((handle, conn)) => self.start_connection(handle, conn),
                    Err(err) => {
                        if let Some(transmit) = err.response {
                            self.outbox
                                .push_back((transmit.destination, buf[..transmit.size].to_vec()));
                        }
                    }
                }
            }
            Some(DatagramEvent::Response(transmit)) => {
                self.outbox
                    .push_back((transmit.destination, buf[..transmit.size].to_vec()));
            }
            None => {}
        }
        self.drive();
    }

    /// Fire any expired connection timers.
    pub fn handle_timeout(&mut self) {
        let now = Instant::now();
        for shared in self.conns.values() {
            let mut s = shared.borrow_mut();
            if s.conn.poll_timeout().is_some_and(|t| t <= now) {
                s.conn.handle_timeout(now);
            }
        }
        self.drive();
    }

    /// Time until `handle_timeout` must be called, if any timer is armed.
    pub fn next_timeout(&mut self) -> Option<Duration> {
        let now = Instant::now();
        self.conns
            .values()
            .filter_map(|shared| shared.borrow_mut().conn.poll_timeout())
            .min()
            .map(|t| t.saturating_duration_since(now))
    }

    /// Next UDP datagram to send, and the client address to send it to.
    pub fn poll_transmit(&mut self) -> Option<(SocketAddr, Vec<u8>)> {
        if let Some(datagram) = self.outbox.pop_front() {
            return Some(datagram);
        }
        let now = Instant::now();
        let mut buf = Vec::with_capacity(MAX_DATAGRAM as usize);
        for shared in self.conns.values() {
            let mut s = shared.borrow_mut();
            if let Some(transmit) = s.conn.poll_transmit(now, 1, &mut buf) {
                buf.truncate(transmit.size);
                return Some((transmit.destination, buf));
            }
        }
        None
    }

    /// Next fully received HTTP request.
    pub fn poll_request(&mut self) -> Option<Request> {
        self.app.borrow_mut().requests.pop_front()
    }

    /// Start the response for request `id`. Returns false if the request is gone.
    pub fn respond(&mut self, id: u32, status: u16, headers: &[(String, Vec<u8>)]) -> bool {
        let mut response = Response::new(());
        *response.status_mut() =
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        for (name, value) in headers {
            let lower = name.to_ascii_lowercase();
            if HOP_BY_HOP.contains(&lower.as_str()) {
                continue;
            }
            if let (Ok(name), Ok(value)) = (
                HeaderName::from_bytes(lower.as_bytes()),
                HeaderValue::from_bytes(value),
            ) {
                response.headers_mut().append(name, value);
            }
        }
        self.send_part(id, ResponsePart::Head(response))
    }

    /// Queue a chunk of response body. Returns false if the request is gone.
    pub fn send_body(&mut self, id: u32, chunk: &[u8]) -> bool {
        if let Some(responder) = self.app.borrow().responders.get(&id) {
            responder.backlog.set(responder.backlog.get() + chunk.len());
        }
        self.send_part(id, ResponsePart::Data(Bytes::copy_from_slice(chunk)))
    }

    /// Body bytes queued for `id` that flow control has not yet let through.
    pub fn backlog(&self, id: u32) -> usize {
        self.app
            .borrow()
            .responders
            .get(&id)
            .map_or(0, |r| r.backlog.get())
    }

    pub fn finish(&mut self, id: u32) -> bool {
        self.send_part(id, ResponsePart::End)
    }

    pub fn abort(&mut self, id: u32) -> bool {
        self.send_part(id, ResponsePart::Abort)
    }

    /// True once at least one connection was accepted and all have fully closed.
    pub fn is_finished(&self) -> bool {
        self.accepted > 0 && self.conns.is_empty()
    }

    pub fn connections(&self) -> usize {
        self.conns.len()
    }

    fn send_part(&mut self, id: u32, part: ResponsePart) -> bool {
        let sent = match self.app.borrow().responders.get(&id) {
            Some(responder) => responder.tx.unbounded_send(part).is_ok(),
            None => false,
        };
        self.drive();
        sent
    }

    fn start_connection(&mut self, handle: ConnectionHandle, conn: quinn_proto::Connection) {
        let shared = h3quic::shared(conn);
        self.conns.insert(handle, shared.clone());
        self.accepted += 1;
        let app = self.app.clone();
        let spawner = self.spawner.clone();
        let _ = self
            .spawner
            .spawn_local(serve_connection(shared, app, spawner));
    }

    /// Run protocol events and application tasks until nothing more can progress.
    fn drive(&mut self) {
        loop {
            let mut progressed = false;
            let mut drained = Vec::new();
            for (&handle, shared) in &self.conns {
                let mut s = shared.borrow_mut();
                while let Some(event) = s.conn.poll() {
                    progressed = true;
                    if let Event::ConnectionLost { reason } = event {
                        s.lost = Some(reason);
                    }
                }
                while let Some(event) = s.conn.poll_endpoint_events() {
                    if event.is_drained() {
                        drained.push(handle);
                    }
                    if let Some(event) = self.endpoint.handle_event(handle, event) {
                        s.conn.handle_event(event);
                        progressed = true;
                    }
                }
                s.wake_all();
            }
            for handle in drained {
                self.conns.remove(&handle);
            }
            self.pool.run_until_stalled();
            if !progressed {
                break;
            }
        }
    }
}

async fn serve_connection(shared: Shared, app: SharedApp, spawner: LocalSpawner) {
    let mut h3 = match h3::server::Connection::new(H3Conn::new(shared)).await {
        Ok(h3) => h3,
        Err(_) => return,
    };
    while let Ok(Some(resolver)) = h3.accept().await {
        let app = app.clone();
        let _ = spawner.spawn_local(async move {
            let _ = serve_request(resolver, &app).await;
        });
    }
}

type Resolver = h3::server::RequestResolver<H3Conn, Bytes>;

async fn serve_request(resolver: Resolver, app: &SharedApp) -> Result<(), h3::error::StreamError> {
    let (request, stream) = resolver.resolve_request().await?;
    let (mut send, mut recv) = stream.split();

    let mut body = BytesMut::new();
    while let Some(mut chunk) = recv.recv_data().await? {
        if body.len() + chunk.remaining() > MAX_REQUEST_BODY {
            recv.stop_sending(Code::H3_NO_ERROR);
            let mut response = Response::new(());
            *response.status_mut() = StatusCode::PAYLOAD_TOO_LARGE;
            send.send_response(response).await?;
            return send.finish().await;
        }
        while chunk.has_remaining() {
            let part = chunk.chunk();
            body.extend_from_slice(part);
            let n = part.len();
            chunk.advance(n);
        }
    }
    let _ = recv.recv_trailers().await;

    let (parts, ()) = request.into_parts();
    let authority = parts
        .uri
        .authority()
        .map(|a| a.as_str().to_owned())
        .or_else(|| {
            parts
                .headers
                .get(http::header::HOST)
                .and_then(|h| h.to_str().ok())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "localhost".to_owned());
    let path = parts
        .uri
        .path_and_query()
        .map_or("/", |p| p.as_str())
        .to_owned();
    let url = format!("https://{authority}{path}");
    let headers = parts
        .headers
        .iter()
        .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
        .collect();

    let (tx, mut rx) = mpsc::unbounded();
    let backlog = Rc::new(Cell::new(0usize));
    let id = {
        let mut app = app.borrow_mut();
        let id = app.next_id;
        app.next_id = app.next_id.wrapping_add(1);
        app.responders.insert(
            id,
            Responder {
                tx,
                backlog: backlog.clone(),
            },
        );
        app.requests.push_back(Request {
            id,
            method: parts.method.as_str().to_owned(),
            url,
            headers,
            body: body.freeze(),
        });
        id
    };

    let result = async {
        while let Some(part) = rx.next().await {
            match part {
                ResponsePart::Head(response) => send.send_response(response).await?,
                ResponsePart::Data(data) => {
                    let len = data.len();
                    let sent = send.send_data(data).await;
                    backlog.set(backlog.get().saturating_sub(len));
                    sent?;
                }
                ResponsePart::End => return send.finish().await,
                ResponsePart::Abort => break,
            }
        }
        send.stop_stream(Code::H3_INTERNAL_ERROR);
        Ok(())
    }
    .await;
    app.borrow_mut().responders.remove(&id);
    result
}
