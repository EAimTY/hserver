//! Shared fixtures, wire helpers, connection drivers, and reusable test services for the serving
//! integration test suite.

use futures::future::{self as futures_future, Either};
#[cfg(feature = "http2")]
use h2::{
    Error as H2Error, RecvStream,
    client::{self, ResponseFuture, SendRequest},
};
#[cfg(all(feature = "http2", not(feature = "http1")))]
use http::StatusCode;
use http::{Request, Response};
use http_body::Body;
use http_body_util::{BodyExt as _, Full};
use hyper::body::Bytes;
use hyserver::{Connection, ConnectionInfo, Incoming, UpgradableConnection};
#[cfg(all(feature = "tls", not(feature = "http1")))]
use std::io::Error as IoError;
#[cfg(any(feature = "tls", not(feature = "http1"), not(feature = "http2")))]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    convert::Infallible,
    error::Error,
    future::{self, Future, Ready},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
#[cfg(all(feature = "http2", not(feature = "http1")))]
use tokio::sync::oneshot::Sender;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{
        Notify,
        oneshot::{self, Receiver, error::TryRecvError},
    },
    task, time,
};
use tower_service::Service;
#[cfg(feature = "http1")]
use {
    http::{
        StatusCode,
        header::{self, HeaderValue},
    },
    hyper::upgrade,
    hyper_util::rt::TokioIo,
    std::io::Error as IoError,
    tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        sync::{Mutex, oneshot::Sender},
    },
};
#[cfg(feature = "tls")]
use {
    rustls::{
        ClientConfig, RootCertStore, ServerConfig,
        crypto::{CryptoProvider, aws_lc_rs},
        pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName},
    },
    tokio_rustls::TlsConnector,
};

/// Buffer capacity for in-memory duplex streams used across tests.
pub(crate) const DUPLEX_BUFFER_CAPACITY: usize = 64 * 1024;

/// Primary IPv4 peer address handed to the server, taken from the reserved TEST-NET-3 range so it
/// can never collide with a real local address.
pub(crate) const PEER_ADDRESS_IPV4: SocketAddr =
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)), 43110);

/// IPv6 peer address handed to the server, taken from the RFC 3849 documentation prefix so it can
/// never collide with a real local address.
pub(crate) const PEER_ADDRESS_IPV6: SocketAddr = SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 7)),
    43111,
);

/// Wall-clock budget for a single awaited interaction so a broken path fails instead of hanging.
pub(crate) const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Short duration used to exercise timer-driven deadlines without slowing down the test suite.
pub(crate) const TIMER_TEST_DURATION: Duration = Duration::from_millis(50);

/// Payload echoed bidirectionally across upgraded connections.
#[cfg(feature = "http1")]
pub(crate) const UPGRADE_ECHO_PAYLOAD: &[u8] = b"upgraded-echo-payload";

/// Minimal HTTP/1.1 GET request head with keep-alive semantics.
#[cfg(feature = "http1")]
pub(crate) const HTTP1_GET_REQUEST: &str = "GET / HTTP/1.1\r\nhost: hyserver.test\r\n\r\n";

/// Minimal HTTP/1.1 GET request head asking the server to upgrade the protocol to `test`.
#[cfg(feature = "http1")]
pub(crate) const HTTP1_UPGRADE_REQUEST: &str =
    "GET / HTTP/1.1\r\nhost: hyserver.test\r\nconnection: upgrade\r\nupgrade: test\r\n\r\n";

/// Boxed error type shared across test helpers and test bodies.
pub(crate) type TestError = Box<dyn Error + Send + Sync>;

/// Shared result type for every test body.
pub(crate) type TestResult = Result<(), TestError>;

/// Outcome produced by a completed `Connection` or `UpgradableConnection` future.
pub(crate) type ConnectionOutcome = Result<(), TestError>;

/// Shared slot carrying a one-shot outcome channel for observing server-side upgrade results.
#[cfg(feature = "http1")]
type UpgradeOutcomeSlot = Arc<Mutex<Option<Sender<Result<(), String>>>>>;

/// Abstraction allowing shared test drivers to invoke `graceful_shutdown` on both [`Connection`]
/// and [`UpgradableConnection`].
pub(crate) trait GracefulShutdownFuture {
    /// Begins a graceful shutdown for the pinned connection future.
    fn begin_graceful_shutdown(self: Pin<&mut Self>);
}

/// Echo service returning the attached peer address as the response body.
#[derive(Clone)]
pub(crate) struct EchoPeer;

/// Echo service that counts every request invocation while returning the attached peer address.
#[cfg(any(feature = "tls", not(feature = "http1"), not(feature = "http2")))]
#[derive(Clone)]
pub(crate) struct CountingEchoPeer {
    /// Total number of requests dispatched to any clone of this service.
    invocation_count: Arc<AtomicUsize>,
}

/// Service completing an HTTP/1 upgrade and echoing [`UPGRADE_ECHO_PAYLOAD`] on the upgraded
/// transport while optionally reporting whether `hyper::upgrade::on` succeeded.
#[cfg(feature = "http1")]
#[derive(Clone)]
pub(crate) struct UpgradeEcho {
    /// Optional channel notified once the server-side upgrade future resolves.
    upgrade_outcome_sender: Option<UpgradeOutcomeSlot>,
}

/// An HTTP/1.x response split into its textual head and framed body.
#[cfg(feature = "http1")]
pub(crate) struct Http1Response {
    /// Response head, including the status line and every header line.
    pub(crate) head: String,

    /// Message body as framed by the `content-length` header.
    pub(crate) body: Vec<u8>,
}

/// An HTTP/2 response carrying its status code and fully collected body bytes.
#[cfg(feature = "http2")]
pub(crate) struct Http2Response {
    /// Response HTTP status code.
    pub(crate) status: StatusCode,

    /// Fully assembled response body bytes.
    pub(crate) body: Vec<u8>,
}

/// Deterministic controller for driving graceful shutdown on a spawned connection task.
///
/// The `applied` barrier guarantees that `graceful_shutdown` has actually been invoked on the
/// pinned connection future before the caller proceeds to assert drain behavior.
pub(crate) struct ShutdownController {
    /// Notifies the connection task to invoke `graceful_shutdown`.
    trigger: Arc<Notify>,

    /// Signaled by the connection task immediately after `graceful_shutdown` has been called.
    applied: Arc<Notify>,

    /// Receives the final result of the driven connection future.
    result_receiver: Receiver<ConnectionOutcome>,
}

/// Handle to a spawned HTTP/2 client connection together with its request sender.
#[cfg(feature = "http2")]
pub(crate) struct Http2Client {
    /// Request sender used to open HTTP/2 streams, dropped when [`Self::close`] is called.
    sender: Option<SendRequest<Bytes>>,

    /// Receives the completion result of the background `h2` connection driver.
    driver_receiver: Option<Receiver<Result<(), H2Error>>>,

    /// Held until this handle is dropped so the underlying transport stays open while the server
    /// flushes its final frames or TLS `close_notify` alert.
    _transport_guard: Sender<()>,
}

/// Self-signed TLS fixture capable of building a server configuration and matching client
/// connectors with custom ALPN protocol lists.
#[cfg(feature = "tls")]
pub(crate) struct TlsFixture {
    /// Rustls server configuration loaded with the generated self-signed certificate.
    server_config: Arc<ServerConfig>,

    /// Root store trusting the generated self-signed certificate.
    root_certificates: RootCertStore,

    /// Crypto provider shared between server and client configurations.
    provider: Arc<CryptoProvider>,
}

/// Protocol-agnostic test client speaking HTTP/1 when the `http1` feature is enabled and falling
/// back to HTTP/2 when building with `http2` only.
#[cfg(feature = "http1")]
pub(crate) struct ProtocolClient<T> {
    /// Underlying transport used to issue sequential HTTP/1.1 requests.
    stream: T,
}

/// Protocol-agnostic test client speaking HTTP/2 when building with `http2` only.
#[cfg(not(feature = "http1"))]
pub(crate) struct ProtocolClient {
    /// Active HTTP/2 client handle driving requests over the stream.
    client: Http2Client,
}

impl ShutdownController {
    /// Signals the connection task to call `graceful_shutdown` and waits until that call has
    /// completed before returning.
    pub(crate) async fn trigger_and_wait(&self) -> TestResult {
        self.trigger.notify_one();
        with_timeout(self.applied.notified()).await?;
        Ok(())
    }

    /// Yields to the Tokio scheduler and asserts that the connection future has not yet completed.
    ///
    /// # Panics
    ///
    /// Panics if the connection future already finished or its task dropped prematurely.
    pub(crate) async fn assert_still_running(&mut self) {
        for _ in 0..4 {
            task::yield_now().await;
        }

        assert!(matches!(
            self.result_receiver.try_recv(),
            Err(TryRecvError::Empty)
        ));
    }

    /// Awaits the final outcome of the driven connection future within [`TEST_TIMEOUT`].
    pub(crate) async fn finish(self) -> Result<ConnectionOutcome, TestError> {
        with_timeout(self.result_receiver)
            .await?
            .map_err(Into::into)
    }
}

#[cfg(feature = "http2")]
impl Http2Client {
    /// Completes an HTTP/2 client handshake over `stream` and drives the connection in a
    /// background task.
    pub(crate) async fn connect(
        stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    ) -> Result<Self, TestError> {
        let (sender, connection) = with_timeout(client::handshake(stream)).await??;
        let (driver_sender, driver_receiver) = oneshot::channel();
        let (transport_guard, release_transport) = oneshot::channel::<()>();

        tokio::spawn(async move {
            let mut connection = pin!(connection);
            let outcome = connection.as_mut().await;
            let _ = driver_sender.send(outcome);

            // Keep the underlying transport alive until `Http2Client` is dropped so a TLS peer can
            // flush its `close_notify` alert without hitting `BrokenPipe` on an in-memory duplex.
            let _ = release_transport.await;
        });

        Ok(Self {
            sender: Some(sender),
            driver_receiver: Some(driver_receiver),
            _transport_guard: transport_guard,
        })
    }

    /// Returns a shared reference to the active HTTP/2 request sender.
    pub(crate) fn sender(&self) -> Result<&SendRequest<Bytes>, TestError> {
        self.sender
            .as_ref()
            .ok_or_else(|| "http2 client has already been closed".into())
    }

    /// Returns a mutable reference to the active HTTP/2 request sender.
    pub(crate) fn sender_mut(&mut self) -> Result<&mut SendRequest<Bytes>, TestError> {
        self.sender
            .as_mut()
            .ok_or_else(|| "http2 client has already been closed".into())
    }

    /// Clones the active HTTP/2 request sender for opening concurrent streams.
    pub(crate) fn clone_sender(&self) -> Result<SendRequest<Bytes>, TestError> {
        self.sender().cloned()
    }

    /// Drops the client request sender and awaits the background `h2` connection driver while
    /// keeping the underlying transport open until `self` is dropped.
    pub(crate) async fn close(&mut self) -> Result<Result<(), H2Error>, TestError> {
        self.sender = None;

        let driver_receiver = self
            .driver_receiver
            .take()
            .ok_or("http2 client has already been closed")?;

        with_timeout(driver_receiver).await?.map_err(Into::into)
    }
}

#[cfg(feature = "tls")]
impl TlsFixture {
    /// Generates a self-signed certificate for `host` and builds a server configuration advertising
    /// `server_alpn_protocols`.
    pub(crate) fn new(host: &str, server_alpn_protocols: &[&[u8]]) -> Result<Self, TestError> {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let certified_key = rcgen::generate_simple_self_signed(vec![host.to_owned()])?;

        let mut server_config = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(
                vec![certified_key.cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
                    certified_key.signing_key.serialize_der(),
                )),
            )?;

        server_config.alpn_protocols = server_alpn_protocols
            .iter()
            .map(|protocol| protocol.to_vec())
            .collect();

        let mut root_certificates = RootCertStore::empty();
        root_certificates.add(certified_key.cert.der().clone())?;

        Ok(Self {
            server_config: Arc::new(server_config),
            root_certificates,
            provider,
        })
    }

    /// Returns a cloned handle to the server configuration.
    pub(crate) fn server_config(&self) -> Arc<ServerConfig> {
        Arc::clone(&self.server_config)
    }

    /// Builds a client connector trusting this fixture's certificate and advertising
    /// `client_alpn_protocols`.
    pub(crate) fn client_connector(
        &self,
        client_alpn_protocols: &[&[u8]],
    ) -> Result<TlsConnector, TestError> {
        let mut client_config = ClientConfig::builder_with_provider(Arc::clone(&self.provider))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(self.root_certificates.clone())
            .with_no_client_auth();

        client_config.alpn_protocols = client_alpn_protocols
            .iter()
            .map(|protocol| protocol.to_vec())
            .collect();

        Ok(TlsConnector::from(Arc::new(client_config)))
    }
}

#[cfg(feature = "http1")]
impl<T> ProtocolClient<T>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    /// Wraps `stream` for issuing HTTP/1.1 requests.
    pub(crate) async fn connect(stream: T) -> Result<Self, TestError> {
        Ok(Self { stream })
    }

    /// Sends a `GET` request to `path`, asserts a `200 OK` status, and returns the response body.
    ///
    /// # Panics
    ///
    /// Panics if the response status is not `200 OK`.
    pub(crate) async fn get(&mut self, path: &str) -> Result<Vec<u8>, TestError> {
        let request = format!("GET {path} HTTP/1.1\r\nhost: hyserver.test\r\n\r\n");
        let response = with_timeout(http1_roundtrip(&mut self.stream, &request)).await??;
        assert!(response.head.starts_with("HTTP/1.1 200 OK\r\n"));
        Ok(response.body)
    }

    /// Shuts down the client write half cleanly.
    pub(crate) async fn close(&mut self) -> TestResult {
        self.stream.shutdown().await?;
        Ok(())
    }
}

#[cfg(not(feature = "http1"))]
impl ProtocolClient {
    /// Completes an HTTP/2 client handshake over `stream`.
    pub(crate) async fn connect(
        stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    ) -> Result<Self, TestError> {
        Ok(Self {
            client: Http2Client::connect(stream).await?,
        })
    }

    /// Sends a `GET` request to `path`, asserts a `200 OK` status, and returns the response body.
    ///
    /// # Panics
    ///
    /// Panics if the response status is not `200 OK`.
    pub(crate) async fn get(&mut self, path: &str) -> Result<Vec<u8>, TestError> {
        let request = Request::builder()
            .uri(format!("http://hyserver.test{path}"))
            .body(())?;

        let response = http2_exchange(self.client.sender_mut()?, request, None).await?;
        assert_eq!(response.status, StatusCode::OK);
        Ok(response.body)
    }

    /// Closes the HTTP/2 client connection cleanly.
    pub(crate) async fn close(&mut self) -> TestResult {
        self.client.close().await??;
        Ok(())
    }
}

#[cfg(any(feature = "tls", not(feature = "http1"), not(feature = "http2")))]
impl CountingEchoPeer {
    /// Creates a new counting echo service together with its shared invocation counter.
    pub(crate) fn new() -> (Self, Arc<AtomicUsize>) {
        let invocation_count = Arc::new(AtomicUsize::new(0));
        (
            Self {
                invocation_count: Arc::clone(&invocation_count),
            },
            invocation_count,
        )
    }
}

#[cfg(feature = "http1")]
impl UpgradeEcho {
    /// Creates an upgrade echo service without upgrade outcome reporting.
    #[cfg(feature = "tls")]
    pub(crate) fn new() -> Self {
        Self {
            upgrade_outcome_sender: None,
        }
    }

    /// Creates an upgrade echo service together with a receiver reporting whether
    /// `hyper::upgrade::on` succeeded or failed for the handled upgrade request.
    pub(crate) fn with_outcome_channel() -> (Self, Receiver<Result<(), String>>) {
        let (sender, receiver) = oneshot::channel();
        (
            Self {
                upgrade_outcome_sender: Some(Arc::new(Mutex::new(Some(sender)))),
            },
            receiver,
        )
    }
}

impl Service<Request<Incoming>> for EchoPeer {
    /// Response body carrying the peer address of the serving connection.
    type Response = Response<Full<Bytes>>;

    /// The echo service never fails.
    type Error = Infallible;

    /// Immediately ready response future.
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Incoming>) -> Self::Future {
        future::ready(Ok(peer_response(&request)))
    }
}

#[cfg(any(feature = "tls", not(feature = "http1"), not(feature = "http2")))]
impl Service<Request<Incoming>> for CountingEchoPeer {
    /// Response body carrying the peer address of the serving connection.
    type Response = Response<Full<Bytes>>;

    /// The counting echo service never fails.
    type Error = Infallible;

    /// Immediately ready response future.
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Incoming>) -> Self::Future {
        self.invocation_count.fetch_add(1, Ordering::SeqCst);
        future::ready(Ok(peer_response(&request)))
    }
}

#[cfg(feature = "http1")]
impl Service<Request<Incoming>> for UpgradeEcho {
    /// Empty-bodied switching-protocols response.
    type Response = Response<Full<Bytes>>;

    /// The upgrade service never fails.
    type Error = Infallible;

    /// Immediately ready response future.
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, mut request: Request<Incoming>) -> Self::Future {
        let upgrade_future = upgrade::on(&mut request);
        let outcome_sender = self.upgrade_outcome_sender.clone();

        // The upgrade future must run outside the service future because Hyper hands over the
        // upgraded transport only after sending the `101 Switching Protocols` response.
        tokio::spawn(async move {
            let mut upgraded = match upgrade_future.await {
                Ok(upgraded) => {
                    send_upgrade_outcome(outcome_sender, Ok(())).await;
                    TokioIo::new(upgraded)
                }
                Err(error) => {
                    send_upgrade_outcome(outcome_sender, Err(error.to_string())).await;
                    return;
                }
            };

            let mut received = vec![0_u8; UPGRADE_ECHO_PAYLOAD.len()];

            if upgraded.read_exact(&mut received).await.is_err() {
                return;
            }

            if upgraded.write_all(&received).await.is_err() {
                return;
            }

            let _ = upgraded.flush().await;

            // Keep the upgraded transport alive until the peer closes its write half so a TLS
            // client's `close_notify` alert is read cleanly instead of hitting `BrokenPipe`.
            let mut eof_buffer = [0_u8; 1];
            let _ = upgraded.read(&mut eof_buffer).await;
            let _ = upgraded.shutdown().await;
        });

        let mut response = Response::new(Full::new(Bytes::new()));
        *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;

        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));

        response
            .headers_mut()
            .insert(header::UPGRADE, HeaderValue::from_static("test"));

        future::ready(Ok(response))
    }
}

/// Spawns any connection future on the Tokio runtime and returns a receiver for its outcome.
pub(crate) fn spawn_connection(
    connection: impl Future<Output = ConnectionOutcome> + Send + 'static,
) -> Receiver<ConnectionOutcome> {
    let (result_sender, result_receiver) = oneshot::channel();

    tokio::spawn(async move {
        let connection = pin!(connection);
        let _ = result_sender.send(connection.await);
    });

    result_receiver
}

/// Spawns a TLS handshake future followed by the resulting HTTP connection future, forwarding
/// either handshake errors or connection outcomes through the returned channel.
#[cfg(feature = "tls")]
pub(crate) fn spawn_tls_connection<THandshake, TConnection>(
    handshake: THandshake,
) -> Receiver<ConnectionOutcome>
where
    THandshake: Future<Output = Result<TConnection, IoError>> + Send + 'static,
    TConnection: Future<Output = ConnectionOutcome> + Send + 'static,
{
    let (result_sender, result_receiver) = oneshot::channel();

    tokio::spawn(async move {
        let handshake = pin!(handshake);

        let connection = match handshake.await {
            Ok(connection) => connection,
            Err(error) => {
                let _ = result_sender.send(Err(error.into()));
                return;
            }
        };

        let connection = pin!(connection);
        let _ = result_sender.send(connection.await);
    });

    result_receiver
}

/// Spawns a connection future paired with a deterministic [`ShutdownController`] that invokes
/// `graceful_shutdown` while keeping the connection continuously polled.
pub(crate) fn spawn_connection_with_shutdown(
    connection: impl Future<Output = ConnectionOutcome> + GracefulShutdownFuture + Send + 'static,
) -> ShutdownController {
    let trigger = Arc::new(Notify::new());
    let applied = Arc::new(Notify::new());
    let trigger_signal = Arc::clone(&trigger);
    let applied_signal = Arc::clone(&applied);
    let (result_sender, result_receiver) = oneshot::channel();

    tokio::spawn(async move {
        let mut connection = pin!(connection);
        let mut trigger_wait = pin!(trigger_signal.notified());

        let result = match futures_future::select(&mut trigger_wait, &mut connection).await {
            Either::Left(((), remaining)) => {
                remaining.as_mut().begin_graceful_shutdown();
                applied_signal.notify_one();
                remaining.await
            }
            Either::Right((result, _trigger_wait)) => result,
        };

        let _ = result_sender.send(result);
    });

    ShutdownController {
        trigger,
        applied,
        result_receiver,
    }
}

/// Builds a response whose body is the peer address attached by the server, letting tests observe
/// peer metadata propagation through the response payload.
pub(crate) fn peer_response(request: &Request<Incoming>) -> Response<Full<Bytes>> {
    let body = request.extensions().get::<ConnectionInfo>().map_or_else(
        || "missing connection info".to_owned(),
        |info| info.peer_addr().to_string(),
    );

    Response::new(Full::new(Bytes::from(body)))
}

/// Collects all data frames from an [`Incoming`] request body into a contiguous byte vector.
pub(crate) async fn collect_incoming_body(body: Incoming) -> Result<Vec<u8>, TestError> {
    let collected = body.collect().await?;
    Ok(collected.to_bytes().to_vec())
}

/// Writes `raw_request` to `stream` and reads back a complete HTTP/1.x response.
#[cfg(feature = "http1")]
pub(crate) async fn http1_roundtrip(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    raw_request: &str,
) -> Result<Http1Response, TestError> {
    stream.write_all(raw_request.as_bytes()).await?;
    http1_response(stream).await
}

/// Reads a complete HTTP/1.x response from `stream`.
///
/// A `101 Switching Protocols` response is returned with an empty body so the caller can take over
/// the upgraded transport immediately.
#[cfg(feature = "http1")]
pub(crate) async fn http1_response(
    stream: &mut (impl AsyncRead + Unpin),
) -> Result<Http1Response, TestError> {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];

    loop {
        if stream.read(&mut byte).await? == 0 {
            return Err(
                IoError::other("connection closed before the response head completed").into(),
            );
        }

        let [next_byte] = byte;
        head.push(next_byte);

        if head.ends_with(b"\r\n\r\n") {
            break;
        }
    }

    let head = String::from_utf8(head)?;

    if head.starts_with("HTTP/1.1 101") {
        return Ok(Http1Response {
            head,
            body: Vec::new(),
        });
    }

    let content_length =
        http1_content_length(&head).ok_or("response head has no content-length header")?;
    let mut body = vec![0_u8; content_length];
    stream.read_exact(&mut body).await?;

    Ok(Http1Response { head, body })
}

/// Reads the response headers and full body from an HTTP/2 response future, releasing flow control
/// capacity as chunks arrive.
#[cfg(feature = "http2")]
pub(crate) async fn http2_read_response(
    response_future: ResponseFuture,
) -> Result<Http2Response, TestError> {
    let response = with_timeout(response_future).await??;
    let status = response.status();
    let body = http2_collect_body(response.into_body()).await?;

    Ok(Http2Response { status, body })
}

/// Sends an HTTP/2 request (with an optional request body) and collects the complete response.
#[cfg(feature = "http2")]
pub(crate) async fn http2_exchange(
    sender: &mut SendRequest<Bytes>,
    request: Request<()>,
    request_body: Option<&[u8]>,
) -> Result<Http2Response, TestError> {
    let mut ready_sender = with_timeout(sender.clone().ready()).await??;
    let is_end_of_stream = request_body.is_none();
    let (response_future, mut body_stream) =
        ready_sender.send_request(request, is_end_of_stream)?;

    if let Some(payload) = request_body {
        body_stream.send_data(Bytes::copy_from_slice(payload), true)?;
    }

    http2_read_response(response_future).await
}

/// Checks whether `error` or any of its sources mentions `needle` in its display output.
#[cfg(feature = "http1")]
pub(crate) fn has_error_in_chain(error: &(dyn Error + 'static), needle: &str) -> bool {
    let mut current = Some(error);

    while let Some(current_error) = current {
        if current_error.to_string().contains(needle) {
            return true;
        }

        current = current_error.source();
    }

    false
}

/// Builds a [`ServerName`] matching `host` for TLS client handshakes.
#[cfg(feature = "tls")]
pub(crate) fn server_name(host: &str) -> Result<ServerName<'static>, TestError> {
    Ok(ServerName::try_from(host.to_owned())?)
}

/// Returns the string representation of `peer_address` as bytes for response-body assertions.
pub(crate) fn expected_peer_bytes(peer_address: SocketAddr) -> Vec<u8> {
    peer_address.to_string().into_bytes()
}

/// Awaits `future` within [`TEST_TIMEOUT`] so a stalled interaction fails instead of hanging.
pub(crate) async fn with_timeout<F>(future: F) -> Result<F::Output, TestError>
where
    F: Future,
{
    time::timeout(TEST_TIMEOUT, future)
        .await
        .map_err(Into::into)
}

/// Extracts the `content-length` header value from an HTTP/1.x response head, if present.
#[cfg(feature = "http1")]
fn http1_content_length(head: &str) -> Option<usize> {
    head.lines().skip(1).find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim_end()
            .eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse().ok())
            .flatten()
    })
}

/// Collects all data frames from an HTTP/2 receive stream, releasing flow control capacity.
#[cfg(feature = "http2")]
async fn http2_collect_body(mut body: RecvStream) -> Result<Vec<u8>, TestError> {
    let mut received = Vec::new();

    while let Some(chunk) = with_timeout(body.data()).await? {
        let chunk = chunk?;
        body.flow_control().release_capacity(chunk.len())?;
        received.extend_from_slice(&chunk);
    }

    Ok(received)
}

/// Delivers the server-side HTTP/1 upgrade outcome if a reporting channel was attached.
#[cfg(feature = "http1")]
async fn send_upgrade_outcome(
    sender_slot: Option<UpgradeOutcomeSlot>,
    outcome: Result<(), String>,
) {
    let Some(sender_slot) = sender_slot else {
        return;
    };

    if let Some(sender) = sender_slot.lock().await.take() {
        let _ = sender.send(outcome);
    }
}

impl<T, S, B> GracefulShutdownFuture for Connection<T, S, B>
where
    T: AsyncRead + AsyncWrite + Unpin + 'static,
    S: Service<Request<Incoming>, Response = Response<B>> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Into<TestError>,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<TestError>,
{
    fn begin_graceful_shutdown(self: Pin<&mut Self>) {
        self.graceful_shutdown();
    }
}

impl<T, S, B> GracefulShutdownFuture for UpgradableConnection<T, S, B>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: Service<Request<Incoming>, Response = Response<B>> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Into<TestError>,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<TestError>,
{
    fn begin_graceful_shutdown(self: Pin<&mut Self>) {
        self.graceful_shutdown();
    }
}
