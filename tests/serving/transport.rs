//! Transport, service adaptor, readiness, error propagation, non-`Send` stream, and axum
//! integration tests.

use crate::support::{self, EchoPeer, ProtocolClient, TestError, TestResult};
use axum::{Router, extract::Extension, routing};
use futures::task::AtomicWaker;
use http::{Request, Response};
use http_body_util::Full;
use hyper::body::Bytes;
use hyserver::{ConnectionBuilder, ConnectionInfo, Incoming, Server};
use std::{
    convert::Infallible,
    future::{self, Ready},
    io::Error as IoError,
    marker::PhantomData,
    pin::{Pin, pin},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};
use tokio::{
    io::{self, AsyncRead, AsyncWrite, DuplexStream, ReadBuf},
    sync::{Notify, oneshot},
    task::{self, LocalSet},
};
use tower_service::Service;
#[cfg(feature = "tls")]
use {crate::support::TlsFixture, hyserver::Tls};
#[cfg(feature = "http1")]
use {
    http_body::{Body, Frame},
    std::{future::Future, task as std_task},
    tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        sync::{
            Mutex,
            oneshot::{Receiver, Sender},
        },
    },
};

/// Service that tracks per-instance invocations alongside total clones created across connections
/// and requests.
struct CloneTrackingService {
    /// Non-shared counter incremented on `&mut self` inside `Service::call`; stays at `1` per call
    /// only when every request receives a fresh clone.
    local_call_count: u32,

    /// Shared counter incremented every time this service is cloned.
    clone_count: Arc<AtomicUsize>,
}

/// Shared readiness gate coordinating `poll_ready` backpressure in tests.
struct ReadinessGate {
    /// Whether `poll_ready` is allowed to report `Poll::Ready(Ok(()))`.
    is_open: AtomicBool,

    /// Signaled the first time `poll_ready` observes the closed gate and yields `Poll::Pending`.
    entered: Notify,

    /// Waker registered while `poll_ready` is pending and woken when [`Self::open`] is called.
    waker: AtomicWaker,

    /// Total number of `Service::poll_ready` invocations observed.
    poll_ready_count: AtomicUsize,

    /// Total number of `Service::call` invocations observed.
    call_count: AtomicUsize,
}

/// Service that stays not-ready until [`ReadinessGate::open`] is called and fails if `call` is
/// invoked before `poll_ready` returned `Poll::Ready(Ok(()))` on the same instance.
struct GatedReadyService {
    /// Tracks whether `poll_ready` has succeeded on this specific cloned instance.
    is_instance_ready: bool,

    /// Shared gate controlling readiness transitions and observability counters.
    gate: Arc<ReadinessGate>,
}

/// Service whose `poll_ready` always fails, counting whether `call` was erroneously invoked.
#[derive(Clone)]
struct FailingReadyService {
    /// Number of times `Service::call` was invoked (must remain `0`).
    call_count: Arc<AtomicUsize>,
}

/// Service that always returns an I/O error to test service error propagation through connection
/// futures.
#[cfg(feature = "http1")]
#[derive(Clone)]
struct FailingService;

/// Service that returns an `Ok` response whose body stream yields one frame and then errors once
/// triggered.
#[cfg(feature = "http1")]
#[derive(Clone)]
struct FailingBodyService {
    /// One-shot gate moved into the first response body to trigger its mid-stream failure.
    error_gate: Arc<Mutex<Option<Receiver<()>>>>,
}

/// Response body that emits one data frame, waits on `error_gate`, and then fails with a synthetic
/// I/O error.
#[cfg(feature = "http1")]
struct FailingBody {
    /// Tracks whether the initial partial frame has already been yielded.
    has_yielded_chunk: bool,

    /// Gate released by the test after observing the initial flushed chunk.
    error_gate: Option<Receiver<()>>,
}

/// Wrapper around [`DuplexStream`] that is intentionally `!Send` to prove [`hyserver::Transport`]
/// and `hyserver::TlsHandshake` do not require sendable streams.
struct LocalStream {
    /// Underlying duplex stream performing the actual in-memory I/O.
    inner: DuplexStream,

    /// Marker making this type `!Send` while keeping it `Unpin + 'static`.
    _not_send: PhantomData<Rc<()>>,
}

impl ReadinessGate {
    /// Opens the readiness gate and wakes any task parked inside `Service::poll_ready`.
    fn open(&self) {
        self.is_open.store(true, Ordering::SeqCst);
        self.waker.wake();
    }
}

impl CloneTrackingService {
    /// Creates a new clone-tracking service together with its shared clone counter.
    fn new() -> (Self, Arc<AtomicUsize>) {
        let clone_count = Arc::new(AtomicUsize::new(0));
        (
            Self {
                local_call_count: 0,
                clone_count: Arc::clone(&clone_count),
            },
            clone_count,
        )
    }
}

impl GatedReadyService {
    /// Creates a gated-readiness service together with its shared [`ReadinessGate`].
    fn new() -> (Self, Arc<ReadinessGate>) {
        let gate = Arc::new(ReadinessGate {
            is_open: AtomicBool::new(false),
            entered: Notify::new(),
            waker: AtomicWaker::new(),
            poll_ready_count: AtomicUsize::new(0),
            call_count: AtomicUsize::new(0),
        });

        (
            Self {
                is_instance_ready: false,
                gate: Arc::clone(&gate),
            },
            gate,
        )
    }
}

impl FailingReadyService {
    /// Creates a failing-readiness service together with its `Service::call` invocation counter.
    fn new() -> (Self, Arc<AtomicUsize>) {
        let call_count = Arc::new(AtomicUsize::new(0));
        (
            Self {
                call_count: Arc::clone(&call_count),
            },
            call_count,
        )
    }
}

#[cfg(feature = "http1")]
impl FailingBodyService {
    /// Creates a failing-body service together with the trigger that releases its mid-stream error.
    fn new() -> (Self, Sender<()>) {
        let (sender, receiver) = oneshot::channel();
        (
            Self {
                error_gate: Arc::new(Mutex::new(Some(receiver))),
            },
            sender,
        )
    }
}

impl LocalStream {
    /// Wraps `inner` as a `!Send` stream.
    fn new(inner: DuplexStream) -> Self {
        Self {
            inner,
            _not_send: PhantomData,
        }
    }
}

impl Clone for CloneTrackingService {
    fn clone(&self) -> Self {
        self.clone_count.fetch_add(1, Ordering::SeqCst);

        Self {
            local_call_count: self.local_call_count,
            clone_count: Arc::clone(&self.clone_count),
        }
    }
}

impl Clone for GatedReadyService {
    fn clone(&self) -> Self {
        Self {
            is_instance_ready: false,
            gate: Arc::clone(&self.gate),
        }
    }
}

impl Service<Request<Incoming>> for CloneTrackingService {
    /// Response body reporting the per-instance `local_call_count` observed during handling.
    type Response = Response<Full<Bytes>>;

    /// The clone-tracking service never fails.
    type Error = Infallible;

    /// Immediately ready response future.
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: Request<Incoming>) -> Self::Future {
        self.local_call_count += 1;

        future::ready(Ok(Response::new(Full::new(Bytes::from(
            self.local_call_count.to_string(),
        )))))
    }
}

impl Service<Request<Incoming>> for GatedReadyService {
    /// Response carrying the attached peer address once ready.
    type Response = Response<Full<Bytes>>;

    /// Returns a contract-violation error if `call` is invoked before `poll_ready` succeeds.
    type Error = IoError;

    /// Immediately ready response future once `call` is reached.
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.gate.poll_ready_count.fetch_add(1, Ordering::SeqCst);

        if self.gate.is_open.load(Ordering::SeqCst) {
            self.is_instance_ready = true;
            return Poll::Ready(Ok(()));
        }

        self.gate.waker.register(ctx.waker());
        self.gate.entered.notify_one();

        if self.gate.is_open.load(Ordering::SeqCst) {
            self.is_instance_ready = true;
            return Poll::Ready(Ok(()));
        }

        Poll::Pending
    }

    fn call(&mut self, request: Request<Incoming>) -> Self::Future {
        self.gate.call_count.fetch_add(1, Ordering::SeqCst);

        if !self.is_instance_ready {
            return future::ready(Err(IoError::other(
                "service call invoked before poll_ready returned Ready",
            )));
        }

        self.is_instance_ready = false;
        future::ready(Ok(support::peer_response(&request)))
    }
}

impl Service<Request<Incoming>> for FailingReadyService {
    /// Response type that should never be produced because `poll_ready` always errors.
    type Response = Response<Full<Bytes>>;

    /// Synthetic readiness failure returned by `poll_ready`.
    type Error = IoError;

    /// Immediately ready response future if `call` were erroneously reached.
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Err(IoError::other("service not ready")))
    }

    fn call(&mut self, request: Request<Incoming>) -> Self::Future {
        self.call_count.fetch_add(1, Ordering::SeqCst);
        future::ready(Ok(support::peer_response(&request)))
    }
}

#[cfg(feature = "http1")]
impl Service<Request<Incoming>> for FailingService {
    /// Response type is never constructed.
    type Response = Response<Full<Bytes>>;

    /// Synthetic failure returned for every request.
    type Error = IoError;

    /// Immediately ready failing future.
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: Request<Incoming>) -> Self::Future {
        future::ready(Err(IoError::other("service failed")))
    }
}

#[cfg(feature = "http1")]
impl Service<Request<Incoming>> for FailingBodyService {
    /// Streaming response whose body errors mid-transmission.
    type Response = Response<FailingBody>;

    /// The service itself succeeds; the failure occurs while polling the response body.
    type Error = Infallible;

    /// Immediately ready response future returning a failing body stream.
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: Request<Incoming>) -> Self::Future {
        let error_gate = self
            .error_gate
            .try_lock()
            .ok()
            .and_then(|mut guard| guard.take());

        future::ready(Ok(Response::new(FailingBody {
            has_yielded_chunk: false,
            error_gate,
        })))
    }
}

#[cfg(feature = "http1")]
impl Body for FailingBody {
    /// Byte chunk emitted before the stream fails.
    type Data = Bytes;

    /// Synthetic I/O error surfaced during body polling.
    type Error = IoError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        ctx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if !self.has_yielded_chunk {
            self.has_yielded_chunk = true;
            return Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"partial")))));
        }

        if let Some(error_gate) = self.error_gate.as_mut() {
            let _ = std_task::ready!(Pin::new(error_gate).poll(ctx));
            self.error_gate = None;
        }

        Poll::Ready(Some(Err(IoError::other("body stream failed"))))
    }
}

/// A single [`Server`] handling concurrent IPv4 and IPv6 connections must bind [`ConnectionInfo`]
/// strictly per connection without cross-contaminating interleaved requests.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn isolates_peer_info_across_concurrent_ipv4_and_ipv6_connections() -> TestResult {
    let (ipv4_client_stream, ipv4_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (ipv6_client_stream, ipv6_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut server = Server::new(ConnectionBuilder::new(), EchoPeer);

    let ipv4_receiver =
        support::spawn_connection(server.handle(ipv4_server_stream, support::PEER_ADDRESS_IPV4));

    let ipv6_receiver =
        support::spawn_connection(server.handle(ipv6_server_stream, support::PEER_ADDRESS_IPV6));

    let mut ipv4_client = ProtocolClient::connect(ipv4_client_stream).await?;
    let mut ipv6_client = ProtocolClient::connect(ipv6_client_stream).await?;

    let first_ipv4 = ipv4_client.get("/").await?;
    let first_ipv6 = ipv6_client.get("/").await?;
    let second_ipv4 = ipv4_client.get("/").await?;
    let second_ipv6 = ipv6_client.get("/").await?;

    assert_eq!(
        first_ipv4,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    assert_eq!(
        second_ipv4,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    assert_eq!(
        first_ipv6,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV6)
    );

    assert_eq!(
        second_ipv6,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV6)
    );

    ipv4_client.close().await?;
    ipv6_client.close().await?;

    support::with_timeout(ipv4_receiver).await???;
    support::with_timeout(ipv6_receiver).await???;
    Ok(())
}

/// [`Server`] must clone its service once per handled connection and the service adaptor must clone
/// it again per request, preventing mutations on `&mut self` from leaking across requests.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn clones_service_per_connection_and_per_request() -> TestResult {
    let (service, clone_count) = CloneTrackingService::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    let (first_client_stream, first_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let first_receiver =
        support::spawn_connection(server.handle(first_server_stream, support::PEER_ADDRESS_IPV4));

    let mut first_client = ProtocolClient::connect(first_client_stream).await?;
    let first_body = first_client.get("/").await?;
    let second_body = first_client.get("/").await?;

    assert_eq!(first_body, b"1");
    assert_eq!(second_body, b"1");

    let (second_client_stream, second_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let second_receiver =
        support::spawn_connection(server.handle(second_server_stream, support::PEER_ADDRESS_IPV6));

    let mut second_client = ProtocolClient::connect(second_client_stream).await?;
    let third_body = second_client.get("/").await?;
    assert_eq!(third_body, b"1");

    // 2 per-connection clones in `Server::handle` + 3 per-request clones in `HyperServiceAdaptor`.
    assert_eq!(clone_count.load(Ordering::SeqCst), 5);

    first_client.close().await?;
    second_client.close().await?;

    support::with_timeout(first_receiver).await???;
    support::with_timeout(second_receiver).await???;
    Ok(())
}

/// The service adaptor must poll `tower::Service::poll_ready` until ready before invoking
/// `Service::call`, allowing backpressured services to park without violating Tower's readiness
/// contract.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn awaits_service_poll_ready_before_calling_service() -> TestResult {
    let (client_stream, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (service, gate) = GatedReadyService::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    let result_receiver =
        support::spawn_connection(server.handle(server_stream, support::PEER_ADDRESS_IPV4));

    let mut client = ProtocolClient::connect(client_stream).await?;

    let response_task = tokio::spawn(async move {
        let body = client.get("/").await?;
        client.close().await?;
        Ok::<Vec<u8>, TestError>(body)
    });

    support::with_timeout(gate.entered.notified()).await?;
    assert_eq!(gate.call_count.load(Ordering::SeqCst), 0);

    gate.open();

    let body = support::with_timeout(response_task).await???;

    assert_eq!(
        body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    assert!(gate.poll_ready_count.load(Ordering::SeqCst) >= 2);
    assert_eq!(gate.call_count.load(Ordering::SeqCst), 1);

    support::with_timeout(result_receiver).await???;
    Ok(())
}

/// An error returned by `tower::Service::poll_ready` must propagate directly to the HTTP/1
/// connection without ever invoking `Service::call`.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http1")]
#[tokio::test]
async fn propagates_service_poll_ready_error_without_calling_service() -> TestResult {
    let (mut client, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (service, call_count) = FailingReadyService::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    let result_receiver =
        support::spawn_connection(server.handle(server_stream, support::PEER_ADDRESS_IPV4));

    client
        .write_all(support::HTTP1_GET_REQUEST.as_bytes())
        .await?;

    let connection_outcome = support::with_timeout(result_receiver).await??;

    let error = match connection_outcome {
        Ok(()) => return Err("connection unexpectedly succeeded after poll_ready error".into()),
        Err(error) => error,
    };

    assert!(support::has_error_in_chain(
        error.as_ref(),
        "service not ready"
    ));

    let mut received = Vec::new();
    support::with_timeout(client.read_to_end(&mut received)).await??;
    assert!(received.is_empty());
    assert_eq!(call_count.load(Ordering::SeqCst), 0);
    Ok(())
}

/// An error returned by `tower::Service::poll_ready` on an HTTP/2-only server must reset the
/// stream without ever invoking `Service::call`.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(not(feature = "http1"))]
#[tokio::test]
async fn propagates_service_poll_ready_error_without_calling_service() -> TestResult {
    let (client_stream, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (service, call_count) = FailingReadyService::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    let result_receiver =
        support::spawn_connection(server.handle(server_stream, support::PEER_ADDRESS_IPV4));

    let mut client = ProtocolClient::connect(client_stream).await?;
    assert!(client.get("/").await.is_err());
    assert_eq!(call_count.load(Ordering::SeqCst), 0);

    client.close().await?;
    support::with_timeout(result_receiver).await???;
    Ok(())
}

/// A failing `tower::Service` must propagate its error through both [`hyserver::Connection`] and
/// [`hyserver::UpgradableConnection`] on HTTP/1 without synthesizing an HTTP response.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http1")]
#[tokio::test]
async fn propagates_service_errors_on_connection_and_upgradable_connection() -> TestResult {
    let mut server = Server::new(ConnectionBuilder::new(), FailingService);

    // Regular `Connection` returned by `Server::handle`.
    let (mut regular_client, regular_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let regular_receiver =
        support::spawn_connection(server.handle(regular_server_stream, support::PEER_ADDRESS_IPV4));

    regular_client
        .write_all(support::HTTP1_GET_REQUEST.as_bytes())
        .await?;

    let regular_outcome = support::with_timeout(regular_receiver).await??;

    let regular_error = match regular_outcome {
        Ok(()) => return Err("regular connection unexpectedly resolved successfully".into()),
        Err(error) => error,
    };

    assert!(support::has_error_in_chain(
        regular_error.as_ref(),
        "service failed"
    ));

    let mut regular_received = Vec::new();
    support::with_timeout(regular_client.read_to_end(&mut regular_received)).await??;
    assert!(regular_received.is_empty());

    // `UpgradableConnection` returned by `Server::handle_upgradable`.
    let (mut upgradable_client, upgradable_server_stream) =
        io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let upgradable_receiver = support::spawn_connection(
        server.handle_upgradable(upgradable_server_stream, support::PEER_ADDRESS_IPV4),
    );

    upgradable_client
        .write_all(support::HTTP1_GET_REQUEST.as_bytes())
        .await?;

    let upgradable_outcome = support::with_timeout(upgradable_receiver).await??;

    let upgradable_error = match upgradable_outcome {
        Ok(()) => return Err("upgradable connection unexpectedly resolved successfully".into()),
        Err(error) => error,
    };

    assert!(support::has_error_in_chain(
        upgradable_error.as_ref(),
        "service failed"
    ));

    let mut upgradable_received = Vec::new();
    support::with_timeout(upgradable_client.read_to_end(&mut upgradable_received)).await??;
    assert!(upgradable_received.is_empty());
    Ok(())
}

/// An error returned while streaming a response body must surface through the connection future as
/// an error containing the underlying body failure.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http1")]
#[tokio::test]
async fn propagates_response_body_error_to_connection() -> TestResult {
    let (mut client, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (service, error_trigger) = FailingBodyService::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    let result_receiver =
        support::spawn_connection(server.handle(server_stream, support::PEER_ADDRESS_IPV4));

    client
        .write_all(support::HTTP1_GET_REQUEST.as_bytes())
        .await?;

    // Wait until the initial chunked frame is flushed to the client before injecting the body
    // failure so Hyper cannot fold the error ahead of the first frame.
    let mut partial = Vec::new();
    let mut chunk = [0_u8; 256];

    while !String::from_utf8_lossy(&partial).contains("partial") {
        let bytes_read = support::with_timeout(client.read(&mut chunk)).await??;
        assert!(bytes_read > 0);
        partial.extend_from_slice(chunk.get(..bytes_read).ok_or("read length out of bounds")?);
    }

    let _ = error_trigger.send(());

    let connection_outcome = support::with_timeout(result_receiver).await??;

    let error = match connection_outcome {
        Ok(()) => return Err("connection unexpectedly succeeded after body error".into()),
        Err(error) => error,
    };

    assert!(support::has_error_in_chain(
        error.as_ref(),
        "body stream failed"
    ));

    let mut trailing = Vec::new();
    support::with_timeout(client.read_to_end(&mut trailing)).await??;
    assert!(!String::from_utf8_lossy(&trailing).contains("0\r\n\r\n"));
    Ok(())
}

/// [`Server::handle`] must serve `!Send` streams for raw streams (and `Tls` transports when the
/// `tls` feature is enabled), preserving the documented contract that [`hyserver::Transport`] does
/// not require `Send`.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn serves_non_send_stream_over_plain_and_tls_transport() -> TestResult {
    let local_set = LocalSet::new();

    local_set
        .run_until(async {
            let mut server = Server::new(ConnectionBuilder::new(), EchoPeer);

            // Plain `!Send` stream.
            let (plain_client_stream, plain_server_stream) =
                io::duplex(support::DUPLEX_BUFFER_CAPACITY);

            let plain_connection = server.handle(
                LocalStream::new(plain_server_stream),
                support::PEER_ADDRESS_IPV4,
            );

            let (plain_sender, plain_receiver) = oneshot::channel();

            task::spawn_local(async move {
                let connection = pin!(plain_connection);
                let _ = plain_sender.send(connection.await);
            });

            let mut plain_client = ProtocolClient::connect(plain_client_stream).await?;
            let plain_body = plain_client.get("/").await?;

            assert_eq!(
                plain_body,
                support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
            );

            plain_client.close().await?;
            support::with_timeout(plain_receiver).await???;

            // TLS-wrapped `!Send` stream when the `tls` feature is enabled.
            #[cfg(feature = "tls")]
            {
                let fixture = TlsFixture::new("localhost", &[])?;
                let connector = fixture.client_connector(&[])?;
                let (tls_client_raw, tls_server_stream) =
                    io::duplex(support::DUPLEX_BUFFER_CAPACITY);

                let tls_handshake = server.handle(
                    Tls(fixture.server_config(), LocalStream::new(tls_server_stream)),
                    support::PEER_ADDRESS_IPV6,
                );

                let (tls_sender, tls_receiver) = oneshot::channel();

                task::spawn_local(async move {
                    let handshake = pin!(tls_handshake);

                    let connection = match handshake.await {
                        Ok(connection) => connection,
                        Err(error) => {
                            let _ = tls_sender.send(Err(error.into()));
                            return;
                        }
                    };

                    let connection = pin!(connection);
                    let _ = tls_sender.send(connection.await);
                });

                let tls_stream = support::with_timeout(
                    connector.connect(support::server_name("localhost")?, tls_client_raw),
                )
                .await??;

                let mut tls_client = ProtocolClient::connect(tls_stream).await?;
                let tls_body = tls_client.get("/").await?;

                assert_eq!(
                    tls_body,
                    support::expected_peer_bytes(support::PEER_ADDRESS_IPV6)
                );

                tls_client.close().await?;
                support::with_timeout(tls_receiver).await???;
            }

            Ok(())
        })
        .await
}

/// An axum [`Router`] using `Extension<ConnectionInfo>` must integrate directly with [`Server`]
/// and extract the connection's peer address.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn serves_axum_router_with_connection_info_extension() -> TestResult {
    let router: Router = Router::new().route("/peer", routing::get(axum_peer_handler));
    let (client_stream, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut server = Server::new(ConnectionBuilder::new(), router);

    let result_receiver =
        support::spawn_connection(server.handle(server_stream, support::PEER_ADDRESS_IPV4));

    let mut client = ProtocolClient::connect(client_stream).await?;
    let body = client.get("/peer").await?;

    assert_eq!(
        body,
        format!("axum:{}", support::PEER_ADDRESS_IPV4).as_bytes()
    );

    client.close().await?;
    support::with_timeout(result_receiver).await???;
    Ok(())
}

/// Axum handler reading [`ConnectionInfo`] via axum's `Extension` extractor.
async fn axum_peer_handler(Extension(info): Extension<ConnectionInfo>) -> String {
    format!("axum:{}", info.peer_addr())
}

impl AsyncRead for LocalStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        ctx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<Result<(), IoError>> {
        Pin::new(&mut self.inner).poll_read(ctx, buffer)
    }
}

impl AsyncWrite for LocalStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        ctx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<Result<usize, IoError>> {
        Pin::new(&mut self.inner).poll_write(ctx, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Result<(), IoError>> {
        Pin::new(&mut self.inner).poll_flush(ctx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Result<(), IoError>> {
        Pin::new(&mut self.inner).poll_shutdown(ctx)
    }
}
