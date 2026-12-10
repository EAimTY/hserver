//! Deterministic graceful shutdown tests for [`hyserver::Connection`] and
//! [`hyserver::UpgradableConnection`] across HTTP/1 and HTTP/2.

use crate::support::{self, TestResult};
use http::{Request, Response};
use http_body_util::Full;
use hyper::body::Bytes;
use hyserver::{ConnectionBuilder, Incoming, Server};
use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{io, sync::Notify};
use tower_service::Service;
#[cfg(feature = "http1")]
use {
    crate::support::EchoPeer,
    tokio::io::{AsyncReadExt as _, AsyncWriteExt as _},
};
#[cfg(feature = "http2")]
use {crate::support::Http2Client, http::StatusCode};

/// Service modeling an in-flight request: signals entry, then completes only after a release
/// permit is granted.
#[derive(Clone)]
struct GatedService {
    /// Signaled once the request enters the service.
    entered: Arc<Notify>,

    /// Waited on before completing the response.
    release: Arc<Notify>,
}

impl GatedService {
    /// Creates the gated service together with its entry and release notifiers.
    fn new() -> (Self, Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        (
            Self {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
            entered,
            release,
        )
    }
}

impl Service<Request<Incoming>> for GatedService {
    /// Response carrying the attached peer address once released.
    type Response = Response<Full<Bytes>>;

    /// The gated service never fails.
    type Error = Infallible;

    /// Asynchronous response future waiting on `release`.
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Incoming>) -> Self::Future {
        let entered = Arc::clone(&self.entered);
        let release = Arc::clone(&self.release);

        Box::pin(async move {
            entered.notify_one();
            release.notified().await;
            Ok(support::peer_response(&request))
        })
    }
}

/// [`hyserver::Connection::graceful_shutdown`] must keep an in-flight HTTP/1 request alive until it
/// completes, deliver the response, and close the connection immediately afterward without serving
/// further requests.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http1")]
#[tokio::test]
async fn http1_connection_drains_in_flight_request_before_closing() -> TestResult {
    let (mut client, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (service, entered, release) = GatedService::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    let mut shutdown = support::spawn_connection_with_shutdown(
        server.handle(server_stream, support::PEER_ADDRESS_IPV4),
    );

    client
        .write_all(support::HTTP1_GET_REQUEST.as_bytes())
        .await?;

    support::with_timeout(entered.notified()).await?;

    shutdown.trigger_and_wait().await?;
    shutdown.assert_still_running().await;

    release.notify_one();

    let response = support::with_timeout(support::http1_response(&mut client)).await??;

    assert_eq!(
        response.body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    let mut trailing = Vec::new();
    support::with_timeout(client.read_to_end(&mut trailing)).await??;
    assert!(trailing.is_empty());

    shutdown.finish().await??;
    Ok(())
}

/// [`hyserver::Connection::graceful_shutdown`] must promptly close an idle HTTP/1 keep-alive
/// connection with a clean outcome.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http1")]
#[tokio::test]
async fn http1_connection_closes_idle_keep_alive_connection() -> TestResult {
    let (mut client, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut server = Server::new(ConnectionBuilder::new(), EchoPeer);

    let shutdown = support::spawn_connection_with_shutdown(
        server.handle(server_stream, support::PEER_ADDRESS_IPV4),
    );

    let response = support::with_timeout(support::http1_roundtrip(
        &mut client,
        support::HTTP1_GET_REQUEST,
    ))
    .await??;

    assert_eq!(
        response.body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    shutdown.trigger_and_wait().await?;

    let mut trailing = Vec::new();
    support::with_timeout(client.read_to_end(&mut trailing)).await??;
    assert!(trailing.is_empty());

    shutdown.finish().await??;
    Ok(())
}

/// [`hyserver::UpgradableConnection::graceful_shutdown`] must drain an in-flight HTTP/1 request
/// before closing and promptly terminate an idle keep-alive connection.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http1")]
#[tokio::test]
async fn upgradable_connection_drains_in_flight_and_closes_idle() -> TestResult {
    // In-flight drain on `UpgradableConnection`.
    let (mut active_client, active_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (gated_service, entered, release) = GatedService::new();
    let mut active_server = Server::new(ConnectionBuilder::new(), gated_service);

    let mut active_shutdown = support::spawn_connection_with_shutdown(
        active_server.handle_upgradable(active_server_stream, support::PEER_ADDRESS_IPV4),
    );

    active_client
        .write_all(support::HTTP1_GET_REQUEST.as_bytes())
        .await?;

    support::with_timeout(entered.notified()).await?;

    active_shutdown.trigger_and_wait().await?;
    active_shutdown.assert_still_running().await;

    release.notify_one();

    let active_response =
        support::with_timeout(support::http1_response(&mut active_client)).await??;

    assert_eq!(
        active_response.body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    let mut active_trailing = Vec::new();
    support::with_timeout(active_client.read_to_end(&mut active_trailing)).await??;
    assert!(active_trailing.is_empty());
    active_shutdown.finish().await??;

    // Idle close on `UpgradableConnection`.
    let (mut idle_client, idle_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut idle_server = Server::new(ConnectionBuilder::new(), EchoPeer);

    let idle_shutdown = support::spawn_connection_with_shutdown(
        idle_server.handle_upgradable(idle_server_stream, support::PEER_ADDRESS_IPV4),
    );

    let idle_response = support::with_timeout(support::http1_roundtrip(
        &mut idle_client,
        support::HTTP1_GET_REQUEST,
    ))
    .await??;

    assert_eq!(
        idle_response.body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    idle_shutdown.trigger_and_wait().await?;

    let mut idle_trailing = Vec::new();
    support::with_timeout(idle_client.read_to_end(&mut idle_trailing)).await??;
    assert!(idle_trailing.is_empty());
    idle_shutdown.finish().await??;
    Ok(())
}

/// [`hyserver::Connection::graceful_shutdown`] over HTTP/2 must allow an in-flight stream to finish
/// after sending `GOAWAY`, reject new streams afterward, and resolve the server connection cleanly.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http2")]
#[tokio::test]
async fn http2_connection_drains_in_flight_stream_and_rejects_new_streams() -> TestResult {
    let (client_stream, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (service, entered, release) = GatedService::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    let mut shutdown = support::spawn_connection_with_shutdown(
        server.handle(server_stream, support::PEER_ADDRESS_IPV4),
    );

    let mut client = Http2Client::connect(client_stream).await?;

    let request = Request::builder()
        .uri("http://hyserver.test/in-flight")
        .body(())?;

    let mut ready_sender = support::with_timeout(client.clone_sender()?.ready()).await??;
    let (response_future, _body_stream) = ready_sender.send_request(request, true)?;

    support::with_timeout(entered.notified()).await?;

    shutdown.trigger_and_wait().await?;
    shutdown.assert_still_running().await;

    release.notify_one();

    let response = support::http2_read_response(response_future).await?;
    assert_eq!(response.status, StatusCode::OK);

    assert_eq!(
        response.body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    shutdown.finish().await??;

    let follow_up_request = Request::builder()
        .uri("http://hyserver.test/after")
        .body(())?;

    let follow_up_outcome =
        support::http2_exchange(client.sender_mut()?, follow_up_request, None).await;

    assert!(follow_up_outcome.is_err());

    let _ = client.close().await?;
    Ok(())
}
