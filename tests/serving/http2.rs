//! HTTP/2 multiplexing, builder configuration, default timer, stream error isolation, and
//! single-protocol rejection tests.

use crate::support::{self, EchoPeer, Http2Client, TestError, TestResult};
use futures::future as futures_future;
use h2::client;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::{Error as HyperError, body::Bytes};
use hyserver::{ConnectionBuilder, ConnectionInfo, Incoming, Server};
use std::{
    future::Future,
    io::Error as IoError,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io;
use tower_service::Service;
#[cfg(not(feature = "http1"))]
use {
    crate::support::CountingEchoPeer,
    std::sync::atomic::Ordering,
    tokio::io::{AsyncReadExt as _, AsyncWriteExt as _},
};

/// Service echoing peer address, request path, and collected body, or failing on `/fail`.
#[derive(Clone)]
struct SelectiveHttp2Service;

impl Service<Request<Incoming>> for SelectiveHttp2Service {
    /// Summary response body carrying peer address, path, and request body bytes.
    type Response = Response<Full<Bytes>>;

    /// Fails with a synthetic error for `/fail` or propagates body read errors.
    type Error = TestError;

    /// Asynchronous response future collecting the request body.
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Incoming>) -> Self::Future {
        Box::pin(async move {
            if request.uri().path() == "/fail" {
                return Err(IoError::other("http2 stream service failed").into());
            }

            let peer_text = request.extensions().get::<ConnectionInfo>().map_or_else(
                || "missing connection info".to_owned(),
                |info| info.peer_addr().to_string(),
            );
            let path = request.uri().path().to_owned();
            let body_bytes = support::collect_incoming_body(request.into_body()).await?;
            let body_text = String::from_utf8(body_bytes)?;

            Ok(Response::new(Full::new(Bytes::from(format!(
                "{peer_text}|{path}|{body_text}"
            )))))
        })
    }
}

/// Auto-detected HTTP/2 must serve concurrent multiplexed streams with peer metadata and incoming
/// request bodies intact, and finish the server connection cleanly once the client closes.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn serves_multiplexed_requests_with_peer_info_and_body() -> TestResult {
    let (client_stream, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut server = Server::new(ConnectionBuilder::new(), SelectiveHttp2Service);
    let connection = server.handle(server_stream, support::PEER_ADDRESS_IPV4);
    let result_receiver = support::spawn_connection(connection);

    let mut client = Http2Client::connect(client_stream).await?;
    let mut first_sender = client.clone_sender()?;
    let mut second_sender = client.clone_sender()?;

    let first_request = Request::builder()
        .method(Method::POST)
        .uri("http://hyserver.test/stream-one")
        .body(())?;

    let second_request = Request::builder()
        .method(Method::POST)
        .uri("http://hyserver.test/stream-two")
        .body(())?;

    let (first_result, second_result) = futures_future::join(
        support::http2_exchange(&mut first_sender, first_request, Some(b"payload-one")),
        support::http2_exchange(&mut second_sender, second_request, Some(b"payload-two")),
    )
    .await;

    let first_response = first_result?;
    let second_response = second_result?;

    assert_eq!(first_response.status, StatusCode::OK);

    assert_eq!(
        first_response.body,
        format!("{}|/stream-one|payload-one", support::PEER_ADDRESS_IPV4).as_bytes()
    );

    assert_eq!(second_response.status, StatusCode::OK);

    assert_eq!(
        second_response.body,
        format!("{}|/stream-two|payload-two", support::PEER_ADDRESS_IPV4).as_bytes()
    );

    drop(first_sender);
    drop(second_sender);
    client.close().await??;
    support::with_timeout(result_receiver).await???;
    Ok(())
}

/// Configuration applied through [`ConnectionBuilder::http2`] must be advertised in the server's
/// HTTP/2 `SETTINGS` frame and observed by the remote peer.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn applies_connection_builder_configuration() -> TestResult {
    const CONFIGURED_MAX_CONCURRENT_STREAMS: u32 = 7;

    let (client_stream, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut connection_builder = ConnectionBuilder::new();

    connection_builder
        .http2()
        .max_concurrent_streams(CONFIGURED_MAX_CONCURRENT_STREAMS)
        .enable_connect_protocol();

    let mut server = Server::new(connection_builder, EchoPeer);
    let connection = server.handle(server_stream, support::PEER_ADDRESS_IPV4);
    let result_receiver = support::spawn_connection(connection);

    let mut client = Http2Client::connect(client_stream).await?;
    let request = Request::builder().uri("http://hyserver.test/").body(())?;
    let response = support::http2_exchange(client.sender_mut()?, request, None).await?;

    assert_eq!(response.status, StatusCode::OK);

    assert_eq!(
        response.body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    // Completing the first response guarantees the client has processed the server's preface
    // SETTINGS frame.
    assert_eq!(
        client.sender()?.current_max_send_streams(),
        CONFIGURED_MAX_CONCURRENT_STREAMS as usize
    );

    assert!(client.sender()?.is_extended_connect_protocol_enabled());

    client.close().await??;
    support::with_timeout(result_receiver).await???;
    Ok(())
}

/// [`ConnectionBuilder::new`] must install a Tokio timer for HTTP/2 by default so configuring
/// `keep_alive_interval` and `keep_alive_timeout` closes an unresponsive peer with a timeout error
/// instead of panicking.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test(start_paused = true)]
async fn default_timer_enforces_keep_alive_timeout() -> TestResult {
    let (client_stream, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut connection_builder = ConnectionBuilder::new();

    connection_builder
        .http2()
        .keep_alive_interval(support::TIMER_TEST_DURATION)
        .keep_alive_timeout(support::TIMER_TEST_DURATION);

    let mut server = Server::new(connection_builder, EchoPeer);
    let connection = server.handle(server_stream, support::PEER_ADDRESS_IPV4);
    let result_receiver = support::spawn_connection(connection);

    // Hold both halves without polling the client connection so the server's keep-alive PING goes
    // unacknowledged.
    let (_request_sender, _http2_connection) =
        support::with_timeout(client::handshake(client_stream)).await??;

    let connection_result = support::with_timeout(result_receiver).await??;

    let error = match connection_result {
        Ok(()) => return Err("connection future unexpectedly resolved successfully".into()),
        Err(error) => error,
    };

    let hyper_error = error
        .downcast_ref::<HyperError>()
        .ok_or("expected a hyper timeout error")?;

    assert!(hyper_error.is_timeout());
    Ok(())
}

/// A service error on an HTTP/2 stream must reset only the failing stream while leaving the
/// connection healthy for subsequent requests and a clean teardown.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn service_error_resets_stream_without_breaking_sibling_requests() -> TestResult {
    let (client_stream, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut server = Server::new(ConnectionBuilder::new(), SelectiveHttp2Service);
    let connection = server.handle(server_stream, support::PEER_ADDRESS_IPV4);
    let result_receiver = support::spawn_connection(connection);

    let mut client = Http2Client::connect(client_stream).await?;

    let failing_request = Request::builder()
        .uri("http://hyserver.test/fail")
        .body(())?;

    let failing_outcome =
        support::http2_exchange(client.sender_mut()?, failing_request, None).await;

    assert!(failing_outcome.is_err());

    let healthy_request = Request::builder().uri("http://hyserver.test/ok").body(())?;

    let healthy_response =
        support::http2_exchange(client.sender_mut()?, healthy_request, None).await?;

    assert_eq!(healthy_response.status, StatusCode::OK);

    assert_eq!(
        healthy_response.body,
        format!("{}|/ok|", support::PEER_ADDRESS_IPV4).as_bytes()
    );

    client.close().await??;
    support::with_timeout(result_receiver).await???;
    Ok(())
}

/// When compiled with only the `http2` feature enabled, a plain HTTP/1.1 request must be rejected
/// without invoking the inner service.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(not(feature = "http1"))]
#[tokio::test]
async fn rejects_http1_request_when_http1_feature_is_disabled() -> TestResult {
    let (mut client, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (service, invocation_count) = CountingEchoPeer::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    let result_receiver =
        support::spawn_connection(server.handle(server_stream, support::PEER_ADDRESS_IPV4));

    client
        .write_all(b"GET / HTTP/1.1\r\nhost: hyserver.test\r\n\r\n")
        .await?;

    client.shutdown().await?;

    let connection_outcome = support::with_timeout(result_receiver).await??;
    assert!(connection_outcome.is_err());

    // An HTTP/2 server may emit its binary SETTINGS preface before failing the invalid HTTP/1
    // client preface, but it must never synthesize an HTTP/1 response or invoke the service.
    let mut received = Vec::new();
    support::with_timeout(client.read_to_end(&mut received)).await??;
    assert!(!received.starts_with(b"HTTP/1."));
    assert_eq!(invocation_count.load(Ordering::SeqCst), 0);
    Ok(())
}
