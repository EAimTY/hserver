//! HTTP/1 serving, builder configuration, default timer, upgrade, and single-protocol rejection
//! tests.

use crate::support::{self, EchoPeer, TestError, TestResult, UpgradeEcho};
use http::{Request, Response};
use http_body_util::Full;
use hyper::{Error as HyperError, body::Bytes};
use hyserver::{ConnectionBuilder, ConnectionInfo, Incoming, Server};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{self, AsyncReadExt as _, AsyncWriteExt as _};
use tower_service::Service;
#[cfg(not(feature = "http2"))]
use {crate::support::CountingEchoPeer, std::sync::atomic::Ordering};

/// Service that echoes peer address, request metadata, and the full incoming request body.
#[derive(Clone)]
struct EchoRequestMetadata;

impl Service<Request<Incoming>> for EchoRequestMetadata {
    /// Textual summary combining peer address, method, path, header value, and body bytes.
    type Response = Response<Full<Bytes>>;

    /// Propagates body collection errors.
    type Error = TestError;

    /// Asynchronous response future reading the incoming request body.
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _ctx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Incoming>) -> Self::Future {
        Box::pin(async move {
            let peer_text = request.extensions().get::<ConnectionInfo>().map_or_else(
                || "missing connection info".to_owned(),
                |info| info.peer_addr().to_string(),
            );
            let method = request.method().to_string();
            let path = request.uri().path().to_owned();

            let trace_header = request
                .headers()
                .get("x-trace-id")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("none")
                .to_owned();

            let body_bytes = support::collect_incoming_body(request.into_body()).await?;
            let body_text = String::from_utf8(body_bytes)?;
            let summary = format!("{peer_text}|{method}|{path}|{trace_header}|{body_text}");

            Ok(Response::new(Full::new(Bytes::from(summary))))
        })
    }
}

/// Sequential HTTP/1.1 requests over one keep-alive connection must preserve request metadata,
/// headers, incoming bodies, and attached [`ConnectionInfo`], and finish cleanly when the client
/// closes the stream.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn serves_keep_alive_requests_with_peer_info_and_body() -> TestResult {
    let (mut client, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut server = Server::new(ConnectionBuilder::new(), EchoRequestMetadata);
    let connection = server.handle(server_stream, support::PEER_ADDRESS_IPV4);
    let result_receiver = support::spawn_connection(connection);

    let first_request = "GET /first HTTP/1.1\r\nhost: hyserver.test\r\nx-trace-id: alpha\r\n\r\n";

    let first_response =
        support::with_timeout(support::http1_roundtrip(&mut client, first_request)).await??;

    assert!(first_response.head.starts_with("HTTP/1.1 200 OK\r\n"));

    let expected_first = format!("{}|GET|/first|alpha|", support::PEER_ADDRESS_IPV4);
    assert_eq!(first_response.body, expected_first.as_bytes());

    let second_request = concat!(
        "POST /submit HTTP/1.1\r\n",
        "host: hyserver.test\r\n",
        "x-trace-id: beta\r\n",
        "content-length: 15\r\n",
        "\r\n",
        "request-payload",
    );

    let second_response =
        support::with_timeout(support::http1_roundtrip(&mut client, second_request)).await??;

    assert!(second_response.head.starts_with("HTTP/1.1 200 OK\r\n"));

    let expected_second = format!(
        "{}|POST|/submit|beta|request-payload",
        support::PEER_ADDRESS_IPV4
    );

    assert_eq!(second_response.body, expected_second.as_bytes());

    client.shutdown().await?;
    support::with_timeout(result_receiver).await???;
    Ok(())
}

/// Configuration applied through [`ConnectionBuilder::http1`] must take effect on served
/// connections, verified through title-cased response headers and disabled keep-alive closing the
/// stream after one response.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn applies_connection_builder_configuration() -> TestResult {
    let (mut client, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut connection_builder = ConnectionBuilder::new();

    connection_builder
        .http1()
        .title_case_headers(true)
        .keep_alive(false);

    let mut server = Server::new(connection_builder, EchoPeer);
    let connection = server.handle(server_stream, support::PEER_ADDRESS_IPV4);
    let result_receiver = support::spawn_connection(connection);

    let response = support::with_timeout(support::http1_roundtrip(
        &mut client,
        support::HTTP1_GET_REQUEST,
    ))
    .await??;

    assert!(response.head.contains("Content-Length"));
    assert!(!response.head.contains("content-length"));

    assert_eq!(
        response.body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    let mut trailing = Vec::new();
    support::with_timeout(client.read_to_end(&mut trailing)).await??;
    assert!(trailing.is_empty());

    support::with_timeout(result_receiver).await???;
    Ok(())
}

/// [`ConnectionBuilder::new`] must install a Tokio timer for HTTP/1 by default so setting
/// `header_read_timeout` without manually configuring a timer enforces the deadline instead of
/// panicking.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test(start_paused = true)]
async fn default_timer_enforces_header_read_timeout() -> TestResult {
    let (_client, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut connection_builder = ConnectionBuilder::new();

    connection_builder
        .http1()
        .header_read_timeout(support::TIMER_TEST_DURATION);

    let mut server = Server::new(connection_builder, EchoPeer);
    let connection = server.handle(server_stream, support::PEER_ADDRESS_IPV4);
    let connection_result = support::with_timeout(connection).await?;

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

/// [`Server::handle_upgradable`] must hand over the upgraded HTTP/1 transport so bidirectional I/O
/// succeeds after `101 Switching Protocols`, whereas [`Server::handle`] must withhold upgrade
/// handoff so `hyper::upgrade::on` fails on a regular [`hyserver::Connection`].
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn handle_upgradable_enables_upgrade_while_handle_withholds_it() -> TestResult {
    // Upgradable connection completes the upgrade and echoes payload over the raw transport.
    let (mut upgradable_client, upgradable_server_stream) =
        io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let (upgradable_service, upgradable_outcome) = UpgradeEcho::with_outcome_channel();
    let mut upgradable_server = Server::new(ConnectionBuilder::new(), upgradable_service);

    let upgradable_connection =
        upgradable_server.handle_upgradable(upgradable_server_stream, support::PEER_ADDRESS_IPV4);

    let upgradable_result_receiver = support::spawn_connection(upgradable_connection);

    let upgradable_response = support::with_timeout(support::http1_roundtrip(
        &mut upgradable_client,
        support::HTTP1_UPGRADE_REQUEST,
    ))
    .await??;

    assert!(upgradable_response.head.starts_with("HTTP/1.1 101"));
    assert!(support::with_timeout(upgradable_outcome).await??.is_ok());

    upgradable_client
        .write_all(support::UPGRADE_ECHO_PAYLOAD)
        .await?;

    let mut echoed = vec![0_u8; support::UPGRADE_ECHO_PAYLOAD.len()];
    support::with_timeout(upgradable_client.read_exact(&mut echoed)).await??;
    assert_eq!(echoed, support::UPGRADE_ECHO_PAYLOAD);

    upgradable_client.shutdown().await?;
    support::with_timeout(upgradable_result_receiver).await???;

    // Non-upgradable connection sends the response but withholds the underlying transport upgrade.
    let (mut plain_client, plain_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (plain_service, plain_outcome) = UpgradeEcho::with_outcome_channel();
    let mut plain_server = Server::new(ConnectionBuilder::new(), plain_service);
    let plain_connection = plain_server.handle(plain_server_stream, support::PEER_ADDRESS_IPV4);
    let plain_result_receiver = support::spawn_connection(plain_connection);

    let plain_response = support::with_timeout(support::http1_roundtrip(
        &mut plain_client,
        support::HTTP1_UPGRADE_REQUEST,
    ))
    .await??;

    assert!(plain_response.head.starts_with("HTTP/1.1 101"));
    assert!(support::with_timeout(plain_outcome).await??.is_err());

    plain_client.shutdown().await?;
    support::with_timeout(plain_result_receiver).await???;
    Ok(())
}

/// When compiled with only the `http1` feature enabled, an HTTP/2 prior-knowledge connection
/// preface must be rejected without invoking the inner service.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(not(feature = "http2"))]
#[tokio::test]
async fn rejects_http2_prior_knowledge_when_http2_feature_is_disabled() -> TestResult {
    let (mut client, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let (service, invocation_count) = CountingEchoPeer::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    let result_receiver =
        support::spawn_connection(server.handle(server_stream, support::PEER_ADDRESS_IPV4));

    client
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        .await?;
    client.shutdown().await?;

    let connection_outcome = support::with_timeout(result_receiver).await??;
    assert!(connection_outcome.is_err());
    assert_eq!(invocation_count.load(Ordering::SeqCst), 0);
    Ok(())
}
