//! TLS transport, ALPN HTTP/1 and HTTP/2 serving, TLS upgrade, handshake failure, certificate
//! rotation, and handshake cancellation tests.

#[cfg(feature = "http1")]
use crate::support::UpgradeEcho;
use crate::support::{self, CountingEchoPeer, EchoPeer, ProtocolClient, TestResult, TlsFixture};
use hyserver::{ConnectionBuilder, Server, Tls};
use std::{
    future::Future,
    io::{Error as IoError, ErrorKind},
    pin::pin,
    sync::atomic::Ordering,
};
use tokio::{
    io::{self, AsyncReadExt as _, AsyncWriteExt as _},
    sync::oneshot::{self, Receiver},
    time,
};
#[cfg(feature = "http2")]
use {
    crate::support::Http2Client,
    http::{Request, StatusCode},
};

/// A [`Tls`] transport handed to [`Server::handle`] must negotiate HTTP/1.1 over ALPN, preserve
/// [`ConnectionBuilder::http1`] settings and [`hyserver::ConnectionInfo`] across the handshake, and
/// close cleanly.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http1")]
#[tokio::test]
async fn serves_http1_after_handshake() -> TestResult {
    let fixture = TlsFixture::new("localhost", &[b"http/1.1"])?;
    let connector = fixture.client_connector(&[b"http/1.1"])?;
    let mut connection_builder = ConnectionBuilder::new();
    connection_builder.http1().title_case_headers(true);
    let mut server = Server::new(connection_builder, EchoPeer);

    let (client_raw, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let receiver = support::spawn_tls_connection(server.handle(
        Tls(fixture.server_config(), server_stream),
        support::PEER_ADDRESS_IPV4,
    ));

    let mut client =
        support::with_timeout(connector.connect(support::server_name("localhost")?, client_raw))
            .await??;

    assert_eq!(
        client.get_ref().1.alpn_protocol(),
        Some(b"http/1.1".as_slice())
    );

    let response = support::with_timeout(support::http1_roundtrip(
        &mut client,
        support::HTTP1_GET_REQUEST,
    ))
    .await??;

    assert!(response.head.contains("Content-Length"));

    assert_eq!(
        response.body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    client.shutdown().await?;
    support::with_timeout(receiver).await???;
    Ok(())
}

/// A [`Tls`] transport handed to [`Server::handle`] must negotiate HTTP/2 over ALPN, preserve
/// [`ConnectionBuilder::http2`] settings and [`hyserver::ConnectionInfo`] across the handshake, and
/// close cleanly.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http2")]
#[tokio::test]
async fn serves_http2_alpn_after_handshake() -> TestResult {
    const CONFIGURED_MAX_CONCURRENT_STREAMS: u32 = 9;

    let fixture = TlsFixture::new("localhost", &[b"h2", b"http/1.1"])?;
    let connector = fixture.client_connector(&[b"h2"])?;
    let mut connection_builder = ConnectionBuilder::new();

    connection_builder
        .http2()
        .max_concurrent_streams(CONFIGURED_MAX_CONCURRENT_STREAMS);

    let mut server = Server::new(connection_builder, EchoPeer);
    let (client_raw, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let receiver = support::spawn_tls_connection(server.handle(
        Tls(fixture.server_config(), server_stream),
        support::PEER_ADDRESS_IPV6,
    ));

    let tls_stream =
        support::with_timeout(connector.connect(support::server_name("localhost")?, client_raw))
            .await??;

    assert_eq!(
        tls_stream.get_ref().1.alpn_protocol(),
        Some(b"h2".as_slice())
    );

    let mut http2_client = Http2Client::connect(tls_stream).await?;
    let request = Request::builder().uri("https://localhost/").body(())?;

    let response = support::http2_exchange(http2_client.sender_mut()?, request, None).await?;
    assert_eq!(response.status, StatusCode::OK);

    assert_eq!(
        response.body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV6)
    );

    assert_eq!(
        http2_client.sender()?.current_max_send_streams(),
        CONFIGURED_MAX_CONCURRENT_STREAMS as usize
    );

    http2_client.close().await??;
    support::with_timeout(receiver).await???;
    Ok(())
}

/// A [`Tls`] transport handed to [`Server::handle_upgradable`] must complete the TLS handshake,
/// serve an HTTP/1 `101 Switching Protocols` upgrade over TLS, and exchange upgraded bytes cleanly.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[cfg(feature = "http1")]
#[tokio::test]
async fn upgradable_tls_completes_http1_upgrade_echo() -> TestResult {
    let fixture = TlsFixture::new("localhost", &[b"http/1.1"])?;
    let connector = fixture.client_connector(&[b"http/1.1"])?;
    let (client_raw, server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);
    let mut server = Server::new(ConnectionBuilder::new(), UpgradeEcho::new());

    let result_receiver = support::spawn_tls_connection(server.handle_upgradable(
        Tls(fixture.server_config(), server_stream),
        support::PEER_ADDRESS_IPV4,
    ));

    let mut client =
        support::with_timeout(connector.connect(support::server_name("localhost")?, client_raw))
            .await??;

    let response = support::with_timeout(support::http1_roundtrip(
        &mut client,
        support::HTTP1_UPGRADE_REQUEST,
    ))
    .await??;

    assert!(response.head.starts_with("HTTP/1.1 101"));

    client.write_all(support::UPGRADE_ECHO_PAYLOAD).await?;
    let mut echoed = vec![0_u8; support::UPGRADE_ECHO_PAYLOAD.len()];
    support::with_timeout(client.read_exact(&mut echoed)).await??;
    assert_eq!(echoed, support::UPGRADE_ECHO_PAYLOAD);

    client.shutdown().await?;
    support::with_timeout(result_receiver).await???;
    Ok(())
}

/// Both [`hyserver::TlsHandshake`] and [`hyserver::UpgradableTlsHandshake`] must surface handshake
/// I/O errors for invalid TLS bytes and premature EOF without ever invoking the inner service.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn handshake_failures_return_io_error_without_invoking_service() -> TestResult {
    let fixture = TlsFixture::new("localhost", &[])?;
    let (service, invocation_count) = CountingEchoPeer::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    // `TlsHandshake` receiving non-TLS plaintext bytes.
    let (mut invalid_client, invalid_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let invalid_receiver = spawn_handshake_outcome(server.handle(
        Tls(fixture.server_config(), invalid_server_stream),
        support::PEER_ADDRESS_IPV4,
    ));

    invalid_client.write_all(b"GET / HTTP/1.1\r\n\r\n").await?;
    drop(invalid_client);

    let invalid_error = support::with_timeout(invalid_receiver)
        .await??
        .err()
        .ok_or("expected TLS handshake failure for plaintext input")?;

    assert_eq!(invalid_error.kind(), ErrorKind::InvalidData);

    // `TlsHandshake` seeing immediate EOF before a ClientHello arrives.
    let (eof_client, eof_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let eof_receiver = spawn_handshake_outcome(server.handle(
        Tls(fixture.server_config(), eof_server_stream),
        support::PEER_ADDRESS_IPV4,
    ));

    drop(eof_client);

    let eof_error = support::with_timeout(eof_receiver)
        .await??
        .err()
        .ok_or("expected TLS handshake failure for premature EOF")?;

    assert_eq!(eof_error.kind(), ErrorKind::UnexpectedEof);

    // `UpgradableTlsHandshake` receiving non-TLS plaintext bytes.
    let (mut upgradable_invalid_client, upgradable_invalid_server_stream) =
        io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let upgradable_invalid_receiver = spawn_handshake_outcome(server.handle_upgradable(
        Tls(fixture.server_config(), upgradable_invalid_server_stream),
        support::PEER_ADDRESS_IPV4,
    ));

    upgradable_invalid_client
        .write_all(b"not a tls client hello")
        .await?;

    drop(upgradable_invalid_client);

    let upgradable_invalid_error = support::with_timeout(upgradable_invalid_receiver)
        .await??
        .err()
        .ok_or("expected upgradable TLS handshake failure for invalid bytes")?;

    assert_eq!(upgradable_invalid_error.kind(), ErrorKind::InvalidData);

    // `UpgradableTlsHandshake` seeing immediate EOF before a ClientHello arrives.
    let (upgradable_eof_client, upgradable_eof_server_stream) =
        io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let upgradable_eof_receiver = spawn_handshake_outcome(server.handle_upgradable(
        Tls(fixture.server_config(), upgradable_eof_server_stream),
        support::PEER_ADDRESS_IPV4,
    ));

    drop(upgradable_eof_client);

    let upgradable_eof_error = support::with_timeout(upgradable_eof_receiver)
        .await??
        .err()
        .ok_or("expected upgradable TLS handshake failure for premature EOF")?;

    assert_eq!(upgradable_eof_error.kind(), ErrorKind::UnexpectedEof);
    assert_eq!(invocation_count.load(Ordering::SeqCst), 0);
    Ok(())
}

/// A single [`Server`] must simultaneously serve plain streams and [`Tls`] connections using
/// distinct per-connection [`rustls::ServerConfig`] values (as used for zero-downtime certificate
/// rotation).
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test]
async fn single_server_mixes_plain_and_per_connection_tls_configs() -> TestResult {
    let alpha_fixture = TlsFixture::new("alpha.test", &[])?;
    let beta_fixture = TlsFixture::new("beta.test", &[])?;
    let alpha_connector = alpha_fixture.client_connector(&[])?;
    let beta_connector = beta_fixture.client_connector(&[])?;
    let mut server = Server::new(ConnectionBuilder::new(), EchoPeer);

    // Plain connection on the shared server.
    let (plain_client_stream, plain_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let plain_receiver =
        support::spawn_connection(server.handle(plain_server_stream, support::PEER_ADDRESS_IPV4));

    let mut plain_client = ProtocolClient::connect(plain_client_stream).await?;
    let plain_body = plain_client.get("/").await?;

    assert_eq!(
        plain_body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    plain_client.close().await?;
    support::with_timeout(plain_receiver).await???;

    // First TLS certificate (`alpha.test`).
    let (alpha_client_raw, alpha_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let alpha_receiver = support::spawn_tls_connection(server.handle(
        Tls(alpha_fixture.server_config(), alpha_server_stream),
        support::PEER_ADDRESS_IPV4,
    ));

    let alpha_stream = support::with_timeout(
        alpha_connector.connect(support::server_name("alpha.test")?, alpha_client_raw),
    )
    .await??;

    let mut alpha_client = ProtocolClient::connect(alpha_stream).await?;
    let alpha_body = alpha_client.get("/").await?;

    assert_eq!(
        alpha_body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV4)
    );

    alpha_client.close().await?;
    support::with_timeout(alpha_receiver).await???;

    // Rotated TLS certificate (`beta.test`) on the same `Server`.
    let (beta_client_raw, beta_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let beta_receiver = support::spawn_tls_connection(server.handle(
        Tls(beta_fixture.server_config(), beta_server_stream),
        support::PEER_ADDRESS_IPV6,
    ));

    let beta_stream = support::with_timeout(
        beta_connector.connect(support::server_name("beta.test")?, beta_client_raw),
    )
    .await??;

    let mut beta_client = ProtocolClient::connect(beta_stream).await?;
    let beta_body = beta_client.get("/").await?;

    assert_eq!(
        beta_body,
        support::expected_peer_bytes(support::PEER_ADDRESS_IPV6)
    );

    beta_client.close().await?;
    support::with_timeout(beta_receiver).await???;

    // A client trusting only `alpha.test` must be rejected by a connection given `beta.test`'s
    // config, proving the per-connection config is used rather than cached.
    let (mismatch_client_raw, mismatch_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let mismatch_receiver = spawn_handshake_outcome(server.handle(
        Tls(beta_fixture.server_config(), mismatch_server_stream),
        support::PEER_ADDRESS_IPV6,
    ));

    let mismatch_client_outcome = support::with_timeout(
        alpha_connector.connect(support::server_name("beta.test")?, mismatch_client_raw),
    )
    .await?;

    assert!(mismatch_client_outcome.is_err());

    let mismatch_server_outcome = support::with_timeout(mismatch_receiver).await??;
    assert!(mismatch_server_outcome.is_err());
    Ok(())
}

/// Cancelling a stalled [`hyserver::TlsHandshake`] or [`hyserver::UpgradableTlsHandshake`] via an
/// outer timeout must drop the underlying transport cleanly without invoking the service.
///
/// # Panics
///
/// Panics if any of the asserted invariants does not hold.
#[tokio::test(start_paused = true)]
async fn cancelling_stalled_tls_handshake_closes_transport_without_invoking_service() -> TestResult
{
    let fixture = TlsFixture::new("localhost", &[])?;
    let (service, invocation_count) = CountingEchoPeer::new();
    let mut server = Server::new(ConnectionBuilder::new(), service);

    // Stalled `TlsHandshake`.
    let (mut regular_client, regular_server_stream) = io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let regular_handshake = server.handle(
        Tls(fixture.server_config(), regular_server_stream),
        support::PEER_ADDRESS_IPV4,
    );

    let regular_timeout = time::timeout(support::TIMER_TEST_DURATION, regular_handshake).await;
    assert!(regular_timeout.is_err());

    let mut regular_buffer = [0_u8; 1];
    assert_eq!(regular_client.read(&mut regular_buffer).await?, 0);

    // Stalled `UpgradableTlsHandshake`.
    let (mut upgradable_client, upgradable_server_stream) =
        io::duplex(support::DUPLEX_BUFFER_CAPACITY);

    let upgradable_handshake = server.handle_upgradable(
        Tls(fixture.server_config(), upgradable_server_stream),
        support::PEER_ADDRESS_IPV4,
    );

    let upgradable_timeout =
        time::timeout(support::TIMER_TEST_DURATION, upgradable_handshake).await;

    assert!(upgradable_timeout.is_err());

    let mut upgradable_buffer = [0_u8; 1];
    assert_eq!(upgradable_client.read(&mut upgradable_buffer).await?, 0);

    assert_eq!(invocation_count.load(Ordering::SeqCst), 0);
    Ok(())
}

/// Spawns a TLS handshake future and forwards only whether the handshake succeeded or failed.
fn spawn_handshake_outcome<T>(
    handshake: impl Future<Output = Result<T, IoError>> + Send + 'static,
) -> Receiver<Result<(), IoError>> {
    let (result_sender, result_receiver) = oneshot::channel();

    tokio::spawn(async move {
        let handshake = pin!(handshake);
        let _ = result_sender.send(handshake.await.map(|_| ()));
    });

    result_receiver
}
