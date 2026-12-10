# hyserver

[![Version](https://img.shields.io/crates/v/hyserver.svg?style=flat)](https://crates.io/crates/hyserver)
[![Documentation](https://img.shields.io/badge/docs-release-brightgreen.svg?style=flat)](https://docs.rs/hyserver)
[![License](https://img.shields.io/crates/l/hyserver.svg?style=flat)](https://github.com/EAimTY/hyserver/blob/master/LICENSE)

`hyserver` is a configurable HTTP server adaptor built on top of `hyper`, `tower`, and `tokio`. It is designed for Tokio applications that want Hyper's connection engine without giving up control of the listener, accept loop, stream source, or task spawning strategy.

It handles the repetitive integration work of:

- adapting a `tower::Service` into Hyper's service model (polling `poll_ready` before every `call`),
- configuring HTTP/1 and HTTP/2 through a shared connection builder,
- attaching peer metadata to each request,
- optionally performing a Rustls TLS handshake before serving the connection, and
- exposing separate regular and upgrade-capable connection futures.

`Server` consumes any `tower::Service`; the recommended way to use this crate is to pair it with axum's `Router`, which is a `tower::Service` itself.

## Why hyserver

`hyserver` sits between raw Hyper plumbing and full web frameworks.

- Unlike higher-level frameworks, it does not take ownership of your listener, connection acceptance policy, or task lifecycle.
- Unlike hand-rolled Hyper integration, it packages the repetitive parts of service adaptation, protocol negotiation, peer metadata propagation, and TLS handshakes into one reusable layer.
- Unlike framework-specific server types, it works directly with any `Clone + Send + 'static` `tower_service::Service` and drives the full Tower readiness contract (`poll_ready` before `call`) per request, so you can keep your own service stack and runtime architecture — including a framework router such as axum's `Router`, which is a `tower::Service` itself.

This crate is a good fit when you need a server layer that is explicit, composable, and highly configurable rather than opinionated.

## Tokio runtime

`hyserver` is built specifically for Tokio rather than being runtime-agnostic:

- Accepted streams must implement `tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + 'static`, and the optional `tls` transport uses `tokio-rustls`.
- [`ConnectionBuilder::new`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.new) wires Hyper's connection engine with Tokio's executor and timer (`TokioExecutor` and `TokioTimer`) for every enabled protocol (`http1` and/or `http2`) out of the box, so Hyper's HTTP/1 header-read timeout and HTTP/2 timer-driven options (such as keep-alive pings and adaptive flow control) work without manually installing a timer.
- Because connections rely on Tokio's executor and timer by default, polling a [`Connection`](https://docs.rs/hyserver/latest/hyserver/struct.Connection.html) or [`UpgradableConnection`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableConnection.html) requires an active Tokio runtime with its time driver enabled (provided by default by `#[tokio::main]` and `tokio::runtime::Builder::enable_all`). Protocol timeouts and timers can still be customized or overridden through [`ConnectionBuilder::http1`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.http1) and [`ConnectionBuilder::http2`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.http2).

## Feature flags

All features are additive: enabling or disabling them never changes the signature of any existing API.

- `http1` (default): enables [`ConnectionBuilder::http1`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.http1).
- `http2` (default): enables [`ConnectionBuilder::http2`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.http2).
- `tls`: adds the [`Tls`](https://docs.rs/hyserver/latest/hyserver/struct.Tls.html) transport, which performs a Rustls TLS handshake before serving the connection.

At least one of `http1` or `http2` must be enabled.

## Example

Runnable versions of every setup in this section live in the [`examples`](https://github.com/EAimTY/hyserver/tree/master/examples) directory:

- [`axum-http`](https://github.com/EAimTY/hyserver/blob/master/examples/axum-http.rs): axum `Router` over plain HTTP (`cargo run --example axum-http`),
- [`axum-tls`](https://github.com/EAimTY/hyserver/blob/master/examples/axum-tls.rs): axum `Router` over TLS with a self-signed certificate generated at startup (`cargo run --example axum-tls --features tls`), and
- [`tower-service`](https://github.com/EAimTY/hyserver/blob/master/examples/tower-service.rs): hand-written `tower::Service` over plain HTTP (`cargo run --example tower-service`).

Any stream that is `tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + 'static` can be served directly, and the examples below are identical with and without the `tls` feature: plain-HTTP and TLS servers can coexist in the same binary.

The recommended way to supply the request-handling stack is axum's `Router`, which is a `tower::Service` itself and plugs into `Server` directly:

```rust,no_run
use axum::{Router, extract::Extension, routing::get};
use hyserver::{ConnectionBuilder, ConnectionInfo, Server};
use std::io::Error as IoError;
use tokio::net::TcpListener;

async fn hello(Extension(info): Extension<ConnectionInfo>) -> String {
    format!("hello from {}\n", info.peer_addr())
}

async fn run() -> Result<(), IoError> {
    let router: Router = Router::new().route("/", get(hello));

    let listener = TcpListener::bind(("127.0.0.1", 3000)).await?;
    let mut server = Server::new(ConnectionBuilder::new(), router);

    loop {
        let (stream, peer_addr) = listener.accept().await?;
        let connection = server.handle(stream, peer_addr);

        tokio::spawn(async move {
            if let Err(error) = connection.await {
                eprintln!("connection error: {error}");
            }
        });
    }
}
```

Any other `tower::Service` is served the same way, so a hand-written one works when no framework is wanted:

```rust,no_run
use http::{Request, Response};
use http_body_util::Full;
use hyper::body::Bytes;
use hyserver::{ConnectionBuilder, Incoming, Server};
use std::{
    convert::Infallible,
    future::{self, Ready},
    io::Error as IoError,
    task::{Context, Poll},
};
use tokio::net::TcpListener;
use tower_service::Service;

#[derive(Clone)]
struct Hello;

impl Service<Request<Incoming>> for Hello {
    type Response = Response<Full<Bytes>>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: Request<Incoming>) -> Self::Future {
        future::ready(Ok(Response::new(Full::from("hello\n"))))
    }
}

async fn run() -> Result<(), IoError> {
    let listener = TcpListener::bind(("127.0.0.1", 3000)).await?;
    let mut server = Server::new(ConnectionBuilder::new(), Hello);

    loop {
        let (stream, peer_addr) = listener.accept().await?;
        let connection = server.handle(stream, peer_addr);

        tokio::spawn(async move {
            if let Err(error) = connection.await {
                eprintln!("connection error: {error}");
            }
        });
    }
}
```

To serve a connection over TLS, pass the [`Tls`](https://docs.rs/hyserver/latest/hyserver/struct.Tls.html) transport instead of the raw stream. It carries a `rustls::ServerConfig` together with the accepted stream and performs the Rustls handshake before the HTTP connection starts, so handshake failures can be handled separately from connection errors:

```rust,no_run
use axum::{Router, routing::get};
use hyserver::{ConnectionBuilder, Server, Tls};
use rustls::ServerConfig;
use std::{io::Error as IoError, sync::Arc};
use tokio::net::TcpListener;

async fn run_tls(tls_config: Arc<ServerConfig>) -> Result<(), IoError> {
    let router: Router = Router::new().route("/", get(|| async { "hello\n" }));
    let listener = TcpListener::bind(("127.0.0.1", 3443)).await?;
    let mut server = Server::new(ConnectionBuilder::new(), router);

    loop {
        let (stream, peer_addr) = listener.accept().await?;
        let handshake = server.handle(Tls(tls_config.clone(), stream), peer_addr);

        tokio::spawn(async move {
            match handshake.await {
                Ok(connection) => {
                    if let Err(error) = connection.await {
                        eprintln!("connection error: {error}");
                    }
                }
                Err(error) => eprintln!("tls handshake error: {error}"),
            }
        });
    }
}
```

If you need HTTP/1 upgrades such as WebSocket or `CONNECT`, call [`Server::handle_upgradable`](https://docs.rs/hyserver/latest/hyserver/struct.Server.html#method.handle_upgradable) instead. That returns an [`UpgradableConnection`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableConnection.html), or an [`UpgradableTlsHandshake`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableTlsHandshake.html) that resolves into one when a `Tls` transport is passed.

## Request metadata

Each request gets a [`ConnectionInfo`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionInfo.html) value in its extensions. Handlers can read it to inspect the peer socket address of the connection that carried the request — through the request extensions directly, or with axum's `Extension<ConnectionInfo>` extractor as in the example above.

## Shutdown behavior

[`Connection`](https://docs.rs/hyserver/latest/hyserver/struct.Connection.html) and [`UpgradableConnection`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableConnection.html) implement `Future` and must keep being polled to drive I/O. To begin a graceful shutdown, pin the connection and call [`Connection::graceful_shutdown`](https://docs.rs/hyserver/latest/hyserver/struct.Connection.html#method.graceful_shutdown) or [`UpgradableConnection::graceful_shutdown`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableConnection.html#method.graceful_shutdown); the future should then continue running until in-flight work finishes.

## Production tuning

The minimal examples above intentionally leave protocol limits, socket options, TLS negotiation, backpressure, and error recovery at their bare defaults. In production, `hyserver` leaves these choices to your application on purpose, and Hyper declares its built-in defaults unstable (subject to change between releases) with HTTP/2 keep-alive disabled by default. Review and explicitly configure each layer below before exposing a server to real traffic.

### HTTP/1 and HTTP/2 (`ConnectionBuilder`)

[`ConnectionBuilder::new`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.new) already installs Tokio's executor and timer on every enabled protocol, so Hyper's timeout and keep-alive options work out of the box without importing `hyper-util` or calling `.timer(...)` manually. Even where Hyper's current defaults match what you want, pin security- and resource-sensitive limits explicitly:

```rust,no_run
use hyserver::ConnectionBuilder;
use std::time::Duration;

fn production_connection_builder() -> ConnectionBuilder {
    let mut builder = ConnectionBuilder::new();

    builder
        .http1()
        .header_read_timeout(Duration::from_secs(30));

    builder
        .http2()
        .keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(20))
        .max_concurrent_streams(200)
        .max_header_list_size(16 * 1024);

    builder
}
```

Key HTTP/1 settings on [`ConnectionBuilder::http1`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.http1):

- **`header_read_timeout(Duration)`** (pin explicitly, e.g. `30s`, or align with upstream proxies): bounds slow-header attacks (Slowloris) and also covers waiting for the first bytes during HTTP/1-vs-HTTP/2 auto-detection before switching to HTTP/2. In Hyper's HTTP/1 server, this deadline **also acts as the keep-alive idle timeout** between consecutive requests on the same connection. When deployed behind a reverse proxy or load balancer (such as Nginx, Envoy, or AWS ALB), set `header_read_timeout` slightly *higher* than the proxy's upstream keep-alive idle timeout (for example, `65s`–`75s` behind a `60s` proxy timeout) to avoid race-condition `502` responses when the proxy reuses a closing connection.
- **`max_buf_size(usize)`** (default ~`408 KiB`, minimum `8192`): `hyper-util`'s auto `Http1Builder` does not forward `max_header_size`, so `max_buf_size` also bounds the total size of HTTP/1 request headers. Lower it (for example `16 KiB`–`64 KiB`) if you want tighter memory and header-size limits under high connection counts.
- **`max_headers(usize)`** (default `100`): Hyper parses up to 100 headers on the stack by default. Calling `max_headers` switches header storage to per-request heap allocation (roughly a 5% parsing overhead), so leave it unset unless you specifically need a different header count.
- **`keep_alive(bool)`** (default `true`) and **`half_close(bool)`** (default `false`): keep defaults unless you intentionally want to disable HTTP/1 connection reuse or must support clients that shut down their write half while waiting for a response.

Key HTTP/2 settings on [`ConnectionBuilder::http2`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.http2):

- **`keep_alive_interval(Duration)` and `keep_alive_timeout(Duration)`** (**disabled by default** / `20s`): always enable HTTP/2 keep-alive in production (for example `30s` / `20s`). Hyper's server always sends keep-alive PINGs while idle once `keep_alive_interval` is set, and PING frames must be acknowledged by the peer's HTTP/2 stack rather than the OS kernel, reliably reaping silent or NAT-dropped connections.
- **`max_concurrent_streams(u32)`** (current Hyper default `200`, unstable): pin explicitly to bound per-connection stream concurrency according to your backend capacity (commonly `100`–`256`).
- **`max_header_list_size(u32)`** (current Hyper default `16 KiB`, unstable): pin explicitly to cap HPACK-decompressed header memory and mitigate HPACK bombs. Raise it (for example `32 KiB`–`64 KiB`) if legitimate clients send large cookies or JWTs.
- **Flow control and buffering** (`adaptive_window(bool)`, `initial_stream_window_size(u32)`, `initial_connection_window_size(u32)`, `max_frame_size(u32)`, `max_send_buf_size(usize)`): defaults are `adaptive_window(false)`, `1 MiB` stream and connection windows, `16 KiB` max frame size, and ~`400 KiB` send buffer per stream. Enable `adaptive_window(true)` (or raise windows and frame size) for high-throughput or high-RTT links; lower the windows and send buffer size when prioritizing low memory footprint across many concurrent connections.
- **Rapid-reset mitigation** (`max_pending_accept_reset_streams`, `h2` default `20`; `max_local_error_reset_streams`, Hyper default `1024`): keep Hyper's defaults or pin explicit limits — never pass `None`, which disables protection against HTTP/2 reset-flood DoS attacks.
- **`enable_connect_protocol()`**: enable if you need HTTP/2 extended `CONNECT` (RFC 8441), such as WebSocket over HTTP/2.

### TCP listener and accepted sockets

`tokio::net::TcpListener::bind` uses a fixed backlog of `128` and inherits the OS default for `IPV6_V6ONLY`. For explicit control in production, build the listening socket with the `socket2` crate and configure every accepted `TcpStream`:

```rust,ignore
use socket2::{Domain, Protocol, SockAddr, SockRef, Socket, TcpKeepalive, Type};
use std::{
    io::Error as IoError,
    net::{SocketAddr, TcpListener as StdTcpListener},
    time::Duration,
};
use tokio::net::{TcpListener, TcpStream};

fn bind_listener(addr: SocketAddr, backlog: i32) -> Result<TcpListener, IoError> {
    let domain = match addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };

    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;

    if addr.is_ipv6() {
        socket.set_only_v6(false)?;
    }

    socket.set_nonblocking(true)?;

    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;

    socket.bind(&SockAddr::from(addr))?;
    socket.listen(backlog)?;

    TcpListener::from_std(StdTcpListener::from(socket))
}

fn configure_accepted_stream(stream: &TcpStream) {
    // Best-effort: a peer that resets right after accept can make setsockopt fail.
    let _ = stream.set_nodelay(true);

    let keepalive = TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(10));
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
    let keepalive = keepalive.with_retries(3);

    let _ = SockRef::from(stream).set_tcp_keepalive(&keepalive);
}
```

- **`set_only_v6(false)`** (for IPv6 bind addresses): ensures dual-stack behavior (`[::]:port` accepts both IPv4 and IPv6) consistently across platforms instead of depending on OS defaults.
- **`set_reuse_address(true)` on Unix only (`#[cfg(not(windows))]`)**: allows immediate restarts while prior connections drain in `TIME_WAIT` without failing with `EADDRINUSE`. Do not enable it on Windows, where `SO_REUSEADDR` allows another socket to hijack an actively bound port.
- **`set_nonblocking(true)`**: mandatory before converting the socket into `tokio::net::TcpListener::from_std`.
- **`listen(backlog)`**: size for your burst connection rate. Small self-hosted deployments can use `32`–`128`; high-concurrency services typically set `1024`–`4096` and ensure OS kernel caps (`net.core.somaxconn` and `net.ipv4.tcp_max_syn_backlog` on Linux) are at least as large so the kernel does not silently clamp the backlog.
- **`stream.set_nodelay(true)`**: strongly recommended for HTTP APIs, SSE streams, and HTTP/2. Disabling Nagle's algorithm avoids ~40 ms stalls when small responses or control frames interact with peer delayed ACKs. Treat failures as non-fatal (log at `warn` and keep serving).
- **TCP keep-alive (`socket2::TcpKeepalive`)**: while HTTP/2 has application-layer PINGs, long-lived HTTP/1.1 bodies, SSE responses, and upgraded WebSocket connections are outside `header_read_timeout`. Kernel TCP keep-alive detects half-open dead connections across NATs and firewalls.

### TLS (`rustls::ServerConfig`)

When using the `tls` feature, `rustls::ServerConfig` needs explicit production configuration and an outer handshake timeout:

```rust,no_run
use axum::Router;
use hyserver::{Server, Tls};
use rustls::{
    ServerConfig,
    crypto::aws_lc_rs,
    pki_types::{CertificateDer, PrivateKeyDer},
};
use std::{error::Error, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{net::TcpStream, time};

fn build_tls_config(
    cert_chain: Vec<CertificateDer<'static>>,
    private_key: PrivateKeyDer<'static>,
) -> Result<Arc<ServerConfig>, Box<dyn Error>> {
    if cert_chain.is_empty() {
        return Err("certificate chain must not be empty".into());
    }

    let mut config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(cert_chain, private_key)?;

    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    Ok(Arc::new(config))
}

fn spawn_tls_connection(
    server: &mut Server<Router>,
    tls_config: Arc<ServerConfig>,
    stream: TcpStream,
    peer_addr: SocketAddr,
) {
    let handshake = server.handle(Tls(tls_config, stream), peer_addr);

    tokio::spawn(async move {
        match time::timeout(Duration::from_secs(10), handshake).await {
            Ok(Ok(connection)) => {
                if let Err(error) = connection.await {
                    eprintln!("{peer_addr}: connection error: {error}");
                }
            }
            Ok(Err(error)) => eprintln!("{peer_addr}: tls handshake failed: {error}"),
            Err(_) => eprintln!("{peer_addr}: tls handshake timed out"),
        }
    });
}
```

- **Set `alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()]`**: `rustls::ServerConfig` leaves `alpn_protocols` empty by default. If you omit this, HTTPS clients will never negotiate HTTP/2 and will silently fall back to HTTP/1.1 even though `hyserver` has `http2` enabled.
- **Pass an explicit `CryptoProvider` and TLS versions**: using `builder_with_provider` avoids relying on process-global provider registration; `.with_safe_default_protocol_versions()` enables TLS 1.3 (plus TLS 1.2 when `rustls`'s `tls12` feature is enabled), or you can pin versions explicitly with `.with_protocol_versions(...)`.
- **Reject empty certificate chains eagerly**: Rustls can defer empty-chain failures until the first handshake; validate that the parsed PEM chain is non-empty when loading certificates.
- **Zero-downtime certificate reload**: because [`Tls`](https://docs.rs/hyserver/latest/hyserver/struct.Tls.html) accepts an `Arc<ServerConfig>` per accepted connection, storing the active config in an atomic holder (such as `arc-swap`) lets newly accepted connections switch to rotated certificates immediately while established connections continue unaffected.
- **Bound the TLS handshake with a timeout**: [`TlsHandshake`](https://docs.rs/hyserver/latest/hyserver/struct.TlsHandshake.html) and [`UpgradableTlsHandshake`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableTlsHandshake.html) impose no built-in deadline. On public listeners, wrap the handshake future in `tokio::time::timeout` (e.g. `10s`) so silent TCP connections cannot accumulate tasks and file descriptors.

### Accept loop, backpressure, and service boundaries

Because `hyserver` leaves the accept loop and service stack in your code, production servers should handle these four operational boundaries explicitly:

```rust,no_run
use axum::{Router, extract::DefaultBodyLimit, routing::get};
use hyserver::{ConnectionBuilder, Server};
use std::{io::Error as IoError, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Semaphore, time};

const MAX_CONCURRENT_CONNECTIONS: usize = 4096;
const ACCEPT_BACKOFF_INITIAL: Duration = Duration::from_millis(10);
const ACCEPT_BACKOFF_MAX: Duration = Duration::from_secs(1);

async fn serve(listener: TcpListener) -> Result<(), IoError> {
    let router = Router::new()
        .route("/", get(|| async { "ok\n" }))
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024));

    let mut server = Server::new(ConnectionBuilder::new(), router);
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
    let mut consecutive_accept_failures: u32 = 0;

    loop {
        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            break;
        };

        let (stream, peer_addr) = match listener.accept().await {
            Ok(accepted) => {
                consecutive_accept_failures = 0;
                accepted
            }
            Err(error) => {
                drop(permit);
                consecutive_accept_failures = consecutive_accept_failures.saturating_add(1);
                let shift = consecutive_accept_failures.saturating_sub(1).min(10);
                let delay = (ACCEPT_BACKOFF_INITIAL * (1 << shift)).min(ACCEPT_BACKOFF_MAX);
                eprintln!("accept failed: {error}; backing off for {delay:?}");
                time::sleep(delay).await;
                continue;
            }
        };

        let _ = stream.set_nodelay(true);
        let connection = server.handle(stream, peer_addr);

        tokio::spawn(async move {
            let _permit = permit;
            let _ = connection.await;
        });
    }

    Ok(())
}
```

- **Accept-error exponential backoff**: never exit the accept loop or busy-spin on transient `accept()` errors (especially `EMFILE` / `ENFILE` when file descriptors run out). Back off exponentially (for example `10 ms` doubling up to `1 s`) and reset the counter on the next successful accept.
- **Connection-count cap (backpressure)**: acquire an owned `tokio::sync::Semaphore` permit before accepting (or before spawning) and hold it until the connection task exits. Keep the cap below the process `ulimit -n` with headroom for upstream sockets, files, and logs.
- **Graceful shutdown draining**: on `SIGTERM` / `SIGINT`, stop accepting, notify active connection tasks to pin and call `graceful_shutdown()` while keeping the futures polled, and await task drain with a bounded shutdown timeout (for example `30 s`).
- **Log level for connection and handshake errors**: client resets, mid-stream disconnects, and plaintext probes against a TLS port are routine on public networks — log per-connection and TLS handshake errors at `debug` rather than `error` so real incidents stay visible.
- **Application-layer body limits and timeouts**: `ConnectionBuilder` only bounds HTTP framing and headers, not request body sizes or handler runtime. Set per-route body caps (such as axum's `DefaultBodyLimit::max(...)`) and request timeouts where appropriate, while keeping total-request timeouts off intentionally long-lived streaming endpoints.

### Quick reference

| Layer | Parameter / control | Default | Production guidance |
| :--- | :--- | :--- | :--- |
| **HTTP/1** | `header_read_timeout` | `30s` (Hyper default, unstable; Tokio timer installed by `hyserver`) | Pin explicitly; behind a proxy/LB, set slightly above the proxy's upstream keep-alive idle timeout |
| **HTTP/1** | `max_buf_size` | ~`408 KiB` (min `8192`) | Also bounds total HTTP/1 header size; lower (e.g. `16–64 KiB`) to tighten memory and header caps |
| **HTTP/1** | `max_headers` | `100` (stack-allocated) | Leave unset unless needed (explicit setting switches to per-request heap allocation) |
| **HTTP/2** | `keep_alive_interval` / `keep_alive_timeout` | Disabled (`None`) / `20s` | **Always enable** (e.g. `30s` / `20s`) to reap dead or NAT-dropped peers |
| **HTTP/2** | `max_concurrent_streams` | `200` (unstable) | Pin explicitly (typically `100–256`) |
| **HTTP/2** | `max_header_list_size` | `16 KiB` (unstable) | Pin explicitly (`16 KiB` baseline; raise to `32–64 KiB` for large cookies/JWTs) |
| **HTTP/2** | `adaptive_window` / window & frame sizes | `false` / `1 MiB` / `16 KiB` | Enable `adaptive_window(true)` for high-throughput/high-RTT links; shrink windows to save memory |
| **HTTP/2** | Rapid-reset limits | `20` pending / `1024` local errors | Keep enabled or pin explicitly; never pass `None` |
| **Socket** | `set_only_v6(false)` | OS-dependent | Set for IPv6 bind addresses for consistent dual-stack behavior |
| **Socket** | `set_reuse_address(true)` | Unix-only in `TcpListener::bind` | Enable on Unix (`#[cfg(not(windows))]`) when using `socket2`; omit on Windows |
| **Socket** | `listen(backlog)` | `128` (`TcpListener::bind`) | Tune to burst traffic (`32–128` small; `1024–4096` high concurrency, with matching OS `somaxconn`) |
| **Socket** | `stream.set_nodelay(true)` | `false` (Nagle enabled) | Strongly recommended (best-effort) to avoid ~40 ms delayed-ACK stalls |
| **Socket** | `TcpKeepalive` | Disabled | Recommended for long-lived HTTP/1.1 requests, SSE, or WebSocket upgrades |
| **TLS** | `ServerConfig::alpn_protocols` | Empty (HTTP/1.1 only) | **Set `[b"h2", b"http/1.1"]`** so HTTPS clients negotiate HTTP/2 |
| **TLS** | Handshake timeout | None | Wrap `TlsHandshake` in `tokio::time::timeout` (e.g. `10s`) on public listeners |
| **Loop** | Accept error backoff | None | Exponential backoff (e.g. `10 ms` -> `1 s`) to prevent `EMFILE` CPU spin |
| **Loop** | Concurrency cap, shutdown, body limits | Caller-owned | Bound connections with `Semaphore`, drain with `graceful_shutdown()`, cap bodies in router |

## License

Licensed under either of these, at your option:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))
