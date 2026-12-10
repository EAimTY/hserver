# hyserver

[![Version](https://img.shields.io/crates/v/hyserver.svg?style=flat)](https://crates.io/crates/hyserver)
[![Documentation](https://img.shields.io/badge/docs-release-brightgreen.svg?style=flat)](https://docs.rs/hyserver)
[![License](https://img.shields.io/crates/l/hyserver.svg?style=flat)](#license)

`hyserver` is a configurable Tokio HTTP server adaptor built on `hyper` and `tower`. It packages Hyper's connection engine without taking ownership of your listener, accept loop, stream source, or task lifecycle.

- Adapts any `Clone + Send + 'static` `tower::Service` into Hyper (polling `poll_ready` before every `call`), pairing directly with axum's `Router`.
- Configures HTTP/1 and HTTP/2 through a shared [`ConnectionBuilder`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html) with Tokio's executor and timer installed by default.
- Attaches peer [`ConnectionInfo`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionInfo.html) to every request's extensions.
- Serves any `tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + 'static` stream directly, or over Rustls with the optional [`Tls`](https://docs.rs/hyserver/latest/hyserver/struct.Tls.html) transport.
- Exposes regular ([`Connection`](https://docs.rs/hyserver/latest/hyserver/struct.Connection.html)) and HTTP/1 upgrade-capable ([`UpgradableConnection`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableConnection.html)) connection futures with graceful shutdown support.

## Feature flags

All features are additive: enabling or disabling them never changes existing API signatures. At least one of `http1` or `http2` must be enabled.

- `http1` (default): enables HTTP/1 and [`ConnectionBuilder::http1`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.http1).
- `http2` (default): enables HTTP/2 and [`ConnectionBuilder::http2`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.http2).
- `tls`: adds the Rustls [`Tls`](https://docs.rs/hyserver/latest/hyserver/struct.Tls.html) transport, [`TlsHandshake`](https://docs.rs/hyserver/latest/hyserver/struct.TlsHandshake.html), and [`UpgradableTlsHandshake`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableTlsHandshake.html).

Because [`ConnectionBuilder::new`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionBuilder.html#method.new) wires Tokio's executor and timer by default, polling connections requires an active Tokio runtime with its time driver enabled (such as `#[tokio::main]`).

## Usage

Pair [`Server`](https://docs.rs/hyserver/latest/hyserver/struct.Server.html) with an axum `Router` (or any other `tower::Service`):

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

With the `tls` feature, wrap the stream in [`Tls`](https://docs.rs/hyserver/latest/hyserver/struct.Tls.html) to run the Rustls handshake before serving HTTP. Plain and TLS connections can share the same `Server`:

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

Runnable examples live in [`examples/`](https://github.com/EAimTY/hyserver/tree/master/examples): [`axum-http`](https://github.com/EAimTY/hyserver/blob/master/examples/axum-http.rs) (`cargo run --example axum-http`), [`axum-tls`](https://github.com/EAimTY/hyserver/blob/master/examples/axum-tls.rs) (`cargo run --example axum-tls --features tls`), and [`tower-service`](https://github.com/EAimTY/hyserver/blob/master/examples/tower-service.rs) for a hand-written `tower::Service` (`cargo run --example tower-service`).

- **HTTP/1 upgrades (WebSocket, `CONNECT`)**: call [`Server::handle_upgradable`](https://docs.rs/hyserver/latest/hyserver/struct.Server.html#method.handle_upgradable) instead of `handle` (the stream must also be `Send`). It returns an [`UpgradableConnection`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableConnection.html), or an [`UpgradableTlsHandshake`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableTlsHandshake.html) for [`Tls`](https://docs.rs/hyserver/latest/hyserver/struct.Tls.html).
- **Peer metadata**: each request gets a [`ConnectionInfo`](https://docs.rs/hyserver/latest/hyserver/struct.ConnectionInfo.html) in its extensions, accessible directly from `request.extensions()` or via axum's `Extension<ConnectionInfo>`.
- **Graceful shutdown**: pin the [`Connection`](https://docs.rs/hyserver/latest/hyserver/struct.Connection.html) or [`UpgradableConnection`](https://docs.rs/hyserver/latest/hyserver/struct.UpgradableConnection.html), call [`graceful_shutdown`](https://docs.rs/hyserver/latest/hyserver/struct.Connection.html#method.graceful_shutdown), and keep polling until in-flight requests complete.

## Production tuning

`hyserver` intentionally leaves protocol limits, socket options, TLS policy, backpressure, and shutdown orchestration to your application. Hyper's defaults are unstable and HTTP/2 keep-alive is disabled by default, so configure `ConnectionBuilder` and your accept loop explicitly:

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

| Layer | Control | Guidance |
| :--- | :--- | :--- |
| **HTTP/1** | `header_read_timeout` | Also acts as the keep-alive idle timeout; behind a proxy/LB, set slightly above the proxy's upstream idle timeout to prevent `502` races. |
| **HTTP/1** | `max_buf_size` / `max_headers` | `max_buf_size` (~`408 KiB` default) also bounds total header size; leave `max_headers` unset unless needed to keep stack-allocated parsing. |
| **HTTP/2** | `keep_alive_interval` / `keep_alive_timeout` | Disabled by default — always enable (e.g. `30s` / `20s`) to reap dead or NAT-dropped peers. |
| **HTTP/2** | Stream, header & reset limits | Pin `max_concurrent_streams` and `max_header_list_size`; keep Hyper's rapid-reset limits enabled (never pass `None`). |
| **TLS** | `ServerConfig::alpn_protocols` | Empty by default — set `vec![b"h2".to_vec(), b"http/1.1".to_vec()]` or HTTPS clients will never negotiate HTTP/2. |
| **TLS** | Handshake timeout & cert reload | Wrap [`TlsHandshake`](https://docs.rs/hyserver/latest/hyserver/struct.TlsHandshake.html) in `tokio::time::timeout` (e.g. `10s`); swap `Arc<ServerConfig>` per connection (e.g. via `arc-swap`) for zero-downtime rotation. |
| **Sockets** | `nodelay`, keep-alive, backlog | Set `stream.set_nodelay(true)` (best-effort), enable TCP keep-alive for long-lived HTTP/1 / SSE / WebSocket streams, and tune listener backlog / dual-stack (`socket2`) for high concurrency. |
| **Accept loop** | Backoff, caps, shutdown, bodies | Back off exponentially on transient `accept()` errors (`EMFILE`), cap connections with a `tokio::sync::Semaphore`, drain with `graceful_shutdown()` under a timeout, and cap request bodies in your router (e.g. axum `DefaultBodyLimit`). |

## License

Licensed under either of these, at your option:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))
