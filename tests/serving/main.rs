//! End-to-end integration test suite for the public serving surface of `hyserver`.
//!
//! Tests drive the real Hyper connection engine over in-memory duplex streams, grouped by domain:
//! HTTP/1 protocol handling and upgrades, HTTP/2 multiplexing and configuration, transport and
//! service adaptor contracts, deterministic graceful shutdown, and Rustls TLS transport behavior.
//! Modules and cases are gated by their corresponding crate features so single-protocol and
//! non-TLS builds are tested in genuine feature isolation.

#[cfg(feature = "http1")]
mod http1;
#[cfg(feature = "http2")]
mod http2;
mod shutdown;
mod support;
#[cfg(feature = "tls")]
mod tls;
mod transport;
