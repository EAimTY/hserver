This file applies to the entire repository.

`hyserver` is a configurable HTTP server adaptor built on top of `hyper`, `tower`, and `tokio`, with explicit accept-loop control and optional Rustls support.

## Architecture

- **Design boundary (explicit caller-owned accept loop, Tokio-specific, additive features):** `hyserver` sits between raw `hyper` plumbing and full web frameworks. It owns Tower-to-Hyper service adaptation (polling `Service::poll_ready` before every `Service::call`), shared HTTP/1 and HTTP/2 connection configuration (`ConnectionBuilder` with Tokio's executor and timer installed by default), per-request peer metadata (`ConnectionInfo`), sealed transport dispatch (`Transport` and `UpgradableTransport`), and optional Rustls handshakes (`Tls`). Callers retain ownership of the listener, accept loop, socket tuning, concurrency limits, TLS handshake timeouts, and task spawning and shutdown orchestration. All crate features (`http1`, `http2`, `tls`) are strictly additive and never change existing API signatures; at least one of `http1` or `http2` must be enabled.
- **Repository layout:**
    - `src/lib.rs` — library crate exposing `Server`, `ConnectionBuilder`, `Connection`, `UpgradableConnection`, `ConnectionInfo`, the sealed `Transport` and `UpgradableTransport` traits, re-exported Hyper types (`Incoming`, `Http1Builder`, `Http2Builder`), and (under `tls`) `Tls`, `TlsHandshake`, and `UpgradableTlsHandshake`. Its crate-level rustdoc embeds `README.md`.
    - `examples/` — runnable examples pairing `hyserver` with axum (`axum-http.rs`, `axum-tls.rs` requiring `tls`) and a hand-written `tower::Service` (`tower-service.rs`).
    - `tests/serving/` — end-to-end integration test suite (`main.rs`) driving the real Hyper connection engine over in-memory Tokio duplex streams, grouped by domain (`http1.rs`, `http2.rs`, `shutdown.rs`, `tls.rs`, `transport.rs`) with shared fixtures in `support.rs`, gated per feature so single-protocol and non-TLS combinations are verified in isolation.
    - `README.md` — user-facing crate documentation and crate-level rustdoc (overview, feature flags, usage examples, and production tuning checklist).
- `docs/code-style.md` stands apart from per-change reference docs: it is the brief a dedicated agent sweeps the repository against on a schedule, not a per-change concern. Write code normally; the sweep brings it into line.

## Global Working Rules

### Language-agnostic

- Never harden against hypotheticals. When a failure mode — a race, a security edge case, or anything else — is speculative or vanishingly unlikely, name the concrete failure, its likelihood, and the complexity the defense costs, then stop and let the user decide. Silent scope expansion for theoretical robustness is not diligence.
- English is the repository's written language: documentation, code, and comments always use it.
- Never add source newlines to string literals, templates, or document files, and never wrap their content, solely to limit line length; preserve only semantically intentional line breaks.
- Read `README.md` before starting non-trivial work, and always follow a documentation-first approach when making any modifications, ensuring all documentation (`README.md`, `AGENTS.md`, rustdoc, and code comments) is updated alongside every change.
- Be strict. Avoid fuzzy, ambiguous, or weakly specified behavior; make semantics explicit.
- Name booleans with predicate-style name prefixes such as `is`, `can`, `has`, or `should`.
- Prefer unabbreviated names. For example, use `permanent_id` instead of `perm_id`. Exceptions: "ctx", "txn", "err", "repr", "src", "dst", "std", "id".
- Give every item the most restrictive visibility that permits its intended use.
- Add comments for non-trivial or hard-to-understand logic.
- Keep `AGENTS.md` focused on stable guidance. Do not include implementation details that must be updated after code changes.
- Follow test-driven development (TDD): write tests before implementing functionality.
- Do not write trivial tests. Tests exist to protect complex logic, invariants, edge cases, and failure-prone paths, never to satisfy a ritual or verify self-evident modifications (such as mechanically asserting the presence or absence of a newly added or removed field). Keep coverage cohesive rather than inflating test counts: when functionality changes, update and consolidate existing tests where appropriate instead of accumulating redundant cases. Test only first-party domain logic; never test upstream dependencies, libraries, or standard-library primitives (such as string formatting or basic macro expansion) unless explicitly relying on fragile, unspecified external behavior. In TDD, apply the same restraint: write tests first only when designing non-trivial logic, not for boilerplate or compiler-guaranteed mechanics.
- Test behavior through public boundaries with reachable inputs only. Never construct a state the types or an upstream gate already exclude to reach a branch — such a branch is unreachable by contract and stays untested — and never mock first-party code: drive the real Hyper and Rustls stack over in-memory Tokio duplex streams, keeping each fixture minimal so the behavior under test is the only variable.

### Rust

- Declare every dependency in `Cargo.toml` with `default-features = false` and opt into only the required features explicitly.
- Treat fatal configuration, contract, and invariant violations as fatal: use `unwrap()` / `expect()` instead of adding recovery paths that obscure bugs and complicate debugging.
- Do not contort idiomatic code into verbose workarounds merely to dodge panic-related Clippy lints (such as `unwrap_used`, `expect_used`, `panic`, `indexing_slicing`, `todo`, `unimplemented`, or `unreachable`). When panicking is safe and acceptable—such as a proven invariant or an intentional fail-fast fatal condition—retain the direct construct and document the justification using `#[expect(..., reason = "...")]` on the narrowest applicable scope (such as a single statement or match arm, rather than a whole function or block).
- Rustdoc is mandatory: every item, private ones included, and the crate itself must be documented, intra-doc links must resolve, and `# Panics` and `# Safety` sections are required where the corresponding Clippy lints apply. Lint policy is configured centrally in `[lints]` in `Cargo.toml` and in `clippy.toml`.
- After every Rust code modification, run `cargo fmt`, `cargo check --all-targets --all-features`, `cargo clippy --all-targets --all-features`, `cargo test --all-features`, and `cargo doc --no-deps --all-features` — plus default and single-protocol feature checks (`cargo clippy --all-targets`, `cargo test --no-default-features --features http1`, `cargo test --no-default-features --features http2`, and their `tls` combinations when touching feature-gated code) — to ensure no formatting issues, compilation errors, lint regressions, broken docs, or test failures were introduced.
- Tests are cargo integration tests under `tests/serving/`, grouped by domain into one module per theme (`http1`, `http2`, `shutdown`, `tls`, `transport`) with shared fixtures in `support.rs`, driving the crate's public surface. Test code legitimately panics, so an integration test crate may open with one `#![allow(...)]` naming only the panic-family lints (`unwrap_used`, `expect_used`, `panic`, `indexing_slicing`, `missing_panics_doc`); no other lint overrides are permitted, and every other lint, rustdoc included, holds in tests as in production code.
