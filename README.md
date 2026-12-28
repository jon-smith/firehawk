# Firehawk

A schema-first, real-time application framework written in Rust. Define typed services once to drive persistence, APIs, subscriptions, and generated clients with minimal boilerplate.

Planned capabilities:

- Typed CRUD, bulk operations, and operation-specific hooks.
- Storage-independent services, with MongoDB as the first adapter.
- REST APIs and WebSocket subscriptions with projections and reconnect recovery.
- Generated TypeScript and Rust/WASM clients, plus OpenAPI documentation.

Firehawk is in early design. The initial deployment target is a single server process, with room for future multi-process support.

The Cargo workspace contains the typed service core in `crates/firehawk`: validated CRUD and bulk operations, paginated queries, domain errors, and separate read/write storage capabilities. Bulk inputs are validated before storage is called; successful validation does not make batch writes atomic. Interrupted batches preserve known outcomes and distinguish unknown results from unattempted items.

Services currently define their schema types by hand. Adapters supply IDs and committed records with framework metadata. Derive macros, production storage adapters, hooks, and transports are still to come. Concurrency and subscription guarantees remain design work for their implementation phases.

The cat café service tests in `crates/firehawk/tests/service.rs` demonstrate engine usage with an in-memory adapter. Rustup installs the pinned toolchain, Clippy, and rustfmt automatically.

```sh
cargo build --workspace --all-targets --all-features --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
```

See [AGENTS.md](AGENTS.md) for development conventions.
