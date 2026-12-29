# Firehawk

A schema-first, real-time application framework written in Rust. Define typed services once to drive persistence, APIs, subscriptions, and generated clients with minimal boilerplate.

Planned capabilities:

- Typed CRUD, bulk operations, and operation-specific hooks.
- Storage-independent services, with MongoDB as the first adapter.
- WebSocket service operations and subscriptions with projections and reconnect recovery.
- Optional REST transport with OpenAPI documentation.
- Transport-independent generated TypeScript and Rust/WASM clients.

Firehawk is in early design. The initial deployment target is a single server process, with room for future multi-process support.

The Cargo workspace contains the typed service core in `crates/firehawk`: validated CRUD and bulk operations, paginated queries, domain errors, and separate read/write storage capabilities. Bulk inputs are validated before storage is called; successful validation does not make batch writes atomic. Interrupted batches preserve known outcomes and distinguish unknown results from unattempted items.

Services currently define their schema types by hand. The `firehawk-mongo` adapter supports indexed reads, cursor pagination, generated UUIDv7 string IDs, single-record CRUD, and native bulk mutations. Single writes return records; bulk writes return per-item `WriteReceipt` IDs or errors. Independent batches are unordered and preserve response order. Input-only write policies require no record pre-read; unmatched updates may use a batched revision-only lookup for error classification.

`request.atomic(...)` commits an ordered mix of mutations within one service using a MongoDB transaction. Atomic execution requires a replica set or sharded cluster and never falls back to independent writes. `AtomicError::Aborted` confirms rollback; `CommitUnknown` retains candidate receipts without claiming a commit. Unknown independent write outcomes also retain recovery receipts. Neither path automatically replays a failed batch.

MongoDB writes honour the configured write concern; unacknowledged writes are rejected. Atomic batches default to majority acknowledgement when none is configured.

Pass an ID for an unconditional mutation, or `WriteTarget::at_revision(id, revision)` to reject stale writes. A failed condition returns `Conflict`, including when the record is missing. Conflicts are not automatically retried. Every accepted update/patch advances the revision, including no-op patches; deletion returns the last persisted record. MongoDB revisions are limited to positive signed 64-bit values and fail safely at exhaustion.

Every `ServiceEngine` requires a `Policy`. Use `engine.with_context(&identity)` for calls; the application supplies authenticated identities for users and background jobs. Async, operation-specific hooks deny unspecified operations. Query hooks scope pagination; record checks also cover interrupted-read recovery candidates. Policy failure rejects the whole batch before writes.

Write hooks opt into `StateRequirement::Existing` to inspect current records. The engine batches those reads, applies read policies, and guards writes with the observed revision and immutable incarnation token. Concurrent changes, including deletion and ID reuse, cause conflicts without retries. State-dependent atomic batches require distinct mutation targets; checks run before the transaction and protect those records, rather than cross-record invariants. Hooks should avoid irreversible effects because persistence may still fail.

Stored records now require `_meta.incarnation`; earlier development data needs backfilling. Field projections and subscription permissions belong to the API and subscription phases.

The cat café service tests in `crates/firehawk/tests/service.rs` demonstrate engine usage with an in-memory adapter. Rustup installs the pinned toolchain, Clippy, and rustfmt automatically.

```sh
cargo build --workspace --all-targets --all-features --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
```

MongoDB integration tests require an isolated MongoDB 8.0 replica set with `enableTestCommands=1` for scoped fault injection. They run separately in CI; the [workflow](.github/workflows/ci.yml) contains the startup commands:

```sh
FIREHAWK_MONGODB_URI='mongodb://127.0.0.1:27017/?directConnection=true' cargo test -p firehawk-mongo --test mongodb --locked -- --ignored
```

See [AGENTS.md](AGENTS.md) for development conventions.
