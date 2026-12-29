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

Services can derive structural inputs and metadata or define specialised contracts by hand. The `firehawk-mongo` adapter supports indexed reads, cursor pagination, generated UUIDv7 string IDs, single-record CRUD, and native bulk mutations. Single writes return records; bulk writes return per-item `WriteReceipt` IDs or errors. Independent batches are unordered and preserve response order. Input-only write policies require no record pre-read; unmatched updates may use a batched revision-only lookup for error classification.

`request.atomic(...)` commits an ordered mix of mutations within one service using a MongoDB transaction. Atomic execution requires a replica set or sharded cluster and never falls back to independent writes. `AtomicError::Aborted` confirms rollback; `CommitUnknown` retains candidate receipts without claiming a commit. Unknown independent write outcomes also retain recovery receipts. Neither path automatically replays a failed batch.

MongoDB writes honour the configured write concern; unacknowledged writes are rejected. Atomic batches default to majority acknowledgement when none is configured.

Pass an ID for an unconditional mutation, or `WriteTarget::at_revision(id, revision)` to reject stale writes. A failed condition returns `Conflict`, including when the record is missing. Conflicts are not automatically retried. Every accepted update/patch advances the revision, including no-op patches; deletion returns the last persisted record. MongoDB revisions are limited to positive signed 64-bit values and fail safely at exhaustion.

Every `ServiceEngine` requires a `Policy`. Use `engine.with_context(&identity)` for calls; the application supplies authenticated identities for users and background jobs. Async, operation-specific hooks deny unspecified operations. Query hooks scope pagination; record checks also cover interrupted-read recovery candidates. Policy failure rejects the whole batch before writes.

Write hooks opt into `StateRequirement::Existing` to inspect current records. The engine batches those reads, applies read policies, and guards writes with the observed revision and immutable incarnation token. Concurrent changes, including deletion and ID reuse, cause conflicts without retries. State-dependent atomic batches require distinct mutation targets; checks run before the transaction and protect those records, rather than cross-record invariants. Hooks should avoid irreversible effects because persistence may still fail.

Stored records now require `_meta.incarnation`; earlier development data needs backfilling. Field projections and subscription permissions belong to the API and subscription phases.

## Derived services

```rust
use firehawk::{NonEmptyString, Schema, SchemaService};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize, Schema)]
#[firehawk(name = "cats", id = NonEmptyString, serde)]
struct Cat {
    #[firehawk(immutable, channel)]
    cafe: NonEmptyString,
    name: NonEmptyString,
    note: Option<String>,
}

type Cats = SchemaService<Cat>;
```

The derive generates `CatCreate`, `CatUpdate`, `CatPatch` and `CatFilter`. Immutable fields appear only in create inputs and declared filters. `create_with = function` supplies server-initialised fields; `channel = [field_a, field_b]` on the struct declares a compound immutable channel. The MongoDB adapter maps generated inputs and indexes; custom services can reuse these mappings. Generated serde inputs require the `serde` feature and reject unknown fields.

Use `request.modify(target, transform)` for a guarded server-side transformation, or declare an `UpdateMethod` and invoke `request.call::<Method>(input)`. Methods require a `MethodPolicy` opt-in, authorised reads and ordinary update checks. Rejected transformations do not write. Successful ones read once and write against the observed record.

`firehawk-ws` provides a bounded JSON request/response transport over Axum WebSockets. Explicitly register typed procedures, supply an authenticated connection context, and call the same service engine used by internal callers. Responses correlate by request ID; disconnects may leave writes with unknown outcomes and are never automatically replayed.

[Cat Café](docs/cat-cafe.md) demonstrates generated schemas, a custom method and a browser connected over WebSocket. The core service tests exercise an in-memory adapter. Rustup installs the pinned toolchain, Clippy, and rustfmt automatically.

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
