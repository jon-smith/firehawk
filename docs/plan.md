# Firehawk plan

Status: phases 0–3 merged; phases 4–5 implemented on cat-cafe; phase 6 in progress. Cat Café same-shift updates passed live WebSocket and two-tab browser verification. Source: “Plan Rust Framework” discussion and subsequent project setup. Resolve decisions within the phase they affect, before implementing dependent behaviour.

## Phases

0. Planning: consolidate accepted decisions and map remaining work. Complete.
1. Typed service core: hand-written schemas, IDs, metadata, errors, queries, patches, storage contracts. Complete.
2. Persistence: MongoDB adapter, CRUD, indexes, bulk operations, revisions, and explicit atomic batches. Complete.
3. Hooks and access control: typed hooks, request identity, authorisation, guarded existing-state reads. Complete.
4. Schema generation and custom methods: derive service inputs and metadata from the proven hand-written contract; define typed custom operations and their policy/mutation lifecycle.
5. WebSocket request/response: expose typed service operations and custom methods through a multiplexed, authenticated connection; connect Cat Café.
6. Subscriptions: channels, projections, ordered delivery, snapshot-to-live transition; resolve publication and event guarantees.
7. Recovery: bounded replay, reconnect cursors, snapshot fallback, changedSince; resolve gaps, backpressure and interrupted requests.
8. Clients: generated transport-independent TypeScript and Rust/WASM APIs with WebSocket request and subscription handling.
9. REST and OpenAPI: add an HTTP transport for integrations and tooling, including Scalar, using the same service contracts.
10. Optional persistence: version history, soft deletion, restoration, upserts.
11. Release: examples, regression coverage, benchmarks, observability, documentation.

Build working vertical slices; test important guarantees as they arrive.

## Accepted baseline

- Schema-first Rust framework; prioritise performance, type safety, and minimal boilerplate. Exact macro syntax and dependency choices remain open.
- Firehawk owns all writes, including background jobs and custom methods. Direct storage reads are permitted; direct writes are unsupported.
- Services and subscription contracts are storage-independent. Keep backend-specific optimisations inside adapters; MongoDB is the initial adapter target.
- State synchronisation is the default client abstraction. Offer separate every-mutation subscriptions; initially both consume every relevant mutation without coalescing.
- Subscription filters use explicitly declared channels of indexed, immutable fields, including compound channels. Generate indexes, immutable input constraints, routing, and typed client methods. Support service-wide and ID subscriptions and projections; arbitrary mutable filters and live sorted windows are deferred.
- Start with one server process. Preserve boundaries that allow future multi-process event distribution without changing service definitions or client contracts.
- Use bounded in-memory replay initially. State subscribers fall back to a fresh snapshot when replay is unavailable; event subscribers receive an explicit gap. Replay cannot survive process restart.
- Maintain framework-controlled creation/update timestamps and per-object revisions. Offer changedSince as an incremental query, not lossless recovery: timestamps cannot reliably recover hard deletes or all concurrent commits.
- Bulk operations are first-class across clients, services, and adapters. Avoid implementing the storage interface solely as loops over individual operations.
- Hooks are strongly typed and operation-specific. Fetch existing state only when explicitly needed; preserve the single-write path otherwise. Existing-state validation must be protected against concurrent modification.
- Custom methods run on the server and can use guarded read-modify-write. Clients invoke the typed method rather than sending transformation code. The specific Rust API remains open.
- WebSocket is the primary application-client transport for both request/response operations and subscriptions. REST and OpenAPI follow as an additional transport and documentation surface. Generated TypeScript and Rust/WASM client APIs are transport-independent.

## Decisions to resolve during implementation

| Topic | Proposed starting point | Must settle |
|---|---|---|
| Concurrency | Optional expected revisions accepted. Existing-state hooks must guard the state they validate | Conflict result, revision lifecycle, no-op behaviour, retry policy |
| Publication | See phase 6 guarantees below | Adapter change capture and publication integration |
| Initial snapshot | See phase 6 guarantees below | Bound snapshot duration and define paged snapshot behaviour |
| Event contract | See phase 6 guarantees below | Reusable wire representation |
| Bulk semantics | Accepted write receipts for bulk/atomic responses; native unordered independent writes and explicit ordered transactions | Bulk hook batching in phase 3; subscription change capture in phase 6 |
| Access control | Explicit subscription policy grants the channel and projection. Record-level read checks apply to snapshots and matching live changes | Proactive permission invalidation without a matching change |
| Custom methods | A typed read-modify-write operation that reuses the authorised record | Policy checks, revision/incarnation guards, rejection without mutation, and avoiding redundant reads |
| WebSocket protocol | Multiplex requests, responses and subscription events on one connection | Wire format, request correlation, authentication, errors, cancellation, limits and ambiguous write outcomes |
| Schema core | Domain IDs, checked revisions, typed filters, distinct create/update/patch inputs | ID generation, timestamps, omitted/null/set patch states, capability representation |

These are proposals, not accepted defaults. The earlier transaction-log, MongoDB change-stream, before-image, and mutable-query subscription suggestions were superseded or left unapproved.

## Boundaries to preserve

- Schema metadata feeds service inputs, adapter mappings, API contracts, and client generation.
- The service engine owns validation, hooks, access control, and mutation orchestration.
- Storage adapters own persistence and expose explicit capabilities and committed results.
- Event distribution owns ordering, routing, bounded buffers, cursors, and gap reporting.
- Transports consume the same service and subscription contracts. Keep connection management, encoding and request correlation out of the service engine and generated service APIs.
- Keep one library until a concrete dependency or compilation boundary justifies another crate.

## Implementation checkpoints

- Agree concurrency behaviour first, then specify publication and snapshot ordering together.
- Define observable failure behaviour for restart, cancellation, replay exhaustion, slow clients and interrupted requests. Do not implicitly replay writes with unknown outcomes.
- Identify focused conformance cases: concurrent updates, stale hooks, create/delete during snapshot, delayed publication, replay gaps, and partial bulk failure.
- Record remaining schema and access-control choices before their implementation phases.
- Start phase 1 with one hand-written service contract before investing in macros or client generation.

## Phase 1 progress

- Hand-written Service schema defines domain IDs, data, distinct inputs, validation, typed filters/order, and pagination cursors.
- Core includes records/metadata, checked revisions, nullable patch semantics, portable errors with backend sources, and indexed batch validation errors.
- ServiceEngine exposes validated CRUD plus native batch entry points. Read/create/update/patch/remove adapter capabilities are separate traits; unavailable writes cannot be called.
- Bulk validation rejects the whole input batch before persistence; successful validation permits independent writes with ordered per-item outcomes. Interrupted batches preserve known successes/failures and explicit unknown/unattempted outcomes. Atomic batches remain a later explicit capability.
- Conflict errors are deferred until phase 2 defines concurrency semantics. Validation policies live in a separate test fixture, outside cat inputs.
- Cat café service tests exclude immutable café IDs from update/patch inputs. Framework-generated enforcement awaits schema generation in phase 4.
- Focused in-memory integration tests exercise CRUD, validation-before-write, batch partial failure/order, no read-before-patch, and query continuation; a compile-fail test protects capability gating.
- Phase 2 must resolve revision lifecycle, expected-revision options, atomic batch capabilities, and actual adapter semantics. Fixture choices do not establish production concurrency defaults.

## Phase 2 progress

- Created phase-2 from merged main.
- User agreed optional expected revisions: callers may condition a mutation on the version they last read.
- Added a separate MongoDB adapter crate to isolate driver dependencies and backend schema mapping from core services.
- Initial slice implements get/get_many/find, BSON record decoding, deterministic schema-mapped pagination, and additive timestamp/channel indexes.
- Batch reads preserve input order and duplicates; interrupted reads preserve known records and leave unresolved items explicitly unknown.
- Added optional core serialization support that validates restricted types on deserialization.
- Real MongoDB integration tests run explicitly in CI and use isolated test databases locally.
- Added generated UUIDv7 string IDs, overridable by the backend schema, and framework-managed creation/update metadata.
- Added single create/update/patch/remove. Updates/patches use atomic find-and-update with exact post-mutation records; deletes return the last persisted record. Mutable-field mapping cannot target framework metadata or undeclared data fields.
- WriteTarget preserves unconditional ID calls and supports explicit expected revisions. Failed conditional writes return Conflict without fetching a current revision, including when the ID is missing. No application-level conflict retries.
- Implementation defaults for review: every accepted update/patch, including no-op input, advances the revision; timestamps never move backwards for a record; MongoDB counters stop at i64::MAX. Deletion does not allocate a new persisted revision; subscription deletion semantics remain phase 6 work.
- Split single and native-batch mutation capabilities. Native unordered batch creation preserves per-input successes/failures and reports uncertain outcomes on interrupted writes or failed write concern.
- Added real-database regression coverage for generated IDs, metadata/immutable fields, nullable patches, simultaneous conditional writers, stale replacements/deletes, duplicate constraints, and revision exhaustion.
- User accepted write receipts instead of full records for bulk and atomic batches. This supersedes the proposed pre-read/revision-guarded bulk design: ordinary bulk writes do not add an expected revision unless the caller supplies one.
- Added native unordered bulk update/patch/delete using verbose per-operation acknowledgements. Receipts preserve input order and IDs; counters and optional revision conditions use the same atomic filters as single writes. Only unmatched updates may perform a batched metadata-only diagnostic read.
- Added explicit AtomicStorage and engine.atomic with mixed ordered mutations in one service. MongoDB executes native bulk writes within a snapshot/majority transaction; unsupported deployments are rejected rather than downgraded.
- Atomic validation rejects inputs before storage. Body failures abort all mutations. Commit acknowledgement failures return CommitUnknown with recovery receipts and never replay the body. Independent unknown outcomes likewise preserve candidate IDs.
- CI now starts a single-node replica set. Scoped failpoint tests cover no pre-reads, uncertain bulk acknowledgements, and uncertain commits; rollback tests cover duplicate constraints, failed revision conditions, and exhausted counters.
- Phase 2 is complete. Subscription delivery still needs its own change-capture design in phase 6; bulk receipts do not provide the mutation data required for subscriptions.

## Phase 3 progress

- Created phase-3 from merged main. User accepted the same policy checks for every call, including background jobs; no trusted-internal bypass.
- ServiceEngine requires an explicit Policy. Request-scoped calls borrow application-defined identity/context; authentication remains the application boundary.
- Added deny-by-default, async, operation-specific hooks for reads, create/update/patch/remove, and atomic requests. Hooks inspect typed inputs; schema validation remains pure and runs before state reads.
- Query hooks scope filters before pagination. Record-level checks cover complete and interrupted batch-read recovery data; denied responses retain no records or cursors.
- Single and native batch calls share hooks. Bulk hooks receive all inputs in one call; atomic preflight calls each represented operation hook once, plus a whole-batch hook. Hook rejection prevents all writes.
- Existing-state hooks are opt-in per mutation type. They use one native batch read for multiple targets, apply read policies, preserve explicit caller conditions, then guard the writes with observed revision and incarnation.
- Added a generated immutable incarnation token to metadata and opaque write conditions, preventing deletion/recreation at the same ID/revision from passing state checks. Existing development records need an incarnation backfill.
- State-dependent atomic checks run before the transaction. Such batches reject repeated mutation targets, since initial-state checks cannot validate intermediate states. Input-only atomic batches retain repeated-target support. Cross-record policy reads are outside these guards.
- Policy failures preserve their source errors and distinguish access denial, invalid input, and failed policy dependencies. Preflight batch rejection is distinct from interrupted writes.
- Subscription channel permissions, permission-change handling and projections remain phase 6; transport authentication integration remains phase 5. Post-commit delivery remains part of publication design, not a fallible preflight hook.

- Verified formatting, strict Clippy, workspace build, 25 core/adapter/doctests and 18 real MongoDB tests (43 total).

## Phase 3 review

- Fixed record-authorisation ordering: complete and interrupted existing-state reads are authorised before caller conditions, missing targets, or storage errors are reported. Regression coverage reproduced the original revision-disclosure path before the fix.
- Removed Clone/Eq/Hash requirements from the core service ID contract; mutation methods carry the bounds they need. A focused engine test protects read-only compatibility with opaque IDs.
- Split write preflight into fetch, authorisation, and pure condition-validation steps. Clarified adapter condition/incarnation requirements and batch rejection messages.
- Updated AGENTS.md test placement guidance. Integration tests retain cooperating policy/engine/storage and real MongoDB scenarios; the ID compatibility test sits beside the engine.
- Fresh review checked design, readability, simplicity, type safety, API usability, performance, and test value. Corrected the atomic compile-fail example so it fails on the missing transaction capability, rather than unrelated ID bounds. No remaining actionable findings.


## Phase 4 progress

- Added a separate proc-macro crate using syn and quote. The `Schema` derive supports named, non-generic record structs, domain IDs, server-initialised create fields, immutable fields, and single/compound immutable channels. Generated inputs exclude immutable fields from update/patch and server-initialised fields from create.
- Generated `SchemaService` supplies the standard service contract. Specialised services may retain handwritten operation contracts while reusing generated types and mappings. Metadata exposes record fields, declared channels and Rust type names; it is not yet a portable wire schema.
- Opt-in serde generation distinguishes omitted, nullable and set fields, rejects unknown fields and requires complete create/update inputs. The MongoDB adapter generates literal equality filters, deterministic ID pagination, mutable field mappings and channel indexes. Query mapping is now fallible to propagate serialization failures.
- Added `ServiceRequest::modify` and typed `UpdateMethod`/`MethodPolicy` contracts. The engine authorises and reads once, validates the transformation, runs the same update checks as ordinary writes, and guards the write with revision and incarnation. Method rejection returns the authorised unchanged snapshot; conflicts are not retried.
- Cat Café uses generated shift inputs and an owner channel, plus a typed play-turn method. Raw replacements still require a legal transition and an explicit revision. The frontend remains local until phase 5.
- Scope: custom methods currently cover guarded single-record updates. Transport routing, portable wire schema/type registration, and more general custom operations remain to be designed as concrete consumers require them. Arbitrary query combinations are not subscription declarations.
- Reviewed the shared update lifecycle, immutable channel enforcement, nullable input semantics, generated MongoDB mappings and method authorisation. Formatting, strict Clippy, workspace build, 42 workspace tests/doctests and the no-default-features core tests passed. The 21 live MongoDB tests remain unverified locally.

## Phase 5 progress

- Added `firehawk-ws` as an Axum/Tokio transport boundary. Applications register typed procedures explicitly; the router decodes their inputs, dispatches with an application-supplied authenticated context and serializes their outputs. Cat Café exposes open, get and play-turn through the existing service policies, not raw record mutation.
- Initial JSON protocol: `{id, route, input}` requests; `{id, status: "ok", result}` or `{id, status: "error", error}` responses. IDs correlate concurrent requests independently of completion order. Malformed envelopes return a null ID and `invalid_request`; duplicate in-flight IDs terminate the connection. Error codes do not expose backend or policy failure details.
- Starting limits: 64 KiB inbound messages and frames, 16 concurrent requests per connection, five seconds to authenticate or send. Accepted calls finish after connection loss; the result can be unknown. No implicit write retries, cancellation protocol or idempotency keys. A disconnected create may leave an orphan record.
- Cat Café uses a browser-generated random UUIDv4 bearer token as anonymous possession-based identity. The server derives its owner ID from the token's SHA-256 hash, checks the configured origin and never includes ownership in the game response. This is a local example, not account authentication. The browser stores the shift ID, resumes it after refresh and reloads on revision conflict. Revisions travel as decimal strings to preserve precision in JavaScript. Animations remain local, but outcomes and the visitor come from the server.
- Added a runnable local server, Vite WebSocket proxy, browser response-correlation and state tests, and an ignored live WebSocket/MongoDB test wired into CI. Subscriptions and automatic recovery remain phases 6–7; generated wire schemas/client APIs and broader CRUD/bulk route registration remain later work. These protocol choices are starting defaults for review, not a compatibility promise.
- Reviewed request correlation, bounded concurrency, identity scoping, revision precision and stale/disconnected client state. Formatting, strict Clippy, workspace build, 44 Rust tests/doctests, no-default-features core tests and six browser-side tests plus type checking/build passed. The 22 live MongoDB/WebSocket tests require a network-capable environment and remain unverified locally.

## Phase 6 guarantees

- Publish only committed mutations. Creates and updates carry the exact committed post-image. Deletes identify the ID and incarnation and supply immutable channel keys for routing. Rejections, conflicts and rolled-back writes emit no changes. Independent bulk writes publish confirmed successes; an atomic batch publishes together after commit.
- Each service has one publication order per stream epoch. All subscribers see matching changes in the same relative order. Revisions increase within an incarnation, and deletion precedes recreation of the same ID. Unrelated records need only a consistent publication order. There is no cross-service ordering guarantee.
- A state snapshot carries a publication cursor. It reflects all changes through that boundary, and the live feed covers matching changes after it. Writes racing the snapshot appear in the snapshot or the feed, including deletes and ID reuse.
- Cursors are opaque stream epoch and position identifiers. A subscriber that loses continuity receives an explicit gap and no later events on that feed. Overflow, an unresolved write outcome and a previous process epoch can invalidate continuity. Filtering can skip positions, so clients cannot infer gaps from cursor positions or record revisions. If the connection is gone, report the gap when the cursor is next presented. Phase 7 adds cursor-based reconnect, bounded replay and fresh-snapshot recovery.
- Start with one coordinator per service in one process. Coordinate the storage write and publication with the snapshot boundary. Once a write starts, finish publication independently of the client's connection. If the service cannot establish what committed, stop publication before later changes and withhold new subscription snapshots until a trustworthy boundary can be established. Serialising this path is a throughput trade-off. Durable and multi-process publication can be added behind the same contract.

## Phase 6 progress

- The optional Firehawk subscription module coordinates single-process writes, publication and authorised snapshots. It exposes a bounded live feed with opaque cursors and terminal gaps. The publishing storage wrapper captures committed records for single creates, updates, patches and deletes, including custom methods that use the update path.
- Cat Café uses this coordinator for its owner-authorised shift subscription. A subscription gap closes the example client connection so the player can reload. An uncertain write seals the coordinator, including further coordinated writes, until the service can establish a trustworthy boundary.
- MongoDB's optional `subscriptions` feature captures native bulk and atomic changes. Independent successes publish in input order within each native batch. Repeated IDs run in consecutive native batches so intermediate revisions are captured. Atomic batches capture within one transaction and publish one ordered change set after confirmed commit. A rollback publishes nothing.
- A capture failure preserves confirmed receipts. If an outcome or its change cannot be confirmed, the feed delivers any already confirmed prefix followed by a terminal gap. The coordinator withholds new snapshots and writes until a trustworthy boundary can be established.
- Schemas opt into generated service-wide, ID, single-field and compound channels with `#[firehawk(subscriptions)]`. Generated channels use the same keys for indexed snapshot filters and live routing. Only fields marked `#[firehawk(project)]` can appear in generated projections. Omitted fields stay absent, selected nulls stay null, and deletion events expose only the ID and incarnation.
- The service request API requires an explicit policy grant for the channel and fields, and rechecks it before each matching publication. ID subscriptions also use the existing ID-read check. Snapshot limits reject oversized results without opening a partial feed. Cat Café uses the generated owner and ID matchers and keeps its computed shift view.
- A reusable subscription wire protocol remains open.
