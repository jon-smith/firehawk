# Firehawk

A schema-first, real-time application framework written in Rust. Define typed services once to drive persistence, APIs, subscriptions, and generated clients with minimal boilerplate.

Planned capabilities:

- Typed CRUD, bulk operations, and operation-specific hooks.
- Storage-independent services, with MongoDB as the first adapter.
- REST APIs and WebSocket subscriptions with projections and reconnect recovery.
- Generated TypeScript and Rust/WASM clients, plus OpenAPI documentation.

Firehawk is in early design; no framework implementation or build commands are available yet. The initial deployment target is a single server process, with room for future multi-process support.

See [AGENTS.md](AGENTS.md) for development conventions.
