# Working on Firehawk

- Keep code, documentation, comments, and responses concise.
- Prefer descriptive variable and function names to explanatory comments.
- Document public interfaces only where needed to explain behaviour, constraints, or usage that names and types do not make clear.
- Comment only when intent or constraints are not clear from the code. Place comments immediately above the field, variable, or statement they explain; do not attach local details to a struct or function.
- Write functions that are easy to follow line by line. Extract meaningful steps into descriptively named functions; avoid unnecessary indirection.
- Prefer a functional style: immutable data, explicit inputs and outputs, pure transformations, and side effects at boundaries. Use straightforward Rust when it reads better than iterator chains or abstractions.
- Use the type system to enforce constraints and make invalid states unrepresentable. Prefer domain types and enums to loosely related flags or unchecked primitives.
- Add tests where they protect key behaviour, subtle invariants, or likely regressions. Minimise unit tests that merely mirror implementation; prefer focused integration tests for cross-component guarantees.
- Use `expect` only in tests. Do not introduce other panic paths; use checked operations and return errors. Test assertions remain appropriate for verifying behaviour.
- Keep changes focused. Run relevant formatting, linting, and tests when available.
- Distinguish agreed architectural decisions from proposals. Consult the project planning before architectural changes; do not treat illustrative APIs or suggested dependencies as settled decisions.
