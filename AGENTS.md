# Working on Firehawk

- Keep code, documentation, comments, and responses concise.
- Prefer descriptive variable and function names to explanatory comments.
- Document public interfaces only where needed to explain behaviour, constraints, or usage that names and types do not make clear.
- Comment only when intent or constraints are not clear from the code. Place comments immediately above the field, variable, or statement they explain; do not attach local details to a struct or function.
- Write functions that are easy to follow line by line. Extract meaningful steps into descriptively named functions; avoid unnecessary indirection.
- Prefer a functional style: immutable data, explicit inputs and outputs, pure transformations, and side effects at boundaries. Use straightforward Rust when it reads better than iterator chains or abstractions.
- Use the type system to enforce constraints and make invalid states unrepresentable. Prefer domain types and enums to loosely related flags or unchecked primitives.
- Prefer restricted types over validating loose types repeatedly. Validate at construction boundaries and preserve the invariant through the type's API.
- Add tests for key behaviour, subtle invariants, and likely regressions; avoid tests that merely mirror implementation.
- Put focused tests of a type or module in a `#[cfg(test)] mod tests` beside its implementation (`lib.rs` for a small crate). Exercising public methods alone is not a reason to use `tests/`.
- Reserve `tests/` for meaningful integration boundaries: cooperating components, adapters, or end-to-end scenarios tested as an external crate consumer. Choose placement by the behaviour under test, not whether it is publicly accessible.
- Avoid panic paths; use checked operations and return errors.
- Keep changes focused. Run relevant formatting, linting, and tests when available.
- Code reviews must assess correctness, design, readability, simplicity, type safety, API usability, performance, and test value against project conventions. Prioritise concrete, actionable findings; passing checks alone do not establish code quality.
- Distinguish agreed architectural decisions from proposals. Consult the project planning before architectural changes; do not treat illustrative APIs or suggested dependencies as settled decisions.
