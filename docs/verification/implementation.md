# Implementing field presence policies in Tracen 2.3

**Engineering plan and acceptance criteria.** See the [working integration](README.md#integration-surface) for the current API names. The [policy design](README.md) defines the semantics. The first delivery is a build-time compiler, host verifier and reviewed behavior record for optional scalar fields. Existing packs opt in individually. One application migration follows the library work.

Start with a failure that matters. A submitted survey enables only rating, yet the request supplies only comment. The result must contain **both** a missing rating and a forbidden comment. A validator that rejects for just one reason fails this test. Use this same case through parsing, reference evaluation, compiled Rust and approval expansion.

## Rust conventions for every change

Apply these to new handwritten Rust, tests, build scripts and emitted policy code. Leave unrelated existing code alone.

- **Zero explicit `return` statements.** Use tail expressions, exhaustive `match`, ordinary `?`, `ok_or_else`, `try_for_each` and `try_fold` where they fit. Extract a named operation when branches become nested. Avoid synthetic closures, single-iteration loops and `Err(...)?` for control flow.
- **Immutable by default.** Borrow the definition, inputs and contexts. Move owned values between stages. Derive collections with iterators. Keep any necessary mutation local to a parser cursor, writer or bounded accumulator. Never clone a growing set per case just to avoid a mutable binding. The generated decision function needs no mutation, heap allocation or I/O.
- **Import modules only, at the top.** Use `use std::collections;`, `use crate::policy;` and the built-in `super::` namespace. Spell types and calls as `collections::BTreeSet`, `policy::Bound` and `super::Survey`. Use external crate names directly, qualified derives and qualified trait calls. Keep prelude and same-module names natural. No glob or individual item imports, including in tests.
- **Make illegal states unrepresentable.** Use enums for fixed versus contextual sets, always versus guarded selection, and only versus except. Preserve names at the boundary. Keep each invariant beside its constructor. The generated context is a struct with mandatory named fields. Rust already checks its completeness.
- **Own the tests locally.** Put unit tests for `policy.rs` in `policy/tests.rs`, declared with `#[cfg(test)] mod tests;`. Put multi-module contracts and workflows in Cargo integration tests. Keep helpers private. Tests never need a production escape hatch.

Check these conventions on the new files and emitted samples in each review. Add a focused syntax check for explicit return expressions and non-module imports in the new surface. Include failures inside closures and nested imports plus passing cases for comments, strings and module aliases. Use a Rust parser in development tooling if needed. A path's final segment alone cannot establish whether it is a module. Review ambiguous imports and mutation manually. Keep lint tooling out of the generated pack.

## Where typestate pays for itself

Use a consuming builder for transitions where the next operation needs evidence. Prefer a small concrete type per stage with private fields. Each carries the actual data needed by the next step. Avoid a generic flag for every input, mutable setters and a final bag of optional fields.

| State | Construction and guarantee | Available next operation |
|---|---|---|
| `policy::Document` | Strict decoding succeeds | Bind against a pack |
| `policy::Bound` | Every name, shape and selector resolves | Emit Rust or plan a host check |
| `check::Plan` | The finite domain fits the budget and the adapter is bound | Run the complete comparison |
| `check::Verified` | Every expected case ran and every field agreed | Compare approved behavior or propose a candidate |
| Suite report | Every expected policy appears exactly once and every approval matches | Produce release evidence |

The host and build processes each bind their own inputs. They never pass a Rust value from the build script to the test process. The single-policy portion of a suite has this shape inside the checker.

```rust
let policies = policy::bind(definition, path, source)?;
let plan = Plan::new(&policies[0], budget)?;
plan.run(adapter)
```

Keep the public entry points in the [integration sketch](README.md#integration-surface) short. The ordinary host path runs the suite with the generated bindings. The suite aggregates each outcome into a single `check::Verified` after checking the complete inventory. An individual check cannot establish suite completeness. A diagnostic report on failure has no proposal method. A successful comparison has no method to grant human approval. Test the forbidden transitions with compile-fail examples paired with positive examples at the same visibility boundary. For private types use internal compile fixtures or a signature-level review rather than publishing constructors.

## Changes in dependency order

### 1 · Bind one policy to a real generated type

**First change.** Add `crates/tracen_verify` to the [workspace](../../Cargo.toml) with workspace metadata, Rust 1.89 and the existing dependency versions. Start with `lib.rs`, `policy.rs`, its tests and a minimal survey tracker and policy. Update the workspace lockfile. Keep unfinished APIs internal. Add the crate after `tracen_pack_codegen` in the [publication order](../../justfile) when it is ready for publication.

1. Start with the survey fixture and a misspelled exception. Assert the error names the file, policy, exact array index and valid field names.
2. Decode strict structs and closed choices directly from the JSON stream. Reject duplicate keys before any conversion to a JSON map. Exercise duplicate keys inside nested objects, unknown keys, both selectors, neither selector, duplicate names and unsupported versions. Preserve the key path through decoding.
3. Bind all policies once per definition. Use [PackGenModel::from_tracker](../../crates/tracen_pack_codegen/src/model.rs) and its `rust_types` list. Some types are emitted through helper and read-model references even with `emit_rust = false`. Cross-check original field references, external mappings, resolved Rust types, optionality and identifiers. Reject unsupported shapes and collisions before emitting anything. Keep the original named selector for independent evaluation.
4. Test a static allow list, a dynamic set with a guard, deny-all, an unreferenced type, an implicitly emitted type, external aliases and a reserved identifier. Test invalid static restrictions even when the guard could be false.

**Exit.** `cargo test --locked -p tracen_verify` exercises positive and negative bindings. The existing pack build API, tracker ID and generated artifacts remain unchanged. No checker or emitter stub is needed for this change.

### 2 · Establish the oracle and the existing behavior

Implement the reference evaluator and domain planner in `check.rs`. Work on ordered sets of wire names using the [set equations](README.md#complete-v1-grammar). Do not call emitter logic. Compute the product with checked arithmetic before enumeration. Stream deterministic cases with a default limit of 65,536 per policy. Fail on overflow, excess size, incomplete traversal or adapter failure.

Pin a literal truth table, the two-error witness, zeros, false, empty text, omission and null. The dynamic survey has 32 cases and 15 acceptances. The fixed policy allowing and requiring only rating has four cases and one acceptance. Check exact issues in every case. Distinguish a decoder failure from a rejection. Record a replayable first difference and the total number of differences.

In the consuming application, capture the pre-migration public result and error order in test fixtures before changing production code. A legacy first-error function can characterize the public result only. It cannot produce proof of every field issue.

**Exit.** Boundary budgets pass or fail as specified, two swapped cases with equal totals fail, and the existing application remains the sole runtime authority.

### 3 · Generate and execute the shipping validator

Add `emit.rs` and the opt-in build operation. Consume `output.compiled.definition()` after [pack build](../../crates/tracen_pack/src/build.rs). Register the policy path for Cargo rebuilds. Emit a deterministic Rust include under `OUT_DIR` beside the generated types. Emit a separate host test include for adapters. The pack uses the verifier as a build and development dependency only.

Generate named fields, an issue enum, a small pure decision function, `inspect` and `is_clear`. Omit unused context dimensions. Use a fixed source skeleton with validated identifiers. Preserve per-field decisions so callers can interleave value checks. Keep the checker independent of the emitted field order.

Extend the [isolated generated packs](../../crates/tracen_pack/tests/fixtures/generated-packs/README.md) with a survey fixture, keep the existing packs as opt-out controls and refresh the isolated lockfile. Decode real inputs, check round trips by presence, and exercise one field at a time against the expected wire names. Run the reference comparison against the actual compiled exports. Test policy-only rebuilds without cleaning the target directory.

**Exit.** Both survey policies pass. Dropping the exception, inverting the guard or swapping the generated mapping each produces a concrete failure. Confirm unchanged control outputs and no normal target dependency on `tracen_verify`.

### 4 · Gate releases on approved behavior

Add `approval.rs`. Serialize the [review format](README.md#4-business-approval) in sorted order and verify its expansion against every case. Keep source identity and run metadata in a separate report. Read the expected policy inventory independently of generated test registration. Fail on missing, duplicate, extra or skipped policies, stale artifacts, malformed columns and zero executed cases.

Use a read-only check in CI and an explicit local proposal command writing to a separate directory. A mismatch in compiled behavior stops before proposal. Compare proposed changes to the base revision even if a developer edited the approval in the same change. Require review of semantic changes through repository review settings. Do not let snapshot updates rewrite approvals.

**Exit.** Removing the exception changes exactly one survey cell. A changed baseline cannot hide a generator defect. Deleting a test binding, policy or approval fails the suite. Formatting-only changes preserve the semantic approval.

### 5 · Prove consumer compatibility and migrate one caller

Run the [CI workflow](../../.github/workflows/ci.yml) against both lockfiles. Existing Rust filters include JSON under `crates/`. Ensure approval-only changes also run the isolated suite and the semantic diff. Run `just check`, `just conformance` with real `tsc`, the Rust 1.89 jobs and a packaged external consumer. Check the dependency graph, incremental rebuilds and unchanged non-participating packs. Verify the publish order and version bump include the new crate.

Use a separate consumer change with locally matched dependencies for the trial. Bind trusted application facts, compare public outcomes and preserve validation order. Replace only the presence branch after parity and product review. Remove the temporary duplicate branch, keep regression fixtures and exercise every caller. Revert the consumer change and its dependency locks to roll back. No stored data migration is involved.

**Exit.** One real application uses the generated validator, the public errors remain stable and every opted-in policy has reviewed evidence. A passing host check covers field presence for its declared domain. See [stages 6–9](next-stages.md) for joint numeric constraints, bounded histories, Lean evidence and performance budgets. Patch merging stays with the caller.
