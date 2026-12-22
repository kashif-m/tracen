# Verification stages 6–9

These stages follow the [presence compiler](README.md). Each has a runnable exit check and a limit on what that check can establish. Complete them in order. Keep existing presence files valid.

| Stage | Implementation | Exit check |
|---|---|---|
| 6 · Cross-field constraints | Bind an `any_positive` predicate to named optional numeric fields of a generated object. Check the merged object. Keep input decoding, patch semantics and ranges in the caller. | Generate and compile a typed Rust predicate. Compare every joint combination of absent, negative, zero and positive representatives to an independent reference. Review the whole joint table. Exercise omission versus explicit clearing through the consumer. |
| 7 · Transitions | Explore command words from a fresh initial state with a bounded Rust checker. Match each result and projected post-state against a separate model. | Reject over-budget explorations before side effects. Find a shortest failing trace in a faulty machine. Replay a bounded lifecycle against the consumer's SQLite store including rejected writes and replay. |
| 8 · Lean | Prove the presence decision and the positive selection rule, then check evidence obtained from compiled Rust. | Run a pinned Lean compiler without proof holes. A deliberately corrupted observation must fail. Identify the trusted link between the executable and the proof. |
| 9 · Performance | Bound the work of generated decisions and benchmark release builds against explicit budgets. | Enforce structural limits and a repeatable latency check, including a negative test. Record host, workload and results separately from semantic approvals. |

Only the listed finite domains are exhaustive. A trace bound limits history coverage. A measured time budget gives evidence for one build and workload. The application team owns the initial policy review, performance targets and distribution decision.


## 6 · Require at least one positive value

The [sample pack](../../crates/tracen_pack/tests/fixtures/generated-packs) declares an object with optional minutes and steps. Give it a companion file like [effort.json](../../crates/tracen_pack/tests/fixtures/generated-packs/effort.json).

```json
{
  "version": 1,
  "name": "effort",
  "input": "Effort",
  "any_positive": ["minutes", "steps"]
}
```

1. In the [build script](../../crates/tracen_pack/tests/fixtures/generated-packs/build.rs), call `tracen_verify::positive::generate_all(definition, &[&path], &out_dir)?` once with the pack's complete list of numeric policies. Binding requires two to eight distinct optional fields of type `int`, `float` or `number`. Include `tracen_positive.rs` next to the generated `Effort` type. The generator checks for duplicate module names before replacing the entire include. Changing an input path leaves the include path stable. Changing a JSON `name` requires updating the Rust callers.
2. Call `effort::accepts(&merged)` where the application has applied edits. With five minutes stored, omitting minutes retains five and clearing minutes removes them. Only the application knows which operation a request encodes. A positive field satisfies this one predicate even when another value is negative. Continue applying range, unit and permission checks.
3. Add `{"name":"effort","caller":"record_effort","source":"effort.json","seed":{}}` to the [inventory](../../crates/tracen_pack/tests/fixtures/generated-packs/inventory.json) under `numeric`. Resolve each source relative to the inventory directory. Supply unrelated required values in the seed using synthetic data. In the [host test](../../crates/tracen_pack/tests/fixtures/generated-packs/src/survey/tests.rs), include `tracen_positive_tests.rs` and pass `tracen_positive_bindings!(super)` before the budget in `check_all`. The suite matches every compiled policy to a unique inventory entry and checks its source digest before execution. It decodes, re-encodes and checks every tuple of null, −1, 0 and 1 against an independent class decision. Two fields give 16 tuples and seven successes. This does not cover all floating-point values, malformed transport data or every seed.
4. After parity, use the suite's `propose` and `require_approved` methods for all policies together. The field list is sorted. Each base-four digit selects absent, negative, zero or positive, with the first field changing fastest. Row 3 means positive minutes and absent steps. Run `just policy-diff BASE path/to/approved/effort.behavior.json` to see concrete examples of changed outcomes. Use canonical candidate formatting.

Existing packs can still pair `positive::generate` with `positive::check` for an individual policy. That API checks only its supplied predicate. Use distinct filenames after replacing hyphens with underscores and removing the extension. Both APIs emit a Cargo build marker that makes an obsolete include fail compilation when the current build script no longer emits it. During migration, replace the per-file includes with the pack include and register the numeric inventory and test bindings together.

## 7 · Check histories

Use [trace::plan](../../crates/tracen_verify/src/trace.rs) with a distinct command alphabet, maximum depth and maximum number of executed steps. Its checked size is the sum of `length × alphabet_size^length` for each nonempty length. For six commands and depth three, allow 726 steps across 258 words. Driver-internal retries cost extra.

Call `run(initial, fresh, predict, execute)` only after planning succeeds. Supply an independent state model and a fresh driver for each word. Put observable effects and business errors into the compared state. Use a driver error for a broken fixture. The first mismatch identifies a shortest failing prefix. See the [faulty-machine test](../../crates/tracen_verify/src/trace/tests.rs). The application chooses meaningful commands, initial conditions and observations. Longer histories, concurrency and unobserved effects are outside the result.

## 8 · Check proof evidence

Run `nix develop -c just prove` from the repository root. The [flake](../../flake.nix) pins a separate Nixpkgs release for Lean 4.19.0 so ordinary Rust toolchain updates leave the proof compiler unchanged. With Cargo and Just installed, `nix shell .#lean -c just prove` also works. For a version upgrade, update the `leanPkgs` input, lockfile and [toolchain file](../../proofs/lean-toolchain) together.

The [proof runner](../../scripts/check-proofs.sh) prefers Lean on PATH, falls back to the matching unpacked release under `target/` if needed, and checks the version before running. An explicit `just prove /absolute/path/to/lean` selects that executable.

The fixture supplies typed observation tables and derives the expected numeric policy names and widths separately from the approved inventory and case counts. [Lean](../../proofs/Required.lean.in) enumerates all 16 field tuples and each policy's Boolean product in canonical order, checks exact coverage and evaluates every decision. It also checks the three theorem statements and allows only `propext` and `Quot.sound` as dependencies. The runner reports Lean's count after successful verification.

Six negative controls require rejection of a missing theorem, numeric rows hidden in a comment, a duplicate input in each table and an incorrect decision in each table. Inspect `target/proofs/Observed.lean` to replay the check independently.

The [model](../../crates/tracen_verify/src/Policy.lean) proves that an issue-free field meets its obligations, lifts this equivalence over any list of fields, and characterizes a positive selection by existence. Repeated observations collapse to the same Boolean tuple. Rust checks all declared rows before exporting these tuples. Lean checks their reported results. Correct compilation, the field bindings, projection to Booleans, evidence collection and application wiring remain trusted. The app build requires no Lean installation.

## 9 · Guard work and measure time

Run `just check` for the generated syntax checks and `just verify-performance` for a release benchmark. Inspect `target/verification-performance.json`. The syntax tests visit generated functions and methods, count field mappings, reads, decisions and issue checks, and reject unexpected calls or loops. The `survey.inspect_and_decide` workload measures inspection through `is_clear()`. The benchmark warms each workload, takes 31 batches of 50,000 calls and compares the 95th percentile of the per-batch means to the budget in nanoseconds per call.

The sample's 250 ns budget is an initial regression guard. Collect repeated runs on the target runner, record compiler, architecture and input mix, and choose a threshold with headroom for observed variance. Measure storage, network and rendering separately for end-to-end targets. A passing benchmark cannot establish minimal latency.

## Reproduce the checks

```sh
just check
just conformance /absolute/path/to/tsc
cargo test --locked -p tracen-policy-diff
nix develop -c just prove
just verify-performance
```

The [CI workflow](../../.github/workflows/ci.yml) runs these checks separately from approval review. Run `just policy-diff BASE` for both the sample presence tables and the numeric table. Semantic changes require product review even when all checks pass.
