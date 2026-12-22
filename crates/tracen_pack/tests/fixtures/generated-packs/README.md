# Generated pack conformance

From the Tracen repository root, run `just conformance /absolute/path/to/tsc` (or `just conformance` when `tsc` is on PATH).

This isolated test crate builds the hydration and sleep fixture DSLs through `tracen_pack::build`, compiles the actual generated Rust adapters, and executes validation and generic daily aggregation. The recipe also strictly type-checks all generated core and compatibility TypeScript contracts. The fixtures require no workout-specific helper implementation or external identity types.

This complements the shared pack runtime validation/reload tests. It does not claim Android JNI coverage or persistence failure recovery.

The survey fixture opts into `tracen_verify` for three policies. The host test matches both sets of generated bindings to `inventory.json` before checking 32 dynamic and four fixed presence cases and 16 numeric cases. The `approved/` directory contains all three tables, including `effort.behavior.json`. All three results appear in the conformance report. The verifier is a build and test dependency. The hydration and sleep packs continue to build without policies.

Run `just policy-propose target/new-candidates` for a fresh review directory and `just policy-diff HEAD` for changes to the working approvals. See the [verification guide](../../../../../docs/verification/README.md) for details.
