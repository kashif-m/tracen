# tracen_verify

Compile an optional scalar field policy alongside a Tracen pack. Exhaustively check the compiled validator in a host test, then compare its behavior with a reviewed JSON table. Production code only includes the generated validator.

## Integration

Use `tracen_verify` as a build and development dependency matching the pack version. The [generated pack fixture](https://github.com/kashif-m/tracen/tree/main/crates/tracen_pack/tests/fixtures/generated-packs) shows a full example.

1. In the build script call `tracen_verify::generate(output.compiled.definition(), &policy_path, &out_dir)?` after pack generation. Give each pack its own output directory. The compile guard binds each include to its resolved path and contents so a sibling pack cannot authorize an obsolete validator.
2. Include `tracen_policies.rs` from that directory in the same module as the input types. Call the generated policy's `inspect` function with the decoded object and any trusted context. Handle all field issues together with the application's value checks.
3. In a test include `tracen_policy_tests.rs`. Bind its macro to the module containing the generated policies with `const GENERATED: tracen_verify::Generated = tracen_bindings!(super);`. An external integration test can pass the public pack crate name.
4. For presence-only packs call `tracen_verify::check(&definition, &policy_path, &inventory_path, &GENERATED, tracen_verify::DEFAULT_BUDGET)?`. For mixed packs use `check_all` as described below. A successful suite can compare approved files using `require_approved` or write a separate proposal using `propose`.

The default limit is 65,536 cases per policy. Verification covers presence after decoding, including the exact missing and forbidden fields and the public `is_clear()` decision. Dynamic policies also check the mapping from enabled names through `Fields::from_fn`. Callers own numeric ranges, context resolution, authorization and persistence. See the [language and review guide](https://github.com/kashif-m/tracen/tree/main/docs/verification).

## Further checks

- Call `positive::generate_all(definition, &[&numeric_path], &out_dir)?` once with all numeric policies for the pack. Include `tracen_positive.rs` beside the input types and `tracen_positive_tests.rs` in the host tests. List each policy in the inventory's `numeric` array with its name, caller, inventory-relative source path and object seed for unrelated required fields. Omit all projected fields from the seed and use unique keys at every nesting level.
- Pass `tracen_positive_bindings!(super)` before the budget in `tracen_verify::check_all`. The suite checks both inventories, all typed predicates and all approval tables. Apply each numeric predicate to the merged object at runtime.
- Use `trace::plan` with an independent model and a fresh driver to check bounded command sequences.
- Use `check::Verified::lean_observations` for typed Lean tables. The fixture supplies the expected domains independently so Lean can check completeness. The standalone `lean_all` and `lean` exports check individual examples. Use `performance::measure` for release-mode host benchmarks. All these checks run outside production.

The [worked examples and limits](https://github.com/kashif-m/tracen/blob/main/docs/verification/next-stages.md) describe the coverage of each check.
