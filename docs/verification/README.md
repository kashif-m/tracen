# Field presence policies

**Implemented in the working tree for the planned 2.3 release.** The published 2.2 packs continue to work without policy files.

The [implementation plan](implementation.md) gives the order of changes, Rust conventions and acceptance tests.

A pack author should be able to say “during submission, require every enabled answer except the comment” once. The build emits ordinary Rust. A host test exercises the compiled function on every supported combination. A reviewer sees exactly what changed in the accepted requests.

The smallest useful result is **a reason for each field**. A single yes/no cannot preserve the caller's choice of which error to show. The caller may need to report an earlier invalid number before a later missing answer.

| Decision | Owner | Checked against |
|---|---|---|
| Which inputs exist? | Existing tracker type | Generated Rust type and wire fixtures |
| Which fields are enabled for this request? | Application, from trusted state | Context and routing tests |
| Which of those must be present? | One policy | Reference semantics and approved behavior |
| Are the actual numbers, identity and state valid? | Existing validators and command handler | Value, transition and persistence tests |
| Did the operation take effect exactly once? | Transaction coordinator and adapter | Replay and rollback tests |

The scope here is the third row, including rejection of supplied disabled fields. Existing event [validations](../../crates/tracen_engine/src/event_intake.rs) continue to check normalized payloads. Passing a policy never authorizes a write by itself.

## 1. Language

Use a versioned UTF-8 JSON companion to the tracker. The [tracker ID](../../crates/tracen_ir/src/lib.rs) normally depends on the exact tracker text. A companion can evolve without changing stored event identity, the parser's section list or public Rust struct literals. Track the policy's identity separately. Opt in by a named input to the build, never by directory scanning.

Example input is an existing Rust-emitted object `Survey` with optional `rating: int` and `comment: text`.

```json
{
  "version": 1,
  "policies": [{
    "name": "survey",
    "input": "Survey",
    "allowed": { "from": "enabled" },
    "required": { "when": "submitted", "except": ["comment"] }
  }]
}
```

For a form where rating is always enabled and comments are never allowed, write `"allowed": ["rating"]`. Use `"required": {"only": ["rating"]}` to require rating at all times in that form. Names in `from` and `when` declare typed context parameters by position. No separate parameter list, string expressions, rule priority, arbitrary function calls or implicit external lookup.

### Complete v1 grammar

| Key | Meaning |
|---|---|
| File | Exactly `version: 1` and a nonempty `policies` array. Each policy has exactly the four keys shown above. |
| `name` | Unique generated module name. Multiple policies may explicitly target the same type. The caller chooses one by function name. |
| `input` | Exact name of a declared Rust-emitted object with one or more fields. V1 requires all fields to be optional scalars mapping directly to Rust string, bool, i64 or f64. Reject mixed, aliased, external, nested, list and dynamic JSON shapes. |
| `allowed` | An array of field names, including possibly none, or exactly `{"from":"parameter"}` supplying a set of enabled fields. |
| `required` | Exactly one of `only` or `except` with an array of field names, plus optional `when` naming a Boolean parameter. Absent guard means always active. `only: []` requires none. `except: []` requires all enabled fields when active. |

For field universe F, allowed set A, present fields P and guard g, compute selector S as the named fields for `only`, or F minus the named fields for `except`. The required set R is A intersect S when g holds and empty otherwise. **Disabled always wins.** A disabled field can never become required. For a static A, reject a selector list mentioning a disabled field as a likely mistake. An empty static A with an empty list is a valid intentional deny-all-fields policy, which still permits an empty object.

```text
missing   = R − P
forbidden = P − A
accepted  = missing is empty AND forbidden is empty
```

| Enabled | Selected and guard true | Field absent | Field present |
|---|---|---|---|
| No | Either | OK | Forbidden |
| Yes | No | OK | OK |
| Yes | Yes | Missing | OK |

Presence means `Option::is_some()` **after decoding**. Zero, false and the empty string are present. Omission and null decode to absence. Reject unknown keys where the wire contract requires that before typed decoding. A patch that uses null to clear a stored value needs a distinct decoder and merge step. Do not apply this policy to raw patches.

**Diagnostics.** Reject duplicate JSON keys before building a map, duplicate policy names or list entries, unknown keys, invalid versions, unsupported types, unknown fields and colliding context names. Require valid non-keyword Rust identifiers for all emitted names, including reserved and generated names in the target scope. V1 can restrict emitted names to ASCII identifiers with no raw identifiers or path fragments. Report file, policy, key path, offending name and allowed choices. For example, a typo in `policies[0].required.except[0]` should point to that exact entry. No ignored fields or implicit fallback to an empty policy.

**Why this limit?** Each field depends only on its own presence, its own allowed bit and at most one Boolean. A clause such as “either duration or distance” depends on another field. Approving it needs a joint decision table. Use the [joint numeric extension](next-stages.md) when the condition is that at least one value is positive. It has its own approval format. Do not approximate it by requiring both or neither.

## 2. Rust generation

The opt-in [tracen_verify crate](../../crates/tracen_verify/src/lib.rs) has four modules, `policy`, `emit`, `check` and `approval`. Keep a single checked policy type with private fields. A build function consumes the definition returned by [pack generation](../../crates/tracen_pack/src/build.rs), the explicit policy path and the output directory. It writes a production include and a separate test include in Cargo's output directory. Pack authors include it alongside the generated types and export selected modules. No new runtime crate, registry of callbacks, proc macro, global state or automatic dispatch.

| Layer | Input → output | Dependency rule |
|---|---|---|
| Bind | Strict parsed policy + existing [pack type definitions](../../crates/tracen_ir/src/lib.rs) → checked, named sets | Check type eligibility and names using the same field bindings as the [pack generator](../../crates/tracen_pack_codegen/src/model.rs). Retain the original named selectors for the evaluator. |
| Emit | Checked policy → deterministic Rust source | Use a small template or formatted source with validated identifiers. Never interpolate raw policy expressions. |
| Verify | Checked policy + independently constructed inputs + actual exported function → case results | Host test only. No internal compiler mask or generated expected table may act as the oracle. |
| Approve | Reference decisions + previously approved artifact → change report | Read-only in normal tests. Implementation mismatches cannot be approved. |

Register changes to the tracker, policy and other generation inputs with Cargo. Each policy include checks a marker exported by the current build script for its filename and generated contents. If generation stops while an old include remains in Cargo's output directory, compilation fails. A missing configured file also fails. Packs that opt out keep their existing output. Keep approval artifacts out of production generation.

### Integration surface

Use the verifier as a build dependency and a development dependency. The [fixture build script](../../crates/tracen_pack/tests/fixtures/generated-packs/build.rs) calls the generator after the normal pack build. Each pack needs its own output directory. The generator registers the policy path for Cargo rebuilds. The pack build script registers the tracker and its other inputs.

```rust
let output = tracen_pack::build(&config)?;
tracen_verify::generate(output.compiled.definition(), &policy_path, &config.out_dir)?;
```

Place the following line in the module containing the input types.

```rust
include!(concat!(env!("OUT_DIR"), "/tracen_policies.rs"));
```

See the [executable fixture test](../../crates/tracen_pack/tests/fixtures/generated-packs/src/survey/tests.rs). It uses two presence policies named `submission` and `rating_only` and a numeric policy named `effort`. The [inventory](../../crates/tracen_pack/tests/fixtures/generated-packs/inventory.json) is maintained independently of the generated bindings. It names the tracker, version, policies and intended callers. Each caller label records intent. Application tests must exercise the actual call site.

```rust
use std::path;

include!(concat!(env!("OUT_DIR"), "/tracen_policy_tests.rs"));
include!(concat!(env!("OUT_DIR"), "/tracen_positive_tests.rs"));
const GENERATED: tracen_verify::Generated = tracen_bindings!(super);
const NUMERIC: &[tracen_verify::positive::Binding<'static>] = tracen_positive_bindings!(super);

#[test]
fn check_policies() -> Result<(), tracen_verify::Error> {
    let root = path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let verified = tracen_verify::check_all(
        &super::compiled_survey_definition(),
        &root.join("survey.policy.json"),
        &root.join("inventory.json"),
        &GENERATED,
        NUMERIC,
        tracen_verify::DEFAULT_BUDGET,
    )?;
    verified.require_approved(&root.join("approved"))
}
```

For a Cargo integration test pass the public pack crate name in place of `super` and qualify the definition accessor through the same crate. For a dynamic set, the generated adapter builds the context with `Fields::from_fn` and compares every bit with the corresponding name in the case. It passes that context to `inspect` and reports both `issues.is_clear()` and every field issue. The verifier independently derives the expected decision from the reference issues. A handwritten adapter must supply the actual public decision and every field exactly once in `tracen_verify::Observations`.

### Run and review

From the workspace root, `just conformance` builds the fixture in a Git checkout. Each run generates a fresh set of TypeScript contracts, checks all expected files with `tsc` and publishes a [suite report](../../crates/tracen_pack/tests/fixtures/generated-packs/src/survey/tests.rs) in `target/conformance-ts/policy-report.json` only on success. Pass an absolute path to `tsc` as the first argument if necessary.

The revision is the commit ID for a clean checkout. Local builds append `-dirty-<digest>` over tracked changes and nonignored untracked files. The [revision script](../../scripts/source-revision.sh) records each untracked path, Git mode and content hash. For symbolic links it hashes the link text without opening the destination. A local digest identifies changes without storing them, so keep the source snapshot for reproduction.

The [runner](../../scripts/check-conformance.sh) checks the revision again before publishing. The report describes the last successful run. Check the command exit status for the current run.

For intentional changes, run `just policy-propose target/my-proposal` with a fresh destination. The command refuses existing destinations and requires a completion receipt from the current test after it checks every proposed table. Compare the proposal's `approved/` directory with the [reviewed baselines](../../crates/tracen_pack/tests/fixtures/generated-packs/approved). Presence files use `<name>.json` and numeric files use `<name>.behavior.json`. Stage only the reviewed changes. The check enforces canonical generated bytes, including whitespace, and rejects extra or missing tables. Policy source formatting does not affect the behavior tables. Run `just policy-diff HEAD` to compare both kinds of approval to the base revision. Pull request CI shows changes even if a contributor edited the snapshots in the same branch. Set required reviewers in the hosting repository before treating a merge as business authorization.

The [Rust review tool](../../crates/tracen_policy_diff) accepts a single JSON table or an approval directory. Run it from a consumer repository root with a repository-relative table path.

```sh
cargo run --locked --quiet --manifest-path /path/to/tracen/Cargo.toml -p tracen-policy-diff -- BASE path/to/approved
```

The tool validates both sides, including first approvals, deletions and unchanged tables. A path matching no JSON tables on either side fails. It expands comparable tables up to the default case limit and prints example inputs for newly accepted requests, newly rejected requests and changed errors. Changed domains appear separately.

### Output contract

Illustrative emitted module for the dynamic survey above. Here `Survey` is in its parent module. For a fixed allowed list emit constants and omit the matching context field. If no parameters remain, omit the context argument. Type-check the generated module against the actual pack.

```rust
pub mod survey {
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Issue { Missing, Forbidden }

    pub struct Fields<T> {
        pub rating: T,
        pub comment: T,
    }

    pub struct Context {
        pub enabled: Fields<bool>,
        pub submitted: bool,
    }

    fn issue(present: bool, enabled: bool, selected: bool) -> Option<Issue> {
        match (present, enabled, selected) {
            (true, false, _) => Some(Issue::Forbidden),
            (false, true, true) => Some(Issue::Missing),
            _ => None,
        }
    }

    #[must_use]
    pub fn inspect(v: &super::Survey, c: &Context) -> Fields<Option<Issue>> {
        Fields {
            rating: issue(v.rating.is_some(), c.enabled.rating, c.submitted),
            comment: issue(v.comment.is_some(), c.enabled.comment, false),
        }
    }
}
```

The compiler also emits `Fields::from_fn` to construct a context by field name and `is_clear()` on the issue record for callers that only need a Boolean. Use named fields so a developer cannot accidentally exchange two ordinal masks. No public bit positions, 64-field ABI, string lookups or allocations on this path. For n fields the generated body performs n presence inspections, with O(n) output. Consider masks only if measurements justify the extra mapping. Do not assume a particular compiler layout.

The application builds the context from trusted facts. In a caller with ordered error handling, pair each existing numeric check with its matching named issue and walk the original order. A forbidden value and a missing value can have different domain error codes. A first-pass “return first presence failure” would preempt value errors. Keep numeric bounds and localized messages outside the generated module.

## 3. Exhaustive verification

For the v1 optional scalars, the default decoder uses a fixed witness per type (integer 1, float 1.0, Boolean false, text "x") and omits absent keys. Additional domain fixtures can supply valid values. The enumerated claim remains about presence.

A normal build can validate and emit source. A required **host test after compilation** runs the shipping function. A cross-compiled app never has to execute on the build host. Record host target, feature flags and differences from deployment. Platform and bridge tests still exercise released artifacts.

1. Read the original type and policy again in the host test. Construct the ordered domain by exact field name. Enumerate absent/present for each field, every subset for a dynamic input set and both values for a guard. Static or absent parameters contribute one choice each.
2. Preflight the product with checked arithmetic. For n fields the size is `2^n × (dynamic ? 2^n : 1) × (guard ? 2 : 1)`. The default limit is 65,536 cases per policy. Reject overflow or a larger domain as incomplete before enumerating. Require a reviewed larger budget or an explicit split with checked coverage. Never silently sample.
3. Iterate in deterministic order with a mixed-radix counter. Assert complete, unique traversal and a nonempty inventory. Test fixtures construct the real input by exact wire keys and known valid values. Verify a round trip to catch decoder and fixture mistakes. Use independent one-hot tests to confirm field-to-context mapping. The test harness must not use the emitter's indexing to build both sides.
4. Evaluate the definition with sets of names. Execute the compiled function and collect **all** missing and forbidden names. Compare the sets, including cases where both sides reject. Compare the application's public result and error separately when testing the adapter. A panic, infrastructure failure, unknown error or missing test is never a business rejection.
5. Stream differences. Print a deterministic first witness, total mismatch count and a replayable input. Include context, input fields and representative values, expected issues, observed issues and scope. Count accepted requests only as a summary. A same-count swap must fail.
6. Gate on the exact expected policy inventory independently of the files discovered. Compare approval only after implementation agreement. Check extra and missing files, renamed policies, duplicate runs, empty suites and untracked outputs. A passing assertion in a test suite with zero matching tests supplies no evidence.

**Independence checks.** Keep literal truth tables for small fixtures. A common parser or binding error can fool two evaluators. Deliberately swap two generated fields, drop the exception, change a guard, drop a configured policy and change the approved table. Require different failures. A reference evaluator and a generator derived from the same specification cannot infer a business requirement omitted from it.

For the dynamic survey above, expect **32 cases, 15 accepted**. The disabled/absent, enabled/absent and enabled/present combinations give nine accepted drafts. Submission gives two choices for rating and three for comment. Pin these witnesses as well as the totals.

| Enabled | Submitted | Present | Missing | Forbidden |
|---|---|---|---|---|
| rating, comment | no | none | none | none |
| rating, comment | yes | rating | none | none |
| rating | yes | comment | rating | comment |
| comment | yes | comment | none | none |
| none | yes | rating, comment | none | rating, comment |

## 4. Business approval

**Review the behavior in a few cells.** For each field, store its status for each combination of that field's allowed bit and the guard. In v1, other fields cannot affect it. Expand the approval for every full case and compare it to the reference result before accepting the encoding. This makes the compact representation lossless for this language. Never apply this compression to cross-field predicates.

Example review artifact for the survey, with cells in the explicit column order shown.

```json
{
  "format": 1,
  "semantics": "presence-v1",
  "policy": "survey",
  "input": "Survey",
  "parameters": { "set": "enabled", "guard": "submitted" },
  "columns": [[false,false],[false,true],[true,false],[true,true]],
  "fields": {
    "comment": { "type": "text", "states": ["forbidden","forbidden","optional","optional"] },
    "rating": { "type": "int", "states": ["forbidden","forbidden","optional","required"] }
  }
}
```

Keys use wire names sorted by name. Each column is set membership followed by guard. Omit a missing parameter's axis and its entry in `parameters`. No axes gives one empty column. Record exact optional field types. Reject malformed, duplicate, missing or extra axes, columns, fields and states. The diff matches states by the Boolean tuple in each column. Reordering columns with their states preserves the request-level comparison. Approval still requires canonical bytes.

Bind the file in the pack's reviewed inventory to a tracker name, version, policy and caller. Record actual tracker ID, combined input digest, generator version, source revision, target, features, case counts and verification outcome in a **separate run report**. Source formatting alone should not change approved behavior. Changed identity or schema requires an explicit compatibility check even if decisions are identical.

| Result | CI decision | How to resolve |
|---|---|---|
| Invalid policy, stale code, bad setup or incomplete domain | Block | Correct the inputs or coverage |
| Validator differs from reference | Block | Fix the implementation, generator or binding |
| Reference agrees with validator, approval absent or different | Block | Review a candidate with added and removed requests, changed issues and domain changes |
| Full agreement and complete expected inventory | Pass for the named domain | Retain the report with the build |

An explicit local proposal step writes candidate files to a separate directory only after parity. Review the first approval like a product decision. There is no prior intent embedded in a freshly generated snapshot. For subsequent changes show the semantic diff against the base revision even when the author has already updated the file. Include one concrete request per changed category. Report newly introduced or removed dimensions separately from comparable cases. Require the appropriate reviewer through repository review rules. A committed file alone does not prove human approval. The CI job never updates approvals.

## Delivery and boundaries

- First characterize existing behavior. Bind a typed policy and build the interpreter against the existing implementation. Generate Rust only after this comparison works. Compare old and new results in tests, then retire the duplicate presence branch. Keep the independent fixtures.
- Exercise a static and a dynamic policy in the [isolated generated pack suite](../../crates/tracen_pack/tests/fixtures/generated-packs/README.md). Require the existing `just conformance` recipe with a real TypeScript compiler, Rust 1.89 compatibility, unchanged non-participating packs, deterministic rebuilds and an external packaged consumer. Include policy-only and approval-only edits in CI triggers. Verify no host checker is a normal target dependency.
- State transitions require a pre-state, command, expected post-state and permitted effects. Begin with short replayable traces through a real store. A bound on trace depth does not establish arbitrary histories.
- Run the [Lean check](next-stages.md) for the field model, its extension to lists and the reported observations from compiled Rust. Field selection, parameter mapping, compilation and integration each need separate correspondence evidence. Keep proofs off the app build path.
- A bound on field inspections is a work claim. Measure the whole caller before promising a latency improvement. No performance threshold follows from these checks alone.

**Exit test.** The reviewer can identify a removed approval without reading generated Rust. The author writes the policy once. A compiler bug fails even if the approval is changed. Existing users do not need to install a prover or migrate stored events.
