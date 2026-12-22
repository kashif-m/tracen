//! Host-side independent enumeration and comparison.
use std::collections;
use std::path;

use crate as verify;
use crate::approval;
use crate::policy;
use crate::positive;

type Issues = collections::BTreeMap<String, Option<verify::Issue>>;

/// One element of the exact declared presence domain.
#[derive(Debug)]
pub struct Case {
    input: serde_json::Value,
    enabled: Option<policy::Names>,
    guard: Option<bool>,
    fields: policy::Names,
}

impl Case {
    /// Supply the same name lookup a caller passes to the generated constructor.
    pub fn enabled_fields(&self) -> Result<&collections::BTreeSet<String>, verify::Error> {
        self.enabled
            .as_ref()
            .ok_or_else(|| verify::Error::Check("unexpected dynamic field set".into()))
    }

    pub fn enabled(&self, name: &str) -> Result<bool, verify::Error> {
        self.enabled
            .as_ref()
            .filter(|_| self.fields.contains(name))
            .map(|set| set.contains(name))
            .ok_or_else(|| verify::Error::Check(format!("unknown set member {name:?}")))
    }

    pub fn guard(&self) -> Result<bool, verify::Error> {
        self.guard
            .ok_or_else(|| verify::Error::Check("unexpected guard".into()))
    }

    /// Ensure the actual generated decoder and serializer preserve each witness.
    pub fn decode_input<T: serde::de::DeserializeOwned + serde::Serialize>(
        &self,
    ) -> Result<T, verify::Error> {
        let value: T = serde_json::from_value(self.input.clone())?;
        let encoded = serde_json::to_value(&value)?;
        let valid = encoded.as_object().is_some_and(|object| {
            object.len() == self.fields.len()
                && self
                    .fields
                    .iter()
                    .all(|name| object.get(name) == Some(&self.input[name]))
        });
        valid.then_some(value).ok_or_else(|| {
            verify::Error::Check(format!("round trip changed {:?} to {encoded}", self.input))
        })
    }

    fn expected(&self, bound: &policy::Bound) -> Issues {
        let allowed = self
            .enabled
            .clone()
            .unwrap_or_else(|| match bound.allowed() {
                policy::Allowed::Fixed(names) => names.iter().cloned().collect(),
                policy::Allowed::Dynamic { .. } => unreachable!("plan sets dynamic dimensions"),
            });
        let selected = match bound.required() {
            policy::Required::Only { only, .. } => only.iter().cloned().collect(),
            policy::Required::Except { except, .. } => self
                .fields
                .difference(&except.iter().cloned().collect())
                .cloned()
                .collect(),
        };
        let required: policy::Names = if self.guard.unwrap_or(true) {
            allowed.intersection(&selected).cloned().collect()
        } else {
            policy::Names::new()
        };
        let present: policy::Names = self
            .fields
            .iter()
            .filter(|key| !self.input[*key].is_null())
            .cloned()
            .collect();
        let missing: policy::Names = required.difference(&present).cloned().collect();
        let forbidden: policy::Names = present.difference(&allowed).cloned().collect();
        self.fields
            .iter()
            .map(|name| {
                let issue = if missing.contains(name) {
                    Some(verify::Issue::Missing)
                } else if forbidden.contains(name) {
                    Some(verify::Issue::Forbidden)
                } else {
                    None
                };
                (name.clone(), issue)
            })
            .collect()
    }

    pub(super) fn axes(&self, key: &str) -> Vec<bool> {
        self.enabled
            .as_ref()
            .map(|set| set.contains(key))
            .into_iter()
            .chain(self.guard)
            .collect()
    }

    pub(super) fn present(&self, key: &str) -> bool {
        !self.input[key].is_null()
    }
}

struct Plan<'a> {
    bound: &'a policy::Bound,
    cases: usize,
    subsets: usize,
}

fn subset(fields: &policy::Names, bits: usize) -> policy::Names {
    fields
        .iter()
        .enumerate()
        .filter(|(index, _)| bits & (1 << index) != 0)
        .map(|(_, key)| key.clone())
        .collect()
}

fn witness(kind: &str) -> serde_json::Value {
    match kind {
        "text" | "string" => "x".into(),
        "int" => 1.into(),
        "float" | "number" => 1.0.into(),
        "bool" | "boolean" => false.into(),
        _ => unreachable!("bound scalar"),
    }
}

impl<'a> Plan<'a> {
    fn new(bound: &'a policy::Bound, budget: usize) -> Result<Self, verify::Error> {
        let bits = u32::try_from(bound.fields().len()).ok();
        let subsets = bits
            .and_then(|bits| 1usize.checked_shl(bits))
            .ok_or_else(|| {
                verify::Error::Check(format!("{}: subset count overflow", bound.name()))
            })?;
        let sets = if bound.allowed().parameter().is_some() {
            subsets
        } else {
            1
        };
        let guards = if bound.required().guard().is_some() {
            2
        } else {
            1
        };
        let cases = subsets
            .checked_mul(sets)
            .and_then(|n| n.checked_mul(guards))
            .ok_or_else(|| verify::Error::Check(format!("{}: domain overflow", bound.name())))?;
        (cases <= budget)
            .then_some(Self {
                bound,
                cases,
                subsets,
            })
            .ok_or_else(|| {
                verify::Error::Check(format!(
                    "{}: {cases} cases exceed budget {budget}",
                    bound.name()
                ))
            })
    }

    fn case(&self, ordinal: usize) -> Case {
        let fields: policy::Names = self.bound.fields().keys().cloned().collect();
        let present = subset(&fields, ordinal % self.subsets);
        let enabled = self
            .bound
            .allowed()
            .parameter()
            .map(|_| subset(&fields, (ordinal / self.subsets) % self.subsets));
        let guard = self
            .bound
            .required()
            .guard()
            .map(|_| ordinal >= self.cases / 2);
        let input = present
            .into_iter()
            .map(|key| {
                let value = witness(&self.bound.fields()[&key]);
                (key, value)
            })
            .collect::<serde_json::Map<_, _>>()
            .into();
        Case {
            fields,
            input,
            enabled,
            guard,
        }
    }

    // Preserve every distinct scalar observation. All equal projections
    // with different outputs survive, so a conflicting result cannot hide.
    fn record(&self, case: &Case, actual: &Issues, cells: &mut Cells) {
        for (key, issue) in actual {
            let enabled = match self.bound.allowed() {
                policy::Allowed::Fixed(keys) => keys.contains(key),
                policy::Allowed::Dynamic { .. } => case.enabled(key).expect("bound field"),
            };
            let selected = match self.bound.required() {
                policy::Required::Only { only, .. } => only.contains(key),
                policy::Required::Except { except, .. } => !except.contains(key),
            };
            let code = match issue {
                None => 0,
                Some(verify::Issue::Missing) => 1,
                Some(verify::Issue::Forbidden) => 2,
            };
            cells.insert((
                case.present(key),
                enabled,
                selected,
                case.guard.unwrap_or(true),
                code,
            ));
        }
    }

    fn run(self, binding: verify::Binding) -> Result<Outcome, verify::Error> {
        let table = approval::Table::from(self.bound);
        let (name, adapter) = binding;
        let summary = (0..self.cases).try_fold(Summary::default(), |summary, index| {
            let case = self.case(index);
            let expected = case.expected(self.bound);
            let observations = adapter(&case).map_err(|error| {
                verify::Error::Check(format!("{name}[{index}] {case:?}: {error}"))
            })?;
            let size = observations.fields.len();
            let actual: Issues = observations
                .fields
                .into_iter()
                .map(|(key, value)| (key.into(), value))
                .collect();
            if actual.len() != size || actual.keys().ne(expected.keys()) {
                Err(verify::Error::Check(format!(
                    "{name}[{index}]: incomplete, duplicate or unknown issue keys {actual:?}"
                )))
            } else if expected
                .iter()
                .any(|(key, issue)| table.expand(key, &case) != *issue)
            {
                Err(verify::Error::Check(format!(
                    "{name}[{index}]: approval projection loses information"
                )))
            } else {
                let mut cells = summary.cells;
                self.record(&case, &actual, &mut cells);
                let clear = expected.values().all(Option::is_none);
                let mismatch = actual != expected || observations.is_clear != clear;
                let first = summary.first.or_else(|| {
                    mismatch.then(|| {
                        format!("{name}[{index}] {case:?}: expected {expected:?} is_clear={clear}, got {actual:?} is_clear={}", observations.is_clear)
                    })
                });
                Ok(Summary {
                    cells,
                    first,
                    mismatches: summary.mismatches + usize::from(mismatch),
                    accepted: summary.accepted + usize::from(clear),
                })
            }
        })?;
        match summary.first {
            Some(first) => Err(verify::Error::Check(format!(
                "{} mismatches in {} cases, first {first}",
                summary.mismatches, self.cases
            ))),
            None => Ok(Outcome {
                cells: summary.cells,
                table,
                cases: self.cases,
                accepted: summary.accepted,
            }),
        }
    }
}

type Cells = collections::BTreeSet<(bool, bool, bool, bool, u8)>;

#[derive(Default)]
struct Summary {
    cells: Cells,
    first: Option<String>,
    mismatches: usize,
    accepted: usize,
}

pub(super) struct Outcome {
    cells: Cells,
    pub table: approval::Table,
    pub cases: usize,
    pub accepted: usize,
}

/// Only a complete, agreeing suite can propose behavior or compare approvals.
#[must_use]
pub struct Verified {
    outcomes: collections::BTreeMap<String, Outcome>,
    numeric: positive::Outcomes,
    tracker_id: String,
    digest: String,
}

impl Verified {
    fn field_observations(&self) -> Cells {
        self.outcomes
            .values()
            .flat_map(|outcome| outcome.cells.iter().copied())
            .collect()
    }

    /// Typed input for the Lean coverage check. The expected domain must be
    /// supplied independently of these observed rows.
    pub fn lean_observations(&self) -> String {
        let fields = self.field_observations().into_iter().collect::<Vec<_>>();
        let numeric = self
            .numeric
            .iter()
            .map(|(name, outcome)| {
                // Policy names are restricted to validated ASCII identifiers.
                format!("({name:?}, {:?})", outcome.observations())
            })
            .collect::<Vec<_>>()
            .join(",\n");
        format!(
            "def fieldRows : List (Bool × Bool × Bool × Bool × Nat) := {fields:?}\n\
             def numericRows : List (String × List (List Bool × Bool)) := [\n{numeric}\n]\n"
        )
    }

    /// Also include a separately verified predicate for single-file consumers.
    pub fn lean(&self, joint: &verify::positive::Verified) -> String {
        format!("{}{}", self.lean_all(), joint.lean())
    }

    /// Render the complete suite using only typed Boolean and numeric literals.
    pub fn lean_all(&self) -> String {
        let model = include_str!("Policy.lean");
        let evidence = self.field_observations()
            .into_iter()
            .map(|(present, enabled, selected, guard, code)| {
                format!(
                    "example : Tracen.agrees {present} {enabled} {selected} {guard} {code} = true := by decide"
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let joint = self
            .numeric
            .values()
            .map(positive::Verified::lean)
            .collect::<String>();
        format!("{model}\n{evidence}\n{joint}")
    }

    pub fn counts(&self, name: &str) -> Option<(usize, usize)> {
        self.outcomes
            .get(name)
            .map(|outcome| (outcome.cases, outcome.accepted))
            .or_else(|| self.numeric.get(name).map(positive::Verified::counts))
    }

    pub fn require_approved(&self, directory: &path::Path) -> Result<(), verify::Error> {
        approval::compare(&self.outcomes, &self.numeric, directory)
    }

    /// Write candidates into a fresh directory. Existing approvals are never overwritten.
    pub fn propose(&self, directory: &path::Path) -> Result<(), verify::Error> {
        approval::propose(&self.outcomes, &self.numeric, directory)
    }

    /// Record run metadata separately from the stable behavior tables.
    pub fn report(&self, revision: &str, target: &str, features: &[&str]) -> serde_json::Value {
        let results = self
            .outcomes
            .iter()
            .map(|(name, outcome)| {
                (
                    name.clone(),
                    serde_json::json!({
                        "cases":outcome.cases,"accepted":outcome.accepted
                    }),
                )
            })
            .chain(self.numeric.iter().map(|(name, outcome)| {
                let (cases, accepted) = outcome.counts();
                (
                    name.clone(),
                    serde_json::json!({
                        "cases":cases, "accepted":accepted, "input_digest":outcome.digest
                    }),
                )
            }))
            .collect::<serde_json::Map<_, _>>();
        serde_json::json!({"revision":revision,"target":target,"features":features,
            "tracker_id":self.tracker_id,"input_digest":self.digest,"generator":env!("CARGO_PKG_VERSION"),
            "parity":true,"policies":results})
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Inventory {
    tracker: String,
    version: [u32; 3],
    #[serde(deserialize_with = "verify::policy_objects")]
    policies: Vec<Entry>,
    #[serde(default, deserialize_with = "verify::policy_objects")]
    numeric: Vec<positive::Entry>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    name: String,
    caller: String,
}

pub(super) fn exact<'a>(
    expected: &policy::Names,
    actual: impl Iterator<Item = &'a str>,
    label: &str,
) -> Result<(), verify::Error> {
    let items = actual.collect::<Vec<_>>();
    let names: policy::Names = items.iter().map(|name| name.to_string()).collect();
    (items.len() == names.len() && *expected == names)
        .then_some(())
        .ok_or_else(|| {
            verify::Error::Check(format!("{label}: expected {expected:?}, got {items:?}"))
        })
}

pub(super) fn suite(
    def: &tracen_ir::TrackerDefinition,
    path: &path::Path,
    inventory: &path::Path,
    generated: &verify::Generated,
    numeric: &[positive::Binding],
    budget: usize,
) -> Result<Verified, verify::Error> {
    let root = inventory.parent().unwrap_or_else(|| path::Path::new("."));
    let source = verify::read(path)?;
    let policies = policy::bind(def, path, &source)?;
    let digest = verify::identity(def, &source);
    let inventory: Inventory =
        verify::object(&verify::read(inventory)?).map_err(|detail| verify::Error::Policy {
            path: inventory.into(),
            detail,
        })?;
    let version = def.version();
    if digest != generated.digest {
        Err(verify::Error::Check(
            "stale generated bindings, rebuild the pack".into(),
        ))
    } else if inventory.tracker != def.tracker_name()
        || inventory.version != [version.major, version.minor, version.patch]
        || inventory
            .policies
            .iter()
            .any(|entry| entry.caller.trim().is_empty())
    {
        Err(verify::Error::Check(
            "tracker, version or caller inventory mismatch".into(),
        ))
    } else {
        let names = policies
            .iter()
            .map(|policy| policy.name().to_owned())
            .collect();
        exact(
            &names,
            inventory.policies.iter().map(|entry| entry.name.as_str()),
            "inventory",
        )?;
        exact(
            &names,
            generated.bindings.iter().map(|(key, _)| *key),
            "compiled bindings",
        )?;
        let plans = policies
            .iter()
            .map(|policy| Plan::new(policy, budget))
            .collect::<Result<Vec<_>, _>>()?;
        let numeric = positive::suite(def, root, inventory.numeric, numeric, &names, budget)?;
        let outcomes = plans
            .into_iter()
            .map(|plan| {
                let name = plan.bound.name().to_owned();
                let binding = generated
                    .bindings
                    .iter()
                    .find(|(key, _)| *key == name)
                    .expect("exact binding inventory");
                Ok((name, plan.run(*binding)?))
            })
            .collect::<Result<_, verify::Error>>()?;
        Ok(Verified {
            outcomes,
            numeric,
            tracker_id: def.tracker_id().as_str().into(),
            digest,
        })
    }
}

#[cfg(test)]
mod tests;
