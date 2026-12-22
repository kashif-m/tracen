//! Joint constraints over the numeric projection of a decoded object.
use std::collections;
use std::path;

use crate as verify;
use crate::policy;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    version: u32,
    name: String,
    input: String,
    any_positive: Vec<String>,
}

#[derive(serde::Serialize)]
struct Field {
    name: String,
    kind: String,
}

struct Bound {
    spec: Spec,
    fields: Vec<Field>,
    cases: usize,
    digest: String,
}

impl Spec {
    fn bind(
        self,
        definition: &tracen_ir::TrackerDefinition,
        digest: String,
    ) -> Result<Bound, String> {
        let model = tracen_pack_codegen::PackGenModel::from_tracker(definition)?;
        policy::module_name(&self.name, &model)?;
        let input = model
            .rust_types
            .iter()
            .find(|ty| ty.name == self.input && ty.is_object && policy::identifier(&ty.name))
            .ok_or_else(|| format!("invalid emitted object {:?}", self.input))?;
        let names: policy::Names = self.any_positive.iter().cloned().collect();
        let cases = u32::try_from(names.len())
            .ok()
            .and_then(|n| 4usize.checked_pow(n))
            .filter(|n| *n <= verify::DEFAULT_BUDGET)
            .ok_or_else(|| "joint domain exceeds 65536 cases".to_owned())?;
        if self.version != 1 || names.len() < 2 || names.len() != self.any_positive.len() {
            Err("expected version 1 and at least two distinct any_positive fields".into())
        } else {
            let fields = names
                .into_iter()
                .map(|name| {
                    let field = input
                        .fields
                        .iter()
                        .find(|field| field.name == name)
                        .ok_or_else(|| format!("any_positive: unknown field {name:?}"))?;
                    let numeric = matches!(
                        (field.ts_type.as_str(), field.rust_type.as_str()),
                        ("int", "i64") | ("float" | "number", "f64")
                    );
                    let external = definition
                        .extern_ts()
                        .iter()
                        .flat_map(|import| &import.items)
                        .any(|item| item.name == field.ts_type);
                    if !policy::identifier(&name) || !numeric || !field.optional || external {
                        Err(format!("{name}: expected an optional numeric scalar"))
                    } else {
                        Ok(Field {
                            name,
                            kind: field.ts_type.clone(),
                        })
                    }
                })
                .collect::<Result<_, String>>()?;
            Ok(Bound {
                spec: self,
                fields,
                cases,
                digest,
            })
        }
    }
}

fn load(def: &tracen_ir::TrackerDefinition, path: &path::Path) -> Result<Bound, verify::Error> {
    let source = verify::read(path)?;
    verify::object::<Spec>(&source)
        .and_then(|spec| spec.bind(def, verify::identity(def, &source)))
        .map_err(|detail| verify::Error::Policy {
            path: path.into(),
            detail,
        })
}

/// Generate the pack's entire numeric policy set in one stable include.
/// Call once per pack, with a separate output directory for each pack.
pub fn generate_all(
    def: &tracen_ir::TrackerDefinition,
    paths: &[&path::Path],
    out: &path::Path,
) -> Result<(), verify::Error> {
    let policies = paths
        .iter()
        .map(|path| {
            println!("cargo:rerun-if-changed={}", path.display());
            load(def, path)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let names = policies
        .iter()
        .map(|bound| &bound.spec.name)
        .collect::<collections::BTreeSet<_>>();
    if policies.is_empty() || names.len() != policies.len() {
        Err(verify::Error::Check(
            "expected a nonempty set of distinct numeric policy names".into(),
        ))
    } else {
        let tests = adapters(&policies);
        let source = policies.into_iter().map(predicate).collect::<String>();
        verify::write_include(out, "tracen_positive.rs", &source)?;
        verify::write_include(out, "tracen_positive_tests.rs", &tests)
    }
}

fn adapters(policies: &[Bound]) -> String {
    let entries = policies
        .iter()
        .map(|bound| {
            let name = &bound.spec.name;
            format!(
                r#"            tracen_verify::positive::Binding {{
                name: "{name}",
                digest: $pack::{name}::DIGEST,
                run: |plan| plan.run($pack::{name}::accepts),
            }},
"#
            )
        })
        .collect::<String>();
    format!(
        r#"macro_rules! tracen_positive_bindings {{
    ($pack:ident) => {{
        &[
{entries}        ]
    }};
}}
"#
    )
}

/// Support existing packs with a separate include per policy file.
/// Prefer `generate_all` so the complete set is checked before writing.
pub fn generate(
    def: &tracen_ir::TrackerDefinition,
    path: &path::Path,
    out: &path::Path,
) -> Result<(), verify::Error> {
    println!("cargo:rerun-if-changed={}", path.display());
    let bound = load(def, path)?;
    let stem = path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .ok_or_else(|| verify::Error::Policy {
            path: path.into(),
            detail: "expected a UTF-8 policy filename".into(),
        })?
        .replace('-', "_");
    verify::write_include(
        out,
        &format!("tracen_positive_{stem}.rs"),
        &predicate(bound),
    )
}

fn predicate(bound: Bound) -> String {
    let name = bound.spec.name;
    let input = bound.spec.input;
    let digest = bound.digest;
    let body = bound
        .fields
        .iter()
        .map(|field| {
            let zero = if field.kind == "int" { "0" } else { "0.0" };
            format!("value.{}.is_some_and(|number| number > {zero})", field.name)
        })
        .collect::<Vec<_>>()
        .join("\n            || ");
    format!(
        r#"pub mod {name} {{
    pub const DIGEST: &str = "{digest}";

    #[must_use]
    pub fn accepts(value: &super::{input}) -> bool {{
        {body}
    }}
}}
"#
    )
}

/// A complete joint table. Rows use base-four indexing with the first field
/// changing fastest. Index 0 means all absent.
#[derive(serde::Serialize)]
#[must_use]
pub struct Verified {
    #[serde(skip)]
    pub(super) digest: String,
    semantics: &'static str,
    policy: String,
    input: String,
    fields: Vec<Field>,
    classes: [&'static str; 4],
    accepted: Vec<usize>,
    cases: usize,
}

impl Verified {
    pub(super) fn observations(&self) -> Vec<(Vec<bool>, bool)> {
        (0..self.cases)
            .map(|index| {
                let flags = (0..self.fields.len())
                    .map(|i| ((index >> (2 * i)) & 3) == 3)
                    .collect::<Vec<_>>();
                (flags, self.accepted.binary_search(&index).is_ok())
            })
            .collect::<collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub(super) fn lean(&self) -> String {
        let rows = self
            .observations()
            .into_iter()
            .map(|(flags, observed)| {
                format!("example : Tracen.positive {flags:?} = {observed} := by decide\n")
            })
            .collect::<String>();
        format!("-- numeric policy {}\n{rows}", self.policy)
    }

    pub fn counts(&self) -> (usize, usize) {
        (self.cases, self.accepted.len())
    }

    pub fn candidate(&self) -> Result<String, verify::Error> {
        Ok(format!("{}\n", serde_json::to_string_pretty(self)?))
    }

    pub fn require_approved(&self, path: &path::Path) -> Result<(), verify::Error> {
        if self.candidate()? == verify::read(path)? {
            Ok(())
        } else {
            Err(verify::Error::Approval(format!(
                "{}: joint table changed for {}",
                path.display(),
                self.policy
            )))
        }
    }
}

/// Only the selected fields vary. The seed supplies unrelated required values.
pub fn check<T: serde::de::DeserializeOwned + serde::Serialize>(
    def: &tracen_ir::TrackerDefinition,
    path: &path::Path,
    digest: &str,
    seed: serde_json::Value,
    accepts: fn(&T) -> bool,
) -> Result<Verified, verify::Error> {
    let bound = load(def, path)?;
    match seed {
        serde_json::Value::Object(values) => {
            Plan::new(bound, digest, Seed(values), verify::DEFAULT_BUDGET)?.run(accepts)
        }
        _ => Err(verify::Error::Check(format!(
            "{}: expected object seed",
            bound.spec.name
        ))),
    }
}

/// The generated host adapter binds the module's digest and its typed predicate.
#[derive(Clone, Copy)]
pub struct Binding<'a> {
    pub name: &'a str,
    pub digest: &'a str,
    pub run: fn(Plan) -> Result<Verified, verify::Error>,
}

/// Prepared only after checking the source, compiled digest and budget.
pub struct Plan {
    bound: Bound,
    seed: serde_json::Map<String, serde_json::Value>,
}

impl Plan {
    fn new(
        bound: Bound,
        digest: &str,
        Seed(seed): Seed,
        budget: usize,
    ) -> Result<Self, verify::Error> {
        let name = &bound.spec.name;
        if digest != bound.digest {
            Err(verify::Error::Check(format!(
                "stale numeric predicate {name}"
            )))
        } else if bound.cases > budget {
            Err(verify::Error::Check(format!(
                "{name}: {} cases exceed budget {budget}",
                bound.cases
            )))
        } else if bound
            .fields
            .iter()
            .any(|field| seed.contains_key(&field.name))
        {
            Err(verify::Error::Check(format!(
                "{name}: seed must omit fields varied by any_positive"
            )))
        } else {
            Ok(Self { bound, seed })
        }
    }

    pub fn run<T: serde::de::DeserializeOwned + serde::Serialize>(
        self,
        accepts: fn(&T) -> bool,
    ) -> Result<Verified, verify::Error> {
        let Self { bound, seed } = self;
        let accepted = (0..bound.cases)
            .map(|index| bound.observe(index, &seed, accepts))
            .filter_map(Result::transpose)
            .collect::<Result<_, _>>()?;
        Ok(Verified {
            digest: bound.digest,
            semantics: "any-positive-v1",
            policy: bound.spec.name,
            input: bound.spec.input,
            fields: bound.fields,
            classes: ["absent", "negative", "zero", "positive"],
            accepted,
            cases: bound.cases,
        })
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    name: String,
    caller: String,
    source: path::PathBuf,
    seed: Seed,
}

// Only check keys in this pass. Under arbitrary_precision, deserialize_any
// can surface a decimal as a map. Only serde_json should interpret its value.
struct UniqueKeys;

impl<'de> serde::Deserialize<'de> for UniqueKeys {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        input.deserialize_any(Self)
    }
}

impl<'de> serde::de::Visitor<'de> for UniqueKeys {
    type Value = Self;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JSON with unique object keys")
    }

    fn visit_unit<E>(self) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_bool<E>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_i64<E>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_u64<E>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_f64<E>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_str<E>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_seq<S: serde::de::SeqAccess<'de>>(self, mut seq: S) -> Result<Self, S::Error> {
        while seq.next_element::<Self>()?.is_some() {}
        Ok(self)
    }
    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<Self, M::Error> {
        let mut keys = collections::BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if keys.contains(&key) {
                Err(serde::de::Error::custom(format!(
                    "duplicate seed key {key:?}"
                )))?;
            }
            keys.insert(key);
            map.next_value::<Self>()?;
        }
        Ok(self)
    }
}

struct Seed(serde_json::Map<String, serde_json::Value>);

impl<'de> serde::Deserialize<'de> for Seed {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        let raw: &serde_json::value::RawValue = serde::Deserialize::deserialize(input)?;
        serde_json::from_str::<UniqueKeys>(raw.get()).map_err(serde::de::Error::custom)?;
        verify::object(raw.get())
            .map(Self)
            .map_err(|error| serde::de::Error::custom(format!("invalid numeric seed: {error}")))
    }
}

impl Entry {
    fn prepare(
        self,
        def: &tracen_ir::TrackerDefinition,
        root: &path::Path,
        binding: &Binding,
        budget: usize,
    ) -> Result<Plan, verify::Error> {
        let name = self.name;
        let source = self
            .source
            .components()
            .try_fold(root.to_path_buf(), |directory, part| {
                let path = matches!(part, path::Component::Normal(_))
                    .then(|| directory.join(part))
                    .ok_or_else(|| {
                        verify::Error::Check(format!("{name}: expected relative policy path"))
                    })?;
                let kind = path
                    .symlink_metadata()
                    .map_err(|source| verify::Error::File {
                        path: path.clone(),
                        source,
                    })?
                    .file_type();
                if kind.is_file() || kind.is_dir() {
                    Ok(path)
                } else {
                    Err(verify::Error::Check(format!(
                        "{name}: invalid policy path {}",
                        path.display()
                    )))
                }
            })?;
        if self.caller.trim().is_empty() || !source.is_file() {
            Err(verify::Error::Check(format!(
                "{name}: expected caller and policy file"
            )))
        } else {
            let bound = load(def, &source)?;
            if bound.spec.name == name {
                Plan::new(bound, binding.digest, self.seed, budget)
            } else {
                Err(verify::Error::Check(format!(
                    "{name}: source declares {}",
                    bound.spec.name
                )))
            }
        }
    }
}

pub(super) type Outcomes = collections::BTreeMap<String, Verified>;

pub(super) fn suite(
    def: &tracen_ir::TrackerDefinition,
    root: &path::Path,
    inventory: Vec<Entry>,
    bindings: &[Binding],
    presence: &policy::Names,
    budget: usize,
) -> Result<Outcomes, verify::Error> {
    let names = inventory
        .iter()
        .map(|entry| entry.name.clone())
        .collect::<policy::Names>();
    if names.len() != inventory.len() || !names.is_disjoint(presence) {
        Err(verify::Error::Check(
            "duplicate policy name in numeric inventory".into(),
        ))
    } else {
        verify::check::exact(
            &names,
            bindings.iter().map(|binding| binding.name),
            "numeric bindings",
        )?;
        let plans = inventory
            .into_iter()
            .map(|entry| {
                let binding = bindings
                    .iter()
                    .find(|binding| binding.name == entry.name)
                    .expect("exact numeric inventory");
                entry
                    .prepare(def, root, binding, budget)
                    .map(|plan| (binding, plan))
            })
            .collect::<Result<Vec<_>, _>>()?;
        plans
            .into_iter()
            .map(|(binding, plan)| {
                let result = (binding.run)(plan)?;
                if result.policy == binding.name && result.digest == binding.digest {
                    Ok((result.policy.clone(), result))
                } else {
                    Err(verify::Error::Check(format!(
                        "wrong numeric result for {}",
                        binding.name
                    )))
                }
            })
            .collect()
    }
}

impl Bound {
    fn observe<T: serde::de::DeserializeOwned + serde::Serialize>(
        &self,
        index: usize,
        base: &serde_json::Map<String, serde_json::Value>,
        accepts: fn(&T) -> bool,
    ) -> Result<Option<usize>, verify::Error> {
        let classes = (0..self.fields.len())
            .map(|offset| (index >> (2 * offset)) & 3)
            .collect::<Vec<_>>();
        let expected = classes.contains(&3);
        let projection = self
            .fields
            .iter()
            .zip(&classes)
            .map(|(field, class)| {
                let value = match *class {
                    0 => serde_json::Value::Null,
                    i if field.kind == "int" => ((i as i64) - 2).into(),
                    i => ((i as f64) - 2.0).into(),
                };
                (field.name.clone(), value)
            })
            .collect::<serde_json::Map<_, _>>();
        let input = base
            .clone()
            .into_iter()
            .chain(projection.clone())
            .collect::<serde_json::Map<_, _>>();
        let value: T = serde_json::from_value(input.into())?;
        let encoded = serde_json::to_value(&value)?;
        let actual = accepts(&value);
        if projection
            .iter()
            .any(|(key, v)| encoded.get(key) != Some(v))
            || expected != actual
        {
            let name = &self.spec.name;
            Err(verify::Error::Check(format!("{name}[{index}] {projection:?}: expected {expected}, got {actual} or invalid round trip")))
        } else {
            Ok(actual.then_some(index))
        }
    }
}

#[cfg(test)]
mod tests;
