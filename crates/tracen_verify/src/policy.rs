use std::collections;
use std::path;

use crate as verify;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u32,
    #[serde(deserialize_with = "verify::policy_objects")]
    policies: Vec<Spec>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    name: String,
    input: String,
    allowed: Allowed,
    required: Required,
}

#[derive(serde::Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum Allowed {
    Fixed(Vec<String>),
    Dynamic { from: String },
}

#[derive(serde::Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum Required {
    Only {
        only: Vec<String>,
        #[serde(default)]
        when: Guard,
    },
    Except {
        except: Vec<String>,
        #[serde(default)]
        when: Guard,
    },
}

#[derive(Default, serde::Deserialize)]
#[serde(untagged)]
pub(super) enum Guard {
    Named(String),
    #[default]
    #[serde(skip)]
    Always,
}

impl Required {
    pub fn guard(&self) -> Option<&str> {
        match self {
            Self::Only { when, .. } | Self::Except { when, .. } => match when {
                Guard::Always => None,
                Guard::Named(key) => Some(key),
            },
        }
    }
}

impl Allowed {
    pub fn parameter(&self) -> Option<&str> {
        match self {
            Self::Fixed(_) => None,
            Self::Dynamic { from } => Some(from),
        }
    }
}

pub(super) type Names = collections::BTreeSet<String>;

/// Constructed exclusively by checking the source against emitted pack types.
pub(super) struct Bound {
    spec: Spec,
    fields: collections::BTreeMap<String, String>,
}

impl Bound {
    pub fn name(&self) -> &str {
        &self.spec.name
    }
    pub fn input(&self) -> &str {
        &self.spec.input
    }
    pub fn allowed(&self) -> &Allowed {
        &self.spec.allowed
    }
    pub fn required(&self) -> &Required {
        &self.spec.required
    }
    pub fn fields(&self) -> &collections::BTreeMap<String, String> {
        &self.fields
    }
}

/// The identifier subset shared by policy sources and approval tables.
pub fn identifier(name: &str) -> bool {
    const RESERVED: &str = "as break const continue crate else enum extern false fn for if impl in let loop match mod move mut pub ref return self Self static struct super trait true type unsafe use where while async await dyn abstract become box do final macro override priv typeof unsized virtual yield try gen _";
    !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        && !RESERVED.split_whitespace().any(|word| word == name)
}

fn ensure(ok: bool, message: impl FnOnce() -> String) -> Result<(), String> {
    ok.then_some(()).ok_or_else(message)
}

fn unique(values: &[String], path: &str, eligible: &Names) -> Result<(), String> {
    values.iter().enumerate().try_for_each(|(index, name)| {
        ensure(eligible.contains(name), || {
            format!(
                "{path}[{index}]: unknown or disabled field {name:?}, expected one of {eligible:?}"
            )
        })?;
        ensure(!values[..index].contains(name), || {
            format!("{path}[{index}]: duplicate field {name:?}")
        })
    })
}

/// Context-free module rules. Binding also checks for pack type collisions.
pub fn policy_name(name: &str) -> bool {
    identifier(name)
        && name == name.to_ascii_lowercase()
        && !name.starts_with("__tracen")
        && !matches!(
            name,
            "pack" | "serde" | "serde_json" | "std" | "tracen_ir" | "tracen_pack" | "tracen_verify"
        )
}

pub(super) fn module_name(
    name: &str,
    model: &tracen_pack_codegen::PackGenModel,
) -> Result<(), String> {
    ensure(
        policy_name(name) && !model.rust_types.iter().any(|ty| ty.name == name),
        || format!("name: invalid or reserved module {:?}", name),
    )
}

impl Spec {
    fn bind(
        self,
        model: &tracen_pack_codegen::PackGenModel,
        external: &Names,
    ) -> Result<Bound, String> {
        let input = model
            .rust_types
            .iter()
            .find(|ty| ty.name == self.input)
            .ok_or_else(|| format!("input: {:?} is not emitted by this pack", self.input))?;
        module_name(&self.name, model)?;
        ensure(
            input.is_object
                && identifier(&input.name)
                && !input.fields.is_empty()
                && !external.contains(&input.name),
            || {
                format!(
                    "input: expected a nonempty local object, got {:?}",
                    self.input
                )
            },
        )?;
        let fields = input.fields.iter().map(|field| {
            let scalar = matches!((field.ts_type.as_str(),field.rust_type.as_str()),
                ("text" | "string","String") | ("bool" | "boolean","bool") | ("int","i64") | ("float" | "number","f64"));
            ensure(field.optional && identifier(&field.name) && scalar && !external.contains(&field.ts_type),
                || format!("input.{}: expected an optional scalar with a valid Rust name, found {:?}",field.name,field.ts_type))?;
            Ok((field.name.clone(), field.ts_type.clone()))
        }).collect::<Result<collections::BTreeMap<_,_>, String>>()?;
        ensure(fields.len() == input.fields.len(), || {
            "input: duplicate fields".into()
        })?;
        let names = fields.keys().cloned().collect();
        let eligible = match &self.allowed {
            Allowed::Dynamic { from } => {
                ensure(identifier(from), || {
                    format!("allowed.from: invalid identifier {from:?}")
                })?;
                names
            }
            Allowed::Fixed(list) => {
                unique(list, "allowed", &names)?;
                list.iter().cloned().collect()
            }
        };
        if let Some(key) = self.required.guard() {
            ensure(
                identifier(key) && Some(key) != self.allowed.parameter(),
                || format!("required.when: invalid or duplicate parameter {key:?}"),
            )?;
        }
        match &self.required {
            Required::Only { only, .. } => unique(only, "required.only", &eligible)?,
            Required::Except { except, .. } => unique(except, "required.except", &eligible)?,
        }
        Ok(Bound { spec: self, fields })
    }
}

impl Document {
    fn bind(self, def: &tracen_ir::TrackerDefinition) -> Result<Vec<Bound>, String> {
        ensure(self.version == 1, || {
            format!("version: expected 1, got {}", self.version)
        })?;
        ensure(!self.policies.is_empty(), || {
            "policies: empty inventory".into()
        })?;
        let model = tracen_pack_codegen::PackGenModel::from_tracker(def)?;
        let external = def
            .extern_ts()
            .iter()
            .flat_map(|import| import.items.iter().map(|item| item.name.clone()))
            .collect();
        let policies = self
            .policies
            .into_iter()
            .enumerate()
            .map(|(index, spec)| {
                let name = spec.name.clone();
                spec.bind(&model, &external)
                    .map_err(|error| format!("policies[{index}] ({name}).{error}"))
            })
            .collect::<Result<Vec<_>, String>>()?;
        policies
            .iter()
            .enumerate()
            .try_for_each(|(index, policy)| {
                ensure(
                    !policies[..index].iter().any(|p| p.name() == policy.name()),
                    || format!("policies[{index}].name: duplicate {:?}", policy.name()),
                )
            })?;
        Ok(policies)
    }
}

pub(super) fn bind(
    def: &tracen_ir::TrackerDefinition,
    path: &path::Path,
    source: &str,
) -> Result<Vec<Bound>, verify::Error> {
    verify::object::<Document>(source)
        .and_then(|doc| doc.bind(def))
        .map_err(|detail| verify::Error::Policy {
            path: path.into(),
            detail,
        })
}

#[cfg(test)]
mod tests;
