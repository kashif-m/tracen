use std::collections;
use std::fs;
use std::path;

use crate as verify;
use crate::check;
use crate::policy;
use crate::positive;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
enum State {
    Forbidden,
    Optional,
    Required,
}

#[derive(serde::Serialize)]
struct Field {
    #[serde(rename = "type")]
    kind: String,
    states: Vec<State>,
}

#[derive(serde::Serialize)]
pub(super) struct Table {
    format: u32,
    semantics: &'static str,
    policy: String,
    input: String,
    parameters: collections::BTreeMap<&'static str, String>,
    columns: Vec<Vec<bool>>,
    fields: collections::BTreeMap<String, Field>,
}

impl Table {
    pub fn from(bound: &policy::Bound) -> Self {
        let set = bound.allowed().parameter();
        let guard = bound.required().guard();
        let parameters = [("set", set), ("guard", guard)]
            .into_iter()
            .filter_map(|(key, value)| value.map(|name| (key, name.to_owned())))
            .collect();
        let axes = |present: bool| {
            if present {
                vec![Some(false), Some(true)]
            } else {
                vec![None]
            }
        };
        let pairs = axes(set.is_some())
            .into_iter()
            .flat_map(|bit| {
                axes(guard.is_some())
                    .into_iter()
                    .map(move |flag| (bit, flag))
            })
            .collect::<Vec<_>>();
        let columns = pairs
            .iter()
            .map(|(bit, flag)| bit.iter().chain(flag).copied().collect())
            .collect();
        let fields = bound
            .fields()
            .iter()
            .map(|(key, kind)| {
                let selected = match bound.required() {
                    policy::Required::Only { only, .. } => only.contains(key),
                    policy::Required::Except { except, .. } => !except.contains(key),
                };
                let states = pairs
                    .iter()
                    .map(|(bit, flag)| {
                        let enabled = match bound.allowed() {
                            policy::Allowed::Fixed(keys) => keys.contains(key),
                            policy::Allowed::Dynamic { .. } => bit.expect("dynamic axis"),
                        };
                        if !enabled {
                            State::Forbidden
                        } else if selected && flag.unwrap_or(true) {
                            State::Required
                        } else {
                            State::Optional
                        }
                    })
                    .collect();
                (
                    key.clone(),
                    Field {
                        kind: kind.clone(),
                        states,
                    },
                )
            })
            .collect();
        Self {
            format: 1,
            semantics: "presence-v1",
            policy: bound.name().into(),
            input: bound.input().into(),
            parameters,
            columns,
            fields,
        }
    }

    pub fn expand(&self, key: &str, case: &check::Case) -> Option<verify::Issue> {
        let axes = case.axes(key);
        let index = self
            .columns
            .iter()
            .position(|column| column == &axes)
            .expect("all parameter columns");
        match (self.fields[key].states[index], case.present(key)) {
            (State::Required, false) => Some(verify::Issue::Missing),
            (State::Forbidden, true) => Some(verify::Issue::Forbidden),
            _ => None,
        }
    }

    fn canonical(&self) -> Result<String, verify::Error> {
        Ok(format!("{}\n", serde_json::to_string_pretty(self)?))
    }

    fn difference(&self, old: &str) -> Result<String, verify::Error> {
        let previous: serde_json::Value = serde_json::from_str(old)?;
        let current = serde_json::to_value(self)?;
        let changed = [
            "format",
            "semantics",
            "policy",
            "input",
            "parameters",
            "columns",
        ]
        .iter()
        .find(|key| previous[**key] != current[**key]);
        match changed {
            Some(key) => Ok(format!(
                "{key} changed from {} to {}",
                previous[*key], current[*key]
            )),
            None => {
                let differences = self
                    .fields
                    .keys()
                    .flat_map(|key| {
                        let before = &previous["fields"][key];
                        let after = &current["fields"][key];
                        self.columns
                            .iter()
                            .enumerate()
                            .filter_map(move |(index, column)| {
                                let old = &before["states"][index];
                                let new = &after["states"][index];
                                (old != new).then(|| format!("{key} {column:?}: {old} -> {new}"))
                            })
                    })
                    .collect::<Vec<_>>();
                if differences.is_empty() {
                    Ok("schema or canonical file encoding differs".into())
                } else {
                    Ok(differences.join(", "))
                }
            }
        }
    }
}

type Outcomes = collections::BTreeMap<String, check::Outcome>;

pub(super) fn compare(
    outcomes: &Outcomes,
    numeric: &positive::Outcomes,
    directory: &path::Path,
) -> Result<(), verify::Error> {
    let failure = |source| verify::Error::File {
        path: directory.into(),
        source,
    };
    let actual = fs::read_dir(directory)
        .map_err(failure)?
        .map(|entry| {
            let entry = entry.map_err(failure)?;
            if entry.file_type().map_err(failure)?.is_file() {
                Ok(entry.file_name().to_string_lossy().into_owned())
            } else {
                Err(verify::Error::Approval(format!(
                    "unexpected entry {:?}",
                    entry.path()
                )))
            }
        })
        .collect::<Result<policy::Names, _>>()?;
    let expected: policy::Names = outcomes
        .keys()
        .map(|key| format!("{key}.json"))
        .chain(numeric.keys().map(|key| format!("{key}.behavior.json")))
        .collect();
    if actual != expected {
        Err(verify::Error::Approval(format!(
            "expected {expected:?}, found {actual:?}"
        )))
    } else {
        numeric.iter().try_for_each(|(key, outcome)| {
            outcome.require_approved(&directory.join(format!("{key}.behavior.json")))
        })?;
        outcomes.iter().try_for_each(|(key, outcome)| {
            let previous = verify::read(&directory.join(format!("{key}.json")))?;
            if previous == outcome.table.canonical()? {
                Ok(())
            } else {
                Err(verify::Error::Approval(format!(
                    "{key}: {}",
                    outcome.table.difference(&previous)?
                )))
            }
        })
    }
}

pub(super) fn propose(
    outcomes: &Outcomes,
    numeric: &positive::Outcomes,
    directory: &path::Path,
) -> Result<(), verify::Error> {
    fs::create_dir(directory).map_err(|source| verify::Error::File {
        path: directory.into(),
        source,
    })?;
    numeric.iter().try_for_each(|(key, outcome)| {
        verify::write(
            &directory.join(format!("{key}.behavior.json")),
            &outcome.candidate()?,
        )
    })?;
    outcomes.iter().try_for_each(|(key, outcome)| {
        verify::write(
            &directory.join(format!("{key}.json")),
            &outcome.table.canonical()?,
        )
    })
}

#[cfg(test)]
mod tests;
