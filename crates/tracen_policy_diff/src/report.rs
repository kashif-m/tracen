use std::collections;

use serde_json as json;
use tracen_verify::policy;

type Issues<'a> = collections::BTreeMap<&'a str, &'static str>;

// serde's default map decoder silently keeps the last value for repeated keys.
fn unique_map<'de, D, T>(input: D) -> Result<collections::BTreeMap<String, T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    struct Unique<T>(std::marker::PhantomData<T>);

    impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for Unique<T> {
        type Value = collections::BTreeMap<String, T>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an object with unique keys")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> Result<Self::Value, M::Error> {
            let mut entries = Self::Value::new();
            while let Some((key, value)) = map.next_entry::<String, T>()? {
                entries
                    .insert(key, value)
                    .is_none()
                    .then_some(())
                    .ok_or_else(|| serde::de::Error::custom("duplicate approval key"))?;
            }
            Ok(entries)
        }
    }
    input.deserialize_map(Unique(std::marker::PhantomData))
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
enum State {
    Forbidden,
    Optional,
    Required,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Field {
    #[serde(rename = "type")]
    kind: String,
    states: Vec<State>,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Numeric {
    name: String,
    kind: String,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(tag = "semantics", deny_unknown_fields)]
enum Table {
    #[serde(rename = "presence-v1")]
    Presence {
        format: u32,
        policy: String,
        input: String,
        #[serde(deserialize_with = "unique_map")]
        fields: collections::BTreeMap<String, Field>,
        #[serde(deserialize_with = "unique_map")]
        parameters: collections::BTreeMap<String, String>,
        columns: Vec<Vec<bool>>,
    },
    #[serde(rename = "any-positive-v1")]
    Joint {
        policy: String,
        input: String,
        fields: Vec<Numeric>,
        classes: [String; 4],
        accepted: Vec<usize>,
        cases: usize,
    },
}

// Only this constructor promotes an untrusted document to a comparable table.
struct Validated {
    table: Table,
    document: json::Value,
    cases: usize,
}

impl Validated {
    fn parse(source: &str) -> crate::Result<Self> {
        let table: Table = json::from_str(source)?;
        let cases = table.cases()?;
        let document = json::to_value(&table)?;
        // Named structs can also deserialize from positional arrays.
        if document == json::from_str::<json::Value>(source)? {
            Ok(Self {
                table,
                document,
                cases,
            })
        } else {
            Err("expected named approval objects".into())
        }
    }
}

impl Table {
    fn cases(&self) -> crate::Result<usize> {
        match self {
            Self::Joint {
                fields,
                accepted,
                cases,
                classes,
                policy,
                input,
            } => {
                if !(2..=8).contains(&fields.len()) || *cases != 4usize.pow(fields.len() as u32) {
                    Err("invalid joint field or case count".into())
                } else if !policy::policy_name(policy)
                    || !policy::identifier(input)
                    || !fields.iter().all(|f| {
                        policy::identifier(&f.name)
                            && matches!(f.kind.as_str(), "int" | "float" | "number")
                    })
                    || !fields.windows(2).all(|pair| pair[0].name < pair[1].name)
                    || classes != &["absent", "negative", "zero", "positive"]
                {
                    Err("invalid joint policy, fields or classes".into())
                } else if !accepted.windows(2).all(|pair| pair[0] < pair[1])
                    || accepted.last().is_some_and(|index| index >= cases)
                {
                    Err(
                        format!("expected strictly increasing accepted indices below {cases}")
                            .into(),
                    )
                } else {
                    Ok(*cases)
                }
            }
            Self::Presence {
                fields,
                parameters,
                columns,
                format,
                policy,
                input,
            } => {
                let bits = fields.len() * (1 + usize::from(parameters.contains_key("set")))
                    + usize::from(parameters.contains_key("guard"));
                let axes = parameters.len();
                if bits > 16 {
                    Err("review domain exceeds 65536 cases".into())
                } else if *format != 1
                    || !policy::policy_name(policy)
                    || !policy::identifier(input)
                    || fields.is_empty()
                    || !fields.iter().all(|(name, field)| {
                        policy::identifier(name)
                            && matches!(
                                field.kind.as_str(),
                                "bool" | "boolean" | "text" | "string" | "int" | "float" | "number"
                            )
                    })
                {
                    Err("invalid presence format, policy or field".into())
                } else if parameters.iter().all(|(key, name)| {
                    matches!(key.as_str(), "set" | "guard") && policy::identifier(name)
                }) && parameters
                    .values()
                    .collect::<collections::BTreeSet<_>>()
                    .len()
                    == axes
                    && columns.len() == 1 << axes
                    && columns.iter().all(|column| column.len() == axes)
                    && columns.iter().collect::<collections::BTreeSet<_>>().len() == columns.len()
                    && fields
                        .values()
                        .all(|field| field.states.len() == columns.len())
                {
                    Ok(1 << bits)
                } else {
                    Err("invalid presence parameters, columns or states".into())
                }
            }
        }
    }

    // Preserve the review order so the first example stays stable across releases.
    fn row(&self, index: usize) -> (json::Value, Issues<'_>) {
        match self {
            Self::Joint {
                fields,
                classes,
                accepted,
                ..
            } => {
                let example = fields
                    .iter()
                    .enumerate()
                    .map(|(i, field)| {
                        let class = (index >> (2 * i)) & 3;
                        (
                            field.name.clone(),
                            json::Value::from(classes[class].as_str()),
                        )
                    })
                    .collect();
                let issues = if accepted.binary_search(&index).is_ok() {
                    Issues::new()
                } else {
                    Issues::from([("any_positive", "unsatisfied")])
                };
                (json::Value::Object(example), issues)
            }
            Self::Presence {
                fields,
                parameters,
                columns,
                ..
            } => {
                let width = fields.len();
                let guard = parameters
                    .contains_key("guard")
                    .then(|| (index >> width) & 1 == 1);
                let enabled = parameters
                    .contains_key("set")
                    .then(|| index >> (width + usize::from(guard.is_some())));
                let bit = |mask: usize, i: usize| mask & (1 << (width - i - 1)) != 0;
                let selected = |mask| {
                    fields
                        .keys()
                        .enumerate()
                        .filter_map(|(i, name)| bit(mask, i).then_some(name))
                        .collect::<Vec<_>>()
                };
                let mut example = json::json!({"present": selected(index)});
                if let Some(mask) = enabled {
                    example["enabled"] = json::json!(selected(mask));
                }
                if let Some(flag) = guard {
                    example["guard"] = flag.into();
                }
                let issues = fields
                    .iter()
                    .enumerate()
                    .filter_map(|(i, (name, field))| {
                        let axes = enabled.map(|mask| bit(mask, i)).into_iter().chain(guard);
                        let column = columns
                            .iter()
                            .position(|c| c.iter().copied().eq(axes.clone()))
                            .expect("validated columns");
                        match (&field.states[column], bit(index, i)) {
                            (State::Required, false) => Some((name.as_str(), "missing")),
                            (State::Forbidden, true) => Some((name.as_str(), "forbidden")),
                            _ => None,
                        }
                    })
                    .collect();
                (example, issues)
            }
        }
    }
}

// Only the decisions may differ when comparing inputs point by point.
fn domain(value: &json::Value) -> json::Value {
    let mut schema = value.clone();
    // Validation already proved that columns enumerate the full parameter
    // product once. row() resolves states by tuple, independent of storage order.
    if let Some(table) = schema.as_object_mut() {
        table.remove("columns");
    }
    if let Some(fields) = schema
        .get_mut("fields")
        .and_then(json::Value::as_object_mut)
    {
        for field in fields.values_mut().filter_map(json::Value::as_object_mut) {
            field.remove("states");
        }
    } else if let Some(table) = schema.as_object_mut() {
        table.remove("accepted");
    }
    schema
}

#[derive(serde::Serialize)]
struct Change<'a> {
    count: usize,
    example: json::Value,
    before: Issues<'a>,
    after: Issues<'a>,
}

fn changes(old: &Validated, new: &Validated) -> crate::Result<Option<json::Value>> {
    let mut report = collections::BTreeMap::new();
    for index in 0..old.cases {
        let (example, previous) = old.table.row(index);
        let (_, current) = new.table.row(index);
        if previous != current {
            let category = if current.is_empty() {
                "added"
            } else if previous.is_empty() {
                "removed"
            } else {
                "changed_errors"
            };
            report
                .entry(category)
                .or_insert_with(|| Change {
                    count: 0,
                    example,
                    before: previous,
                    after: current,
                })
                .count += 1;
        }
    }
    if report.is_empty() {
        Ok(None)
    } else {
        Ok(Some(json::to_value(report)?))
    }
}

pub(super) fn describe(old: Option<&str>, new: Option<&str>) -> crate::Result<Option<json::Value>> {
    let before = old
        .map(Validated::parse)
        .transpose()
        .map_err(|e| format!("base: {e}"))?;
    let after = new
        .map(Validated::parse)
        .transpose()
        .map_err(|e| format!("working tree: {e}"))?;
    match (&before, &after) {
        (None, None) => Ok(None),
        (Some(a), Some(b)) if a.document == b.document => Ok(None),
        (Some(a), Some(b)) if domain(&a.document) == domain(&b.document) => changes(a, b),
        _ => Ok(Some(json::json!({
            "previous_domain": before.map(|v| v.document),
            "new_domain": after.map(|v| v.document)
        }))),
    }
}

#[cfg(test)]
mod tests;
