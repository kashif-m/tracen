//! Build-time field presence policies and exhaustive host checks.
#![forbid(unsafe_code)]

use std::fs;
use std::path;

mod approval;
pub mod check;
mod emit;
pub mod performance;
pub mod policy;
pub mod positive;
pub mod trace;

/// A setup failure or verification failure never counts as a business rejection.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{path}: {source}")]
    File {
        path: path::PathBuf,
        source: std::io::Error,
    },
    #[error("{path}: {detail}")]
    Policy { path: path::PathBuf, detail: String },
    #[error("verification failed: {0}")]
    Check(String),
    #[error("approval failed: {0}")]
    Approval(String),
    #[error("adapter or artifact JSON: {0}")]
    Json(#[from] serde_json::Error),
}

// Serde also accepts positional arrays for named structs. Both documents
// require named objects and must preserve duplicate keys until typed decoding.
fn object<T: serde::de::DeserializeOwned>(source: &str) -> Result<T, String> {
    if source.trim_start().starts_with('{') {
        serde_json::from_str(source).map_err(|error| error.to_string())
    } else {
        Err("expected a JSON object".into())
    }
}

fn policy_objects<'de, D: serde::Deserializer<'de>, T: serde::de::DeserializeOwned>(
    input: D,
) -> Result<Vec<T>, D::Error> {
    let records: Vec<&serde_json::value::RawValue> = serde::Deserialize::deserialize(input)?;
    records
        .into_iter()
        .enumerate()
        .map(|(index, raw)| {
            object(raw.get())
                .map_err(|error| serde::de::Error::custom(format!("policies[{index}]: {error}")))
        })
        .collect()
}

fn read(path: &path::Path) -> Result<String, Error> {
    fs::read_to_string(path).map_err(|source| Error::File {
        path: path.into(),
        source,
    })
}

fn write(path: &path::Path, contents: &str) -> Result<(), Error> {
    fs::write(path, contents).map_err(|source| Error::File {
        path: path.into(),
        source,
    })
}

// Cargo preserves OUT_DIR but only exports rustc-env directives from the
// current build script. An abandoned include must fail at compile time.
fn write_include(out: &path::Path, file: &str, source: &str) -> Result<(), Error> {
    fs::create_dir_all(out).map_err(|source| Error::File {
        path: out.into(),
        source,
    })?;
    // rustc-env is shared by all packs in this package. Identical generated
    // bodies in sibling output directories must have independent guards.
    let directory = out.canonicalize().map_err(|source| Error::File {
        path: out.into(),
        source,
    })?;
    let key = blake3::Hasher::new()
        .update(directory.join(file).as_os_str().as_encoded_bytes())
        .update(b"\0")
        .update(source.as_bytes())
        .finalize();
    let marker = format!("TRACEN_POLICY_{key}");
    let message = format!("stale policy include {file}, check build.rs and include!");
    let guard = format!(r#"const _: &str = env!("{marker}", {message:?});"#);
    write(&out.join(file), &format!("{guard}\n{source}"))?;
    println!("cargo:rustc-env={marker}=1");
    Ok(())
}

/// Build a pack's policy modules and a host-only adapter include.
pub fn generate(
    definition: &tracen_ir::TrackerDefinition,
    policy_path: &path::Path,
    out: &path::Path,
) -> Result<(), Error> {
    println!("cargo:rerun-if-changed={}", policy_path.display());
    let source = read(policy_path)?;
    let policies = policy::bind(definition, policy_path, &source)?;
    let digest = identity(definition, &source);
    let validators = policies.iter().map(emit::validator).collect::<String>();
    let bindings = emit::adapters(&policies, &digest);
    write_include(out, "tracen_policies.rs", &validators)?;
    write_include(out, "tracen_policy_tests.rs", &bindings)
}

fn identity(definition: &tracen_ir::TrackerDefinition, source: &str) -> String {
    blake3::hash(
        format!(
            "{}\0{}\0{}\0{source}",
            env!("CARGO_PKG_VERSION"),
            definition.tracker_id().as_str(),
            definition.dsl()
        )
        .as_bytes(),
    )
    .to_hex()
    .to_string()
}

/// A neutral observation from the compiled validator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Issue {
    Missing,
    Forbidden,
}

/// Observe the public decision separately from the per-field diagnostics.
#[derive(Debug)]
pub struct Observations {
    pub is_clear: bool,
    pub fields: Vec<(&'static str, Option<Issue>)>,
}
pub type Binding = (
    &'static str,
    fn(&check::Case) -> Result<Observations, Error>,
);

/// Produced by the host-only include.
pub struct Generated<'a> {
    pub digest: &'a str,
    pub bindings: &'a [Binding],
}

/// Default upper bound on exhaustive cases per policy.
pub const DEFAULT_BUDGET: usize = 65_536;

/// Verify a presence-only inventory. A declared numeric policy requires `check_all`.
pub fn check(
    definition: &tracen_ir::TrackerDefinition,
    policy_path: &path::Path,
    inventory: &path::Path,
    generated: &Generated,
    budget: usize,
) -> Result<check::Verified, Error> {
    check_all(definition, policy_path, inventory, generated, &[], budget)
}

/// Match both generated binding sets to the independent inventory before
/// allowing any pack-level report, proposal or approval.
pub fn check_all(
    definition: &tracen_ir::TrackerDefinition,
    policy_path: &path::Path,
    inventory: &path::Path,
    generated: &Generated,
    numeric: &[positive::Binding],
    budget: usize,
) -> Result<check::Verified, Error> {
    check::suite(
        definition,
        policy_path,
        inventory,
        generated,
        numeric,
        budget,
    )
}

#[cfg(test)]
mod fixtures;
