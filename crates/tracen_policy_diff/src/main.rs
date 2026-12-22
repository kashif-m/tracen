//! Compare committed approval tables with the working tree, including untracked candidates.
#![forbid(unsafe_code)]

use std::collections;
use std::env;
use std::fs;
use std::path;
use std::process;

mod report;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn git(args: &[&str]) -> Result<String> {
    let output = process::Command::new("git")
        .arg("--literal-pathspecs")
        .args(args)
        .output()?;
    if output.status.success() {
        Ok(String::from_utf8(output.stdout)?)
    } else {
        Err(String::from_utf8_lossy(&output.stderr).into_owned().into())
    }
}

// Git enumerates the link itself, while a read of an old child would follow it.
// Check each component before asking Git or the filesystem to traverse it.
fn check_path(name: &str) -> Result<()> {
    let mut prefix = path::PathBuf::new();
    path::Path::new(name)
        .components()
        .try_for_each(|part| match part {
            path::Component::CurDir => Ok(()),
            path::Component::Normal(segment) => {
                prefix.push(segment);
                match fs::symlink_metadata(&prefix) {
                    Ok(meta) if meta.is_symlink() => {
                        Err(format!("symlink in approval path: {}", prefix.display()).into())
                    }
                    Ok(_) => Ok(()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(error) => Err(error.into()),
                }
            }
            _ => Err(format!("expected a repository-relative approval path: {name}").into()),
        })
}

fn read_table(name: &str) -> Result<Option<String>> {
    match fs::symlink_metadata(name) {
        Ok(meta) if meta.is_file() => Ok(Some(fs::read_to_string(name)?)),
        Ok(_) => Err(format!("{name}: expected a regular approval file").into()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn compare(base: &str, tables: &str) -> Result<()> {
    check_path(tables)?;
    let revision = git(&[
        "rev-parse",
        "--verify",
        "--end-of-options",
        &format!("{base}^{{tree}}"),
    ])?;
    let tree = revision.trim();
    let old = git(&["ls-tree", "-rz", "--name-only", tree, "--", tables])?;
    let current = git(&["ls-files", "-z", "--cached", "--others", "--", tables])?;
    // A newly linked subdirectory may hide every JSON file below it.
    current.split_terminator('\0').try_for_each(check_path)?;
    let files = |names: &str| {
        names
            .split('\0')
            .filter(|name| name.ends_with(".json"))
            .map(str::to_owned)
            .collect::<collections::BTreeSet<_>>()
    };
    let previous = files(&old);
    let working = files(&current);
    let reviewed = previous
        .union(&working)
        .try_fold(0, |count, name| -> Result<_> {
            let before = previous
                .contains(name)
                .then(|| git(&["cat-file", "blob", &format!("{tree}:{name}")]))
                .transpose()?;
            if !working.contains(name) {
                check_path(name)?;
            }
            let after = read_table(name)?;
            let change = report::describe(before.as_deref(), after.as_deref())
                .map_err(|error| format!("{name}: {error}"))?;
            if let Some(mut entry) = change {
                entry["file"] = name.as_str().into();
                println!("{}", serde_json::to_string_pretty(&entry)?);
            }
            Ok(count + usize::from(before.is_some() || after.is_some()))
        })?;
    if reviewed == 0 {
        Err(format!("no JSON approval tables at {tables:?} in {base} or the working tree").into())
    } else {
        Ok(())
    }
}

fn main() -> Result<()> {
    match env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [base, tables] => compare(base, tables),
        _ => Err("usage: tracen-policy-diff BASE TABLE_OR_DIRECTORY".into()),
    }
}
