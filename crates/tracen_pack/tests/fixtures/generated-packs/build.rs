use std::collections;
use std::env;
use std::path;
fn main() {
    println!(
        "cargo:rustc-env=TRACEN_TARGET={}",
        env::var("TARGET").unwrap()
    );
    let root = path::PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let out = path::PathBuf::from(env::var("OUT_DIR").unwrap());
    let ts = env::var_os("TRACEN_CONFORMANCE_TS_DIR")
        .map(path::PathBuf::from)
        .unwrap_or_else(|| out.join("ts"));
    println!("cargo:rerun-if-env-changed=TRACEN_CONFORMANCE_TS_DIR");
    for name in ["hydration", "sleep", "survey"] {
        let dsl_path = if name == "survey" {
            root.join("survey.tracker")
        } else {
            root.join(format!("../{name}.tracker"))
        };
        println!("cargo:rerun-if-changed={}", dsl_path.display());
        let output = tracen_pack::build(&tracen_pack::PackBuildConfig {
            dsl_path,
            out_dir: out.clone(),
            generated_ts_dir: ts.clone(),
            base_source_paths: collections::BTreeMap::new(),
        })
        .unwrap();
        if name == "survey" {
            tracen_verify::positive::generate_all(
                output.compiled.definition(),
                &[&root.join("effort.json")],
                &out,
            )
            .unwrap();
            tracen_verify::generate(
                output.compiled.definition(),
                &root.join("survey.policy.json"),
                &out,
            )
            .unwrap();
        }
    }
    std::fs::write(
        ts.join("enum-wire-check.ts"),
        include_str!("enum-wire-check.ts"),
    )
    .unwrap();
}
