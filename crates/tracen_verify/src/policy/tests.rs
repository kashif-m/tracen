use std::path;

use crate::fixtures;

fn reject(def: &tracen_ir::TrackerDefinition, source: &str, fragment: &str) {
    let message = super::bind(def, path::Path::new("rules.json"), source)
        .err()
        .expect("invalid policy")
        .to_string();
    assert!(
        message.contains("rules.json") && message.contains(fragment),
        "{message}"
    );
}

#[test]
fn strict_decoding_and_names() {
    let def = fixtures::definition();
    let cases = [
        (
            r#""version": 1"#,
            r#""version": 1,"version":1"#,
            "duplicate field",
        ),
        (r#""version": 1"#, r#""version": 2"#, "version"),
        (
            r#""name": "submission""#,
            r#""name":"submission","name":"other""#,
            "duplicate field",
        ),
        (
            r#""from": "enabled""#,
            r#""from":"a","from":"enabled""#,
            "policies[0]",
        ),
        (
            r#""when": "submitted""#,
            r#""when":"a","when":"b""#,
            "policies[0]",
        ),
        (r#""when": "submitted""#, r#""when":null"#, "policies[0]"),
        (
            r#""when": "submitted""#,
            r#""when":"enabled""#,
            "required.when",
        ),
        (r#""when": "submitted""#, r#""typo":true"#, "policies[0]"),
        (
            r#""except": ["comment"]"#,
            r#""only":[],"except":[] "#,
            "policies[0]",
        ),
        (
            r#""except": ["comment"]"#,
            r#""except":["comment","comment"]"#,
            "required.except[1]",
        ),
        (
            r#""except": ["comment"]"#,
            r#""except":["coment"]"#,
            "required.except[0]",
        ),
        (r#""only": ["rating"]"#, r#""only":["comment"]"#, "disabled"),
        ("rating_only", "submission", "duplicate"),
        ("submission", "mod", "reserved"),
        ("submission", "x::y", "reserved"),
        ("enabled", "self", "identifier"),
        ("Survey", "Unknown", "not emitted"),
    ];
    for (old, new, error) in cases {
        reject(&def, &fixtures::POLICY.replace(old, new), error);
    }
    reject(&def, r#"{"version":1,"policies":[]}"#, "empty");
}

#[test]
fn decisions_use_the_real_emission_list() {
    let source = fixtures::TRACKER.replace("emit_rust = true", "emit_rust = false");
    reject(
        &tracen_dsl::compile(&source).unwrap(),
        fixtures::POLICY,
        "not emitted",
    );
    let implicit = format!("{}\n read_models {{\n  read_model \"echo\" {{\n   params = {{\"entry\":{{\"type\":\"Survey\"}}}}\n   fields = {{\"entry\":{{\"type\":\"Survey\"}}}}\n  }}\n }}\n}}",source.trim_end_matches('}'));
    let def = tracen_dsl::compile(&implicit).unwrap();
    assert_eq!(
        super::bind(&def, path::Path::new("rules"), fixtures::POLICY)
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn rejects_required_and_non_scalar_fields() {
    for source in [
        fixtures::TRACKER.replace("true}", "false}"),
        fixtures::TRACKER.replace("\"text\"", "\"text[]\""),
        fixtures::TRACKER.replace("\"text\"", "\"json\""),
    ] {
        let def = tracen_dsl::compile(&source).unwrap();
        reject(&def, fixtures::POLICY, "optional scalar");
    }
}

#[test]
fn positional_structs_are_not_policies() {
    let def = fixtures::definition();
    reject(
        &def,
        r#"[1,[["policy","Survey",[],{"only":[]}]]]"#,
        "expected a JSON object",
    );
    reject(
        &def,
        r#"{"version":1,"policies":[["policy","Survey",[],{"only":[]}]]}"#,
        "policies[0]: expected a JSON object",
    );
}
