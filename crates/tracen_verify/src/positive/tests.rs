use std::fs;

use crate::fixtures;

#[test]
fn seed_preserves_nested_json_and_rejects_duplicate_keys() {
    let valid = r#"{"data":[true,null,-3,2.25,18446744073709551615,{"label":"run","scale":4.567890123456789012345e-8},18446744073709551616]}"#;
    let seed: super::Seed = serde_json::from_str(valid).unwrap();
    assert_eq!(
        serde_json::Value::Object(seed.0),
        serde_json::from_str::<serde_json::Value>(valid).unwrap()
    );
    for invalid in [r#"{"a":1,"a":2}"#, r#"{"list":[{"a":0,"\u0061":1}]}"#] {
        assert!(serde_json::from_str::<super::Seed>(invalid)
            .err()
            .unwrap()
            .to_string()
            .contains("duplicate seed key"));
    }
}

#[test]
fn inventory_requires_an_object_even_for_precise_numbers() {
    for scalar in [
        "2.25",
        "1e-5",
        "18446744073709551616",
        "null",
        "true",
        "[]",
        r#""2.25""#,
    ] {
        let result = serde_json::from_str::<super::Seed>(scalar);
        assert!(result.is_err(), "accepted seed {scalar}");
    }
}

#[test]
fn pack_include_tracks_the_current_inputs_even_when_the_previous_file_still_exists() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let tracker = fixtures::TRACKER.replace(
        r#""comment":{"type":"text""#,
        r#""other":{"type":"int","optional":true},"comment":{"type":"float""#,
    );
    let definition = tracen_dsl::compile(&tracker).unwrap();
    let first = root.join("old.json");
    let second = root.join("new.json");
    let include = root.join("tracen_positive.rs");
    let original =
        r#"{"version":1,"input":"Survey","name":"pair","any_positive":["rating","comment"]}"#;
    fs::write(&first, original).unwrap();
    fs::write(&second, original.replace("comment", "other")).unwrap();
    let generate = |paths: &[&std::path::Path]| super::generate_all(&definition, paths, root);
    generate(&[&first]).unwrap();
    let before = fs::read_to_string(&include).unwrap();
    assert!(before.contains("value.comment"));

    assert!(generate(&[]).is_err());
    assert!(generate(&[&first, &second]).is_err());
    assert_eq!(fs::read_to_string(&include).unwrap(), before);
    generate(&[&second]).unwrap();
    let after = fs::read_to_string(&include).unwrap();
    assert!(after.starts_with("const _: &str = env!(\"TRACEN_POLICY_"));
    assert_ne!(before.lines().next(), after.lines().next());
    assert!(!after.contains("value.comment"));
    assert!(after.contains("value.other"));

    fs::write(&second, original.replace("pair", "replacement")).unwrap();
    generate(&[&first, &second]).unwrap();
    let both = fs::read_to_string(&include).unwrap();
    assert!(both.contains("pub mod pair {") && both.contains("pub mod replacement {"));
    generate(&[&second]).unwrap();
    let last = fs::read_to_string(&include).unwrap();
    assert!(!last.contains("pub mod pair {") && last.contains("pub mod replacement {"));
}

#[test]
fn renaming_a_policy_replaces_the_same_include_on_incremental_builds() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let tracker = fixtures::TRACKER.replace("\"text\"", "\"float\"");
    let definition = tracen_dsl::compile(&tracker).unwrap();
    let generate = |file: &str, name: &str| {
        let path = root.join(file);
        let source = format!(
            r#"{{"version":1,"input":"Survey","name":"{name}","any_positive":["rating","comment"]}}"#
        );
        fs::write(&path, source).unwrap();
        super::generate(&definition, &path, root).unwrap();
    };
    let include = root.join("tracen_positive_effort.rs");
    generate("effort.json", "effort");
    assert!(fs::read_to_string(&include)
        .unwrap()
        .contains("pub mod effort {"));
    generate("manual-timed.json", "manual_timed");
    let other = root.join("tracen_positive_manual_timed.rs");
    let unchanged = fs::read(&other).unwrap();

    generate("effort.json", "activity");
    let updated = fs::read_to_string(include).unwrap();
    assert!(updated.contains("pub mod activity {"));
    assert!(!updated.contains("pub mod effort {"));
    assert!(!root.join("tracen_positive_activity.rs").exists());
    assert_eq!(fs::read(other).unwrap(), unchanged);
}

#[test]
fn rejects_ill_typed_and_excessive_domains_before_emitting() {
    let definition = fixtures::definition();
    for names in [
        r#"["rating","comment"]"#,
        r#"["rating","missing"]"#,
        r#"["rating","rating"]"#,
        r#"["rating"]"#,
        r#"["a","b","c","d","e","f","g","h","i"]"#,
    ] {
        let source =
            format!(r#"{{"version":1,"name":"effort","input":"Survey","any_positive":{names}}}"#);
        let spec = serde_json::from_str::<super::Spec>(&source).unwrap();
        assert!(spec.bind(&definition, String::new()).is_err());
    }
}
