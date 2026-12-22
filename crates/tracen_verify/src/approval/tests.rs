use std::fs;

use crate as verify;
use crate::fixtures;
use crate::positive;

const INVENTORY: &str = r#"{"tracker":"survey","version":[1,0,0],"policies":[{"name":"submission","caller":"send"},{"name":"rating_only","caller":"rate"}]}"#;

const BINDINGS: &[verify::Binding] = &[
    ("submission", |case| {
        ["rating", "comment"]
            .into_iter()
            .map(|key| {
                let issue = match (case.enabled(key)?, case.present(key)) {
                    (false, true) => Some(verify::Issue::Forbidden),
                    (true, false) if key == "rating" && case.guard()? => {
                        Some(verify::Issue::Missing)
                    }
                    _ => None,
                };
                Ok((key, issue))
            })
            .collect::<Result<_, _>>()
            .map(fixtures::observations)
    }),
    ("rating_only", |case| {
        Ok(fixtures::observations(vec![
            (
                "rating",
                (!case.present("rating")).then_some(verify::Issue::Missing),
            ),
            (
                "comment",
                case.present("comment").then_some(verify::Issue::Forbidden),
            ),
        ]))
    }),
];

#[test]
fn proposals_are_separate_and_fail_closed() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let source = root.join("policy.json");
    let inventory = root.join("inventory.json");
    let candidate = root.join("candidate");
    let definition = fixtures::definition();
    let generated = verify::Generated {
        digest: &verify::identity(&definition, fixtures::POLICY),
        bindings: BINDINGS,
    };
    fs::write(&source, fixtures::POLICY).unwrap();
    fs::write(&inventory, INVENTORY).unwrap();
    let run = |bindings: &verify::Generated| {
        verify::check(&definition, &source, &inventory, bindings, 32)
    };
    let verified = run(&generated).unwrap();
    assert_eq!(
        verified.report("abc", "test", &[])["policies"]["submission"]["accepted"],
        15
    );
    assert!(verified.require_approved(&candidate).is_err());
    verified.propose(&candidate).unwrap();
    assert!(verified.propose(&candidate).is_err());
    verified.require_approved(&candidate).unwrap();
    let file = candidate.join("submission.json");
    let old = fs::read_to_string(&file).unwrap();
    for corruption in [
        old.replace("required", "optional"),
        old.replace("\"format\": 1", "\"format\": 1, \"format\": 1"),
        old.replace("rating", "typo"),
        String::new(),
    ] {
        fs::write(&file, &corruption).unwrap();
        assert!(verified.require_approved(&candidate).is_err());
        assert_eq!(fs::read_to_string(&file).unwrap(), corruption);
    }
    fs::remove_file(&file).unwrap();
    assert!(verified.require_approved(&candidate).is_err());
    fs::write(&file, old).unwrap();
    fs::write(candidate.join("other.json"), "{}").unwrap();
    assert!(verified.require_approved(&candidate).is_err());
    assert!(run(&verify::Generated {
        bindings: &[],
        ..generated
    })
    .is_err());
    assert!(run(&verify::Generated {
        bindings: &[BINDINGS[0], BINDINGS[0]],
        ..generated
    })
    .is_err());
    assert!(run(&verify::Generated {
        digest: "stale",
        ..generated
    })
    .is_err());
    for broken in [
        INVENTORY.replace("rate\"", "\""),
        INVENTORY.replace("rating_only", "other"),
        INVENTORY.replace("survey", "other"),
        INVENTORY.replace("[1,0,0]", "[1,1,0]"),
    ] {
        fs::write(&inventory, broken).unwrap();
        assert!(run(&generated).is_err());
    }
}

#[test]
fn mixed_suite_checks_every_numeric_policy_and_approval() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Effort {
        minutes: Option<f64>,
        steps: Option<i64>,
        label: String,
        weight: f64,
    }
    fn accepts(value: &Effort) -> bool {
        assert_eq!(value.weight, 2.25);
        value.minutes.is_some_and(|v| v > 0.0) || value.steps.is_some_and(|v| v > 0)
    }
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let tracker = fixtures::TRACKER.replace(" types {", r#" types {
        type "Effort" {
            contract = "domain"
            emit_rust = true
            fields = {"minutes":{"type":"float","optional":true},"steps":{"type":"int","optional":true},"label":{"type":"text"},"weight":{"type":"float"}}
        }"#);
    let def = tracen_dsl::compile(&tracker).unwrap();
    let source = root.join("policy.json");
    let inventory = root.join("inventory.json");
    let candidate = root.join("candidate");
    fs::write(&source, fixtures::POLICY).unwrap();
    let generated = verify::Generated {
        digest: &verify::identity(&def, fixtures::POLICY),
        bindings: BINDINGS,
    };
    let files = ["first", "second"].map(|name| {
        let spec = format!(
            r#"{{"version":1,"name":"{name}","input":"Effort","any_positive":["minutes","steps"]}}"#
        );
        fs::write(root.join(format!("{name}.json")), &spec).unwrap();
        (name, verify::identity(&def, &spec))
    });
    let [first, second] = files.each_ref().map(|(name, digest)| positive::Binding {
        name,
        digest,
        run: |plan| plan.run(accepts),
    });
    let mut reviewed: serde_json::Value = serde_json::from_str(INVENTORY).unwrap();
    reviewed["numeric"] = serde_json::json!([
        {"name":"first","source":"first.json","caller":"record","seed":{"label":"walk","weight":2.25}},
        {"name":"second","source":"second.json","caller":"update","seed":{"label":"run","weight":2.25}}
    ]);
    let run = |document: &str, bindings: &[positive::Binding]| {
        fs::write(&inventory, document).unwrap();
        verify::check_all(&def, &source, &inventory, &generated, bindings, 32)
    };
    let document = reviewed.to_string();
    let bindings = [second, first];
    for broken in [
        document.replace("second.json", "first.json"),
        document.replace("second.json", "../second.json"),
        document.replace("second", "first"),
        document.replace("second", "submission"),
        document.replace("update", ""),
        document.replace(r#""label":"run""#, r#""missing":"run""#),
        document.replace(r#""label":"run""#, r#""label":"run","minutes":0"#),
        document.replace(r#""label":"run""#, r#""label":"walk","label":"run""#),
        document.replace(
            r#""label":"run""#,
            r#""label":"run","data":[{"x":1,"x":2}]"#,
        ),
    ] {
        assert!(run(&broken, &bindings).is_err(), "{broken}");
    }
    assert!(run(INVENTORY, &bindings).is_err());
    assert!(run(&document, &[first]).is_err());
    assert!(verify::check(&def, &source, &inventory, &generated, 32).is_err());
    let faulty = positive::Binding {
        run: |plan| plan.run(|input: &Effort| input.steps.is_some()),
        ..second
    };
    let error = run(&document, &[first, faulty]).err().unwrap();
    assert!(error.to_string().contains("second["), "{error}");

    let verified = run(&document, &bindings).unwrap();
    assert_eq!(verified.counts("second"), Some((16, 7)));
    let evidence = verified.lean_observations();
    for name in ["first", "second"] {
        assert!(evidence.contains(&format!("({name:?}, [([false, false], false)")));
    }
    assert_eq!(
        verified
            .lean_all()
            .matches("example : Tracen.positive ")
            .count(),
        8
    );
    let report = verified.report("abc", "test", &[]);
    assert_eq!(report["policies"].as_object().unwrap().len(), 4);
    verified.propose(&candidate).unwrap();
    verified.require_approved(&candidate).unwrap();
    let file = candidate.join("second.behavior.json");
    fs::copy(candidate.join("first.behavior.json"), &file).unwrap();
    assert!(verified.require_approved(&candidate).is_err());
    fs::remove_file(&file).unwrap();
    assert!(verified.require_approved(&candidate).is_err());
}
