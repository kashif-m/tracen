use std::collections;
use std::env;
use std::fs;
use std::path;

include!(concat!(env!("OUT_DIR"), "/tracen_policy_tests.rs"));
include!(concat!(env!("OUT_DIR"), "/tracen_positive_tests.rs"));
const GENERATED: tracen_verify::Generated = tracen_bindings!(super);
const NUMERIC: &[tracen_verify::positive::Binding<'static>] = tracen_positive_bindings!(super);

fn effort(
    digest: &str,
    predicate: fn(&super::Effort) -> bool,
) -> Result<tracen_verify::positive::Verified, tracen_verify::Error> {
    tracen_verify::positive::check(
        &super::compiled_survey_definition(),
        &path::Path::new(env!("CARGO_MANIFEST_DIR")).join("effort.json"),
        digest,
        serde_json::json!({}),
        predicate,
    )
}

fn verify(
    numeric: &[tracen_verify::positive::Binding],
) -> Result<tracen_verify::check::Verified, tracen_verify::Error> {
    let root = path::Path::new(env!("CARGO_MANIFEST_DIR"));
    tracen_verify::check_all(
        &super::compiled_survey_definition(),
        &root.join("survey.policy.json"),
        &root.join("inventory.json"),
        &GENERATED,
        numeric,
        tracen_verify::DEFAULT_BUDGET,
    )
}

#[test]
fn approved_policies() -> Result<(), tracen_verify::Error> {
    let verified = verify(NUMERIC)?;
    assert_eq!(verified.counts("submission"), Some((32, 15)));
    assert_eq!(verified.counts("rating_only"), Some((4, 1)));
    let root = path::Path::new(env!("CARGO_MANIFEST_DIR"));
    verified.require_approved(&root.join("approved"))?;
    assert_eq!(verified.counts("effort"), Some((16, 7)));
    if let Some(path) = env::var_os("TRACEN_LEAN_EVIDENCE") {
        // Compute widths from the approved case counts, never from exported rows.
        let domains = NUMERIC
            .iter()
            .map(|binding| {
                let (cases, _) = verified.counts(binding.name).unwrap();
                (binding.name, cases.ilog(4))
            })
            .collect::<collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let evidence = format!(
            "{}def numericDomains : List (String × Nat) := {domains:?}\n",
            verified.lean_observations()
        );
        fs::write(path, evidence).expect("write proof inputs");
    }
    if let Some(path) = env::var_os("TRACEN_POLICY_REPORT") {
        let report = verified.report(
            &env::var("TRACEN_REVISION").expect("revision"),
            env!("TRACEN_TARGET"),
            &[],
        );
        fs::write(path, serde_json::to_string_pretty(&report)?).expect("write policy run report");
    }
    Ok(())
}

#[test]
#[ignore = "explicit proposal only"]
fn propose_policies() -> Result<(), tracen_verify::Error> {
    let directory = env::var_os("TRACEN_CANDIDATES").expect("specify a new candidate directory");
    let output = path::Path::new(&directory);
    let verified = verify(NUMERIC)?;
    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent).expect("create proposal parent directories");
    }
    fs::create_dir(output).expect("create a fresh proposal directory");
    verified.propose(&output.join("approved"))?;
    verified.require_approved(&output.join("approved"))?;
    if let Some(receipt) = env::var_os("TRACEN_PROPOSAL_RECEIPT") {
        fs::write(receipt, b"complete\n").expect("write proposal receipt");
    }
    Ok(())
}

#[test]
fn every_enabled_field_maps_to_its_own_issue_and_rejection() {
    let value = super::Survey {
        rating: Some(1),
        comment: Some(String::new()),
    };
    for (key, forbidden) in [("rating", "comment"), ("comment", "rating")] {
        let context = super::submission::Context {
            enabled: super::submission::Fields::from_fn(|name| name == key),
            submitted: true,
        };
        let issues = super::submission::inspect(&value, &context);
        assert!(!issues.is_clear());
        for (name, issue) in [("rating", issues.rating), ("comment", issues.comment)] {
            assert_eq!(
                issue,
                (name == forbidden).then_some(super::submission::Issue::Forbidden)
            );
        }
    }
}

#[test]
fn simultaneous_issues_are_preserved() {
    let value = super::Survey {
        rating: None,
        comment: Some(String::new()),
    };
    let context = super::submission::Context {
        enabled: super::submission::Fields {
            rating: true,
            comment: false,
        },
        submitted: true,
    };
    let issues = super::submission::inspect(&value, &context);
    assert_eq!(issues.rating, Some(super::submission::Issue::Missing));
    assert_eq!(issues.comment, Some(super::submission::Issue::Forbidden));
    assert!(!issues.is_clear());
    assert!(super::rating_only::inspect(&super::Survey {
        rating: Some(0),
        comment: None
    })
    .is_clear());
}

#[test]
fn rejects_stale_and_incorrect_predicates() {
    assert!(effort("stale", super::effort::accepts).is_err());
    assert!(effort(super::effort::DIGEST, |input| input.steps.is_some()).is_err());
}

#[test]
fn pack_requires_exact_numeric_coverage_before_reporting_parity() {
    let effort = *NUMERIC
        .iter()
        .find(|binding| binding.name == "effort")
        .unwrap();
    let extra = tracen_verify::positive::Binding {
        name: "undeclared",
        ..effort
    };
    let stale = tracen_verify::positive::Binding {
        digest: "stale",
        ..effort
    };
    let faulty = tracen_verify::positive::Binding {
        run: |plan| plan.run(|input: &super::Effort| input.steps.is_some()),
        ..effort
    };
    let replace = |replacement| {
        NUMERIC
            .iter()
            .map(|binding| {
                if binding.name == effort.name {
                    replacement
                } else {
                    *binding
                }
            })
            .collect::<Vec<_>>()
    };
    for (bindings, reason) in [
        (vec![], "numeric bindings"),
        ([NUMERIC, &[effort]].concat(), "numeric bindings"),
        ([NUMERIC, &[extra]].concat(), "numeric bindings"),
        (replace(stale), "stale numeric predicate"),
        (replace(faulty), "effort["),
    ] {
        let error = verify(&bindings)
            .err()
            .expect("suite must reject incomplete or faulty coverage");
        assert!(error.to_string().contains(reason), "{error}");
    }
    let verified = verify(NUMERIC).unwrap();
    let report = verified.report("test", "host", &[]);
    for binding in NUMERIC {
        let result = &report["policies"][binding.name];
        assert_eq!(result["input_digest"], binding.digest);
        assert!(result["cases"].as_u64().unwrap() > 0);
    }
}

#[test]
#[ignore = "requires a release build"]
fn release_budget() -> Result<(), tracen_verify::Error> {
    let inputs = [
        super::Survey {
            rating: Some(5),
            comment: None,
        },
        super::Survey {
            rating: None,
            comment: Some(String::new()),
        },
    ];
    let context = super::submission::Context {
        enabled: super::submission::Fields {
            rating: true,
            comment: false,
        },
        submitted: true,
    };
    let report = tracen_verify::performance::measure("survey.inspect_and_decide", 250, |index| {
        let issues = super::submission::inspect(&inputs[index % 2], std::hint::black_box(&context));
        (issues, issues.is_clear())
    })?;
    let efforts = [
        super::Effort {
            minutes: None,
            steps: Some(5),
        },
        super::Effort {
            minutes: Some(0.0),
            steps: None,
        },
    ];
    let joint = tracen_verify::performance::measure("effort.accepts", 250, |index| {
        super::effort::accepts(&efforts[index % 2])
    })?;
    let output = env::var_os("TRACEN_PERF_REPORT").expect("specify report");
    fs::write(output, serde_json::to_string_pretty(&[report, joint])?)
        .expect("write performance report");
    Ok(())
}
