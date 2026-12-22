use std::path;

use crate as verify;
use crate::fixtures;
use crate::policy;

fn bind(document: &str) -> Vec<policy::Bound> {
    policy::bind(&fixtures::definition(), path::Path::new("survey"), document).unwrap()
}

fn observe(
    case: &super::Case,
    guard: bool,
    require_comment: bool,
) -> Result<verify::Observations, verify::Error> {
    ["rating", "comment"]
        .into_iter()
        .map(|key| {
            let issue = match (case.enabled(key)?, case.present(key)) {
                (false, true) => Some(verify::Issue::Forbidden),
                (true, false) if guard && (key == "rating" || require_comment) => {
                    Some(verify::Issue::Missing)
                }
                _ => None,
            };
            Ok((key, issue))
        })
        .collect::<Result<_, _>>()
        .map(fixtures::observations)
}

#[test]
fn wrong_diagnostics_fail_even_when_the_acceptance_count_is_unchanged() {
    let policies = bind(fixtures::POLICY);
    let mutants: [verify::Binding; 3] = [
        ("swapped", |case| {
            let observed = observe(case, case.guard()?, false)?;
            Ok(fixtures::observations(vec![
                ("rating", observed.fields[1].1),
                ("comment", observed.fields[0].1),
            ]))
        }),
        ("inverted", |case| observe(case, !case.guard()?, false)),
        ("removed_exception", |case| {
            observe(case, case.guard()?, true)
        }),
    ];
    for binding in mutants {
        let error = super::Plan::new(&policies[0], 32)
            .unwrap()
            .run(binding)
            .err()
            .unwrap()
            .to_string();
        assert!(
            error.contains("mismatches in 32")
                && error.contains("expected")
                && error.contains("got"),
            "{error}"
        );
    }
}

#[test]
fn correct_field_issues_cannot_hide_a_wrong_public_decision() {
    let policies = bind(fixtures::POLICY);
    let error = super::Plan::new(&policies[0], 32)
        .unwrap()
        .run(("any_clear", |case| {
            let observed = observe(case, case.guard()?, false)?;
            Ok(verify::Observations {
                is_clear: observed.fields.iter().any(|(_, issue)| issue.is_none()),
                ..observed
            })
        }))
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("is_clear=false") && error.contains("is_clear=true"),
        "{error}"
    );
}

#[test]
fn planning_is_bounded_and_unique() {
    let policies = bind(fixtures::POLICY);
    for (policy, count) in policies.iter().zip([32, 4]) {
        assert!(super::Plan::new(policy, count - 1).is_err());
        let plan = super::Plan::new(policy, count).unwrap();
        let unique: policy::Names = (0..plan.cases)
            .map(|index| format!("{:?}", plan.case(index)))
            .collect();
        assert_eq!(unique.len(), count);
    }
    let fields = (0..usize::BITS)
        .map(|index| format!(r#""x{index}":{{"type":"bool","optional":true}}"#))
        .collect::<Vec<_>>()
        .join(",");
    let tracker = fixtures::TRACKER.replace(r#""rating":{"type":"int","optional":true}"#, &fields);
    let def = tracen_dsl::compile(&tracker).unwrap();
    let bound = policy::bind(
        &def,
        path::Path::new("overflow"),
        &fixtures::POLICY.replace("\"rating\"", "\"x0\""),
    )
    .unwrap();
    assert!(super::Plan::new(&bound[0], usize::MAX).is_err());
}

#[test]
fn all_axis_layouts_and_deny_all() {
    for (allowed, required, count, accepted) in [
        ("[]", r#"{"only":[]}"#, 4, 1),
        (r#"["rating"]"#, r#"{"when":"g","except":[]}"#, 8, 3),
        (r#"{"from":"enabled"}"#, r#"{"only":[]}"#, 16, 9),
        (
            r#"{"from":"enabled"}"#,
            r#"{"when":"g","only":["rating"]}"#,
            32,
            15,
        ),
    ] {
        let source = format!(
            r#"{{"version":1,"policies":[{{"name":"entry","input":"Survey","allowed":{allowed},"required":{required}}}]}}"#
        );
        let policies = bind(&source);
        let policy = &policies[0];
        let plan = super::Plan::new(policy, count).unwrap();
        let table = super::approval::Table::from(policy);
        let total = (0..count)
            .filter(|index| {
                let case = plan.case(*index);
                let expected = case.expected(policy);
                assert!(expected
                    .iter()
                    .all(|(key, issue)| table.expand(key, &case) == *issue));
                expected.values().all(Option::is_none)
            })
            .count();
        assert_eq!(total, accepted);
    }
}

#[test]
fn incomplete_adapter_output_blocks_verification() {
    let policies = bind(fixtures::POLICY);
    let adapters: [verify::Binding; 3] = [
        ("missing", |_| {
            Ok(fixtures::observations(vec![("comment", None)]))
        }),
        ("duplicate", |_| {
            Ok(fixtures::observations(vec![
                ("rating", None),
                ("rating", None),
                ("comment", None),
            ]))
        }),
        ("unknown", |_| {
            Ok(fixtures::observations(vec![
                ("rating", None),
                ("other", None),
            ]))
        }),
    ];
    for adapter in adapters {
        assert!(super::Plan::new(&policies[0], 32)
            .unwrap()
            .run(adapter)
            .is_err());
    }
}
