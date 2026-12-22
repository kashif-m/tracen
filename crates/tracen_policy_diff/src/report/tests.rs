use serde_json as json;

const SUBMISSION: &str =
    include_str!("../../../tracen_pack/tests/fixtures/generated-packs/approved/submission.json");
const RATING: &str =
    include_str!("../../../tracen_pack/tests/fixtures/generated-packs/approved/rating_only.json");

fn diff(before: &str, after: &str) -> json::Value {
    super::describe(Some(before), Some(after)).unwrap().unwrap()
}

#[test]
fn approved_presence_counts() {
    for (source, cases, accepted) in [(SUBMISSION, 32, 15), (RATING, 4, 1)] {
        let table: super::Table = json::from_str(source).unwrap();
        assert_eq!(table.cases().unwrap(), cases);
        assert_eq!(
            (0..cases).filter(|i| table.row(*i).1.is_empty()).count(),
            accepted
        );
        assert!(super::describe(Some(source), Some(source.trim()))
            .unwrap()
            .is_none());
    }
}

#[test]
fn removing_an_exception_reports_rejections_and_changed_errors() {
    let mut table: json::Value = json::from_str(SUBMISSION).unwrap();
    table["fields"]["comment"]["states"][3] = "required".into();
    let next = table.to_string();
    let report = diff(SUBMISSION, &next);
    assert_eq!(report["removed"]["count"], 2);
    assert_eq!(
        report["removed"]["after"],
        json::json!({"comment":"missing"})
    );
    assert_eq!(
        report["removed"]["example"],
        json::json!({"enabled":["comment"],"guard":true,"present":[]})
    );
    assert!(report.get("changed_errors").is_some());
    assert_eq!(diff(&next, SUBMISSION)["added"]["count"], 2);
}

#[test]
fn column_permutations_preserve_request_diffs() {
    let reverse = |mut table: json::Value| {
        table["columns"].as_array_mut().unwrap().reverse();
        for field in table["fields"].as_object_mut().unwrap().values_mut() {
            field["states"].as_array_mut().unwrap().reverse();
        }
        table.to_string()
    };
    let mut table: json::Value = json::from_str(SUBMISSION).unwrap();
    let ordered = reverse(table.clone());
    assert!(super::describe(Some(SUBMISSION), Some(&ordered))
        .unwrap()
        .is_none());
    table["fields"]["comment"]["states"][3] = "required".into();
    let expected = diff(SUBMISSION, &table.to_string());
    assert_eq!(expected["removed"]["count"], 2);
    assert_eq!(expected["changed_errors"]["count"], 2);
    assert_eq!(diff(SUBMISSION, &reverse(table)), expected);
}

#[test]
fn joint_table_first_field_changes_fastest() {
    let mut table: json::Value = json::from_str(EFFORT).unwrap();
    let before = table.to_string();
    table["accepted"] = json::json!([7, 11, 12, 13, 14, 15]);
    let after = table.to_string();
    let report = diff(&before, &after);
    assert_eq!(report["removed"]["count"], 1);
    assert_eq!(
        report["removed"]["example"],
        json::json!({"minutes":"positive","steps":"absent"})
    );
    assert_eq!(diff(&after, &before)["added"]["count"], 1);
    table["accepted"] = json::json!([16]);
    let invalid = table.to_string();
    assert!(super::describe(Some(&before), Some(&invalid)).is_err());
}

const EFFORT: &str = include_str!(
    "../../../tracen_pack/tests/fixtures/generated-packs/approved/effort.behavior.json"
);

#[test]
fn numeric_renames_are_domain_changes_even_with_the_same_accepted_indices() {
    let report = diff(EFFORT, &EFFORT.replace("minutes", "miles"));
    assert_eq!(report["previous_domain"]["fields"][0]["name"], "minutes");
    assert_eq!(report["new_domain"]["fields"][0]["name"], "miles");
}

#[test]
fn all_review_paths_reject_invalid_tables() {
    let invalid = [
        EFFORT.replace("\"effort\"", "\"fn\""),
        RATING.replace("rating_only", "tracen_verify"),
        SUBMISSION.replace("\"submitted\"", "\"match\""),
        EFFORT.replace("minutes", "enum"),
        EFFORT.replace("15\n", "16\n"),
        EFFORT.replace("15\n", "14\n"),
        EFFORT.replace("minutes", "steps"),
        EFFORT.replace("positive\"", "zero\""),
        EFFORT.replace("float", "text"),
        EFFORT.replace("16\n", "15\n"),
        RATING.replace("\"forbidden\"", ""),
        RATING.replace("\"format\": 1", "\"format\": 2"),
        RATING.replace(
            "\"rating\": {",
            "\"rating\": {\"type\":\"text\",\"states\":[\"optional\"]}, \"rating\": {",
        ),
        SUBMISSION.replace(
            "\"set\": \"enabled\"",
            "\"set\": \"enabled\", \"set\": \"enabled\"",
        ),
        SUBMISSION.replace("\"submitted\"", "\"enabled\""),
        "null".to_owned(),
    ];
    for source in &invalid {
        let bad = Some(source.as_str());
        for (old, new) in [
            (None, bad),
            (bad, None),
            (bad, bad),
            (Some(RATING), bad),
            (bad, Some(EFFORT)),
        ] {
            assert!(super::describe(old, new).is_err(), "accepted {source}");
        }
    }
}

#[test]
fn changed_schema_and_removal_are_separate_from_decision_diffs() {
    let changed = SUBMISSION.replace("text", "bool");
    for next in [Some(changed.as_str()), None] {
        let report = super::describe(Some(SUBMISSION), next).unwrap().unwrap();
        assert_eq!(report["previous_domain"]["policy"], "submission");
        assert_eq!(report["new_domain"].is_null(), next.is_none());
    }
}

#[test]
fn malformed_and_oversized_presence_domains_fail_before_expansion() {
    let invalid = RATING.replace("\"forbidden\"", "");
    assert!(super::describe(Some(RATING), Some(&invalid)).is_err());
    let mut table: json::Value = json::from_str(RATING).unwrap();
    for i in 0..15 {
        table["fields"][format!("extra{i}")] = table["fields"]["rating"].clone();
    }
    let original = table.to_string();
    let changed = original.replace("required", "optional");
    assert!(super::describe(Some(&original), Some(&changed))
        .unwrap_err()
        .to_string()
        .contains("65536"));
}
