pub const TRACKER: &str = r#"tracker "survey" v1 {
 fields {
  day_bucket: int optional
  score: int
 }
 metrics { total = sum(score) over all_time }
 views { view "daily" {
  config = {"query_type":"DailyQuery","response_type":"DailyResponse","result_kind":"metric_series","group_by":{"day":{"field":"day_bucket"}},"metrics":{"total":{"metric":"total","label":"Total"}}}
 } }
 types {
  type "Survey" {
   contract = "domain"
   emit_rust = true
   fields = {"rating":{"type":"int","optional":true},"comment":{"type":"text","optional":true}}
  }
 }
}"#;

pub const POLICY: &str = r#"{
  "version": 1,
  "policies": [
    {
      "name": "submission",
      "input": "Survey",
      "allowed": { "from": "enabled" },
      "required": { "when": "submitted", "except": ["comment"] }
    },
    {
      "name": "rating_only",
      "input": "Survey",
      "allowed": ["rating"],
      "required": { "only": ["rating"] }
    }
  ]
}"#;

pub fn definition() -> tracen_ir::TrackerDefinition {
    tracen_dsl::compile(TRACKER).unwrap()
}

pub fn observations(fields: Vec<(&'static str, Option<crate::Issue>)>) -> crate::Observations {
    crate::Observations {
        is_clear: fields.iter().all(|(_, issue)| issue.is_none()),
        fields,
    }
}
