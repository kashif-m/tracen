use crate::error;
use std::{collections, error::Error as _, io};

#[test]
fn error_codes_are_unique() {
    // Ensure no duplicate codes
    let codes = vec![
        error::ErrorCode::Success,
        error::ErrorCode::DslParseError,
        error::ErrorCode::EventValidationFailed,
        error::ErrorCode::MetricEvaluationFailed,
        error::ErrorCode::CatalogEntryNotFound,
        error::ErrorCode::PlanningNoBaseline,
        error::ErrorCode::SerializationFailed,
        error::ErrorCode::Unknown,
    ];

    let mut seen = collections::HashSet::new();
    for code in codes {
        let code_num = code as u16;
        assert!(
            seen.insert(code_num),
            "Duplicate error code: {:?} = {}",
            code,
            code_num
        );
    }
}

#[test]
fn error_code_categories() {
    assert_eq!(error::ErrorCode::Success.category(), "success");
    assert_eq!(error::ErrorCode::DslParseError.category(), "parsing");
    assert_eq!(
        error::ErrorCode::EventValidationFailed.category(),
        "validation"
    );
    assert_eq!(
        error::ErrorCode::MetricEvaluationFailed.category(),
        "evaluation"
    );
    assert_eq!(error::ErrorCode::CatalogEntryNotFound.category(), "catalog");
    assert_eq!(error::ErrorCode::PlanningNoBaseline.category(), "planning");
    assert_eq!(error::ErrorCode::SerializationFailed.category(), "storage");
    assert_eq!(error::ErrorCode::Unknown.category(), "unknown");
}

#[test]
fn error_severity_levels() {
    assert!(matches!(
        error::ErrorCode::Success.severity(),
        error::ErrorSeverity::Success
    ));
    assert!(matches!(
        error::ErrorCode::FieldNotFound.severity(),
        error::ErrorSeverity::Warning
    ));
    assert!(matches!(
        error::ErrorCode::DslParseError.severity(),
        error::ErrorSeverity::Error
    ));
    assert!(matches!(
        error::ErrorCode::DivisionByZero.severity(),
        error::ErrorSeverity::Fatal
    ));
}

#[test]
fn tracker_error_creation() {
    let err = error::TrackerError::new_simple(error::ErrorCode::DslParseError, "test error");
    assert_eq!(err.code, error::ErrorCode::DslParseError);
    assert_eq!(err.message, "test error");
    assert!(matches!(err.severity, error::ErrorSeverity::Error));
}

#[test]
fn tracker_error_with_context() {
    let err = error::TrackerError::new_simple(
        error::ErrorCode::EventValidationFailed,
        "validation failed",
    )
    .with_context(serde_json::json!({"field": "value_a", "value": -5}));

    assert_eq!(err.context["field"], "value_a");
    assert_eq!(err.context["value"], -5);
}

#[test]
fn tracker_error_json_roundtrip() {
    let original =
        error::TrackerError::new_simple(error::ErrorCode::TrackerMismatch, "tracker mismatch")
            .with_context(serde_json::json!({"expected": "domain_a", "actual": "domain_b"}))
            .at_location("test.rs", 42);

    let json = original.to_json();
    let restored = error::TrackerError::from_json(&json).expect("deserialization failed");

    assert_eq!(restored.code, original.code);
    assert_eq!(restored.message, original.message);
    assert_eq!(restored.context, original.context);
    assert_eq!(restored.source_location, original.source_location);
}

#[test]
fn tracker_error_to_result_and_source_chain() {
    let success = error::TrackerError::new_simple(error::ErrorCode::Success, "ok").to_result(123u8);
    assert_eq!(success.unwrap(), 123);

    let source_err = io::Error::other("disk unavailable");
    let err = error::TrackerError::new_simple(error::ErrorCode::FileIoError, "read failed")
        .with_source(source_err);
    let chain = err.source().expect("expected wrapped source").to_string();
    assert!(chain.contains("disk unavailable"));
    assert!(err.to_result(17u8).is_err());
}

#[test]
fn reserved_error_code_helpers_are_range_based() {
    assert!(error::ErrorCode::is_reserved_code(1007));
    assert!(error::ErrorCode::from_u16_reserved(1112).is_some());
    assert!(error::ErrorCode::from_u16_reserved(1004).is_none());
}

#[test]
fn display_format() {
    let err = error::TrackerError::new_simple(error::ErrorCode::DivisionByZero, "division by zero")
        .at_location("math.rs", 10);

    let display = format!("{}", err);
    assert!(display.contains("1201")); // Error code
    assert!(display.contains("division by zero"));
    assert!(display.contains("math.rs:10"));
}

#[test]
fn is_success_and_is_error() {
    let success = error::TrackerError::new_simple(error::ErrorCode::Success, "ok");
    let error = error::TrackerError::new_simple(error::ErrorCode::Unknown, "fail");

    assert!(success.is_success());
    assert!(!success.is_error());

    assert!(!error.is_success());
    assert!(error.is_error());
}

#[test]
fn error_code_display() {
    assert_eq!(format!("{}", error::ErrorCode::DslParseError), "1000");
    assert_eq!(format!("{}", error::ErrorCode::Success), "0");
}

#[test]
fn severity_http_equivalent() {
    assert_eq!(error::ErrorSeverity::Success.http_equivalent(), 200);
    assert_eq!(error::ErrorSeverity::Info.http_equivalent(), 100);
    assert_eq!(error::ErrorSeverity::Warning.http_equivalent(), 299);
    assert_eq!(error::ErrorSeverity::Error.http_equivalent(), 400);
    assert_eq!(error::ErrorSeverity::Fatal.http_equivalent(), 500);
}
