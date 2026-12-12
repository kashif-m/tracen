use crate::heatmap;
use time::macros;

#[test]
fn groups_events_by_day_and_sorts() {
    let day_ms = 86_400_000;
    let ts = [0, 1_000, day_ms + 10, day_ms + 1_000, day_ms + 2_000];
    let points = heatmap::Heatmap::calculate(&ts, 0);
    assert_eq!(points.len(), 2);
    assert!(points[0].timestamp < points[1].timestamp);
    assert_eq!(points[0].count, 2);
    assert_eq!(points[1].count, 3);
    assert_eq!(points[1].level, 4);
}

#[test]
fn levels_use_quarter_boundaries_and_preserve_order() {
    let days = [4, 3, 4, 2, 3, 4, 1, 2, 3, 4];
    let points = heatmap::Heatmap::calculate_from_day_buckets(&days, 0);
    let levels: Vec<_> = points.iter().map(|p| p.level).collect();
    assert_eq!(levels, [1, 2, 3, 4]);
}

#[test]
fn empty_input_produces_no_points() {
    let points = heatmap::Heatmap::calculate(&[], 330);
    assert!(points.is_empty());
}

#[test]
fn invalid_buckets_do_not_distort_valid_points_or_their_wire_format() {
    let mut buckets = vec![i64::MAX; 8];
    buckets.extend([i64::MIN, 0]);
    let points = heatmap::Heatmap::calculate_from_day_buckets(&buckets, -60);
    assert_eq!(
        serde_json::to_value(points).unwrap(),
        serde_json::json!([{"date":"1969-12-31","timestamp":0,"count":1,"level":4}])
    );
}

#[test]
fn positive_offset_serializes_local_day_date() {
    // 2026-03-07 04:00:00 UTC == 2026-03-07 09:30:00 IST.
    let event_ts = macros::datetime!(2026-03-07 04:00 UTC).unix_timestamp() * 1_000;
    let points = heatmap::Heatmap::calculate(&[event_ts], 330);
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].date, "2026-03-07");
}

#[test]
fn calculate_from_day_buckets_preserves_bucket_without_rebucketing() {
    let bucket = macros::datetime!(2026-03-07 18:30 UTC).unix_timestamp() * 1_000;
    let points = heatmap::Heatmap::calculate_from_day_buckets(&[bucket, bucket], 330);
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].timestamp, bucket);
    assert_eq!(points[0].count, 2);
}
