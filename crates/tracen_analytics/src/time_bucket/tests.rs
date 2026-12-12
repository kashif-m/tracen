use crate::time_bucket;
use time::macros;

#[test]
fn pre_epoch_day_keys_preserve_the_existing_index_contract() {
    // Stored day keys truncate toward zero. Calendar months use the actual date.
    assert_eq!(time_bucket::round_to_local_day(-1, 0), 0);
    assert_eq!(
        time_bucket::round_to_local_day(-time_bucket::DAY_MS + 1, 0),
        0
    );
    assert_eq!(
        time_bucket::round_to_local_day(-time_bucket::DAY_MS, 0),
        -time_bucket::DAY_MS
    );
    assert_eq!(
        time_bucket::round_to_local_day(0, -60),
        60 * time_bucket::MINUTE_MS
    );
    assert_eq!(
        time_bucket::round_to_local_week(-1, 0),
        -3 * time_bucket::DAY_MS
    );
    assert_eq!(
        time_bucket::round_to_local_month(-1, 0),
        -31 * time_bucket::DAY_MS
    );
    assert_eq!(
        time_bucket::round_to_local_month(0, -60),
        -31 * time_bucket::DAY_MS + 60 * time_bucket::MINUTE_MS
    );
}

#[test]
fn month_rolls_over_at_local_midnight_after_leap_day() {
    let boundary = macros::datetime!(2024-03-01 00:00 +05:30).unix_timestamp() * 1_000;
    assert_eq!(time_bucket::round_to_local_month(boundary, 330), boundary);
    assert_eq!(
        time_bucket::round_to_local_month(boundary - 1, 330),
        boundary - 29 * time_bucket::DAY_MS
    );
    let west = macros::datetime!(2025-01-01 00:00 -08:00).unix_timestamp() * 1_000;
    assert_eq!(
        time_bucket::round_to_local_month(west - 1, -480),
        west - 31 * time_bucket::DAY_MS
    );
    assert_eq!(time_bucket::round_to_local_month(west, -480), west);
}

#[test]
fn caller_supplied_offsets_control_local_midnight_across_dst() {
    let before = macros::datetime!(2026-03-08 00:00 -08:00).unix_timestamp() * 1_000;
    let after = macros::datetime!(2026-03-09 00:00 -07:00).unix_timestamp() * 1_000;
    assert_eq!(time_bucket::round_to_local_day(before + 1, -480), before);
    assert_eq!(time_bucket::round_to_local_day(after + 1, -420), after);
    assert_eq!(time_bucket::round_to_local_week(after + 1, -420), after);
}

#[test]
fn round_to_local_month_handles_out_of_range_timestamps() {
    for (ts, offset) in [(i64::MAX, 330), (i64::MIN, -480)] {
        assert_eq!(
            time_bucket::round_to_local_month(ts, offset),
            time_bucket::round_to_local_day(ts, offset)
        );
    }
}

#[test]
fn month_keys_preserve_the_range_of_persisted_calendar_buckets() {
    let first = macros::datetime!(-262143-01-01 00:00 UTC).unix_timestamp() * 1_000;
    let end = macros::datetime!(+262143-01-01 00:00 UTC).unix_timestamp() * 1_000;

    // Both the UTC event and its offset-adjusted instant had to fit the old calendar.
    for (instant, offset) in [
        (first - 1, 330),
        (first + 1, -480),
        (end, -480),
        (end - 1, 330),
        (9_000_000_000_000_000, 0),
    ] {
        assert_eq!(
            time_bucket::round_to_local_month(instant, offset),
            time_bucket::round_to_local_day(instant, offset)
        );
    }
    assert_eq!(
        time_bucket::round_to_local_month(first + time_bucket::DAY_MS, 0),
        first
    );
    assert_eq!(
        time_bucket::round_to_local_month(end - 1, 0),
        end - 31 * time_bucket::DAY_MS
    );
}
