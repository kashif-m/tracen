use std::ops;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Granularity {
    Day,
    Week,
    Month,
}

const MINUTE_MS: i64 = 60 * 1000;
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

// Tracen 2.1 wrote day keys when either the UTC or local date fell outside Chrono's
// calendar. These millisecond bounds are January 1 of -262143 and +262143 UTC.
const MONTH_CALENDAR_MS: ops::Range<i64> = -8_334_601_228_800_000..8_210_266_876_800_000;

/// Supply the UTC offset in minutes for the local date being bucketed.
/// Day and week keys preserve the stored truncation rules before 1970.
pub fn bucket_ts(ts_ms: i64, granularity: Granularity, offset_minutes: i32) -> i64 {
    match granularity {
        Granularity::Day => round_to_local_day(ts_ms, offset_minutes),
        Granularity::Week => round_to_local_week(ts_ms, offset_minutes),
        Granularity::Month => round_to_local_month(ts_ms, offset_minutes),
    }
}

pub fn round_to_local_day(ts_ms: i64, offset_minutes: i32) -> i64 {
    let offset = offset_minutes as i64 * MINUTE_MS;
    let local = ts_ms.saturating_add(offset);
    let rounded_local = (local / DAY_MS) * DAY_MS;
    rounded_local.saturating_sub(offset)
}

pub fn round_to_local_week(ts_ms: i64, offset_minutes: i32) -> i64 {
    let start_of_day = round_to_local_day(ts_ms, offset_minutes);
    let offset = offset_minutes as i64 * MINUTE_MS;

    // Jan 1, 1970 was Thursday (4)
    let local_date_ms = start_of_day.saturating_add(offset);
    let days_since_epoch = local_date_ms / DAY_MS;
    let day_of_week = ((days_since_epoch + 4) % 7) as i32; // 0 = Sunday

    // Convert to Monday-based (Monday=0, Sunday=6)
    // Sunday(0) -> 6
    // Monday(1) -> 0
    // ...
    // Thursday(4) -> 3
    let monday_offset = (day_of_week + 6) % 7;

    start_of_day.saturating_sub(monday_offset as i64 * DAY_MS)
}

pub(crate) fn local_date(ts_ms: i64, offset_minutes: i32) -> Option<time::Date> {
    let seconds = ts_ms.div_euclid(1_000) + i64::from(offset_minutes) * 60;
    time::OffsetDateTime::from_unix_timestamp(seconds)
        .ok()
        .map(|dt| dt.date())
}

pub fn round_to_local_month(ts_ms: i64, offset_minutes: i32) -> i64 {
    let offset_ms = i64::from(offset_minutes) * MINUTE_MS;
    let local_ms = ts_ms.saturating_add(offset_ms);
    local_date(ts_ms, offset_minutes)
        .filter(|_| MONTH_CALENDAR_MS.contains(&ts_ms) && MONTH_CALENDAR_MS.contains(&local_ms))
        .and_then(|date| date.replace_day(1).ok())
        .map(|first| first.midnight().assume_utc().unix_timestamp() * 1_000 - offset_ms)
        .unwrap_or_else(|| round_to_local_day(ts_ms, offset_minutes))
}

#[cfg(test)]
mod tests;
