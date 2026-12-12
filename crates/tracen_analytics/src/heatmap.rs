use crate::time_bucket;
use std::collections;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct HeatmapPoint {
    pub date: String,   // YYYY-MM-DD
    pub timestamp: i64, // Start of day ms
    pub count: i32,     // Number of events
    pub level: i32,     // 0-4 intensity
}

pub struct Heatmap;

impl Heatmap {
    pub fn calculate(timestamps: &[i64], offset_minutes: i32) -> Vec<HeatmapPoint> {
        let day_buckets: Vec<i64> = timestamps
            .iter()
            .map(|&ts| time_bucket::round_to_local_day(ts, offset_minutes))
            .collect();
        Self::calculate_from_day_buckets(&day_buckets, offset_minutes)
    }

    /// Keeps the original bucket instant. Values outside the calendar range
    /// cannot be represented as dates and are omitted.
    pub fn calculate_from_day_buckets(
        day_buckets: &[i64],
        offset_minutes: i32,
    ) -> Vec<HeatmapPoint> {
        let mut counts = collections::HashMap::<i64, i32>::new();
        for &day in day_buckets {
            *counts.entry(day).or_default() += 1;
        }

        let mut points: Vec<_> = counts
            .into_iter()
            .filter_map(|(timestamp, count)| {
                Some(HeatmapPoint {
                    date: time_bucket::local_date(timestamp, offset_minutes)?.to_string(),
                    timestamp,
                    count,
                    level: 0,
                })
            })
            .collect();
        let max_count = points.iter().map(|p| p.count).max().unwrap_or(1) as f32;
        for point in &mut points {
            point.level = (4.0 * (point.count as f32 / max_count)).ceil() as i32;
        }
        points.sort_by_key(|p| p.timestamp);
        points
    }
}

#[cfg(test)]
mod tests;
