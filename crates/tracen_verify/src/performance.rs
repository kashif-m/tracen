//! Release-mode host measurements. Percentiles refer to batch means.
use std::hint;
use std::time;

use crate as verify;

const BATCHES: usize = 31;
const CALLS: usize = 50_000;

#[derive(Debug, serde::Serialize)]
#[must_use]
pub struct Report {
    pub workload: String,
    pub batches: usize,
    pub calls_per_batch: usize,
    pub median_ns: f64,
    pub p95_ns: f64,
    pub budget_ns: u64,
}

impl Report {
    fn from_batches(
        name: &str,
        mut samples: [u128; BATCHES],
        budget_ns: u64,
    ) -> Result<Self, verify::Error> {
        samples.sort_unstable();
        let median = samples[BATCHES / 2];
        let p95 = samples[(95 * BATCHES).div_ceil(100) - 1];
        let report = Self {
            workload: name.to_owned(),
            batches: BATCHES,
            calls_per_batch: CALLS,
            median_ns: median as f64 / CALLS as f64,
            p95_ns: p95 as f64 / CALLS as f64,
            budget_ns,
        };
        if median == 0 || p95 > u128::from(budget_ns) * CALLS as u128 {
            Err(verify::Error::Check(format!(
                "invalid measurement or budget exceeded: {report:?}"
            )))
        } else {
            Ok(report)
        }
    }
}

/// Alternate representative inputs through the supplied index. Setup and I/O
/// belong outside the closure. Both inputs and outputs must stay observable.
pub fn measure<T>(
    name: &str,
    budget_ns: u64,
    call: impl Fn(usize) -> T,
) -> Result<Report, verify::Error> {
    let batch = || {
        let start = time::Instant::now();
        for index in 0..CALLS {
            let _ = hint::black_box(call(hint::black_box(index)));
        }
        start.elapsed().as_nanos()
    };
    if cfg!(debug_assertions) || name.trim().is_empty() || budget_ns == 0 {
        Err(verify::Error::Check(
            "use --release, a named workload and a positive budget".into(),
        ))
    } else {
        batch();
        Report::from_batches(name, std::array::from_fn(|_| batch()), budget_ns)
    }
}

#[cfg(test)]
mod tests;
