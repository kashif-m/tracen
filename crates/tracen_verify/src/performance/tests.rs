#[test]
fn percentile_boundary_is_inclusive_and_rejects_slow_batches() {
    let samples = |slow| {
        std::array::from_fn(|index| {
            if index < slow {
                101 * super::CALLS as u128
            } else {
                100 * super::CALLS as u128
            }
        })
    };
    let report = super::Report::from_batches("test", samples(1), 100).unwrap();
    assert_eq!(report.p95_ns, 100.0);
    assert!(super::Report::from_batches("test", samples(2), 100).is_err());
    assert!(super::Report::from_batches("test", [0; super::BATCHES], 100).is_err());
}
