#[test]
fn breadth_first_finds_the_shortest_witness() {
    let run = |bad: bool| {
        super::plan(&[0, 1], 3, 34).unwrap().run(
            0,
            |_| Ok(0),
            |state, action, _| state + action,
            |state, action, _| {
                *state += action;
                Ok(if bad && *state == 2 { 3 } else { *state })
            },
        )
    };
    assert_eq!(
        run(false).unwrap(),
        super::Coverage {
            traces: 14,
            steps: 34
        }
    );
    let error = run(true).unwrap_err().to_string();
    assert!(error.contains("trace [1, 1]"), "{error}");
}

#[test]
fn preflight_and_driver_failures_are_explicit() {
    assert!(super::plan::<u8>(&[], 3, 34).is_err());
    assert!(super::plan(&[0, 0], 3, 34).is_err());
    assert!(super::plan(&[0, 1], 0, 34).is_err());
    assert!(super::plan(&[0, 1], 3, 33).is_err());
    assert!(super::plan(&[0, 1], 128, usize::MAX).is_err());
    let error = super::plan(&[1], 1, 1)
        .unwrap()
        .run(
            false,
            |_| Ok(()),
            |_, _, _| false,
            |_, _, _| Err("unavailable".into()),
        )
        .unwrap_err();
    assert!(error.to_string().contains("unavailable"));
}
