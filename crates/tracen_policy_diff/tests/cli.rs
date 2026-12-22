use std::fs;
use std::process;

#[test]
fn compares_a_git_tree_with_a_file_or_directory() {
    let repo = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let result = process::Command::new("git")
            .current_dir(repo.path())
            .args(args)
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        String::from_utf8(result.stdout).unwrap()
    };
    git(&["init", "--quiet"]);
    let directory = repo.path().join("my approvals");
    fs::create_dir(&directory).unwrap();
    let table = directory.join("rating.json");
    let source =
        include_str!("../../tracen_pack/tests/fixtures/generated-packs/approved/rating_only.json");
    fs::write(&table, source).unwrap();
    git(&["add", "--", "my approvals"]);
    let tree = git(&["write-tree"]);
    let run = |base: &str, path: &str| {
        process::Command::new(env!("CARGO_BIN_EXE_tracen-policy-diff"))
            .current_dir(repo.path())
            .args([base, path])
            .output()
            .unwrap()
    };
    let review = |path: &str| {
        let output = run(tree.trim(), path);
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    assert_eq!(review("my approvals"), "");
    #[cfg(unix)]
    {
        let target = repo.path().join("elsewhere");
        fs::rename(&directory, &target).unwrap();
        fs::write(target.join("extra.json"), source).unwrap();
        std::os::unix::fs::symlink(&target, &directory).unwrap();
        for path in ["my approvals", "my approvals/rating.json"] {
            let linked = run(tree.trim(), path);
            assert!(!linked.status.success());
            assert!(String::from_utf8_lossy(&linked.stderr).contains("symlink"));
        }
        fs::remove_file(&directory).unwrap();
        fs::remove_file(target.join("extra.json")).unwrap();
        fs::rename(target, &directory).unwrap();
    }
    let empty = run(tree.trim(), "typo.json");
    assert!(!empty.status.success());
    assert!(String::from_utf8_lossy(&empty.stderr).contains("typo.json"));
    let malformed = include_str!(
        "../../tracen_pack/tests/fixtures/generated-packs/approved/effort.behavior.json"
    )
    .replace("15\n", "16\n");
    let new_table = directory.join("new.json");
    fs::write(&new_table, &malformed).unwrap();
    let added = run(tree.trim(), "my approvals/new.json");
    assert!(!added.status.success());
    assert!(String::from_utf8_lossy(&added.stderr).contains("new.json"));
    fs::write(&table, &malformed).unwrap();
    assert!(!run(tree.trim(), "my approvals/rating.json")
        .status
        .success());
    fs::remove_file(&new_table).unwrap();
    fs::write(&table, source.replace("required", "optional")).unwrap();
    let report: serde_json::Value =
        serde_json::from_str(&review("my approvals/rating.json")).unwrap();
    assert_eq!(report["added"]["count"], 1);
    assert_eq!(report["file"], "my approvals/rating.json");
    fs::rename(&table, directory.join("new.json")).unwrap();
    let reports = review("my approvals");
    assert!(reports.contains("\"previous_domain\": null"));
    assert!(reports.contains("\"new_domain\": null"));
    assert!(!run("unknown-revision", "my approvals").status.success());
}
