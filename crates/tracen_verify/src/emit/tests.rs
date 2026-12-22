use std::fs;
use std::path;

use crate as verify;
use crate::fixtures;

#[test]
fn identical_packs_have_independent_compile_guards() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("rules.json");
    fs::write(&path, fixtures::POLICY).unwrap();
    let [first, second] = ["a", "b"].map(|name| {
        let out = temp.path().join(name);
        verify::generate(&fixtures::definition(), &path, &out).unwrap();
        fs::read_to_string(out.join("tracen_policies.rs")).unwrap()
    });
    let (guard_a, body_a) = first.split_once('\n').unwrap();
    let (guard_b, body_b) = second.split_once('\n').unwrap();
    assert_eq!(body_a, body_b);
    assert_ne!(guard_a, guard_b);
}

#[test]
fn deterministic_and_policy_only_rebuilds() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("rules.json");
    let def = fixtures::definition();
    let emit = || verify::generate(&def, &path, root);
    let artifacts = || {
        ["tracen_policies.rs", "tracen_policy_tests.rs"]
            .map(|file| fs::read_to_string(root.join(file)).unwrap())
    };
    assert!(emit().is_err());
    fs::write(&path, fixtures::POLICY).unwrap();
    emit().unwrap();
    let first = artifacts();
    emit().unwrap();
    assert_eq!(first, artifacts());
    fs::write(&path, fixtures::POLICY.replace("[\"comment\"]", "[]")).unwrap();
    emit().unwrap();
    let second = artifacts();
    for (before, after) in first.iter().zip(&second) {
        let (old_marker, old_body) = before.split_once('\n').unwrap();
        let (new_marker, new_body) = after.split_once('\n').unwrap();
        assert!(new_marker.contains("env!(\"TRACEN_POLICY_"));
        assert_ne!(old_marker, new_marker);
        assert_ne!(old_body, new_body);
    }
    assert!(!second[0].contains("tracen_verify"));
    assert!(!second[0].contains("Vec<"));
    assert!(!second[0].contains("String"));
    assert!(!second[0].contains(" mut "));
    check_style(&second[0]);
    check_style(&second[1]);
}

struct Style;

fn module(tree: &syn::UseTree) -> bool {
    match tree {
        syn::UseTree::Path(path) => module(&path.tree),
        syn::UseTree::Group(group) => group.items.iter().all(module),
        syn::UseTree::Glob(_) => false,
        syn::UseTree::Rename(item) => item.ident == "crate",
        syn::UseTree::Name(item) => matches!(
            item.ident.to_string().as_str(),
            "fs" | "path"
                | "collections"
                | "policy"
                | "approval"
                | "fixtures"
                | "positive"
                | "hint"
                | "time"
                | "fmt"
                | "check"
                | "env"
                | "process"
        ),
    }
}

impl<'ast> syn::visit::Visit<'ast> for Style {
    fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
        assert!(module(&item.tree), "import modules only");
    }
    fn visit_expr_return(&mut self, _: &'ast syn::ExprReturn) {
        panic!("explicit return expression")
    }
}

fn check_style(source: &str) {
    syn::visit::Visit::visit_file(&mut Style, &syn::parse_file(source).unwrap());
}

fn inspect_tree(root: &path::Path) {
    for entry in fs::read_dir(root).unwrap() {
        let file = entry.unwrap().path();
        if file.is_dir() {
            inspect_tree(&file);
        } else if file.extension().is_some_and(|ext| ext == "rs") {
            check_style(&fs::read_to_string(&file).unwrap());
        }
    }
}

#[test]
fn source_conventions() {
    inspect_tree(&path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
    check_style("use crate as verify; // return\nfn f() { let _ = \"return\"; }");
}

#[test]
#[should_panic(expected = "explicit return expression")]
fn rejects_early_exit_inside_closure() {
    check_style("fn f() { let _ = || { return 2; }; }");
}

#[test]
#[should_panic(expected = "import modules only")]
fn rejects_nested_item_imports() {
    check_style("use std::{fs, path::{Path,PathBuf}};");
}

#[derive(Default)]
struct Cost {
    reads: usize,
    decisions: usize,
    mappings: usize,
    checks: usize,
}

impl<'ast> syn::visit::Visit<'ast> for Cost {
    fn visit_expr(&mut self, expr: &'ast syn::Expr) {
        match expr {
            syn::Expr::Loop(_)
            | syn::Expr::ForLoop(_)
            | syn::Expr::While(_)
            | syn::Expr::Macro(_)
            | syn::Expr::Unsafe(_) => panic!("unexpected work in generated predicate"),
            syn::Expr::Call(call) => {
                let syn::Expr::Path(path) = &*call.func else {
                    panic!("indirect call")
                };
                if path.path.is_ident("field") {
                    self.mappings += 1;
                } else if path.path.is_ident("issue") {
                    self.decisions += 1;
                } else {
                    assert!(
                        path.path.is_ident("Some"),
                        "unexpected call in generated predicate"
                    );
                }
            }
            syn::Expr::MethodCall(call) => {
                if call.method == "is_none" {
                    self.checks += 1;
                } else {
                    assert!(call.method == "is_some" || call.method == "is_some_and");
                    self.reads += 1;
                }
            }
            _ => {}
        }
        syn::visit::visit_expr(self, expr);
    }
}

fn work(source: &str) -> Vec<(usize, usize, usize, usize)> {
    let parsed = syn::parse_file(source).unwrap();
    parsed
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Mod(module) => module.content.as_ref(),
            _ => None,
        })
        .map(|(_, items)| {
            let mut cost = Cost::default();
            for item in items {
                syn::visit::Visit::visit_item(&mut cost, item);
            }
            (cost.reads, cost.decisions, cost.mappings, cost.checks)
        })
        .collect()
}

#[test]
fn generated_work_is_linear_and_direct() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let source = root.join("input.json");
    let tracker = fixtures::TRACKER.replace("\"text\"", "\"float\"");
    let definition = tracen_dsl::compile(&tracker).unwrap();
    fs::write(&source, fixtures::POLICY).unwrap();
    verify::generate(&definition, &source, root).unwrap();
    assert_eq!(
        work(&fs::read_to_string(root.join("tracen_policies.rs")).unwrap()),
        [(2, 2, 2, 2), (2, 2, 2, 2)]
    );
    fs::write(
        &source,
        r#"{"version":1,"input":"Survey","name":"pair","any_positive":["rating","comment"]}"#,
    )
    .unwrap();
    verify::positive::generate_all(&definition, &[&source], root).unwrap();
    let numeric = fs::read_to_string(root.join("tracen_positive.rs")).unwrap();
    check_style(&numeric);
    assert_eq!(work(&numeric), [(2, 0, 0, 0)]);
}

#[test]
#[should_panic(expected = "unexpected work")]
fn work_guard_rejects_iteration() {
    work("mod x { fn inspect(){ loop {} } }");
}

#[test]
#[should_panic(expected = "unexpected work")]
fn work_guard_visits_generated_methods() {
    work("mod x { impl Fields { fn is_clear(&self) { for _ in 0..50000 {} } } }");
}
