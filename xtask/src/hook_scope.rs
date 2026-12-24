// SPDX-License-Identifier: Apache-2.0
//! What the pre-push hook checks and tests for a push (`cargo xtask hook-scope`): the crates the
//! push changes, without their dependents (those run in CI and the merge queue; pr-flow "Merge
//! speed" 4). Documentation, scripts and workflows run no Rust tests, and a lock file or
//! `deny.toml` change is built and checked with `cargo deny`; so is a root `Cargo.toml` change
//! that only touches `[workspace.dependencies]`. CI runs more (its own scope is
//! [`crate::coverage::test_scope`]).
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::collections::BTreeSet;
use std::path::Path;

use crate::precheck::Pkg;

/// What the hook runs for a push.
#[derive(Debug, PartialEq, Eq)]
pub enum HookScope {
    /// No Rust input changed.
    None,
    /// Only `Cargo.lock`, `deny.toml` or `[workspace.dependencies]`: build the workspace and run
    /// `cargo deny check`.
    Lock,
    /// A change that can affect every crate.
    Workspace,
    /// Check and test these packages: the changed ones only. `lock` is set when a file of
    /// [`HookScope::Lock`] changed too, so the lock checks run as well.
    Packages {
        /// The changed packages, sorted.
        names: Vec<String>,
        /// Whether the lock checks run too.
        lock: bool,
    },
}

/// Whether a change to `path` can change what every crate compiles to.
fn affects_every_crate(path: &str) -> bool {
    matches!(
        path,
        "Cargo.toml" | "rust-toolchain.toml" | "rust-toolchain"
    ) || path.starts_with(".cargo/")
        || path.starts_with("proto/")
}

/// Whether two versions of the root `Cargo.toml` differ in `[workspace.dependencies]` only (or not
/// at all). A manifest that does not parse counts as a different one.
#[must_use]
pub fn only_workspace_dependencies_differ(before: &str, after: &str) -> bool {
    let without_dependencies = |text: &str| {
        let mut manifest: toml::Table = text.parse().ok()?;
        if let Some(workspace) = manifest.get_mut("workspace") {
            workspace.as_table_mut()?.remove("dependencies");
        }
        Some(manifest)
    };
    match (without_dependencies(before), without_dependencies(after)) {
        (Some(before), Some(after)) => before == after,
        _ => false,
    }
}

/// Decides the scope from the changed `paths` and the workspace `pkgs`. `manifest_like_lock`: the
/// root `Cargo.toml` changed in `[workspace.dependencies]` only, so it counts as a `Cargo.lock`
/// change.
#[must_use]
pub fn hook_scope(paths: &[String], pkgs: &[Pkg], manifest_like_lock: bool) -> HookScope {
    let mut touched = BTreeSet::new();
    let mut lock = false;
    for path in paths.iter().map(String::as_str) {
        if path == "Cargo.toml" && manifest_like_lock {
            lock = true;
            continue;
        }
        if affects_every_crate(path) {
            return HookScope::Workspace;
        }
        if matches!(path, "Cargo.lock" | "deny.toml") {
            lock = true;
            continue;
        }
        if Path::new(path).extension().is_some_and(|e| e == "md") {
            continue;
        }
        // The longest directory, so a nested package wins over its parent.
        let owner = pkgs
            .iter()
            .filter(|pkg| {
                !pkg.dir.is_empty()
                    && path
                        .strip_prefix(pkg.dir.as_str())
                        .is_some_and(|rest| rest.starts_with('/'))
            })
            .max_by_key(|pkg| pkg.dir.len());
        if let Some(pkg) = owner {
            touched.insert(pkg.name.as_str());
        }
    }
    if !touched.is_empty() {
        HookScope::Packages {
            names: touched.into_iter().map(str::to_owned).collect(),
            lock,
        }
    } else if lock {
        HookScope::Lock
    } else {
        HookScope::None
    }
}

/// The one line the hook reads: `none`, `lock`, `workspace`, `packages -p a -p b`, or
/// `lock packages -p a` when the lock checks run too.
#[must_use]
pub fn render(scope: &HookScope) -> String {
    match scope {
        HookScope::None => "none".to_owned(),
        HookScope::Lock => "lock".to_owned(),
        HookScope::Workspace => "workspace".to_owned(),
        HookScope::Packages { names, lock } => names.iter().fold(
            if *lock { "lock packages" } else { "packages" }.to_owned(),
            |line, name| line + " -p " + name,
        ),
    }
}

/// `xtask hook-scope --base REF [--head REF] [--repo DIR]`.
///
/// # Errors
/// Returns an error for bad flags, a git failure or a cargo metadata failure.
pub fn run(root: &Path, flags: &[&str]) -> Result<(), String> {
    let args = crate::policy::DiffArgs::parse(flags, root)?;
    // Cargo reports absolute manifest paths, so a relative `--repo` must be resolved first.
    let repo = args
        .repo()
        .canonicalize()
        .map_err(|e| format!("cannot resolve --repo {}: {e}", args.repo().display()))?;
    let pkgs = crate::precheck::workspace_packages(&repo)?;
    let paths = args.changed_paths()?;
    let manifest_like_lock = paths.iter().any(|p| p == "Cargo.toml") && {
        // A side that cannot be read (a new or deleted manifest) keeps the workspace scope.
        match (
            args.git_show_base("Cargo.toml"),
            args.git_show_head("Cargo.toml"),
        ) {
            (Ok(before), Ok(after)) => only_workspace_dependencies_differ(&before, &after),
            _ => false,
        }
    };
    println!("{}", render(&hook_scope(&paths, &pkgs, manifest_like_lock)));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pkg(name: &str, deps: &[&str]) -> Pkg {
        Pkg {
            name: name.to_owned(),
            dir: if name == "xtask" {
                name.to_owned()
            } else {
                format!("crates/{name}")
            },
            deps: deps.iter().map(|d| (*d).to_owned()).collect(),
        }
    }

    fn line(paths: &[&str]) -> String {
        line_with(paths, false)
    }

    fn line_with(paths: &[&str], manifest_like_lock: bool) -> String {
        let pkgs = [
            pkg("low", &[]),
            pkg("mid", &["low"]),
            pkg("top", &["mid"]),
            pkg("xtask", &[]),
        ];
        let paths: Vec<String> = paths.iter().map(|p| (*p).to_owned()).collect();
        render(&hook_scope(&paths, &pkgs, manifest_like_lock))
    }

    #[test]
    fn a_crate_change_tests_that_crate_only_not_its_dependents() {
        assert_eq!(line(&["crates/top/src/lib.rs"]), "packages -p top");
        assert_eq!(line(&["crates/low/src/lib.rs"]), "packages -p low");
        assert_eq!(
            line(&["crates/mid/Cargo.toml", "xtask/src/main.rs"]),
            "packages -p mid -p xtask"
        );
    }

    #[test]
    fn a_crate_change_with_a_lock_change_keeps_the_lock_checks() {
        assert_eq!(
            line(&["crates/low/src/lib.rs", "Cargo.lock"]),
            "lock packages -p low"
        );
        assert_eq!(
            line(&["deny.toml", "crates/top/src/lib.rs", "crates/low/src/a.rs"]),
            "lock packages -p low -p top"
        );
    }

    #[test]
    fn scripts_workflows_documents_and_shared_data_run_no_tests() {
        for path in [
            ".github/workflows/ci.yml",
            ".github/scripts/rc-version.sh",
            ".githooks/pre-push",
            "docs/guides/a.md",
            "crates/low/CLAUDE.md",
            "changelog.d/1.fixed.md",
            "python/krishiv/a.py",
            "tests/spark-golden/x.json",
            ".config/nextest.toml",
            "clippy.toml",
        ] {
            assert_eq!(line(&[path]), "none", "{path}");
        }
        assert_eq!(line(&[]), "none");
    }

    #[test]
    fn a_lock_or_deny_change_alone_is_built_not_tested() {
        assert_eq!(line(&["Cargo.lock", "docs/a.md"]), "lock");
        assert_eq!(line(&["deny.toml"]), "lock");
    }

    #[test]
    fn a_root_manifest_toolchain_cargo_config_or_proto_change_is_the_workspace() {
        for path in [
            "Cargo.toml",
            "rust-toolchain.toml",
            ".cargo/config.toml",
            "proto/plan.proto",
        ] {
            assert_eq!(
                line(&["crates/top/src/lib.rs", path]),
                "workspace",
                "{path}"
            );
        }
    }

    #[test]
    fn a_shared_dependency_change_is_a_lock_change() {
        assert_eq!(line_with(&["Cargo.toml", "Cargo.lock"], true), "lock");
        assert_eq!(
            line_with(&["Cargo.toml", "crates/top/src/lib.rs"], true),
            "lock packages -p top"
        );
        // The other files that affect every crate still do.
        assert_eq!(
            line_with(&["Cargo.toml", "rust-toolchain.toml"], true),
            "workspace"
        );
    }

    #[test]
    fn only_the_workspace_dependencies_table_is_ignored() {
        let base = "[workspace]\nmembers = [\"a\"]\n[workspace.dependencies]\nx = \"1\"\n\
                    [profile.dev]\ndebug = 0\n";
        let same = only_workspace_dependencies_differ;
        assert!(same(base, base));
        assert!(same(
            base,
            &base.replace("x = \"1\"", "x = \"2\"\ny = \"1\"")
        ));
        assert!(same(
            base,
            &base.replace("[workspace.dependencies]\nx = \"1\"\n", "")
        ));
        for (from, to) in [
            ("[\"a\"]", "[\"a\", \"b\"]"),
            ("debug = 0", "debug = 1"),
            (
                "[profile.dev]",
                "[patch.crates-io]\nx = \"3\"\n[profile.dev]",
            ),
            ("[profile.dev]", "[profile.dev"),
        ] {
            assert!(!same(base, &base.replace(from, to)), "{from} -> {to}");
        }
    }
}
