// SPDX-License-Identifier: Apache-2.0
//! What the pre-push hook checks and tests for a push (`cargo xtask hook-scope`): the crates the
//! push changes, without their dependents (those run in CI and the merge queue; pr-flow "Merge
//! speed" 4). The hook never builds the whole workspace: CI is that run. A change of the root
//! `Cargo.toml`, `Cargo.lock` or `deny.toml` runs `cargo deny check`; documentation, scripts,
//! workflows, the toolchain, `.cargo/` and `proto/` select nothing by themselves. CI runs more
//! (its own scope is [`crate::coverage::test_scope`]).
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::collections::BTreeSet;
use std::path::Path;

use crate::precheck::Pkg;

/// What the hook runs for a push.
#[derive(Debug, PartialEq, Eq)]
pub enum HookScope {
    /// No Rust input changed.
    None,
    /// Only the root `Cargo.toml`, `Cargo.lock` or `deny.toml`: run `cargo deny check`.
    Lock,
    /// Check and test these packages: the changed ones only. `lock` is set when a file of
    /// [`HookScope::Lock`] changed too, so the lock checks run as well.
    Packages {
        /// The changed packages, sorted.
        names: Vec<String>,
        /// Whether the lock checks run too.
        lock: bool,
    },
}

/// Decides the scope from the changed `paths` and the workspace `pkgs`.
#[must_use]
pub fn hook_scope(paths: &[String], pkgs: &[Pkg]) -> HookScope {
    let mut touched = BTreeSet::new();
    let mut lock = false;
    for path in paths.iter().map(String::as_str) {
        if matches!(path, "Cargo.toml" | "Cargo.lock" | "deny.toml") {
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

/// The one line the hook reads: `none`, `lock`, `packages -p a -p b`, or
/// `lock packages -p a` when the lock checks run too.
#[must_use]
pub fn render(scope: &HookScope) -> String {
    match scope {
        HookScope::None => "none".to_owned(),
        HookScope::Lock => "lock".to_owned(),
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
    println!("{}", render(&hook_scope(&paths, &pkgs)));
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
        let pkgs = [
            pkg("low", &[]),
            pkg("mid", &["low"]),
            pkg("top", &["mid"]),
            pkg("xtask", &[]),
        ];
        let paths: Vec<String> = paths.iter().map(|p| (*p).to_owned()).collect();
        render(&hook_scope(&paths, &pkgs))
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
    fn a_manifest_lock_or_deny_change_alone_is_checked_not_built() {
        assert_eq!(line(&["Cargo.lock", "docs/a.md"]), "lock");
        assert_eq!(line(&["Cargo.toml", "Cargo.lock"]), "lock");
        assert_eq!(line(&["deny.toml"]), "lock");
    }

    #[test]
    fn a_change_that_affects_every_crate_still_selects_only_the_touched_ones() {
        for path in [
            "rust-toolchain.toml",
            ".cargo/config.toml",
            "proto/plan.proto",
        ] {
            assert_eq!(line(&[path]), "none", "{path}");
            assert_eq!(
                line(&["crates/top/src/lib.rs", path]),
                "packages -p top",
                "{path}"
            );
        }
        assert_eq!(
            line(&["crates/top/src/lib.rs", "Cargo.toml"]),
            "lock packages -p top"
        );
    }
}
