// SPDX-License-Identifier: Apache-2.0
//! What the pre-push hook builds and tests for a push (`cargo xtask hook-scope`): the crates the
//! push changes and the crates that depend on them. Documentation, scripts and workflows run no
//! Rust tests, and a lock file or `deny.toml` change alone is built and checked, not tested.
//! CI runs more (its own scope is [`crate::coverage::test_scope`]).
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::collections::BTreeSet;
use std::path::Path;

use crate::precheck::{Pkg, dependents_closure};

/// What the hook runs for a push.
#[derive(Debug, PartialEq, Eq)]
pub enum HookScope {
    /// No Rust input changed.
    None,
    /// Only `Cargo.lock` or `deny.toml`: build the workspace and run `cargo deny check`.
    Lock,
    /// A change that can affect every crate.
    Workspace,
    /// Test these packages: the changed ones and their dependents.
    Packages(Vec<String>),
}

/// Whether a change to `path` can change what every crate compiles to.
fn affects_every_crate(path: &str) -> bool {
    matches!(
        path,
        "Cargo.toml" | "rust-toolchain.toml" | "rust-toolchain"
    ) || path.starts_with(".cargo/")
        || path.starts_with("proto/")
}

/// Decides the scope from the changed `paths` and the workspace `pkgs`.
#[must_use]
pub fn hook_scope(paths: &[String], pkgs: &[Pkg]) -> HookScope {
    let mut touched = BTreeSet::new();
    let mut lock = false;
    for path in paths.iter().map(String::as_str) {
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
        HookScope::Packages(dependents_closure(&touched, pkgs))
    } else if lock {
        HookScope::Lock
    } else {
        HookScope::None
    }
}

/// The one line the hook reads: `none`, `lock`, `workspace` or `packages -p a -p b`.
#[must_use]
pub fn render(scope: &HookScope) -> String {
    match scope {
        HookScope::None => "none".to_owned(),
        HookScope::Lock => "lock".to_owned(),
        HookScope::Workspace => "workspace".to_owned(),
        HookScope::Packages(names) => names
            .iter()
            .fold("packages".to_owned(), |line, name| line + " -p " + name),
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
    println!("{}", render(&hook_scope(&args.changed_paths()?, &pkgs)));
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
    fn a_crate_change_tests_it_and_its_dependents() {
        assert_eq!(line(&["crates/top/src/lib.rs"]), "packages -p top");
        assert_eq!(
            line(&["crates/mid/Cargo.toml", "xtask/src/main.rs"]),
            "packages -p mid -p top -p xtask"
        );
        assert_eq!(
            line(&["crates/low/src/lib.rs", "Cargo.lock", "deny.toml"]),
            "packages -p low -p mid -p top"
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
}
