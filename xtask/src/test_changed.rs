// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask test-changed`: runs the tests a pull request's CI would select, on this checkout.
//! The packages are the changed crates and every crate that depends on them
//! ([`crate::coverage::test_scope`]), or the workspace past [`MAX_PACKAGES`], as in `ci.yml`; the changes are the commits since
//! the merge base with `--base`, plus uncommitted and untracked files. CI does not call this.
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::path::Path;
use std::process::Command;

use crate::coverage::CoverageScope;

/// Past this many packages the whole workspace runs: the same limit as the `scope` step of `ci.yml`.
const MAX_PACKAGES: usize = 20;

/// Parsed `xtask test-changed` flags.
#[derive(Debug, PartialEq, Eq)]
struct Flags<'a> {
    base: &'a str,
    list: bool,
    /// Everything after `--`, passed to nextest unchanged.
    nextest: &'a [&'a str],
}

fn parse<'a>(flags: &'a [&'a str]) -> Result<Flags<'a>, String> {
    let mut parsed = Flags {
        base: "origin/main",
        list: false,
        nextest: &[],
    };
    let mut rest = flags;
    while let Some((flag, tail)) = rest.split_first() {
        rest = tail;
        match *flag {
            "--list" => parsed.list = true,
            "--base" => {
                let (value, tail) = rest.split_first().ok_or("--base needs a git ref")?;
                if value.is_empty() || value.starts_with('-') {
                    return Err(format!("bad --base value {value:?}"));
                }
                parsed.base = value;
                rest = tail;
            }
            "--" => {
                parsed.nextest = rest;
                break;
            }
            other => {
                return Err(format!(
                    "unknown flag {other:?}; nextest arguments go after `--`"
                ));
            }
        }
    }
    Ok(parsed)
}

/// The `cargo` arguments of the test run, or `None` when no Rust test input changed.
fn cargo_args(scope: &CoverageScope, nextest: &[&str]) -> Option<Vec<String>> {
    let mut args: Vec<String> = ["nextest", "run", "--locked", "--no-tests=pass"]
        .map(str::to_owned)
        .to_vec();
    match scope {
        CoverageScope::None => return None,
        CoverageScope::Workspace => args.push("--workspace".to_owned()),
        CoverageScope::Packages(names) if names.len() > MAX_PACKAGES => {
            args.push("--workspace".to_owned());
        }
        CoverageScope::Packages(names) => {
            for name in names {
                args.extend(["-p".to_owned(), name.clone()]);
            }
        }
    }
    args.extend(nextest.iter().map(|a| (*a).to_owned()));
    Some(args)
}

/// `xtask test-changed [--base REF] [--list] [-- NEXTEST_ARGS...]`. `--list` prints the command
/// without running it.
///
/// # Errors
/// Returns an error for bad flags, a git or cargo metadata failure, or a failed test run.
pub fn run(root: &Path, flags: &[&str]) -> Result<(), String> {
    let flags = parse(flags)?;
    let pkgs = crate::precheck::workspace_packages(root)?;
    let paths = crate::precheck::changed_paths(root, flags.base)?;
    let scope = crate::coverage::test_scope(&paths, &pkgs);
    let Some(args) = cargo_args(&scope, flags.nextest) else {
        println!(
            "test-changed: no Rust test input changed since {}",
            flags.base
        );
        return Ok(());
    };
    println!("cargo {}", args.join(" "));
    if flags.list {
        return Ok(());
    }
    let status = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .args(&args)
        .current_dir(root)
        .status()
        .map_err(|e| format!("failed to run cargo nextest: {e}"))?;
    status
        .success()
        .then_some(())
        .ok_or_else(|| "cargo nextest run failed".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_default_to_origin_main_and_pass_the_rest_to_nextest() {
        assert_eq!(
            parse(&[]),
            Ok(Flags {
                base: "origin/main",
                list: false,
                nextest: &[],
            })
        );
        assert_eq!(
            parse(&[
                "--list", "--base", "HEAD~1", "--", "--base", "-E", "test(a)"
            ]),
            Ok(Flags {
                base: "HEAD~1",
                list: true,
                nextest: &["--base", "-E", "test(a)"],
            })
        );
    }

    #[test]
    fn bad_flags_are_refused() {
        for flags in [
            &["--base"][..],
            &["--base", "--list"],
            &["--base", ""],
            &["-E", "test(a)"],
        ] {
            assert!(parse(flags).is_err(), "{flags:?}");
        }
    }

    #[test]
    fn the_scope_becomes_the_nextest_package_selection() {
        assert_eq!(cargo_args(&CoverageScope::None, &["--no-run"]), None);
        assert_eq!(
            cargo_args(&CoverageScope::Workspace, &[]).map(|a| a.join(" ")),
            Some("nextest run --locked --no-tests=pass --workspace".to_owned())
        );
        let packages = CoverageScope::Packages(vec!["low".to_owned(), "mid".to_owned()]);
        assert_eq!(
            cargo_args(&packages, &["--no-run"]).map(|a| a.join(" ")),
            Some("nextest run --locked --no-tests=pass -p low -p mid --no-run".to_owned())
        );
    }

    #[test]
    fn more_packages_than_the_ci_limit_run_the_workspace() {
        let command = |n: usize| {
            let names = (0..n).map(|i| format!("c{i}")).collect();
            cargo_args(&CoverageScope::Packages(names), &[]).unwrap()
        };
        assert!(!command(MAX_PACKAGES).contains(&"--workspace".to_owned()));
        let over = command(MAX_PACKAGES + 1);
        assert!(over.contains(&"--workspace".to_owned()));
        assert!(!over.contains(&"-p".to_owned()));
    }

    fn git(dir: &Path, args: &[&str]) {
        let status = Command::new("git")
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .current_dir(dir)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@example.com")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@example.com")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }

    #[test]
    fn changes_are_commits_since_the_base_and_the_working_tree() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        let write = |name: &str, text: &str| std::fs::write(d.join(name), text).unwrap();
        git(d, &["init", "-q", "-b", "main"]);
        for name in ["same", "old", "deleted", "edited", "staged"] {
            write(name, &format!("{name}\n"));
        }
        write(".gitignore", "ignored\n");
        git(d, &["add", "."]);
        git(d, &["commit", "-q", "-m", "base"]);
        git(d, &["checkout", "-q", "-b", "work"]);
        // A rename lists both paths, and a non-ASCII path is not quoted.
        git(d, &["mv", "old", "néw"]);
        git(d, &["commit", "-q", "-m", "rename"]);
        std::fs::remove_file(d.join("deleted")).unwrap();
        write("edited", "changed\n");
        write("staged", "changed\n");
        git(d, &["add", "staged"]);
        write("untracked ü", "");
        write("ignored", "");
        assert_eq!(
            crate::precheck::changed_paths(d, "main").unwrap(),
            ["deleted", "edited", "néw", "old", "staged", "untracked ü"]
        );
        assert!(crate::precheck::changed_paths(d, "nope").is_err());
    }
}
