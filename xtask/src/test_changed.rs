// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask test-changed`: runs the tests a pull request's CI would select, on this checkout.
//! The packages are the changed crates and every crate that depends on them
//! ([`crate::coverage::test_scope`], the same rule as `ci.yml`); the changes are the commits since
//! the merge base with `--base`, plus uncommitted and untracked files. CI does not call this.
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::path::Path;
use std::process::Command;

use crate::coverage::CoverageScope;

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
}
