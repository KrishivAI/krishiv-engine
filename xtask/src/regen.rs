// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask regen [--check]`: rebuilds (or checks) every committed file that a generator makes.
//!
//! One command for the pages and snapshots that used to need one command each, in the order in which
//! they read each other's output. Every generator runs even after a failure, so one `--check` names
//! everything that is stale. A conflict that is only in these files is settled by taking either side
//! and running `cargo xtask regen`.
//!
//! ```text
//! cargo xtask regen                    # rewrite everything
//! cargo xtask regen --check            # fail when a file differs from its generator's output
//! cargo xtask regen --list             # the generators and the files they write
//! cargo xtask regen --only NAME        # one generator (repeatable); --skip NAME leaves one out
//! cargo xtask regen --all-crates       # public-api.txt of every crate that has one, changed or not
//! ```
//!
//! `public-api` covers the crates changed since `--base` (default `origin/main`); the nightly job
//! covers all of them.
//!
//! Not covered, because each needs something this command must not assume: the protobuf code
//! (`tools/*-protogen`), the JavaScript pages and declarations (`npm` in `js/`), the function
//! compatibility page (`docs-compat`, a golden run) and the size, budget and gap baselines, which
//! record a decision and not the state of the code.
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::path::Path;
use std::process::Command;

use crate::docs::{self, Doc};
use crate::docs_ext::RUSTDOC_NIGHTLY;

const USAGE: &str = "usage: cargo xtask regen [--check] [--list] [--only NAME]... [--skip NAME]... [--base REF] [--all-crates]";

/// The version of `cargo-public-api` that wrote the snapshots.
const PUBLIC_API_VERSION: &str = "0.52.0";

/// What a generator needs to know about the call.
struct Ctx<'a> {
    root: &'a Path,
    check: bool,
    base: &'a str,
    all_crates: bool,
}

struct Generator {
    name: &'static str,
    writes: &'static str,
    run: fn(&Ctx<'_>) -> Result<(), String>,
}

/// Every generator, a reader of generated files after the generators of those files.
const GENERATORS: &[Generator] = &[
    Generator {
        name: "config",
        writes: "docs/reference/config/index.md",
        run: |c| doc_page(c, Doc::Config, "docs/reference/config/index.md"),
    },
    Generator {
        name: "metrics",
        writes: "docs/reference/metrics-v1.md",
        run: |c| doc_page(c, Doc::Metrics, "docs/reference/metrics-v1.md"),
    },
    Generator {
        name: "errors",
        writes: "docs/reference/errors/",
        run: |c| crate::docs_errors::run(c.root, c.check),
    },
    Generator {
        name: "mv-reasons",
        writes: "the materialized view refresh reasons",
        run: |c| crate::docs_mv_reasons::run(c.root, c.check),
    },
    Generator {
        name: "analyze",
        writes: crate::docs_analyze::OUT,
        run: |c| crate::docs_analyze::run(c.root, c.check, c.base),
    },
    Generator {
        name: "io",
        writes: "docs/io/ (option tables)",
        run: |c| crate::docs_io::run(c.root, c.check),
    },
    Generator {
        name: "admin-api",
        writes: "crates/krishiv-server/admin-v1/",
        // Whether a change is additive is the gate's question (`admin-api --base`), not this one's.
        run: |c| crate::admin_api::run(c.root, if c.check { &[] } else { &["--write"] }),
    },
    Generator {
        name: "connect",
        writes: "docs/reference/connect/coverage.md, tests/connect/coverage.json",
        run: |c| crate::connect_coverage::run(c.root, c.check),
    },
    Generator {
        name: "package-pages",
        writes: "the \"What's new\" part of the package READMEs",
        run: |c| crate::package_pages::run(c.root, c.check),
    },
    Generator {
        name: "packaging",
        writes: "docs/reference/packaging.md, tests/packaging/matrix.json",
        run: |c| crate::packaging::run(c.root, c.check),
    },
    // Reruns every example. Before `sql`, which prints the captured results.
    Generator {
        name: "examples",
        writes: "the output blocks of the documented examples",
        run: |c| crate::docs_examples::run(c.root, c.check),
    },
    Generator {
        name: "sql",
        writes: "docs/reference/sql/functions/",
        run: |c| crate::docs_sql::run(c.root, c.check),
    },
    // Reads the SQL pages.
    Generator {
        name: "compat-matrix",
        writes: "crates/krishiv-cli/src/check_compat/functions.json",
        run: |c| script(c, "gen_compat_matrix.py", &[]),
    },
    // Reads the compatibility matrix.
    Generator {
        name: "migration-guide",
        writes: "docs/guides/pyspark-migration.md",
        run: |c| script(c, "gen_migration_guide.py", &[]),
    },
    Generator {
        name: "python",
        writes: "docs/reference/python/",
        run: |c| crate::docs_ext::run_python(c.root, c.check),
    },
    Generator {
        name: "python-api",
        writes: "python/public-api.txt",
        run: |c| script(c, "python_public_api.py", &["--write"]),
    },
    Generator {
        name: "public-api",
        writes: "crates/*/public-api.txt",
        run: public_api,
    },
    // Reads the SQL pages, the session crate's public-api.txt and the Connect coverage.
    Generator {
        name: "parity",
        writes: "tests/parity/capabilities.json",
        run: |c| script(c, "gen_parity_matrix.py", &["--write-capabilities"]),
    },
    Generator {
        name: "rust",
        writes: "docs/reference/rust/",
        run: |c| crate::docs_ext::run_rust(c.root, c.check),
    },
];

#[derive(Debug, PartialEq, Eq)]
struct Args<'a> {
    check: bool,
    list: bool,
    all_crates: bool,
    base: &'a str,
    only: Vec<&'a str>,
    skip: Vec<&'a str>,
}

fn parse<'a>(flags: &[&'a str]) -> Result<Args<'a>, String> {
    let mut args = Args {
        check: false,
        list: false,
        all_crates: false,
        base: "origin/main",
        only: Vec::new(),
        skip: Vec::new(),
    };
    let mut it = flags.iter().copied();
    while let Some(flag) = it.next() {
        match flag {
            "--check" => args.check = true,
            "--list" => args.list = true,
            "--all-crates" => args.all_crates = true,
            "--base" => args.base = it.next().ok_or(USAGE)?,
            "--only" => args.only.push(known(it.next())?),
            "--skip" => args.skip.push(known(it.next())?),
            _ => return Err(USAGE.to_owned()),
        }
    }
    Ok(args)
}

/// A misspelt name must not turn a check into one that checks nothing.
fn known(name: Option<&str>) -> Result<&str, String> {
    let name = name.ok_or(USAGE)?;
    if GENERATORS.iter().any(|g| g.name == name) {
        return Ok(name);
    }
    let names: Vec<&str> = GENERATORS.iter().map(|g| g.name).collect();
    Err(format!(
        "no generator `{name}`; there are: {}",
        names.join(", ")
    ))
}

fn selected<'g>(all: &'g [Generator], args: &Args<'_>) -> Vec<&'g Generator> {
    all.iter()
        .filter(|g| args.only.is_empty() || args.only.contains(&g.name))
        .filter(|g| !args.skip.contains(&g.name))
        .collect()
}

/// Runs the command with its arguments (those after `regen`).
///
/// # Errors
/// On an unknown argument, and with every generator that failed or, with `--check`, is stale.
pub fn run(root: &Path, flags: &[&str]) -> Result<(), String> {
    let args = parse(flags)?;
    let generators = selected(GENERATORS, &args);
    if generators.is_empty() {
        return Err("`--only` and `--skip` leave no generator to run".to_owned());
    }
    if args.list {
        for g in generators {
            println!("{:<16} {}", g.name, g.writes);
        }
        return Ok(());
    }
    let ctx = Ctx {
        root,
        check: args.check,
        base: args.base,
        all_crates: args.all_crates,
    };
    run_all(&generators, &ctx)
}

fn run_all(generators: &[&Generator], ctx: &Ctx<'_>) -> Result<(), String> {
    let mut failed: Vec<(&str, String)> = Vec::new();
    for g in generators {
        println!("regen: {}", g.name);
        if let Err(e) = (g.run)(ctx) {
            failed.push((g.name, e));
        }
    }
    if failed.is_empty() {
        return Ok(());
    }
    let mut message = format!(
        "{} of {} generators failed{}:",
        failed.len(),
        generators.len(),
        if ctx.check { " or are stale" } else { "" }
    );
    for (name, e) in &failed {
        message.push_str(&format!("\n\n[{name}] {}", e.trim_end()));
    }
    if ctx.check {
        let only: Vec<String> = failed.iter().map(|(n, _)| format!("--only {n}")).collect();
        message.push_str(&format!(
            "\n\nTo rewrite them: cargo xtask regen {}",
            only.join(" ")
        ));
    }
    Err(message)
}

fn doc_page(ctx: &Ctx<'_>, doc: Doc, rel: &str) -> Result<(), String> {
    let text = doc.markdown();
    if ctx.check {
        return compare(ctx.root, rel, &text);
    }
    docs::emit(&text, Some(&ctx.root.join(rel)), &mut std::io::stdout())
}

/// Runs a generator script; they all take `--check`, and `write` is what makes them write.
fn script(ctx: &Ctx<'_>, name: &str, write: &[&str]) -> Result<(), String> {
    let status = Command::new("python3")
        .current_dir(ctx.root)
        .arg("-I")
        .arg(format!("tests/scripts/{name}"))
        .args(if ctx.check { &["--check"] } else { write })
        .status()
        .map_err(|e| format!("cannot run python3: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("tests/scripts/{name} failed: {status}"))
    }
}

/// Fails with the first line that differs from the committed file.
fn compare(root: &Path, rel: &str, want: &str) -> Result<(), String> {
    let have = std::fs::read_to_string(root.join(rel)).map_err(|e| format!("{rel}: {e}"))?;
    if have == want {
        return Ok(());
    }
    let (old, new): (Vec<&str>, Vec<&str>) = (have.lines().collect(), want.lines().collect());
    let at = old.iter().zip(&new).take_while(|(a, b)| a == b).count();
    let line = |lines: &[&str]| (*lines.get(at).unwrap_or(&"<end of file>")).to_owned();
    Err(format!(
        "{rel} is stale, first at line {}:\n  - {}\n  + {}",
        at + 1,
        line(&old),
        line(&new)
    ))
}

/// The crates with a `public-api.txt`, by package name.
fn snapshot_crates(root: &Path) -> Result<Vec<String>, String> {
    let dir = root.join("crates");
    let entries = std::fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("{}: {e}", dir.display()))?;
        if entry.path().join("public-api.txt").is_file() {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    names.sort();
    Ok(names)
}

/// The crates of `crates` with a changed source, manifest or snapshot. A re-export is listed by path
/// only, so a change in a dependency does not reach a crate's snapshot.
fn changed_crates(crates: Vec<String>, paths: &[String]) -> Vec<String> {
    crates
        .into_iter()
        .filter(|c| {
            paths.iter().any(|p| {
                p.strip_prefix("crates/")
                    .and_then(|p| p.strip_prefix(c.as_str()))
                    .is_some_and(|p| {
                        p.starts_with("/src/") || p == "/Cargo.toml" || p == "/public-api.txt"
                    })
            })
        })
        .collect()
}

fn public_api(ctx: &Ctx<'_>) -> Result<(), String> {
    let mut crates = snapshot_crates(ctx.root)?;
    if !ctx.all_crates {
        let paths = crate::precheck::changed_paths(ctx.root, ctx.base)?;
        crates = changed_crates(crates, &paths);
        if crates.is_empty() {
            println!(
                "  no crate with a public-api.txt changed since {}",
                ctx.base
            );
            return Ok(());
        }
    }
    let mut failed = Vec::new();
    for name in &crates {
        let rel = format!("crates/{name}/public-api.txt");
        let result = public_api_of(ctx.root, name).and_then(|text| {
            if ctx.check {
                compare(ctx.root, &rel, &text)
            } else {
                std::fs::write(ctx.root.join(&rel), text).map_err(|e| format!("{rel}: {e}"))
            }
        });
        failed.extend(result.err());
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(failed.join("\n"))
    }
}

/// The snapshot of `krishiv-jose` is taken with every feature, so that `verify_signature`
/// (feature `verify`) is in it (ADR 0050 §5), and that of `krishiv-format-vortex` with `vortex`,
/// the feature that compiles its provider; the others use default features.
fn feature_args(name: &str) -> &'static [&'static str] {
    match name {
        "krishiv-jose" => &["--all-features"],
        "krishiv-format-vortex" => &["--features", "vortex"],
        _ => &[],
    }
}

/// Refuses a public API of `krishiv-format-vortex` that names a `vortex_*` item: the Vortex crates
/// stay private to it (V1 design note D13).
fn refuse_vortex_leak(name: &str, api: &str) -> Result<(), String> {
    if name != "krishiv-format-vortex" {
        return Ok(());
    }
    let leaks: Vec<&str> = api
        .lines()
        .filter(|line| line.contains("vortex_"))
        .collect();
    if leaks.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{name}: a vortex_* item is in the public API (D13):\n{}",
            leaks.join("\n")
        ))
    }
}

fn public_api_of(root: &Path, name: &str) -> Result<String, String> {
    let out = Command::new("cargo")
        .current_dir(root)
        .arg(format!("+{RUSTDOC_NIGHTLY}"))
        .args(["public-api", "-ss", "-p", name])
        .args(feature_args(name))
        .stderr(std::process::Stdio::inherit())
        .output()
        .map_err(|e| format!("cannot run cargo: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "cargo public-api failed on {name}: {}; it needs `rustup toolchain install {RUSTDOC_NIGHTLY} \
             --profile minimal` and `cargo install cargo-public-api --version {PUBLIC_API_VERSION} --locked`",
            out.status
        ));
    }
    let api =
        String::from_utf8(out.stdout).map_err(|e| format!("cargo public-api on {name}: {e}"))?;
    refuse_vortex_leak(name, &api)?;
    Ok(api)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn position(name: &str) -> usize {
        GENERATORS.iter().position(|g| g.name == name).unwrap()
    }

    #[test]
    fn only_the_jose_snapshot_takes_every_feature() {
        assert_eq!(feature_args("krishiv-jose"), ["--all-features"]);
        assert!(feature_args("krishiv").is_empty());
    }

    #[test]
    fn the_vortex_snapshot_takes_its_feature_and_names_no_vortex_item() {
        assert_eq!(
            feature_args("krishiv-format-vortex"),
            ["--features", "vortex"]
        );
        let leak = "pub fn f() -> vortex_array::ArrayRef";
        assert!(refuse_vortex_leak("krishiv-format-vortex", leak).is_err());
        assert!(refuse_vortex_leak("krishiv-format-vortex", "pub struct VortexSink").is_ok());
        assert!(refuse_vortex_leak("krishiv-jose", leak).is_ok());
    }

    #[test]
    fn readers_of_generated_files_run_after_their_generators() {
        for (first, then) in [
            ("sql", "compat-matrix"),
            ("compat-matrix", "migration-guide"),
            ("sql", "parity"),
            ("public-api", "parity"),
            ("connect", "parity"),
        ] {
            assert!(position(first) < position(then), "{first} before {then}");
        }
    }

    #[test]
    fn names_are_unique() {
        let mut names: Vec<&str> = GENERATORS.iter().map(|g| g.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), GENERATORS.len());
    }

    #[test]
    fn flags_select_generators_and_a_misspelt_name_is_refused() {
        let args = parse(&["--check", "--base", "abc", "--skip", "rust"]).unwrap();
        assert!(args.check && !args.all_crates);
        assert_eq!(args.base, "abc");
        let names: Vec<&str> = selected(GENERATORS, &args).iter().map(|g| g.name).collect();
        assert_eq!(names.len(), GENERATORS.len() - 1);
        assert!(!names.contains(&"rust"));

        let args = parse(&["--only", "sql", "--only", "config"]).unwrap();
        let names: Vec<&str> = selected(GENERATORS, &args).iter().map(|g| g.name).collect();
        assert_eq!(names, ["config", "sql"]);

        assert!(parse(&["--only", "sqll"]).unwrap_err().contains("sqll"));
        assert!(parse(&["--skip"]).is_err());
        assert!(parse(&["--bogus"]).is_err());
        let none = run(Path::new("."), &["--only", "sql", "--skip", "sql"]);
        assert!(none.is_err());
    }

    #[test]
    fn every_failure_is_reported_not_only_the_first() {
        let bad = |name| Generator {
            name,
            writes: "",
            run: |_| Err("stale page".to_owned()),
        };
        let good = Generator {
            name: "good",
            writes: "",
            run: |_| Ok(()),
        };
        let (a, b) = (bad("a"), bad("b"));
        let mut ctx = Ctx {
            root: Path::new("."),
            check: true,
            base: "main",
            all_crates: false,
        };
        let e = run_all(&[&a, &good, &b], &ctx).unwrap_err();
        assert!(
            e.starts_with("2 of 3 generators failed or are stale:"),
            "{e}"
        );
        assert!(e.contains("[a] stale page") && e.contains("[b] stale page"));
        assert!(e.ends_with("cargo xtask regen --only a --only b"), "{e}");
        ctx.check = false;
        assert!(run_all(&[&good], &ctx).is_ok());
    }

    #[test]
    fn a_stale_file_names_its_first_different_line() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("p.md"), "one\ntwo\n").unwrap();
        assert!(compare(dir.path(), "p.md", "one\ntwo\n").is_ok());
        let e = compare(dir.path(), "p.md", "one\n2\n").unwrap_err();
        assert!(e.contains("line 2") && e.contains("- two") && e.contains("+ 2"));
        let e = compare(dir.path(), "p.md", "one\n").unwrap_err();
        assert!(e.contains("+ <end of file>"), "{e}");
        assert!(compare(dir.path(), "missing.md", "").is_err());
    }

    #[test]
    fn only_changed_crates_with_a_snapshot_are_built() {
        let crates = || vec!["krishiv".to_owned(), "krishiv-session".to_owned()];
        let changed = |paths: &[&str]| {
            let paths: Vec<String> = paths.iter().map(|p| (*p).to_owned()).collect();
            changed_crates(crates(), &paths)
        };
        // `krishiv` is a prefix of every other crate's name.
        assert_eq!(
            changed(&["crates/krishiv-session/src/lib.rs"]),
            ["krishiv-session"]
        );
        assert_eq!(changed(&["crates/krishiv/Cargo.toml"]), ["krishiv"]);
        assert_eq!(changed(&["crates/krishiv/public-api.txt"]), ["krishiv"]);
        assert!(changed(&["crates/krishiv/tests/a.rs", "docs/a.md"]).is_empty());
    }
}
