// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask pgo train [--sf N]` and `cargo xtask pgo use`: the checked-in
//! PGO profile of the x86-64 release builds.
//!
//! `train` builds an instrumented `krishiv-bench-runner` (dist profile,
//! `x86_64-unknown-linux-gnu`, `-C target-cpu=x86-64-v3`), runs every TPC-H,
//! TPC-DS and ClickBench query once under each kernel target (`baseline`,
//! `x86_64v3` and the host's native one) through `krishiv-bench pgo-train`,
//! refuses unless every run reports `failed=0`, merges the raw profiles with
//! `llvm-profdata` and writes them zstd-compressed to [`PROFILE`]. `use`
//! decompresses that file under `target/pgo/` and prints the `RUSTFLAGS` of a
//! profiled build ([`use_rustflags`]). `runner` builds the profiled dist
//! `krishiv-bench-runner` the bench harness measures (`target/dist/`).
//!
//! A profile older than the source is not an error: rustc warns about the
//! functions whose hashes changed and builds them without profile data, which
//! costs speed, never correctness. Regenerate it before each release
//! (`RELEASING.md`). Functions the profile has no counts for (code no training
//! query reaches, or changed since) are built for speed as without a profile,
//! not for size: [`USE_LLVM_ARGS`].
//!
//! Argument parsing, the flags, the environment of each training run and the
//! check of its summary line are pure and unit-tested; [`run`] does the I/O.
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::path::{Path, PathBuf};
use std::process::Command;

/// The checked-in compressed profile, relative to the workspace root.
pub const PROFILE: &str = "pgo/krishiv-x86_64.profdata.zst";
/// The target the profile is trained for.
pub const TARGET: &str = "x86_64-unknown-linux-gnu";
/// The codegen flags of the training build: the x86-64-v3 level of the profiled
/// release builds (binaries.yml, wheels.yml), plus branch alignment for stable
/// measurements (a backend flag; it does not change the IR the profile is keyed by).
pub const BASE_RUSTFLAGS: &str =
    "-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries";
/// The kernel targets trained; `None` leaves `KRISHIV_KERNEL_TARGET` unset (native).
pub const KERNEL_TARGETS: [Option<&str>; 3] = [Some("baseline"), Some("x86_64v3"), None];
/// The suites trained. ClickBench brings the smallint columns, `length`,
/// regular expressions and `LIKE` over long text that TPC-H and TPC-DS lack.
pub const SUITES: [&str; 3] = ["tpch", "tpcds", "clickbench"];
/// The flag of every profiled build: LLVM's profile-guided size optimisation
/// off. With it on (the default under `-Cprofile-use`), a function without
/// counts is treated as cold and built for size; ClickBench on a TPC-only
/// profile then ran up to 2.7x the instructions of the unprofiled build
/// (q07), and 0.958 of them with it off (perf-f1, 2026-11-29).
pub const USE_LLVM_ARGS: &str = "-C llvm-args=-pgso=false";

/// A parsed `cargo xtask pgo` command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgoCommand {
    /// Regenerate [`PROFILE`] at scale factor `sf`.
    Train {
        /// TPC scale factor of the training data.
        sf: u32,
    },
    /// Decompress [`PROFILE`] and print the `RUSTFLAGS` of a profiled build.
    Use,
    /// Build the profiled dist `krishiv-bench-runner` the bench harness runs.
    Runner,
}

/// Parses the arguments after `pgo`.
///
/// # Errors
/// An unknown subcommand or flag, or a scale factor that is not a positive integer.
pub fn parse_args(flags: &[&str]) -> Result<PgoCommand, String> {
    match flags {
        ["use"] => Ok(PgoCommand::Use),
        ["runner"] => Ok(PgoCommand::Runner),
        ["train"] => Ok(PgoCommand::Train { sf: 1 }),
        ["train", "--sf", n] => match n.parse::<u32>() {
            Ok(sf) if sf > 0 => Ok(PgoCommand::Train { sf }),
            _ => Err(format!("--sf takes a positive integer, not {n:?}")),
        },
        _ => Err("usage: cargo xtask pgo train [--sf N] | pgo use | pgo runner".to_owned()),
    }
}

/// `RUSTFLAGS` of the instrumented build writing raw profiles under `raw`.
#[must_use]
pub fn instrumented_rustflags(raw: &Path) -> String {
    format!("{BASE_RUSTFLAGS} -Cprofile-generate={}", raw.display())
}

/// `RUSTFLAGS` fragment of a build using the decompressed profile at `profdata`.
#[must_use]
pub fn use_rustflags(profdata: &Path) -> String {
    format!("-Cprofile-use={} {USE_LLVM_ARGS}", profdata.display())
}

/// `RUSTFLAGS` of the profiled bench runner ([`PgoCommand::Runner`]): the
/// training build's codegen flags plus the profile.
#[must_use]
pub fn runner_rustflags(profdata: &Path) -> String {
    format!("{BASE_RUSTFLAGS} {}", use_rustflags(profdata))
}

/// The directory a training run's raw profiles go to.
#[must_use]
pub fn run_dir(raw: &Path, suite: &str, kernel_target: Option<&str>) -> PathBuf {
    raw.join(format!("{suite}-{}", kernel_target.unwrap_or("native")))
}

/// Environment of one training run: `(name, Some(value))` sets, `None` removes.
#[must_use]
pub fn train_env(dir: &Path, kernel_target: Option<&str>) -> Vec<(&'static str, Option<String>)> {
    vec![
        (
            "LLVM_PROFILE_FILE",
            Some(dir.join("%p-%m.profraw").display().to_string()),
        ),
        ("KRISHIV_KERNEL_TARGET", kernel_target.map(str::to_owned)),
    ]
}

/// Checks the output of `krishiv-bench pgo-train`: its `TRAIN` line must say
/// `failed=0` and at least one query ran.
///
/// # Errors
/// No `TRAIN` line, a failed query, or no query run.
pub fn check_train_output(stdout: &str) -> Result<String, String> {
    let line = stdout
        .lines()
        .find(|l| l.starts_with("TRAIN "))
        .ok_or_else(|| format!("no TRAIN line in pgo-train output:\n{stdout}"))?;
    let field = |key: &str| {
        line.split_whitespace()
            .find_map(|w| w.strip_prefix(key))
            .and_then(|v| v.parse::<u64>().ok())
    };
    match (field("ok="), field("failed=")) {
        (Some(ok), Some(0)) if ok > 0 => Ok(line.to_owned()),
        _ => Err(format!(
            "training run did not pass every query (a partial profile is refused):\n{stdout}"
        )),
    }
}

/// The host triple from `rustc -vV` output.
#[must_use]
pub fn host_triple(rustc_vv: &str) -> Option<&str> {
    rustc_vv.lines().find_map(|l| l.strip_prefix("host: "))
}

/// `llvm-profdata` of the `llvm-tools` component.
#[must_use]
pub fn llvm_profdata(sysroot: &Path, host: &str) -> PathBuf {
    sysroot
        .join("lib/rustlib")
        .join(host)
        .join("bin")
        .join(format!("llvm-profdata{}", std::env::consts::EXE_SUFFIX))
}

/// Runs `cargo xtask pgo`.
///
/// # Errors
/// Bad arguments, a missing tool, a failed build, training run or merge.
pub fn run(root: &Path, flags: &[&str]) -> Result<(), String> {
    match parse_args(flags)? {
        PgoCommand::Use => {
            let out = run_use(root)?;
            println!("{}", use_rustflags(&out));
            Ok(())
        }
        PgoCommand::Train { sf } => run_train(root, sf),
        PgoCommand::Runner => {
            let profdata = run_use(root)?;
            let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
            status(
                Command::new(cargo)
                    .args([
                        "build",
                        "--profile",
                        "dist",
                        "--locked",
                        "-p",
                        "krishiv-bench-runner",
                    ])
                    .env("RUSTFLAGS", runner_rustflags(&profdata))
                    .current_dir(root),
                "profiled build of krishiv-bench-runner",
            )
        }
    }
}

fn status(cmd: &mut Command, what: &str) -> Result<(), String> {
    let st = cmd
        .status()
        .map_err(|e| format!("cannot run {what}: {e}"))?;
    if st.success() {
        Ok(())
    } else {
        Err(format!("{what} failed ({st})"))
    }
}

fn capture(cmd: &mut Command, what: &str) -> Result<String, String> {
    let out = cmd
        .output()
        .map_err(|e| format!("cannot run {what}: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "{what} failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Decompresses [`PROFILE`] to `<root>/target/pgo/` (inside the workspace, so a
/// container that mounts the workspace sees the same path) and returns its path.
fn run_use(root: &Path) -> Result<PathBuf, String> {
    let src = root.join(PROFILE);
    let dir = root.join("target/pgo");
    std::fs::create_dir_all(&dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    let out = dir.join("krishiv-x86_64.profdata");
    status(
        Command::new("zstd")
            .args(["-q", "-d", "-f"])
            .arg(&src)
            .arg("-o")
            .arg(&out),
        "zstd -d (install zstd)",
    )?;
    std::path::absolute(&out).map_err(|e| format!("cannot resolve {}: {e}", out.display()))
}

fn run_train(root: &Path, sf: u32) -> Result<(), String> {
    let rustc_vv = capture(Command::new("rustc").arg("-vV"), "rustc -vV")?;
    let host = host_triple(&rustc_vv).ok_or("rustc -vV printed no host line")?;
    if host != TARGET {
        return Err(format!("pgo train runs on {TARGET} only (host is {host})"));
    }
    let sysroot = capture(Command::new("rustc").args(["--print", "sysroot"]), "rustc")?;
    let profdata = llvm_profdata(Path::new(sysroot.trim()), host);
    if !profdata.exists() {
        return Err(format!(
            "{} is missing: rustup component add llvm-tools",
            profdata.display()
        ));
    }
    let work = std::path::absolute(root.join("target/pgo-train"))
        .map_err(|e| format!("cannot resolve target/pgo-train: {e}"))?;
    let raw = work.join("raw");
    if raw.exists() {
        std::fs::remove_dir_all(&raw)
            .map_err(|e| format!("cannot clean {}: {e}", raw.display()))?;
    }
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    status(
        Command::new(cargo)
            .args([
                "build",
                "--profile",
                "dist",
                "--locked",
                "-p",
                "krishiv-bench-runner",
            ])
            .args(["--target", TARGET, "--target-dir"])
            .arg(work.join("build"))
            .env("RUSTFLAGS", instrumented_rustflags(&raw))
            .current_dir(root),
        "instrumented build of krishiv-bench-runner",
    )?;
    let runner = work
        .join("build")
        .join(TARGET)
        .join("dist/krishiv-bench-runner");
    let mut dirs = Vec::new();
    for kt in KERNEL_TARGETS {
        for suite in SUITES {
            let dir = run_dir(&raw, suite, kt);
            let mut cmd = Command::new("uv");
            cmd.args(["run", "-q", "krishiv-bench", "pgo-train"])
                .arg(&runner)
                .args([suite, "--sf", &sf.to_string()])
                .current_dir(root.join("bench"));
            for (k, v) in train_env(&dir, kt) {
                match v {
                    Some(v) => cmd.env(k, v),
                    None => cmd.env_remove(k),
                };
            }
            let line = check_train_output(&capture(&mut cmd, "krishiv-bench pgo-train")?)?;
            println!("{line}");
            dirs.push(dir);
        }
    }
    let merged = work.join("merged.profdata");
    status(
        Command::new(&profdata)
            .args(["merge", "-o"])
            .arg(&merged)
            .args(&dirs),
        "llvm-profdata merge",
    )?;
    status(
        Command::new("zstd")
            .args(["-q", "-19", "-f"])
            .arg(&merged)
            .arg("-o")
            .arg(root.join(PROFILE)),
        "zstd -19 (install zstd)",
    )?;
    println!("wrote {PROFILE}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn args_parse() {
        assert_eq!(parse_args(&["use"]), Ok(PgoCommand::Use));
        assert_eq!(parse_args(&["runner"]), Ok(PgoCommand::Runner));
        assert_eq!(parse_args(&["train"]), Ok(PgoCommand::Train { sf: 1 }));
        assert_eq!(
            parse_args(&["train", "--sf", "10"]),
            Ok(PgoCommand::Train { sf: 10 })
        );
        assert!(parse_args(&["train", "--sf", "0"]).is_err());
        assert!(parse_args(&["train", "--sf", "x"]).is_err());
        assert!(parse_args(&[]).is_err());
        assert!(parse_args(&["use", "extra"]).is_err());
    }

    #[test]
    fn flags_and_env() {
        let raw = Path::new("/w/raw");
        assert_eq!(
            instrumented_rustflags(raw),
            "-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries \
             -Cprofile-generate=/w/raw"
        );
        assert_eq!(
            use_rustflags(Path::new("/w/p.profdata")),
            "-Cprofile-use=/w/p.profdata -C llvm-args=-pgso=false"
        );
        assert_eq!(
            runner_rustflags(Path::new("/w/p.profdata")),
            "-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries \
             -Cprofile-use=/w/p.profdata -C llvm-args=-pgso=false"
        );
        let d = run_dir(raw, "tpcds", None);
        assert_eq!(d, Path::new("/w/raw/tpcds-native"));
        assert_eq!(
            train_env(&d, None),
            vec![
                (
                    "LLVM_PROFILE_FILE",
                    Some("/w/raw/tpcds-native/%p-%m.profraw".to_owned())
                ),
                ("KRISHIV_KERNEL_TARGET", None),
            ]
        );
        assert_eq!(
            train_env(&run_dir(raw, "tpch", Some("baseline")), Some("baseline"))[1],
            ("KRISHIV_KERNEL_TARGET", Some("baseline".to_owned()))
        );
    }

    #[test]
    fn train_output_must_pass_every_query() {
        let ok = "x\nTRAIN tpch sf1 target=baseline ok=22 failed=0\n";
        assert_eq!(
            check_train_output(ok).as_deref(),
            Ok("TRAIN tpch sf1 target=baseline ok=22 failed=0")
        );
        assert!(check_train_output("TRAIN tpch sf1 ok=21 failed=1\n  FAILED q9").is_err());
        assert!(check_train_output("TRAIN tpch sf1 ok=0 failed=0").is_err());
        assert!(check_train_output("nothing").is_err());
    }

    /// The release builds use the flags `pgo use` prints: binaries.yml runs it;
    /// wheels.yml and the Docker image spell them out (no Rust toolchain on the
    /// wheel host; no xtask in the image), each `-Cprofile-use=` with the flag.
    #[test]
    fn release_builds_use_the_profile_flags() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let read = |f: &str| std::fs::read_to_string(root.join(f)).unwrap_or_default();
        assert!(
            read(".github/workflows/binaries.yml").contains("PGO_FLAGS=$(cargo xtask pgo use)")
        );
        for (f, builds) in [
            (".github/workflows/wheels.yml", 2),
            ("docker/Dockerfile", 1),
        ] {
            let text = read(f);
            let lines: Vec<_> = text
                .lines()
                .filter(|l| l.contains("-Cprofile-use="))
                .collect();
            assert_eq!(lines.len(), builds, "{f}: profiled builds");
            for l in lines {
                assert!(
                    l.contains(USE_LLVM_ARGS),
                    "{f}: {l:?} lacks {USE_LLVM_ARGS}"
                );
            }
        }
    }

    #[test]
    fn tool_paths() {
        assert_eq!(
            host_triple("rustc 1.99.1\nhost: x86_64-unknown-linux-gnu\n"),
            Some(TARGET)
        );
        assert_eq!(host_triple("rustc"), None);
        let p = llvm_profdata(Path::new("/s"), TARGET);
        assert!(p.starts_with("/s/lib/rustlib/x86_64-unknown-linux-gnu/bin"));
    }
}
