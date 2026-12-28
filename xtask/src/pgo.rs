// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask pgo train [--sf N]`, `pgo use`, `pgo runner` and
//! `pgo check-ids DIR`: the checked-in PGO profile of the x86-64 release builds.
//!
//! A profile applies only to a build whose crates have the training build's
//! crate ids: rustc keys each function by its mangled name, which carries the
//! crate's `-C metadata` hash, and cargo hashes the package version, the
//! enabled features, the profile and whether `--target` was given into it (not
//! `RUSTFLAGS`). A build that differs gets no profile data and no warning.
//! So every profiled build is the one cargo invocation [`profiled_build_args`]:
//! `-p krishiv-cli -p krishiv-bench-runner` with the CLI's release features
//! ([`CLI_FEATURES`]) and `--target` [`TARGET`]; built that way, the CLI's
//! crates get the same ids as when the CLI is built alone with those features
//! (the runner adds no feature to a crate the CLI uses).
//!
//! `train` builds that pair instrumented (dist profile, `-C target-cpu=x86-64-v3`),
//! runs every TPC-H, TPC-DS and ClickBench query once under each kernel target
//! (`baseline`, `x86_64v3` and the host's native one) through
//! `krishiv-bench pgo-train`, refuses unless every run reports `failed=0`,
//! merges the raw profiles with `llvm-profdata` and writes them
//! zstd-compressed to [`PROFILE`], with its provenance in [`PROVENANCE`],
//! including the crate ids of the build ([`crate_id`]). `use` decompresses that
//! file under `target/pgo/`, refuses unless its sha256 is the one [`PROVENANCE`]
//! records, and prints the `RUSTFLAGS` of a profiled build ([`use_rustflags`]).
//! `runner` builds the profiled dist `krishiv-bench-runner` the bench harness
//! measures and copies it to `target/dist/`. `check-ids` fails unless the
//! krishiv crates of a finished build (its `deps` directory) have the ids the
//! profile was trained with; every profiled build runs it.
//!
//! A profile older than the source is not an error: rustc warns about the
//! functions whose hashes changed and builds them without profile data, which
//! costs speed, never correctness. Regenerate it after the version bump of each
//! release (`RELEASING.md`): the version is part of every crate id. Functions
//! the profile has no counts for (code no training query reaches, or changed
//! since) are built for speed as without a profile, not for size:
//! [`USE_LLVM_ARGS`].
//!
//! Argument parsing, the flags, the environment of each training run, the
//! check of its summary line and the crate-id scan are pure and unit-tested;
//! [`run`] does the I/O, with every external command behind the `Exec` trait so
//! a test drives each subcommand end to end against a fake.
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::path::{Path, PathBuf};
use std::process::Command;

/// The checked-in compressed profile, relative to the workspace root.
pub const PROFILE: &str = "pgo/krishiv-x86_64.profdata.zst";
/// The provenance of [`PROFILE`], written by `train` beside it: the training
/// commit, toolchain, host CPU, command and the sha256 of the decompressed
/// profile, which `use` checks before it prints the flags.
pub const PROVENANCE: &str = "pgo/krishiv-x86_64.provenance.toml";
/// The target the profile is trained for.
pub const TARGET: &str = "x86_64-unknown-linux-gnu";
/// The codegen flags of the training build: the x86-64-v3 level of the profiled
/// release builds (binaries.yml, wheels.yml), plus branch alignment for stable
/// measurements (a backend flag; it does not change the IR the profile is keyed by).
pub const BASE_RUSTFLAGS: &str =
    "-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries";
/// The kernel targets trained; `None` leaves `KRISHIV_KERNEL_TARGET` unset (native).
pub const KERNEL_TARGETS: [Option<&str>; 3] = [Some("baseline"), Some("x86_64v3"), None];
/// The `krishiv-cli` features of every profiled build: those of the release
/// binaries (`RELEASE_FEATURES` in binaries.yml) and the image (docker/Dockerfile);
/// a test keeps the three equal.
pub const CLI_FEATURES: &str = "server,ui,connect,flight-sql,cloud,delta,iceberg,catalog-iceberg-rest,catalog-unity,catalog-hive,catalog-glue,mcp,telemetry-logs";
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgoCommand {
    /// Regenerate [`PROFILE`] at scale factor `sf`.
    Train {
        /// TPC scale factor of the training data.
        sf: u32,
    },
    /// Decompress [`PROFILE`] and print the `RUSTFLAGS` of a profiled build.
    Use,
    /// Build the profiled dist `krishiv-bench-runner` the bench harness runs;
    /// `keep_symbols` keeps symbols, line tables and frame pointers so
    /// `krishiv-bench ledger` can attribute perf samples.
    Runner {
        /// Build for `ledger`: no stripping, line-tables-only debug info, frame pointers.
        keep_symbols: bool,
    },
    /// Check the krishiv crate ids of the build whose `deps` directory is `dir`
    /// against those [`PROVENANCE`] records.
    CheckIds {
        /// The `deps` directory of a profiled build.
        dir: PathBuf,
    },
}

/// Parses the arguments after `pgo`.
///
/// # Errors
/// An unknown subcommand or flag, or a scale factor that is not a positive integer.
pub fn parse_args(flags: &[&str]) -> Result<PgoCommand, String> {
    match flags {
        ["use"] => Ok(PgoCommand::Use),
        ["runner"] => Ok(PgoCommand::Runner {
            keep_symbols: false,
        }),
        ["runner", "--keep-symbols"] => Ok(PgoCommand::Runner { keep_symbols: true }),
        ["check-ids", dir] => Ok(PgoCommand::CheckIds {
            dir: PathBuf::from(dir),
        }),
        ["train"] => Ok(PgoCommand::Train { sf: 1 }),
        ["train", "--sf", n] => match n.parse::<u32>() {
            Ok(sf) if sf > 0 => Ok(PgoCommand::Train { sf }),
            _ => Err(format!("--sf takes a positive integer, not {n:?}")),
        },
        _ => Err(
            "usage: cargo xtask pgo train [--sf N] | pgo use | pgo runner | pgo check-ids DIR"
                .to_owned(),
        ),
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

/// The arguments of every profiled cargo build (training, `runner`): the CLI
/// with [`CLI_FEATURES`] and the bench runner in one invocation, for [`TARGET`].
#[must_use]
pub fn profiled_build_args() -> Vec<String> {
    let features: Vec<String> = CLI_FEATURES
        .split(',')
        .map(|f| format!("krishiv-cli/{f}"))
        .collect();
    [
        "build",
        "--profile",
        "dist",
        "--locked",
        "--target",
        TARGET,
        "-p",
        "krishiv-cli",
        "-p",
        "krishiv-bench-runner",
        "--features",
        &features.join(","),
    ]
    .map(str::to_owned)
    .to_vec()
}

/// The `dist` output directory of a [`profiled_build_args`] build in `target_dir`.
#[must_use]
pub fn profiled_out_dir(target_dir: &Path) -> PathBuf {
    target_dir.join(TARGET).join("dist")
}

/// The id of crate `name` (`krishiv_kernels`) in the bytes of its rlib: the
/// most frequent `Cs<disambiguator>_<len><name>` of the v0-mangled symbols
/// (`CshS9SKiKa2YY_15krishiv_kernels`), whose disambiguator is the crate's
/// `-C metadata` hash. `None` when the rlib has no such symbol.
#[must_use]
pub fn crate_id(bytes: &[u8], name: &str) -> Option<String> {
    let tail = format!("_{}{name}", name.len());
    let tail = tail.as_bytes();
    let mut counts: std::collections::BTreeMap<&[u8], usize> = std::collections::BTreeMap::new();
    let mut i = 0;
    while let Some(off) = find(&bytes[i..], tail) {
        let at = i + off;
        // A disambiguator is base-62 u64: 1 to 11 characters after `Cs`.
        // The longest candidate wins, as a greedy match would.
        let id = (1..=11usize).rev().find_map(|k| {
            let start = at.checked_sub(k + 2)?;
            let dis = &bytes[start + 2..at];
            (&bytes[start..start + 2] == b"Cs" && dis.iter().all(u8::is_ascii_alphanumeric))
                .then(|| &bytes[start..at + tail.len()])
        });
        // No check of the next byte: the length prefix already fixes the
        // name, and a v0 symbol continues with the next identifier's length
        // (`_15krishiv_kernels4kern`), so that byte is often a digit.
        if let Some(id) = id {
            *counts.entry(id).or_default() += 1;
        }
        i = at + 1;
    }
    counts
        .into_iter()
        .max_by_key(|(_, n)| *n)
        .map(|(id, _)| String::from_utf8_lossy(id).into_owned())
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

/// The krishiv crate ids of the build whose `deps` directory is `dir`, sorted:
/// [`crate_id`] of each `libkrishiv_*.rlib`, the newest file of a crate when an
/// older build left more than one.
///
/// # Errors
/// An unreadable directory or rlib, or an rlib without its crate id.
pub fn crate_ids(dir: &Path) -> Result<Vec<String>, String> {
    let entries =
        std::fs::read_dir(dir).map_err(|e| format!("cannot read {}: {e}", dir.display()))?;
    let mut newest: std::collections::BTreeMap<String, (std::time::SystemTime, PathBuf)> =
        std::collections::BTreeMap::new();
    for e in entries {
        let e = e.map_err(|e| format!("cannot read {}: {e}", dir.display()))?;
        let file = e.file_name().to_string_lossy().into_owned();
        let Some(name) = file
            .strip_prefix("lib")
            .and_then(|f| f.strip_suffix(".rlib"))
            .and_then(|f| f.rsplit_once('-'))
            .map(|(n, _)| n.to_owned())
            .filter(|n| n.starts_with("krishiv_"))
        else {
            continue;
        };
        let mtime = e
            .metadata()
            .and_then(|m| m.modified())
            .map_err(|err| format!("cannot stat {file}: {err}"))?;
        if newest.get(&name).is_none_or(|(t, _)| mtime > *t) {
            newest.insert(name, (mtime, e.path()));
        }
    }
    newest
        .into_iter()
        .map(|(name, (_, path))| {
            let bytes =
                std::fs::read(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
            crate_id(&bytes, &name)
                .ok_or_else(|| format!("{}: no symbol of crate {name}", path.display()))
        })
        .collect()
}

/// The crate name of an id (`CshS9SKiKa2YY_15krishiv_kernels` -> `krishiv_kernels`):
/// the disambiguator holds no `_`, and a crate name starts with no digit.
fn id_crate(id: &str) -> &str {
    id.split_once('_').map_or(id, |(_, rest)| {
        rest.trim_start_matches(|c: char| c.is_ascii_digit())
    })
}

/// Compares the crate ids of a build with those the profile was trained with.
///
/// # Errors
/// No recorded ids, no krishiv crate in common, or a crate whose id differs
/// (the build would get no profile data for it).
pub fn compare_ids(recorded: &[String], built: &[String]) -> Result<usize, String> {
    if recorded.is_empty() {
        return Err(format!(
            "{PROVENANCE} records no crate ids: rerun `cargo xtask pgo train`"
        ));
    }
    let rec: std::collections::BTreeMap<&str, &str> = recorded
        .iter()
        .map(|id| (id_crate(id), id.as_str()))
        .collect();
    let mut same = 0;
    let mut differ = Vec::new();
    for id in built {
        match rec.get(id_crate(id)) {
            Some(r) if *r == id => same += 1,
            Some(r) => differ.push(format!("{id} (profile: {r})")),
            None => {}
        }
    }
    if !differ.is_empty() {
        return Err(format!(
            "{} krishiv crate(s) of this build differ from the profile's, so they get no profile data \
             (build with `cargo xtask pgo`'s cargo arguments: the same version, features and --target): {}",
            differ.len(),
            differ.join(", ")
        ));
    }
    if same == 0 {
        return Err("no krishiv crate of this build is in the profile".to_owned());
    }
    Ok(same)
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

/// What `train` records about a profile (the [`PROVENANCE`] file).
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct Provenance {
    /// The commit trained, `+dirty` when the tree had changes.
    pub commit: String,
    /// `rustc -V` of the toolchain whose `llvm-profdata` merged the profile.
    pub toolchain: String,
    /// The training host's CPU model.
    pub host_cpu: String,
    /// The command that wrote the profile.
    pub command: String,
    /// The sha256 (hex) of the decompressed profile.
    pub sha256: String,
    /// The krishiv crate ids of the training build ([`crate_ids`]), which
    /// `check-ids` compares with a profiled build's.
    #[serde(default)]
    pub crate_ids: Vec<String>,
}

impl Provenance {
    /// The TOML text of the [`PROVENANCE`] file.
    pub fn to_toml(&self) -> String {
        let mut out = format!(
            "# Written by `cargo xtask pgo train` beside {PROFILE}; `cargo xtask pgo use` checks sha256.\n"
        );
        for (k, v) in [
            ("commit", &self.commit),
            ("toolchain", &self.toolchain),
            ("host_cpu", &self.host_cpu),
            ("command", &self.command),
            ("sha256", &self.sha256),
        ] {
            out.push_str(&format!("{k} = \"{}\"\n", toml_escape(v)));
        }
        out.push_str("crate_ids = [\n");
        for id in &self.crate_ids {
            out.push_str(&format!("    \"{}\",\n", toml_escape(id)));
        }
        out.push_str("]\n");
        out
    }

    /// Parses the [`PROVENANCE`] file.
    ///
    /// # Errors
    /// Text that is not a provenance record.
    pub fn parse(text: &str) -> Result<Self, String> {
        toml::from_str(text).map_err(|e| format!("{PROVENANCE}: {e}"))
    }
}

/// `v` as the body of a TOML basic string.
fn toml_escape(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if c.is_control() => out.push_str(&format!("\\u{:04X}", u32::from(c))),
            c => out.push(c),
        }
    }
    out
}

/// The hex digest of `sha256sum`'s output (`<hex>  <path>`), if it is one.
pub fn sha256_hex(sha256sum_out: &str) -> Option<&str> {
    let hex = sha256sum_out.split_whitespace().next()?;
    (hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit())).then_some(hex)
}

/// Whether `git status --porcelain` output lists any change (tracked or untracked).
pub fn tree_is_dirty(porcelain: &str) -> bool {
    porcelain.lines().any(|l| !l.trim().is_empty())
}

/// The CPU model from `/proc/cpuinfo` text.
pub fn cpu_model(cpuinfo: &str) -> Option<&str> {
    cpuinfo
        .lines()
        .find_map(|l| l.strip_prefix("model name")?.split_once(':'))
        .map(|(_, m)| m.trim())
}

/// Refuses a path with white space: `RUSTFLAGS` is split on white space, so the
/// path would reach rustc as several arguments.
fn flag_path(path: &Path) -> Result<&Path, String> {
    if path.to_string_lossy().chars().any(char::is_whitespace) {
        return Err(format!(
            "{} holds white space, which RUSTFLAGS splits: use a workspace path without it",
            path.display()
        ));
    }
    Ok(path)
}

fn sha256_of(exec: &mut dyn Exec, path: &Path) -> Result<String, String> {
    let out = exec.capture(Command::new("sha256sum").arg(path), "sha256sum")?;
    sha256_hex(&out)
        .map(str::to_owned)
        .ok_or_else(|| format!("sha256sum printed {out:?}"))
}

/// Runs `cargo xtask pgo`.
///
/// # Errors
/// Bad arguments, a missing tool, a failed build, training run or merge.
pub fn run(root: &Path, flags: &[&str]) -> Result<(), String> {
    run_with(&mut System, root, flags)
}

/// [`run`] with its external commands run by `exec`.
fn run_with(exec: &mut dyn Exec, root: &Path, flags: &[&str]) -> Result<(), String> {
    match parse_args(flags)? {
        PgoCommand::Use => {
            let out = run_use(exec, root)?;
            println!("{}", use_rustflags(&out));
            Ok(())
        }
        PgoCommand::Train { sf } => run_train(exec, root, sf),
        PgoCommand::Runner { keep_symbols } => {
            let target = target_dir(root, std::env::var_os("CARGO_TARGET_DIR"));
            run_runner(exec, root, &target, keep_symbols)
        }
        PgoCommand::CheckIds { dir } => {
            let n = check_ids(root, &dir)?;
            println!(
                "{n} krishiv crates of {} match the PGO profile",
                dir.display()
            );
            Ok(())
        }
    }
}

/// Cargo's target directory: `CARGO_TARGET_DIR` (relative to `root`) when set,
/// else `root/target`. The bench harness reads the runner from `<it>/dist`.
fn target_dir(root: &Path, env: Option<std::ffi::OsString>) -> PathBuf {
    match env {
        Some(dir) if !dir.is_empty() => root.join(dir),
        _ => root.join("target"),
    }
}

/// Appended to the runner's `RUSTFLAGS` for `--keep-symbols`. rustc takes the
/// last `-C strip`, so this overrides the dist profile's. It must not go through
/// `CARGO_PROFILE_DIST_*`: cargo hashes the profile into every crate id, and the
/// profile data would then match none of them.
const KEEP_SYMBOLS_RUSTFLAGS: &str =
    " -C force-frame-pointers=yes -C strip=none -C debuginfo=line-tables-only";

/// Builds the profiled runner into `target` and copies it to `target/dist/`,
/// where the bench harness looks; the build's crate ids must be the profile's.
fn run_runner(
    exec: &mut dyn Exec,
    root: &Path,
    target: &Path,
    keep_symbols: bool,
) -> Result<(), String> {
    let profdata = run_use(exec, root)?;
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let mut rustflags = runner_rustflags(&profdata);
    let mut cmd = Command::new(cargo);
    cmd.args(profiled_build_args())
        .arg("--target-dir")
        .arg(target)
        // Cargo reads this one first, so an inherited value would drop the profile.
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .current_dir(root);
    if keep_symbols {
        rustflags.push_str(KEEP_SYMBOLS_RUSTFLAGS);
    }
    cmd.env("RUSTFLAGS", rustflags);
    exec.status(&mut cmd, "profiled build of krishiv-bench-runner")?;
    let out = profiled_out_dir(target);
    check_ids(root, &out.join("deps"))?;
    let dest = target.join("dist");
    std::fs::create_dir_all(&dest).map_err(|e| format!("cannot create {}: {e}", dest.display()))?;
    let bin = format!("krishiv-bench-runner{}", std::env::consts::EXE_SUFFIX);
    std::fs::copy(out.join(&bin), dest.join(&bin))
        .map_err(|e| format!("cannot copy {bin} to {}: {e}", dest.display()))?;
    println!("built {}", dest.join(&bin).display());
    Ok(())
}

/// [`compare_ids`] of the build in `dir` against [`PROVENANCE`].
fn check_ids(root: &Path, dir: &Path) -> Result<usize, String> {
    let prov_path = root.join(PROVENANCE);
    let prov = Provenance::parse(
        &std::fs::read_to_string(&prov_path)
            .map_err(|e| format!("cannot read {}: {e}", prov_path.display()))?,
    )?;
    compare_ids(&prov.crate_ids, &crate_ids(dir)?)
}

/// Runs the external commands of [`run`]; `what` names the step in errors.
trait Exec {
    /// Runs `cmd` with inherited output; an error unless it succeeds.
    fn status(&mut self, cmd: &mut Command, what: &str) -> Result<(), String>;
    /// Runs `cmd` and returns its stdout; an error unless it succeeds.
    fn capture(&mut self, cmd: &mut Command, what: &str) -> Result<String, String>;
}

/// [`Exec`] by spawning processes.
struct System;

impl Exec for System {
    fn status(&mut self, cmd: &mut Command, what: &str) -> Result<(), String> {
        let st = cmd
            .status()
            .map_err(|e| format!("cannot run {what}: {e}"))?;
        if st.success() {
            Ok(())
        } else {
            Err(format!("{what} failed ({st})"))
        }
    }

    fn capture(&mut self, cmd: &mut Command, what: &str) -> Result<String, String> {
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
}

/// Decompresses [`PROFILE`] to `<root>/target/pgo/` (inside the workspace, so a
/// container that mounts the workspace sees the same path) and returns its path.
fn run_use(exec: &mut dyn Exec, root: &Path) -> Result<PathBuf, String> {
    let src = root.join(PROFILE);
    let dir = root.join("target/pgo");
    std::fs::create_dir_all(&dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    let out = dir.join("krishiv-x86_64.profdata");
    flag_path(&out)?;
    exec.status(
        Command::new("zstd")
            .args(["-q", "-d", "-f"])
            .arg(&src)
            .arg("-o")
            .arg(&out),
        "zstd -d (install zstd)",
    )?;
    let prov_path = root.join(PROVENANCE);
    let prov = Provenance::parse(
        &std::fs::read_to_string(&prov_path)
            .map_err(|e| format!("cannot read {}: {e}", prov_path.display()))?,
    )?;
    let got = sha256_of(exec, &out)?;
    if got != prov.sha256 {
        return Err(format!(
            "{PROFILE} decompresses to sha256 {got}, but {PROVENANCE} records {} (rerun `cargo xtask pgo train`)",
            prov.sha256
        ));
    }
    std::path::absolute(&out).map_err(|e| format!("cannot resolve {}: {e}", out.display()))
}

fn git_head(exec: &mut dyn Exec, root: &Path) -> Result<String, String> {
    Ok(exec
        .capture(
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(root),
            "git rev-parse",
        )?
        .trim()
        .to_owned())
}

fn run_train(exec: &mut dyn Exec, root: &Path, sf: u32) -> Result<(), String> {
    // Before anything is built or written: training rewrites the tracked
    // profile, so a later status would always be dirty.
    let dirty = tree_is_dirty(
        &exec.capture(
            Command::new("git")
                .args(["status", "--porcelain"])
                .current_dir(root),
            "git status",
        )?,
    );
    let head = git_head(exec, root)?;
    let rustc_vv = exec.capture(Command::new("rustc").arg("-vV"), "rustc -vV")?;
    let host = host_triple(&rustc_vv).ok_or("rustc -vV printed no host line")?;
    if host != TARGET {
        return Err(format!("pgo train runs on {TARGET} only (host is {host})"));
    }
    let sysroot = exec.capture(Command::new("rustc").args(["--print", "sysroot"]), "rustc")?;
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
    exec.status(
        Command::new(cargo)
            .args(profiled_build_args())
            .arg("--target-dir")
            .arg(work.join("build"))
            .env("RUSTFLAGS", instrumented_rustflags(flag_path(&raw)?))
            // Cargo reads this one first, so an inherited value would drop the instrumentation.
            .env_remove("CARGO_ENCODED_RUSTFLAGS")
            .current_dir(root),
        "instrumented build of krishiv-bench-runner",
    )?;
    let out = profiled_out_dir(&work.join("build"));
    let ids = crate_ids(&out.join("deps"))?;
    if ids.is_empty() {
        return Err(format!("no krishiv rlib in {}", out.join("deps").display()));
    }
    let runner = out.join("krishiv-bench-runner");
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
            let line = check_train_output(&exec.capture(&mut cmd, "krishiv-bench pgo-train")?)?;
            println!("{line}");
            dirs.push(dir);
        }
    }
    let merged = work.join("merged.profdata");
    exec.status(
        Command::new(&profdata)
            .args(["merge", "-o"])
            .arg(&merged)
            .args(&dirs),
        "llvm-profdata merge",
    )?;
    // Everything that can fail runs before the tracked profile is replaced, so
    // a failed run leaves the previous profile and provenance as a pair.
    let sha256 = sha256_of(exec, &merged)?;
    let now = git_head(exec, root)?;
    if now != head {
        return Err(format!(
            "HEAD moved from {head} to {now} during training: train again on one commit"
        ));
    }
    let toolchain = exec
        .capture(Command::new("rustc").arg("-V"), "rustc -V")?
        .trim()
        .to_owned();
    exec.status(
        Command::new("zstd")
            .args(["-q", "-19", "-f"])
            .arg(&merged)
            .arg("-o")
            .arg(root.join(PROFILE)),
        "zstd -19 (install zstd)",
    )?;
    let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let prov = Provenance {
        commit: format!("{head}{}", if dirty { "+dirty" } else { "" }),
        toolchain,
        host_cpu: cpu_model(&cpuinfo).unwrap_or("unknown").to_owned(),
        command: format!("cargo xtask pgo train --sf {sf}"),
        sha256,
        crate_ids: ids,
    };
    std::fs::write(root.join(PROVENANCE), prov.to_toml())
        .map_err(|e| format!("cannot write {PROVENANCE}: {e}"))?;
    println!("wrote {PROFILE} and {PROVENANCE}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn args_parse() {
        assert_eq!(parse_args(&["use"]), Ok(PgoCommand::Use));
        assert_eq!(
            parse_args(&["runner"]),
            Ok(PgoCommand::Runner {
                keep_symbols: false
            })
        );
        assert_eq!(
            parse_args(&["runner", "--keep-symbols"]),
            Ok(PgoCommand::Runner { keep_symbols: true })
        );
        assert_eq!(
            parse_args(&["check-ids", "t/deps"]),
            Ok(PgoCommand::CheckIds {
                dir: PathBuf::from("t/deps")
            })
        );
        assert!(parse_args(&["check-ids"]).is_err());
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

    /// The lines of the `- artifact: <row>` matrix entry, up to the next entry or `steps:`.
    fn matrix_row<'a>(text: &'a str, row: &str) -> &'a str {
        let head = format!("- artifact: {row}\n");
        let Some(start) = text.find(&head) else {
            return "";
        };
        let rest = &text[start + head.len()..];
        let end = ["- artifact:", "steps:"]
            .iter()
            .filter_map(|m| rest.find(m))
            .min()
            .unwrap_or(rest.len());
        &rest[..end]
    }

    #[test]
    fn provenance_round_trips_and_parses_tools() {
        let p = Provenance {
            commit: "abc+dirty".into(),
            toolchain: "rustc 1.99.1".into(),
            host_cpu: "Xeon".into(),
            command: "cargo xtask pgo train --sf 1".into(),
            sha256: "0".repeat(64),
            crate_ids: Vec::new(),
        };
        let text = p.to_toml();
        assert!(text.starts_with("# Written by"));
        assert_eq!(Provenance::parse(&text).unwrap(), p);
        let odd = Provenance {
            host_cpu: "a \"q\" \\ b\tc".into(),
            ..p
        };
        assert_eq!(Provenance::parse(&odd.to_toml()).unwrap(), odd);
        assert!(Provenance::parse("commit = 1").is_err());
        let hex = "a".repeat(64);
        assert_eq!(sha256_hex(&format!("{hex}  /x\n")), Some(hex.as_str()));
        assert_eq!(sha256_hex("abc  /x"), None);
        assert_eq!(sha256_hex(""), None);
        assert_eq!(
            cpu_model("processor\t: 0\nmodel name\t: Intel Xeon 4314\n"),
            Some("Intel Xeon 4314")
        );
        assert_eq!(cpu_model("processor: 0"), None);
    }

    #[test]
    fn dirty_tree_is_any_porcelain_entry() {
        assert!(!tree_is_dirty(""));
        assert!(!tree_is_dirty("\n"));
        assert!(tree_is_dirty(" M xtask/src/pgo.rs\n"));
        assert!(tree_is_dirty("?? scratch.txt\n"));
    }

    #[test]
    fn checked_in_profile_has_a_provenance_record() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let text = std::fs::read_to_string(root.join(PROVENANCE)).unwrap_or_default();
        let p = Provenance::parse(&text).expect("pgo provenance parses");
        assert!(sha256_hex(&p.sha256).is_some(), "sha256 {:?}", p.sha256);
    }

    #[test]
    fn matrix_row_stops_at_the_next_entry() {
        let t = "- artifact: a\n  pgo: true\n- artifact: b\n  rustflags: x\nsteps:\n  pgo: true\n";
        assert!(matrix_row(t, "a").contains("pgo: true"));
        assert!(!matrix_row(t, "b").contains("pgo: true"));
        assert_eq!(matrix_row(t, "c"), "");
    }

    /// The features a `--features` list names, as a set.
    fn feature_set(list: &str) -> std::collections::BTreeSet<&str> {
        list.trim()
            .trim_matches('"')
            .split(',')
            .map(str::trim)
            .collect()
    }

    /// The profiled release builds: the CLI binaries (binaries.yml, through
    /// `cargo xtask pgo use` and `check-ids`) and the amd64 image (no xtask in
    /// the image: the flags inline, the kernels id checked with grep) build the
    /// CLI with [`CLI_FEATURES`] for `--target` [`TARGET`]; the wheels are not
    /// profiled (maturin builds krishiv-python, whose crates have other ids).
    #[test]
    fn release_builds_use_the_profile_flags() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let read = |f: &str| std::fs::read_to_string(root.join(f)).unwrap();
        let binaries = read(".github/workflows/binaries.yml");
        assert!(binaries.contains("flags=$(cargo xtask pgo use)"));
        assert!(binaries.contains("${PGO_FLAGS:?"));
        assert!(binaries.contains("*-Cprofile-use=*-pgso=false*)"));
        assert!(binaries.contains(&format!(
            "cargo xtask pgo check-ids target/{TARGET}/dist/deps"
        )));
        assert!(binaries.contains(&format!(
            "cargo build --profile dist --locked --target {TARGET} -p krishiv-cli --features \"$RELEASE_FEATURES\""
        )));
        let release = binaries
            .lines()
            .find_map(|l| l.trim().strip_prefix("RELEASE_FEATURES:"))
            .unwrap();
        assert_eq!(feature_set(release), feature_set(CLI_FEATURES));
        assert!(USE_LLVM_ARGS.ends_with("-pgso=false"));
        for row in ["krishiv-linux-x86_64", "krishiv-compat-linux-x86_64"] {
            assert!(
                matrix_row(&binaries, row)
                    .lines()
                    .any(|l| l.trim() == "pgo: true"),
                "binaries.yml: {row} is not profiled"
            );
        }

        let docker = read("docker/Dockerfile");
        let uses: Vec<_> = docker
            .lines()
            .filter(|l| l.contains("-Cprofile-use="))
            .collect();
        assert_eq!(uses.len(), 1, "docker/Dockerfile: profiled builds");
        assert!(uses[0].contains(USE_LLVM_ARGS), "{:?}", uses[0]);
        assert!(docker.contains("--target \"$TRIPLE\""));
        assert!(docker.contains(&format!("TRIPLE={TARGET}")));
        // Every recorded crate is compared, and the digest is checked as `pgo use` does.
        assert!(docker.contains("for rec in $(grep -oE '\"Cs[0-9A-Za-z]+_[0-9]+krishiv_[a-z_]+\"' pgo/krishiv-x86_64.provenance.toml"));
        assert!(docker.contains("lib\"$name\"-*.rlib"));
        assert!(
            docker
                .contains("grep -qF \"sha256 = \\\"$sha\\\"\" pgo/krishiv-x86_64.provenance.toml")
        );
        // The build and the image's third-party notices both read the ARG.
        assert!(docker.contains("--features \"$KRISHIV_FEATURES\""));
        let features = docker
            .lines()
            .find_map(|l| l.trim().strip_prefix("ARG KRISHIV_FEATURES="))
            .unwrap();
        assert_eq!(feature_set(features), feature_set(CLI_FEATURES));

        assert!(!read(".github/workflows/wheels.yml").contains("profile-use"));

        // Mismatched ids fail releases and profile changes, warn in other PRs.
        assert!(binaries.contains("mode=$(.github/scripts/pgo-check-mode.sh)"));
        assert!(binaries.contains("[ \"$mode\" = strict ] && exit 1"));
        assert!(docker.contains("ARG KRISHIV_PGO_CHECK=warn"));
        assert!(docker.contains("[ \"$KRISHIV_PGO_CHECK\" != strict ]"));
        assert!(read(".github/workflows/publish-docker.yml").contains("KRISHIV_PGO_CHECK=strict"));
        assert!(read(".github/workflows/docker.yml").contains("KRISHIV_PGO_CHECK=$mode"));
        let mode = read(".github/scripts/pgo-check-mode.sh");
        assert!(mode.contains("-- pgo xtask/src/pgo.rs"), "{mode}");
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

    /// The sha256 the fake `sha256sum` prints.
    const FAKE_SHA: &str = "ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12ab12";

    /// An [`Exec`] that records each command and answers with canned output.
    struct Fake {
        /// `git status --porcelain` output.
        porcelain: &'static str,
        /// `rustc -vV` host.
        host: &'static str,
        /// `rustc --print sysroot` output.
        sysroot: PathBuf,
        /// The `what` of a step that fails.
        fail: Option<&'static str>,
        /// Each command run: program, args and `RUSTFLAGS`.
        log: Vec<String>,
    }

    impl Fake {
        fn new(sysroot: &Path) -> Self {
            Self {
                porcelain: "",
                host: TARGET,
                sysroot: sysroot.to_owned(),
                fail: None,
                log: Vec::new(),
            }
        }

        fn record(&mut self, cmd: &Command, what: &str) -> Result<String, String> {
            let mut line = cmd.get_program().to_string_lossy().into_owned();
            for a in cmd.get_args() {
                line.push(' ');
                line.push_str(&a.to_string_lossy());
            }
            for (k, v) in cmd.get_envs() {
                let k = k.to_string_lossy();
                if ["RUSTFLAGS", "KRISHIV_KERNEL_TARGET", "LLVM_PROFILE_FILE"].contains(&&*k) {
                    let v = v.map_or_else(|| "<unset>".into(), |v| v.to_string_lossy());
                    line.push_str(&format!(" {k}={v}"));
                }
            }
            self.log.push(line.clone());
            if self.fail == Some(what) {
                return Err(format!("{what} failed"));
            }
            Ok(line)
        }

        fn calls(&self, prefix: &str) -> usize {
            self.log.iter().filter(|l| l.starts_with(prefix)).count()
        }
    }

    impl Exec for Fake {
        fn status(&mut self, cmd: &mut Command, what: &str) -> Result<(), String> {
            self.record(cmd, what).map(drop)
        }

        fn capture(&mut self, cmd: &mut Command, what: &str) -> Result<String, String> {
            let line = self.record(cmd, what)?;
            Ok(match line.as_str() {
                "git status --porcelain" => self.porcelain.to_owned(),
                "git rev-parse HEAD" => "c0ffee\n".to_owned(),
                "rustc -vV" => format!("rustc 1.99.1\nhost: {}\n", self.host),
                "rustc --print sysroot" => format!("{}\n", self.sysroot.display()),
                "rustc -V" => "rustc 1.99.1 (pinned)\n".to_owned(),
                l if l.starts_with("sha256sum ") => format!("{FAKE_SHA}  file\n"),
                l if l.starts_with("uv ") => "TRAIN suite ok=3 failed=0\n".to_owned(),
                l => return Err(format!("unexpected command {l}")),
            })
        }
    }

    /// A workspace root with `pgo/` and a sysroot holding `llvm-profdata`.
    fn train_root() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("ws");
        std::fs::create_dir_all(root.join("pgo")).unwrap();
        std::fs::create_dir_all(root.join("target/pgo-train/raw/stale")).unwrap();
        write_rlibs(
            &profiled_out_dir(&root.join("target/pgo-train/build")).join("deps"),
            "Ab1",
        );
        let sysroot = dir.path().join("sysroot");
        let tool = llvm_profdata(&sysroot, TARGET);
        std::fs::create_dir_all(tool.parent().unwrap()).unwrap();
        std::fs::write(&tool, "").unwrap();
        (dir, root)
    }

    /// Two rlibs in `deps` whose symbols carry crate id disambiguator `dis`.
    fn write_rlibs(deps: &Path, dis: &str) {
        std::fs::create_dir_all(deps).unwrap();
        for (file, name) in [
            ("libkrishiv_kernels-1.rlib", "krishiv_kernels"),
            ("libkrishiv_exec-2.rlib", "krishiv_exec"),
        ] {
            let sym = format!("_RNvCs{dis}_{}{name}3foo\0", name.len());
            std::fs::write(deps.join(file), sym.repeat(3)).unwrap();
        }
    }

    /// The ids [`write_rlibs`] gives.
    fn ids(dis: &str) -> Vec<String> {
        vec![
            format!("Cs{dis}_12krishiv_exec"),
            format!("Cs{dis}_15krishiv_kernels"),
        ]
    }

    fn write_provenance(root: &Path, sha256: &str) {
        let p = Provenance {
            commit: "c0ffee".into(),
            toolchain: "rustc 1.99.1".into(),
            host_cpu: "cpu".into(),
            command: "cargo xtask pgo train --sf 1".into(),
            sha256: sha256.into(),
            crate_ids: ids("Ab1"),
        };
        std::fs::create_dir_all(root.join("pgo")).unwrap();
        std::fs::write(root.join(PROVENANCE), p.to_toml()).unwrap();
    }

    #[test]
    fn train_runs_every_suite_and_target_then_records_a_clean_commit() {
        let (dir, root) = train_root();
        let mut fake = Fake::new(&dir.path().join("sysroot"));
        run_with(&mut fake, &root, &["train", "--sf", "1"]).unwrap();
        assert_eq!(
            fake.log[0], "git status --porcelain",
            "status before anything is built"
        );
        assert_eq!(
            fake.calls("uv run -q krishiv-bench pgo-train"),
            SUITES.len() * KERNEL_TARGETS.len()
        );
        assert!(
            !root.join("target/pgo-train/raw/stale").exists(),
            "old raw profiles removed"
        );
        let build = fake.log.iter().find(|l| l.contains(" build ")).unwrap();
        assert!(build.contains(&profiled_build_args().join(" ")), "{build}");
        let runs: Vec<_> = fake.log.iter().filter(|l| l.starts_with("uv ")).collect();
        assert!(
            runs[0].contains("KRISHIV_KERNEL_TARGET=baseline")
                && runs[0].contains("LLVM_PROFILE_FILE=")
                && runs
                    .last()
                    .unwrap()
                    .contains("KRISHIV_KERNEL_TARGET=<unset>"),
            "{runs:?}"
        );
        assert!(
            build.contains("RUSTFLAGS=") && build.contains("-Cprofile-generate="),
            "{build}"
        );
        assert_eq!(
            fake.calls(&format!(
                "{}",
                llvm_profdata(&dir.path().join("sysroot"), TARGET).display()
            )),
            1
        );
        assert_eq!(fake.calls("zstd -q -19 -f"), 1);
        let prov =
            Provenance::parse(&std::fs::read_to_string(root.join(PROVENANCE)).unwrap()).unwrap();
        assert_eq!(prov.commit, "c0ffee");
        assert_eq!(prov.toolchain, "rustc 1.99.1 (pinned)");
        assert_eq!(prov.command, "cargo xtask pgo train --sf 1");
        assert_eq!(prov.sha256, FAKE_SHA);
        assert_eq!(prov.crate_ids, ids("Ab1"));
        assert_eq!(Provenance::parse(&prov.to_toml()).unwrap(), prov);
    }

    #[test]
    fn a_flag_path_with_white_space_is_refused() {
        assert!(flag_path(Path::new("/work/pgo/raw")).is_ok());
        let e = flag_path(Path::new("/work/PGO lane/raw")).unwrap_err();
        assert!(e.contains("white space"), "{e}");
        let (dir, _) = train_root();
        let root = dir.path().join("a ws");
        std::fs::create_dir_all(root.join("pgo")).unwrap();
        let mut fake = Fake::new(&dir.path().join("sysroot"));
        let e = run_with(&mut fake, &root, &["train"]).unwrap_err();
        assert!(e.contains("white space"), "{e}");
        assert_eq!(fake.calls("cargo"), 0);
    }

    #[test]
    fn train_on_a_dirty_tree_records_dirty() {
        let (dir, root) = train_root();
        let mut fake = Fake::new(&dir.path().join("sysroot"));
        fake.porcelain = " M xtask/src/pgo.rs\n";
        run_with(&mut fake, &root, &["train"]).unwrap();
        let prov =
            Provenance::parse(&std::fs::read_to_string(root.join(PROVENANCE)).unwrap()).unwrap();
        assert_eq!(prov.commit, "c0ffee+dirty");
    }

    #[test]
    fn train_refuses_another_host_a_missing_tool_and_a_failed_step() {
        let (dir, root) = train_root();
        let sysroot = dir.path().join("sysroot");
        let mut fake = Fake::new(&sysroot);
        fake.host = "aarch64-unknown-linux-gnu";
        let e = run_with(&mut fake, &root, &["train"]).unwrap_err();
        assert!(e.contains("runs on x86_64-unknown-linux-gnu only"), "{e}");
        assert!(
            !fake.log.iter().any(|l| l.contains(" build ")),
            "nothing built"
        );

        let mut fake = Fake::new(&dir.path().join("no-sysroot"));
        let e = run_with(&mut fake, &root, &["train"]).unwrap_err();
        assert!(e.contains("rustup component add llvm-tools"), "{e}");

        let empty = tempfile::tempdir().unwrap();
        let bare = empty.path().join("ws");
        std::fs::create_dir_all(
            profiled_out_dir(&bare.join("target/pgo-train/build")).join("deps"),
        )
        .unwrap();
        let e = run_with(&mut Fake::new(&sysroot), &bare, &["train"]).unwrap_err();
        assert!(e.contains("no krishiv rlib"), "{e}");

        let mut fake = Fake::new(&sysroot);
        fake.fail = Some("llvm-profdata merge");
        let e = run_with(&mut fake, &root, &["train"]).unwrap_err();
        assert!(e.contains("llvm-profdata merge"), "{e}");
        assert!(
            !root.join(PROVENANCE).exists(),
            "no provenance for a failed merge"
        );
    }

    #[test]
    fn use_prints_flags_only_for_a_profile_with_the_recorded_sha() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut fake = Fake::new(root);
        let e = run_with(&mut fake, root, &["use"]).unwrap_err();
        assert!(e.contains("cannot read"), "{e}");

        write_provenance(root, FAKE_SHA);
        let mut fake = Fake::new(root);
        run_with(&mut fake, root, &["use"]).unwrap();
        assert!(fake.log[0].starts_with("zstd -q -d -f"), "{:?}", fake.log);
        let out = run_use(&mut Fake::new(root), root).unwrap();
        assert!(
            out.is_absolute() && out.ends_with("target/pgo/krishiv-x86_64.profdata"),
            "{}",
            out.display()
        );

        write_provenance(root, &"0".repeat(64));
        let e = run_with(&mut Fake::new(root), root, &["use"]).unwrap_err();
        assert!(e.contains("rerun `cargo xtask pgo train`"), "{e}");

        let mut fake = Fake::new(root);
        fake.fail = Some("zstd -d (install zstd)");
        assert!(run_with(&mut fake, root, &["use"]).is_err());
    }

    #[test]
    fn runner_builds_the_cli_pair_with_the_profile_and_copies_the_runner() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_provenance(root, FAKE_SHA);
        let out = profiled_out_dir(&root.join("target"));
        write_rlibs(&out.join("deps"), "Ab1");
        std::fs::write(out.join("krishiv-bench-runner"), "bin").unwrap();
        let mut fake = Fake::new(root);
        run_runner(&mut fake, root, &root.join("target"), false).unwrap();
        let build = fake.log.last().unwrap();
        assert!(build.contains(&profiled_build_args().join(" ")), "{build}");
        assert!(
            build.contains("-Cprofile-use=") && build.contains(USE_LLVM_ARGS),
            "{build}"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("target/dist/krishiv-bench-runner")).unwrap(),
            "bin"
        );

        // A build whose crates have other ids is refused, and nothing is copied.
        std::fs::remove_file(root.join("target/dist/krishiv-bench-runner")).unwrap();
        write_rlibs(&out.join("deps"), "Zz9");
        let e = run_runner(&mut Fake::new(root), root, &root.join("target"), false).unwrap_err();
        assert!(e.contains("2 krishiv crate(s)"), "{e}");
        assert!(!root.join("target/dist/krishiv-bench-runner").exists());
    }

    #[test]
    fn runner_keep_symbols_builds_for_the_ledger() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_provenance(root, FAKE_SHA);
        let out = profiled_out_dir(&root.join("target"));
        write_rlibs(&out.join("deps"), "Ab1");
        std::fs::write(out.join("krishiv-bench-runner"), "bin").unwrap();
        let mut fake = Fake::new(root);
        run_runner(&mut fake, root, &root.join("target"), true).unwrap();
        let build = fake.log.last().unwrap();
        assert!(build.contains(KEEP_SYMBOLS_RUSTFLAGS), "{build}");
        assert!(build.contains("-Cprofile-use="), "{build}");
    }

    #[test]
    fn runner_builds_checks_and_copies_in_cargo_target_dir() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        assert_eq!(target_dir(root, None), root.join("target"));
        assert_eq!(target_dir(root, Some("".into())), root.join("target"));
        assert_eq!(target_dir(root, Some("t2".into())), root.join("t2"));
        let lane = dir.path().join("lane-target");
        assert_eq!(target_dir(root, Some(lane.clone().into())), lane);

        write_provenance(root, FAKE_SHA);
        // A stale build in <root>/target with other ids must not be read.
        write_rlibs(&profiled_out_dir(&root.join("target")).join("deps"), "Zz9");
        let out = profiled_out_dir(&lane);
        write_rlibs(&out.join("deps"), "Ab1");
        std::fs::write(out.join("krishiv-bench-runner"), "lane").unwrap();
        let mut fake = Fake::new(root);
        run_runner(&mut fake, root, &lane, false).unwrap();
        let build = fake.log.last().unwrap();
        assert!(
            build.contains(&format!("--target-dir {}", lane.display())),
            "{build}"
        );
        assert_eq!(
            std::fs::read_to_string(lane.join("dist/krishiv-bench-runner")).unwrap(),
            "lane"
        );
        assert!(!root.join("target/dist/krishiv-bench-runner").exists());
    }

    #[test]
    fn check_ids_compares_a_build_with_the_profile() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let deps = root.join("deps");
        write_rlibs(&deps, "Ab1");
        let e = run_with(&mut Fake::new(root), root, &["check-ids", "deps"]).unwrap_err();
        assert!(e.contains("cannot read"), "{e}");
        write_provenance(root, FAKE_SHA);
        let deps_arg = deps.display().to_string();
        run_with(&mut Fake::new(root), root, &["check-ids", &deps_arg]).unwrap();
        assert_eq!(check_ids(root, &deps), Ok(2));
        let e = check_ids(root, &root.join("missing")).unwrap_err();
        assert!(e.contains("cannot read"), "{e}");
    }

    #[test]
    fn crate_ids_are_read_from_symbols() {
        let sym = |dis: &str| format!("_RNvCs{dis}_15krishiv_kernels4kern\0");
        // The crate's own id is the most frequent; a longer name (another
        // length prefix) is not it.
        let bytes = format!(
            "{}{}{}_RNvCsQq_16krishiv_kernelsx3foo\0",
            sym("hS9SKiKa2YY").repeat(3),
            sym("Other"),
            "Cs_15krishiv_kernels"
        );
        assert_eq!(
            crate_id(bytes.as_bytes(), "krishiv_kernels").as_deref(),
            Some("CshS9SKiKa2YY_15krishiv_kernels")
        );
        assert_eq!(crate_id(b"no symbols", "krishiv_kernels"), None);
        assert_eq!(
            crate_id(b"CsQq_15krishiv_kernels", "krishiv_kernels").as_deref(),
            Some("CsQq_15krishiv_kernels")
        );
        assert_eq!(id_crate("CshS9_15krishiv_kernels"), "krishiv_kernels");
        assert_eq!(id_crate("CsA_10krishiv_io"), "krishiv_io");

        // The newest rlib of a crate counts; other files are skipped.
        let dir = tempfile::tempdir().unwrap();
        let deps = dir.path();
        write_rlibs(deps, "Old");
        let base =
            std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        std::fs::File::options()
            .write(true)
            .open(deps.join("libkrishiv_exec-2.rlib"))
            .unwrap()
            .set_modified(base)
            .unwrap();
        std::fs::write(deps.join("libarrow-3.rlib"), sym("X")).unwrap();
        std::fs::write(deps.join("krishiv_cli-4.d"), "").unwrap();
        let newer = std::fs::File::create(deps.join("libkrishiv_exec-9.rlib")).unwrap();
        std::io::Write::write_all(&mut &newer, b"_RNvCsNew_12krishiv_exec3foo").unwrap();
        newer
            .set_modified(base + std::time::Duration::from_secs(60))
            .unwrap();
        assert_eq!(
            crate_ids(deps).unwrap(),
            vec![
                "CsNew_12krishiv_exec".to_owned(),
                "CsOld_15krishiv_kernels".to_owned()
            ]
        );
        std::fs::write(deps.join("libkrishiv_io-5.rlib"), "stripped").unwrap();
        let e = crate_ids(deps).unwrap_err();
        assert!(e.contains("no symbol of crate krishiv_io"), "{e}");
    }

    #[test]
    fn ids_must_match_where_both_have_the_crate() {
        let rec = ids("Ab1");
        assert_eq!(compare_ids(&rec, &rec), Ok(2));
        // A crate the profile lacks (the bin's own, a wheel's) is not compared.
        let mut built = rec.clone();
        built.push("CsZ_14krishiv_python".into());
        assert_eq!(compare_ids(&rec, &built), Ok(2));
        let e = compare_ids(&rec, &ids("Zz9")).unwrap_err();
        assert!(
            e.contains("CsZz9_12krishiv_exec (profile: CsAb1_12krishiv_exec)"),
            "{e}"
        );
        let e = compare_ids(&[], &rec).unwrap_err();
        assert!(e.contains("records no crate ids"), "{e}");
        let e = compare_ids(&rec, &["CsZ_14krishiv_python".into()]).unwrap_err();
        assert!(e.contains("no krishiv crate"), "{e}");
    }

    #[test]
    fn system_exec_reports_failures_by_step() {
        let mut sys = System;
        assert_eq!(
            sys.capture(Command::new("echo").arg("hi"), "echo").unwrap(),
            "hi\n"
        );
        assert!(sys.status(&mut Command::new("true"), "true").is_ok());
        let e = sys.status(&mut Command::new("false"), "step").unwrap_err();
        assert!(e.starts_with("step failed"), "{e}");
        let e = sys.capture(&mut Command::new("false"), "step").unwrap_err();
        assert!(e.starts_with("step failed"), "{e}");
        let e = sys
            .status(&mut Command::new("/nonexistent/krishiv-tool"), "tool")
            .unwrap_err();
        assert!(e.starts_with("cannot run tool"), "{e}");
        let e = sys
            .capture(&mut Command::new("/nonexistent/krishiv-tool"), "tool")
            .unwrap_err();
        assert!(e.starts_with("cannot run tool"), "{e}");
    }
}
