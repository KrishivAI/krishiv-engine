// SPDX-License-Identifier: Apache-2.0
//! Coverage tooling (P2-T105): `coverage`, `coverage-summary`, `diff-coverage`.
//!
//! `coverage` and `coverage-summary` only report; `diff-coverage --fail-under`
//! is the merge gate (Rust, and Python through coverage.py lcov tracefiles).
//! Codecov is informational.
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Command;

/// Covered/total counts for one metric.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    /// Items hit at least once.
    pub covered: u64,
    /// Instrumented items.
    pub total: u64,
}

impl Counts {
    /// Percentage, or `None` when nothing is instrumented.
    #[must_use]
    #[expect(clippy::cast_precision_loss, reason = "report percentage")]
    pub fn percent(self) -> Option<f64> {
        (self.total > 0).then(|| self.covered as f64 * 100.0 / self.total as f64)
    }

    fn add(&mut self, other: Self) {
        self.covered += other.covered;
        self.total += other.total;
    }

    fn show(self) -> String {
        self.percent()
            .map_or_else(|| "-".to_owned(), |p| format!("{p:.1}%"))
    }
}

/// Line and branch coverage of one crate.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CrateCov {
    /// Line coverage.
    pub lines: Counts,
    /// Branch coverage (zero total without `--branch`).
    pub branches: Counts,
}

/// Crate a source path belongs to: `crates/<name>/...` or `xtask/...`.
#[must_use]
pub fn crate_of(path: &str) -> Option<String> {
    let mut parts = path
        .split('/')
        .skip_while(|p| *p != "crates" && *p != "xtask");
    match parts.next()? {
        "xtask" => Some("xtask".to_owned()),
        _ => parts.next().map(str::to_owned),
    }
}

/// Per-crate coverage from `cargo llvm-cov report --json --summary-only`.
///
/// # Errors
/// Returns an error when the JSON is not an llvm-cov export.
pub fn summarize(json: &str) -> Result<BTreeMap<String, CrateCov>, String> {
    let v: serde_json::Value =
        serde_json::from_str(json).map_err(|e| format!("bad coverage JSON: {e}"))?;
    let files = v
        .pointer("/data/0/files")
        .and_then(serde_json::Value::as_array)
        .ok_or("coverage JSON has no data[0].files")?;
    let count = |s: &serde_json::Value, k: &str| Counts {
        covered: s
            .pointer(&format!("/{k}/covered"))
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0),
        total: s
            .pointer(&format!("/{k}/count"))
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0),
    };
    let mut out: BTreeMap<String, CrateCov> = BTreeMap::new();
    for f in files {
        let name = f
            .get("filename")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let (Some(krate), Some(s)) = (crate_of(name), f.get("summary")) else {
            continue;
        };
        let e = out.entry(krate).or_default();
        e.lines.add(count(s, "lines"));
        e.branches.add(count(s, "branches"));
    }
    Ok(out)
}

/// Total line coverage over every crate, in percent.
fn total_line_pct(map: &BTreeMap<String, CrateCov>) -> Option<f64> {
    let mut total = Counts::default();
    for c in map.values() {
        total.add(c.lines);
    }
    total.percent()
}

/// What `coverage-summary --check` found: failures (a crate under an enforced floor, the total
/// fallen too far) and notes (the same for a floor with `enforce: false`).
#[derive(Debug, Default, PartialEq)]
pub struct FloorReport {
    /// Findings that fail the check.
    pub failures: Vec<String>,
    /// Findings reported only.
    pub notes: Vec<String>,
}

/// Checks `map` against the floors file `floors` (`tests/coverage-floors.json`):
/// `{"total_drop_max": 0.2, "crates": {"krishiv-kernels": {"floor": 90.0, "enforce": true}}}`.
/// A crate under its floor fails when `enforce` is true (the default) and is a note otherwise; so is a
/// crate with no coverage data. With `previous` (the last nightly's per-crate coverage) the total line
/// coverage may fall by at most `total_drop_max` points (default 0.2).
///
/// # Errors
/// Returns an error when the floors file is not the shape above.
pub fn check_floors(
    map: &BTreeMap<String, CrateCov>,
    floors: &str,
    previous: Option<&BTreeMap<String, CrateCov>>,
) -> Result<FloorReport, String> {
    let v: serde_json::Value =
        serde_json::from_str(floors).map_err(|e| format!("bad floors JSON: {e}"))?;
    let drop_max = v.get("total_drop_max").map_or(Ok(0.2), |d| {
        d.as_f64().ok_or("total_drop_max is not a number")
    })?;
    let crates = match v.get("crates") {
        None => None,
        Some(c) => Some(c.as_object().ok_or("`crates` is not an object")?),
    };
    let mut report = FloorReport::default();
    for (name, entry) in crates.into_iter().flatten() {
        let floor = entry
            .get("floor")
            .and_then(serde_json::Value::as_f64)
            .ok_or_else(|| format!("{name}: `floor` is not a number"))?;
        let enforce = entry
            .get("enforce")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(true);
        let finding = match map.get(name).and_then(|c| c.lines.percent()) {
            None => Some(format!("{name}: no line coverage data (floor {floor:.1}%)")),
            Some(p) if p < floor => Some(format!("{name}: {p:.1}% is under its floor {floor:.1}%")),
            Some(_) => None,
        };
        if let Some(f) = finding {
            if enforce {
                report.failures.push(f);
            } else {
                report.notes.push(f);
            }
        }
    }
    if let (Some(now), Some(before)) = (total_line_pct(map), previous.and_then(total_line_pct))
        // A small tolerance: 80.2 - 80.0 is 0.20000000000000284 in floating point, and a drop of
        // exactly the allowed points is allowed.
        && before - now > drop_max + 1e-9
    {
        report.failures.push(format!(
            "total line coverage fell from {before:.2}% to {now:.2}% (at most {drop_max} points allowed)"
        ));
    }
    Ok(report)
}

/// Renders the per-crate table (plain text, or Markdown with `markdown`).
#[must_use]
pub fn render_summary(map: &BTreeMap<String, CrateCov>, markdown: bool) -> String {
    let mut total = CrateCov::default();
    let mut rows = Vec::new();
    for (name, c) in map {
        total.lines.add(c.lines);
        total.branches.add(c.branches);
        rows.push((name.as_str(), *c));
    }
    rows.push(("TOTAL", total));
    let mut out = String::new();
    if markdown {
        out.push_str("| crate | line % | branch % |\n|---|---:|---:|\n");
    } else {
        out.push_str(&format!(
            "{:<32} {:>8} {:>8}\n",
            "crate", "line %", "branch %"
        ));
    }
    for (name, c) in rows {
        if markdown {
            out.push_str(&format!(
                "| {name} | {} | {} |\n",
                c.lines.show(),
                c.branches.show()
            ));
        } else {
            out.push_str(&format!(
                "{name:<32} {:>8} {:>8}\n",
                c.lines.show(),
                c.branches.show()
            ));
        }
    }
    out
}

/// Hit counts of the executable lines of each file, keyed by path.
pub type LineHits = HashMap<String, BTreeMap<u32, u64>>;

/// Executable lines and hit counts per file from an lcov tracefile.
#[must_use]
pub fn parse_lcov(text: &str) -> HashMap<String, BTreeMap<u32, u64>> {
    let mut out: HashMap<String, BTreeMap<u32, u64>> = HashMap::new();
    let mut cur: Option<String> = None;
    for line in text.lines() {
        if let Some(f) = line.strip_prefix("SF:") {
            cur = Some(f.to_owned());
        } else if let (Some(da), Some(file)) = (line.strip_prefix("DA:"), &cur) {
            let mut it = da.split(',');
            if let (Some(Ok(n)), Some(Ok(h))) = (
                it.next().map(str::parse::<u32>),
                it.next().map(str::parse::<u64>),
            ) {
                *out.entry(file.clone()).or_default().entry(n).or_default() += h;
            }
        }
    }
    out
}

/// A tracefile argument: `PATH` or `PATH:PREFIX`. `PREFIX` is the directory,
/// relative to the repository root, that the tracefile's relative `SF:` paths
/// are relative to (coverage.py writes paths relative to the directory pytest
/// ran in, e.g. `src/krishiv_bench/x.py` from `bench/`).
///
/// # Errors
/// Returns an error for an empty path or a prefix containing `..`.
pub fn parse_lcov_spec(spec: &str) -> Result<(PathBuf, String), String> {
    // A leading drive designator (`C:\x`, `C:/x`) is part of the path, not the separator.
    let b = spec.as_bytes();
    let skip = if b.len() >= 3
        && b[0].is_ascii_alphabetic()
        && b[1] == b':'
        && matches!(b[2], b'\\' | b'/')
    {
        2
    } else {
        0
    };
    let (path, prefix) = match spec[skip..].split_once(':') {
        Some((p, prefix)) => (&spec[..skip + p.len()], prefix),
        None => (spec, ""),
    };
    if path.is_empty() {
        return Err(format!("--lcov {spec:?} has an empty path"));
    }
    let prefix = prefix.trim_matches('/');
    if prefix.split('/').any(|c| c == "..") {
        return Err(format!(
            "--lcov prefix {prefix:?} must be a plain repository-relative directory"
        ));
    }
    Ok((PathBuf::from(path), prefix.to_owned()))
}

/// Repository-relative form of an `SF:` path: an absolute path under `root`
/// loses it; a relative path loses leading `./` and gains `prefix`. Other
/// absolute paths are left alone (they match no diff path).
#[must_use]
pub fn normalize_sf(sf: &str, root: &str, prefix: &str) -> String {
    let root = root.trim_end_matches('/');
    if !root.is_empty()
        && let Some(rest) = sf.strip_prefix(root).and_then(|r| r.strip_prefix('/'))
    {
        return rest.to_owned();
    }
    if sf.starts_with('/') {
        return sf.to_owned();
    }
    let mut rel = sf;
    while let Some(r) = rel.strip_prefix("./") {
        rel = r;
    }
    if prefix.is_empty() {
        rel.to_owned()
    } else {
        format!("{prefix}/{rel}")
    }
}

/// Merges tracefiles into one map keyed by repository-relative path, summing
/// hit counts of lines seen in several files. Each part is a parsed
/// tracefile and its `PREFIX` (see [`parse_lcov_spec`]).
#[must_use]
pub fn merge_lcov(parts: &[(LineHits, String)], root: &str) -> LineHits {
    let mut out = LineHits::new();
    for (map, prefix) in parts {
        for (file, lines) in map {
            let dst = out.entry(normalize_sf(file, root, prefix)).or_default();
            for (n, h) in lines {
                *dst.entry(*n).or_default() += h;
            }
        }
    }
    out
}

/// Added line numbers per file from `git diff -U0` output.
#[must_use]
pub fn parse_added_lines(diff: &str) -> BTreeMap<String, Vec<u32>> {
    let mut out: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    let mut cur: Option<String> = None;
    for line in diff.lines() {
        if let Some(p) = line.strip_prefix("+++ ") {
            cur = p.strip_prefix("b/").map(str::to_owned);
        } else if let (Some(h), Some(file)) = (line.strip_prefix("@@ "), &cur) {
            let new = h
                .split_whitespace()
                .find(|t| t.starts_with('+'))
                .unwrap_or("+0");
            let mut it = new.trim_start_matches('+').split(',');
            let start: u32 = it.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            let len: u32 = it.next().and_then(|s| s.parse().ok()).unwrap_or(1);
            out.entry(file.clone())
                .or_default()
                .extend(start..start + len);
        }
    }
    out
}

/// Diff-coverage result.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DiffCov {
    /// Added executable lines that ran.
    pub covered: u64,
    /// Added executable lines.
    pub total: u64,
    /// Uncovered added lines per file.
    pub uncovered: BTreeMap<String, Vec<u32>>,
}

impl DiffCov {
    /// Whether at least `min_percent` of the added executable lines ran. A
    /// diff with no executable lines meets any threshold.
    #[must_use]
    pub fn meets(&self, min_percent: u64) -> bool {
        self.total == 0 || self.covered * 100 >= min_percent * self.total
    }
}

/// Coverage of the added lines. Only lines the tracefile instruments count;
/// `root` is stripped from absolute `SF:` paths. Files on the PR-size
/// allowlist (generated, vendored and fixture files, `crate::ci::is_size_excluded`)
/// are not counted: nobody writes them, so a test cannot be asked for.
#[must_use]
pub fn diff_coverage(
    added: &BTreeMap<String, Vec<u32>>,
    lcov: &HashMap<String, BTreeMap<u32, u64>>,
    root: &str,
) -> DiffCov {
    let mut res = DiffCov::default();
    let by_rel: HashMap<&str, &BTreeMap<u32, u64>> = lcov
        .iter()
        .map(|(k, v)| {
            (
                k.strip_prefix(root)
                    .map_or(k.as_str(), |r| r.trim_start_matches('/')),
                v,
            )
        })
        .collect();
    for (file, lines) in added {
        if crate::ci::is_size_excluded(file) {
            continue;
        }
        let Some(hits) = by_rel.get(file.as_str()) else {
            continue;
        };
        for n in lines {
            match hits.get(n) {
                Some(0) => {
                    res.total += 1;
                    res.uncovered.entry(file.clone()).or_default().push(*n);
                }
                Some(_) => {
                    res.total += 1;
                    res.covered += 1;
                }
                None => {}
            }
        }
    }
    res
}

/// Renders a diff-coverage report as Markdown.
#[must_use]
pub fn render_diff(d: &DiffCov) -> String {
    let c = Counts {
        covered: d.covered,
        total: d.total,
    };
    let mut out = format!(
        "### Diff coverage\n\n{} of {} added executable lines covered ({}).\n",
        d.covered,
        d.total,
        c.show()
    );
    for (f, lines) in &d.uncovered {
        let list: Vec<String> = lines.iter().map(u32::to_string).collect();
        out.push_str(&format!("\n- `{f}`: uncovered lines {}", list.join(", ")));
    }
    out.push('\n');
    out
}

/// Which packages the PR coverage run has to test.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoverageScope {
    /// Nothing that compiles changed (docs, CI, agent config, bench): no Rust coverage run.
    None,
    /// The gate's own workflow changed: all packages, as a self-test of the scoping.
    Workspace,
    /// The changed packages and every package that depends on them, transitively. A changed
    /// line is covered by its own tests and by the tests of its dependents.
    Packages(Vec<String>),
}

/// The files that define the gate: a change to one of them is tested against the whole
/// workspace, as a self-test of the scoping.
const GATE_FILES: &[&str] = &[".github/workflows/coverage.yml", "xtask/src/coverage.rs"];

/// Whether `path` cannot change what the Rust test suite covers.
fn is_coverage_neutral(path: &str) -> bool {
    // Markdown under `crates/` or `xtask/` can be compiled into rustdoc (`include_str!`) and
    // belongs to its package; Markdown elsewhere is documentation only.
    [
        "docs/",
        "bench/",
        ".github/",
        ".claude/",
        ".githooks/",
        ".superpowers/",
    ]
    .iter()
    .any(|d| path.starts_with(d))
        || (path.ends_with(".md") && !path.starts_with("crates/") && !path.starts_with("xtask/"))
}

/// Decides the coverage scope of a change from its paths and the workspace packages.
///
/// Diff coverage counts the executable lines a PR adds, and those lie in package sources. A
/// path inside a package directory therefore touches that package; every other path (manifests
/// and the lock file, toolchain pins, protos, shared test data, `fuzz/`, `ui/`) adds no
/// executable line of its own and is ignored here. Whether the rest of the workspace still
/// builds and passes is the job of the `test` and `clippy` checks, not of the coverage gate.
/// This differs on purpose from `precheck`'s workspace-wide list, which decides what a *test or
/// lint* run must cover (a manifest change can break any crate); coverage only needs the crates
/// whose lines changed.
///
/// Dependents come from every dependency kind (normal, dev and build), so a change in a crate
/// that another crate only dev-depends on still runs that crate's tests.
#[must_use]
pub fn coverage_scope(paths: &[String], pkgs: &[crate::precheck::Pkg]) -> CoverageScope {
    let mut touched = std::collections::BTreeSet::new();
    for path in paths.iter().map(|p| p.trim()).filter(|p| !p.is_empty()) {
        if GATE_FILES.contains(&path) {
            return CoverageScope::Workspace;
        }
        if is_coverage_neutral(path) {
            continue;
        }
        // Longest directory first so a nested package wins over its parent.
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
    if touched.is_empty() {
        CoverageScope::None
    } else {
        CoverageScope::Packages(crate::precheck::dependents_closure(&touched, pkgs))
    }
}

/// The paths whose change is tested against the whole workspace in a pull request's test run, as a
/// self-test of the scoping: the workflow that runs the scoped test shards, the actions it uses and
/// its stage helper. An entry ending in `/` is a directory.
const TEST_GATE_PATHS: &[&str] = &[
    ".github/workflows/ci.yml",
    ".github/actions/",
    ".github/scripts/stage-args.py",
    ".github/scripts/shard-filter.py",
];

/// Whether `path` is one of [`TEST_GATE_PATHS`] or inside one of its directories.
fn is_test_gate(path: &str) -> bool {
    TEST_GATE_PATHS
        .iter()
        .any(|gate| path == *gate || (gate.ends_with('/') && path.starts_with(gate)))
}

/// Coverage-neutral directories that Rust tests read as input, with the package whose tests read
/// them (`None`: tests of many packages, so the whole workspace). Coverage ignores them (they add
/// no executable line) but a test run must not: a broken TPC-H query fails
/// `krishiv-exec`'s `yield_discipline` and the planner tests, and `krishiv-cli`'s `check_compat`
/// scans the bench harness.
const SHARED_TEST_INPUTS: &[(&str, Option<&str>)] = &[
    ("bench/queries/", None),
    ("bench/src/", Some("krishiv-cli")),
];

/// Whether `path` is a coverage-neutral input that Rust tests read (`bench/queries/`, `bench/src/`).
/// `ci::rust_relevant` asks this, so a pull request with only such paths still runs the Rust jobs
/// that [`test_scope`] scopes; the two decisions read one list.
#[must_use]
pub fn is_shared_test_input(path: &str) -> bool {
    let path = path.trim();
    SHARED_TEST_INPUTS
        .iter()
        .any(|(dir, _)| path.starts_with(dir))
}

/// Decides the *test run* scope of a pull request (`ci.yml` `changes.scope`): [`coverage_scope`],
/// except that a path that can affect every crate makes it the whole workspace even beside a
/// crate's own change. Such a path is one `precheck` calls workspace-wide (the root manifest and
/// lock file, toolchain and lint configuration, `.cargo/`, `proto/`), a gate file, or any path
/// that is neither coverage-neutral nor inside a package directory (`.config/nextest.toml`,
/// `tests/` goldens, `fuzz/`, `ui/`). A `SHARED_TEST_INPUTS` path adds the package whose tests
/// read it, or the whole workspace. A pull request with only coverage-neutral paths is
/// [`CoverageScope::None`].
#[must_use]
pub fn test_scope(paths: &[String], pkgs: &[crate::precheck::Pkg]) -> CoverageScope {
    let mut readers = std::collections::BTreeSet::new();
    for path in paths.iter().map(|p| p.trim()) {
        for (dir, reader) in SHARED_TEST_INPUTS {
            if path.starts_with(dir) {
                match reader {
                    None => return CoverageScope::Workspace,
                    Some(pkg) => {
                        readers.insert(*pkg);
                    }
                }
            }
        }
    }
    // A reader the workspace does not have (a test fixture's smaller workspace) adds nothing.
    readers.retain(|name| pkgs.iter().any(|pkg| pkg.name == *name));
    let scope = test_scope_of_packages(paths, pkgs);
    if readers.is_empty() {
        return scope;
    }
    match scope {
        CoverageScope::Workspace => CoverageScope::Workspace,
        CoverageScope::None => {
            CoverageScope::Packages(crate::precheck::dependents_closure(&readers, pkgs))
        }
        CoverageScope::Packages(names) => {
            readers.extend(names.iter().map(String::as_str));
            CoverageScope::Packages(crate::precheck::dependents_closure(&readers, pkgs))
        }
    }
}

/// [`test_scope`] before its shared test inputs: the packages the paths touch, or the workspace.
fn test_scope_of_packages(paths: &[String], pkgs: &[crate::precheck::Pkg]) -> CoverageScope {
    let owned = |path: &str| {
        pkgs.iter().any(|pkg| {
            !pkg.dir.is_empty()
                && path
                    .strip_prefix(pkg.dir.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
        })
    };
    let workspace_wide = paths
        .iter()
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
        .any(|path| {
            is_test_gate(path)
                || crate::precheck::is_workspace_wide(path)
                || (!is_coverage_neutral(path) && !owned(path))
        });
    if workspace_wide {
        CoverageScope::Workspace
    } else {
        coverage_scope(paths, pkgs)
    }
}

/// The `rust`, `packages` and `workspace` outputs of a scope: `packages` is `-p a -p b`, empty
/// for the whole workspace; `workspace` is true only for a whole-workspace run (the only run
/// that uploads to Codecov, so a partial run never replaces the carried-forward flag).
#[must_use]
pub fn scope_outputs(scope: &CoverageScope) -> (bool, String, bool) {
    match scope {
        CoverageScope::None => (false, String::new(), false),
        CoverageScope::Workspace => (true, String::new(), true),
        CoverageScope::Packages(names) => (
            true,
            names
                .iter()
                .map(|n| format!("-p {n}"))
                .collect::<Vec<_>>()
                .join(" "),
            false,
        ),
    }
}

/// `xtask coverage-scope [--tests] --base REF [--head REF] [--repo DIR]`: prints and exports to
/// `GITHUB_OUTPUT` `rust=true|false` and `packages=-p a -p b` (empty for the whole workspace),
/// the inputs of the PR coverage run; with `--tests`, of the PR test run ([`test_scope`]).
///
/// # Errors
/// Returns an error for bad flags, a git failure or a cargo metadata failure.
pub fn run_coverage_scope(root: &Path, flags: &[&str]) -> Result<(), String> {
    let tests = flags.contains(&"--tests");
    let flags: Vec<&str> = flags.iter().copied().filter(|f| *f != "--tests").collect();
    let args = crate::policy::DiffArgs::parse(&flags, root)?;
    // Cargo reports absolute manifest paths, so a relative `--repo` must be resolved first.
    let repo = args
        .repo()
        .canonicalize()
        .map_err(|e| format!("cannot resolve --repo {}: {e}", args.repo().display()))?;
    let pkgs = crate::precheck::workspace_packages(&repo)?;
    let paths = args.changed_paths()?;
    let scope = if tests {
        test_scope(&paths, &pkgs)
    } else {
        coverage_scope(&paths, &pkgs)
    };
    let (rust, packages, workspace) = scope_outputs(&scope);
    println!("coverage scope: {scope:?}");
    println!("rust={rust}");
    println!("packages={packages}");
    println!("workspace={workspace}");
    if let Some(path) = std::env::var_os("GITHUB_OUTPUT") {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(path)
            .map_err(|e| format!("cannot open GITHUB_OUTPUT: {e}"))?;
        writeln!(f, "rust={rust}\npackages={packages}\nworkspace={workspace}")
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn coverage_dir(root: &Path) -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR")
        .map_or_else(|| root.join("target"), PathBuf::from)
        .join("coverage")
}

fn cargo() -> Command {
    Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
}

fn run(mut cmd: Command, what: &str) -> Result<(), String> {
    let status = cmd
        .status()
        .map_err(|e| format!("failed to run {what}: {e}"))?;
    status
        .success()
        .then_some(())
        .ok_or_else(|| format!("{what} failed"))
}

/// `llvm-cov export` summary for a run with nothing instrumented.
const EMPTY_SUMMARY: &str = r#"{"data":[{"files":[]}]}"#;

/// Whether `llvm-cov`'s error output says the binaries hold no coverage data.
fn no_coverage_data(stderr: &str) -> bool {
    stderr.contains("failed to load coverage") && stderr.contains("no coverage data found")
}

/// Runs the lcov report. `Ok(false)` when there was no coverage data to report.
fn lcov_report(mut cmd: Command) -> Result<bool, String> {
    let what = "cargo llvm-cov report --lcov";
    let out = cmd
        .stderr(std::process::Stdio::piped())
        .output()
        .map_err(|e| format!("failed to run {what}: {e}"))?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    std::io::Write::write_all(&mut std::io::stderr(), &out.stderr)
        .map_err(|e| format!("failed to print the output of {what}: {e}"))?;
    if out.status.success() {
        Ok(true)
    } else if no_coverage_data(&stderr) {
        Ok(false)
    } else {
        Err(format!("{what} failed"))
    }
}

/// Writes empty reports, so the diff gate sees no added executable lines. For a
/// run where no binary holds instrumented code, for example a new crate whose
/// code and tests are all behind a feature.
fn write_empty_reports(dir: &Path) -> Result<(), String> {
    println!("::warning::coverage: no instrumented code in the selected packages");
    std::fs::write(dir.join("lcov.info"), "")
        .and_then(|()| std::fs::write(dir.join("summary.json"), EMPTY_SUMMARY))
        .map_err(|e| format!("failed to write empty coverage reports: {e}"))?;
    println!("coverage: wrote {}", dir.display());
    Ok(())
}

/// Parsed `xtask coverage` flags.
#[derive(Debug, PartialEq, Eq)]
struct CoverageFlags {
    branch: bool,
    all: bool,
    html: bool,
    /// Keep the instrumented build (`llvm-cov-target`) after the run.
    keep_build: bool,
    packages: Vec<String>,
}

impl CoverageFlags {
    fn parse(flags: &[&str]) -> Result<Self, String> {
        let mut o = Self {
            branch: true,
            all: false,
            html: false,
            keep_build: false,
            packages: Vec::new(),
        };
        let mut it = flags.iter();
        while let Some(f) = it.next() {
            match *f {
                "--no-branch" => o.branch = false,
                "--all-features" => o.all = true,
                "--html" => o.html = true,
                "--keep-build" => o.keep_build = true,
                "-p" | "--package" => {
                    let name = *it.next().ok_or("-p needs a package name")?;
                    if name.contains(['*', '?', '[']) {
                        return Err(format!(
                            "-p takes an exact package name, not the pattern {name}"
                        ));
                    }
                    o.packages.push(name.to_owned());
                }
                other => return Err(format!("unknown flag {other}")),
            }
        }
        Ok(o)
    }
}

/// `--workspace`, or `-p NAME` per package.
fn package_args(packages: &[String]) -> Vec<String> {
    if packages.is_empty() {
        vec!["--workspace".to_owned()]
    } else {
        packages
            .iter()
            .flat_map(|p| ["-p".to_owned(), p.clone()])
            .collect()
    }
}

/// A `--ignore-filename-regex` that keeps only the selected packages' sources in a report, or `None`
/// when no package is selected (the whole workspace). `llvm-cov export` renders every source file the
/// profile mentions, and one of them (`krishiv-io/src/io/beneath.rs`) segfaults the lcov exporter on
/// nightly-2026-08-12, so a `-p` run must not ask for the crates it did not test. A package's directory
/// under `crates/` is its name.
fn ignore_other_crates(crate_dirs: &[String], packages: &[String]) -> Option<String> {
    if packages.is_empty() {
        return None;
    }
    let mut others: Vec<&str> = crate_dirs
        .iter()
        .map(String::as_str)
        .filter(|d| !packages.iter().any(|p| p == d))
        .collect();
    others.sort_unstable();
    (!others.is_empty()).then(|| format!("crates/({})/", others.join("|")))
}

/// The flags of a `cargo llvm-cov report` call before its output path.
fn report_args<'a>(branch: bool, ignore: Option<&'a str>, extra: &[&'a str]) -> Vec<&'a str> {
    let mut args = Vec::new();
    if branch {
        args.push("--branch");
    }
    if let Some(re) = ignore {
        args.extend(["--ignore-filename-regex", re]);
    }
    args.extend_from_slice(extra);
    args
}

/// The directory names under `<root>/crates`.
fn crate_dir_names(root: &Path) -> Vec<String> {
    std::fs::read_dir(root.join("crates"))
        .map(|rd| {
            rd.filter_map(Result::ok)
                .filter(|e| e.path().is_dir())
                .filter_map(|e| e.file_name().into_string().ok())
                .collect()
        })
        .unwrap_or_default()
}

/// The nightly toolchain of branch coverage: pinned like the fuzz and ASan jobs, because a floating
/// `nightly` broke the run (the 2026-10-31 nightly fails to compile `apache-avro` 0.22 with "cycle
/// detected when computing when `ArraySchema` needs async drop"). `KRISHIV_COVERAGE_TOOLCHAIN` overrides it;
/// move the pin together with `coverage-main.yml` and `nightly.yml` once a newer nightly builds the workspace.
const COVERAGE_NIGHTLY: &str = "nightly-2026-08-12";

fn coverage_toolchain() -> String {
    std::env::var("KRISHIV_COVERAGE_TOOLCHAIN").unwrap_or_else(|_| COVERAGE_NIGHTLY.to_owned())
}

/// The instrumented build cargo-llvm-cov makes: `$CARGO_LLVM_COV_TARGET_DIR`, else
/// `<target>/llvm-cov-target`, from those two variables' values.
fn instrumented_build_dir(
    root: &Path,
    llvm_cov_target_dir: Option<std::ffi::OsString>,
    cargo_target_dir: Option<std::ffi::OsString>,
) -> PathBuf {
    llvm_cov_target_dir.map_or_else(
        || {
            cargo_target_dir
                .map_or_else(|| root.join("target"), PathBuf::from)
                .join("llvm-cov-target")
        },
        PathBuf::from,
    )
}

/// Whether the instrumented build stays after a run: `--keep-build`, or in CI, whose coverage
/// jobs measure the folder and remove it themselves.
fn keeps_build(keep_build: bool, ci: bool) -> bool {
    keep_build || ci
}

/// Removes the instrumented build (137 to 191 GB for the workspace: two left behind filled a
/// shared build machine's disk, 2026-11-30). The reports under `<target>/coverage` stay.
fn remove_instrumented_build(dir: &Path) {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => println!("coverage: removed the instrumented build {}", dir.display()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => println!(
            "coverage: could not remove the instrumented build {}: {e}; delete it by hand",
            dir.display()
        ),
    }
}

/// `xtask coverage [--no-branch] [--all-features] [--html] [--keep-build] [-p PACKAGE]...`: runs the
/// suite under `cargo-llvm-cov`, writing `lcov.info` and `summary.json` (and an HTML
/// report) under `<target>/coverage`. Branch coverage needs the nightly
/// toolchain with `llvm-tools-preview`. The instrumented build (`<target>/llvm-cov-target`) is
/// removed when the run ends, passed or failed, unless `--keep-build` is given or `CI` is set.
///
/// # Errors
/// Returns an error for unknown flags or when a cargo step fails.
pub fn run_coverage(root: &Path, flags: &[&str]) -> Result<(), String> {
    let build = instrumented_build_dir(
        root,
        std::env::var_os("CARGO_LLVM_COV_TARGET_DIR"),
        std::env::var_os("CARGO_TARGET_DIR"),
    );
    let ci = std::env::var_os("CI").is_some();
    run_then_clean(flags, &build, ci, |flags| coverage_steps(root, flags))
}

/// Parses `flags`, runs `steps` and then removes `build` (unless kept), whether `steps`
/// passed or failed; returns the result of `steps`.
fn run_then_clean(
    flags: &[&str],
    build: &Path,
    ci: bool,
    steps: impl FnOnce(CoverageFlags) -> Result<(), String>,
) -> Result<(), String> {
    let flags = CoverageFlags::parse(flags)?;
    let keep = keeps_build(flags.keep_build, ci);
    let result = steps(flags);
    if !keep {
        remove_instrumented_build(build);
    }
    result
}

/// The test run and the reports of [`run_coverage`].
fn coverage_steps(root: &Path, flags: CoverageFlags) -> Result<(), String> {
    let CoverageFlags {
        branch,
        all,
        html,
        packages,
        ..
    } = flags;
    let dir = coverage_dir(root);
    std::fs::create_dir_all(&dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    let base = |sub: &[&str]| {
        // `$CARGO` is the pinned toolchain's own binary and would ignore
        // RUSTUP_TOOLCHAIN, so branch mode goes through the rustup proxy.
        let mut c = if branch {
            let mut c = Command::new("cargo");
            c.env("RUSTUP_TOOLCHAIN", coverage_toolchain());
            c
        } else {
            cargo()
        };
        c.args(["llvm-cov"]).args(sub).current_dir(root);
        c
    };
    let mut test = base(&["nextest", "--locked", "--no-tests=pass", "--no-report"]);
    test.args(package_args(&packages));
    if all {
        test.arg("--all-features");
    }
    if branch {
        test.arg("--branch");
    }
    // cargo-llvm-cov's default profile name has `%p`, so nextest's one process per test leaves one profile
    // per test (about 7,300 for the workspace) and fills the disk. `%8m` merges every process's counters
    // online into at most 8 files per binary. A name set by the caller wins.
    if std::env::var_os("LLVM_PROFILE_FILE_NAME").is_none() {
        test.env("LLVM_PROFILE_FILE_NAME", "krishiv-%8m.profraw");
    }
    run(test, "cargo llvm-cov nextest")?;
    let ignore = ignore_other_crates(&crate_dir_names(root), &packages);
    let report = |extra: &[&str], out: &Path| {
        let mut c = base(&["report"]);
        c.args(report_args(branch, ignore.as_deref(), extra))
            .arg(out);
        c
    };
    if !lcov_report(report(&["--lcov", "--output-path"], &dir.join("lcov.info")))? {
        write_empty_reports(&dir)?;
        return run_summary(root, &[]);
    }
    run(
        report(
            &["--json", "--summary-only", "--output-path"],
            &dir.join("summary.json"),
        ),
        "cargo llvm-cov report --json",
    )?;
    if html {
        run(
            report(&["--html", "--output-dir"], &dir.join("html")),
            "cargo llvm-cov report --html",
        )?;
    }
    println!("coverage: wrote {}", dir.display());
    run_summary(root, &[])
}

/// `xtask coverage-summary [--markdown] [--json] [PATH]`: per-crate line and
/// branch percentages from `summary.json`.
///
/// # Errors
/// Returns an error when the summary cannot be read or parsed.
pub fn run_summary(root: &Path, flags: &[&str]) -> Result<(), String> {
    let (mut markdown, mut json, mut path) =
        (false, false, coverage_dir(root).join("summary.json"));
    let (mut check, mut previous) = (None, None);
    let mut it = flags.iter();
    while let Some(f) = it.next() {
        match *f {
            "--markdown" => markdown = true,
            "--json" => json = true,
            "--check" => check = Some(PathBuf::from(it.next().ok_or("--check needs a file")?)),
            "--previous" => {
                previous = Some(PathBuf::from(it.next().ok_or("--previous needs a file")?));
            }
            p if !p.starts_with("--") => path = PathBuf::from(p),
            other => return Err(format!("unknown flag {other}")),
        }
    }
    let text = std::fs::read_to_string(&path).map_err(|e| {
        format!(
            "cannot read {} (run `cargo xtask coverage` first): {e}",
            path.display()
        )
    })?;
    let map = summarize(&text)?;
    if json {
        let obj: serde_json::Map<String, serde_json::Value> = map
            .iter()
            .map(|(k, c)| {
                (k.clone(), serde_json::json!({ "line_pct": c.lines.percent(), "branch_pct": c.branches.percent() }))
            })
            .collect();
        println!("{}", serde_json::Value::Object(obj));
    } else {
        print!("{}", render_summary(&map, markdown));
    }
    let Some(floors) = check else {
        return Ok(());
    };
    let floors_text = std::fs::read_to_string(&floors)
        .map_err(|e| format!("cannot read {}: {e}", floors.display()))?;
    // The previous nightly's summary is optional: a first run, or an expired artifact, has none.
    let before = match previous.map(|p| std::fs::read_to_string(&p).map(|t| (p, t))) {
        Some(Ok((_, text))) => Some(summarize(&text)?),
        Some(Err(e)) => {
            println!("no previous summary to compare the total with ({e})");
            None
        }
        None => None,
    };
    let report = check_floors(&map, &floors_text, before.as_ref())?;
    for note in &report.notes {
        println!("note: {note}");
    }
    for failure in &report.failures {
        println!("FAIL: {failure}");
    }
    if report.failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{} coverage check(s) failed against {}",
            report.failures.len(),
            floors.display()
        ))
    }
}

/// `xtask diff-coverage --base REF [--head REF] [--lcov PATH[:PREFIX]]... [--fail-under PCT]`:
/// coverage of the lines a PR adds, appended to the step summary in CI. `--lcov`
/// may repeat (Rust llvm-cov and Python coverage.py tracefiles are merged; the
/// threshold applies to the union, so CI gates each language in its own
/// invocation, which keeps a well-covered diff in one from masking the other). With
/// `--fail-under`, fails when fewer than `PCT`% of the added executable lines
/// ran (the merge gate is 90%).
///
/// # Errors
/// Returns an error for bad flags, a missing tracefile or a git failure.
pub fn run_diff_coverage(root: &Path, flags: &[&str]) -> Result<(), String> {
    let mut lcovs: Vec<(PathBuf, String)> = Vec::new();
    let mut fail_under = None;
    let mut rest = Vec::new();
    let mut it = flags.iter();
    while let Some(f) = it.next() {
        if *f == "--lcov" {
            lcovs.push(parse_lcov_spec(it.next().ok_or("--lcov needs a value")?)?);
        } else if *f == "--fail-under" {
            let v = it.next().ok_or("--fail-under needs a percentage")?;
            let pct: u64 = v
                .parse()
                .ok()
                .filter(|p| *p <= 100)
                .ok_or_else(|| format!("--fail-under expects 0..=100, got {v}"))?;
            fail_under = Some(pct);
        } else {
            rest.push(*f);
        }
    }
    let args = crate::policy::DiffArgs::parse(&rest, root)?;
    if lcovs.is_empty() {
        lcovs.push((coverage_dir(root).join("lcov.info"), String::new()));
    }
    let root_str = root.display().to_string();
    let mut parts = Vec::new();
    for (path, prefix) in lcovs {
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        parts.push((parse_lcov(&text), prefix));
    }
    let diff = args.unified_zero_diff()?;
    let d = diff_coverage(
        &parse_added_lines(&diff),
        &merge_lcov(&parts, &root_str),
        &root_str,
    );
    let md = render_diff(&d);
    print!("{md}");
    if let Some(path) = std::env::var_os("GITHUB_STEP_SUMMARY") {
        use std::io::Write;
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(path)
        {
            let _ = writeln!(f, "{md}");
        }
    }
    match fail_under {
        Some(min) if !d.meets(min) => Err(format!(
            "diff coverage {} of {} added lines is below {min}%; add tests for the uncovered lines listed above",
            d.covered, d.total
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::{crate_dir_names, ignore_other_crates, report_args};

    #[test]
    fn a_package_run_ignores_the_other_crates_sources() {
        let dirs: Vec<String> = ["krishiv-io", "krishiv-server", "krishiv-cli"]
            .map(String::from)
            .to_vec();
        let pkgs = |p: &[&str]| p.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        assert_eq!(ignore_other_crates(&dirs, &[]), None);
        assert_eq!(
            ignore_other_crates(&dirs, &pkgs(&["krishiv-server", "krishiv-cli"])),
            Some("crates/(krishiv-io)/".to_owned())
        );
        assert_eq!(
            ignore_other_crates(
                &dirs,
                &pkgs(&["krishiv-io", "krishiv-server", "krishiv-cli"])
            ),
            None
        );
    }
    #[test]
    fn report_flags_carry_branch_and_the_ignore_regex() {
        assert_eq!(report_args(false, None, &["--lcov"]), ["--lcov"]);
        assert_eq!(
            report_args(true, Some("crates/(a)/"), &["--json"]),
            [
                "--branch",
                "--ignore-filename-regex",
                "crates/(a)/",
                "--json"
            ]
        );
    }

    #[test]
    fn crate_dir_names_lists_only_directories() {
        let root = tempfile::tempdir().expect("tempdir");
        let crates = root.path().join("crates");
        std::fs::create_dir_all(crates.join("krishiv-io")).expect("mkdir");
        std::fs::write(crates.join("README.md"), "x").expect("write");
        assert_eq!(crate_dir_names(root.path()), ["krishiv-io"]);
        let empty = tempfile::tempdir().expect("tempdir");
        assert!(crate_dir_names(empty.path()).is_empty());
    }

    #[test]
    fn coverage_flags_collect_packages() {
        let f = super::CoverageFlags::parse(&["--no-branch", "-p", "a", "--package", "b"]).unwrap();
        assert!(!f.branch && !f.all && !f.html);
        assert_eq!(super::package_args(&f.packages), ["-p", "a", "-p", "b"]);
        assert_eq!(super::package_args(&[]), ["--workspace"]);
        assert!(super::CoverageFlags::parse(&["-p"]).is_err());
        assert!(super::CoverageFlags::parse(&["-p", "krishiv-ser*"]).is_err());
        assert!(super::CoverageFlags::parse(&["--bogus"]).is_err());
        assert!(
            super::CoverageFlags::parse(&["--all-features", "--html"])
                .unwrap()
                .html
        );
    }

    #[test]
    fn the_instrumented_build_goes_unless_kept_or_in_ci() {
        assert!(!super::CoverageFlags::parse(&[]).unwrap().keep_build);
        assert!(
            super::CoverageFlags::parse(&["--keep-build"])
                .unwrap()
                .keep_build
        );
        assert!(!super::keeps_build(false, false));
        assert!(super::keeps_build(true, false));
        assert!(super::keeps_build(false, true));
        let dir = tempfile::tempdir().unwrap();
        let build = dir.path().join("llvm-cov-target");
        std::fs::create_dir_all(build.join("debug/deps")).unwrap();
        std::fs::write(build.join("debug/deps/t-0123456789abcdef"), b"x").unwrap();
        super::remove_instrumented_build(&build);
        assert!(!build.exists());
        // Gone already: nothing to do, no error.
        super::remove_instrumented_build(&build);
        // Not a directory: reported, not an error.
        let file = dir.path().join("a-file");
        std::fs::write(&file, b"x").unwrap();
        super::remove_instrumented_build(&file);
        assert!(file.exists());
    }

    #[test]
    fn the_instrumented_build_folder_follows_the_environment() {
        let root = Path::new("/w");
        assert_eq!(
            instrumented_build_dir(root, None, None),
            Path::new("/w/target/llvm-cov-target")
        );
        assert_eq!(
            instrumented_build_dir(root, None, Some("/t".into())),
            Path::new("/t/llvm-cov-target")
        );
        assert_eq!(
            instrumented_build_dir(root, Some("/c".into()), Some("/t".into())),
            Path::new("/c")
        );
    }

    #[test]
    fn a_run_removes_the_instrumented_build_passed_or_failed() {
        let dir = tempfile::tempdir().unwrap();
        let build = dir.path().join("llvm-cov-target");
        let make = || std::fs::create_dir_all(&build).unwrap();
        make();
        assert_eq!(
            run_then_clean(&[], &build, false, |_| Err("tests failed".into())),
            Err("tests failed".to_owned())
        );
        assert!(!build.exists());
        make();
        assert_eq!(run_then_clean(&[], &build, false, |_| Ok(())), Ok(()));
        assert!(!build.exists());
        make();
        run_then_clean(&["--keep-build"], &build, false, |_| Ok(())).unwrap();
        assert!(build.exists());
        run_then_clean(&[], &build, true, |_| Ok(())).unwrap();
        assert!(build.exists());
        // A bad flag stops before any step and leaves the build alone.
        assert!(run_then_clean(&["--bogus"], &build, false, |_| Ok(())).is_err());
        assert!(build.exists());
        assert!(run_coverage(dir.path(), &["--bogus"]).is_err());
    }

    use super::*;

    const EXPORT: &str = r#"{"data":[{"files":[
      {"filename":"/w/crates/a/src/lib.rs","summary":{"lines":{"count":10,"covered":9},"branches":{"count":4,"covered":2}}},
      {"filename":"/w/crates/a/src/x.rs","summary":{"lines":{"count":10,"covered":1},"branches":{"count":0,"covered":0}}},
      {"filename":"/w/xtask/src/main.rs","summary":{"lines":{"count":4,"covered":4},"branches":{"count":0,"covered":0}}},
      {"filename":"/w/build.rs","summary":{"lines":{"count":9,"covered":9},"branches":{"count":0,"covered":0}}}
    ]}]}"#;

    #[test]
    fn crates_are_named_from_paths() {
        assert_eq!(
            crate_of("/w/crates/krishiv-sql/src/a.rs").as_deref(),
            Some("krishiv-sql")
        );
        assert_eq!(crate_of("/w/xtask/src/a.rs").as_deref(), Some("xtask"));
        assert_eq!(crate_of("/w/build.rs"), None);
    }

    #[test]
    fn summary_aggregates_per_crate() {
        let m = summarize(EXPORT).unwrap_or_default();
        assert_eq!(m.len(), 2);
        let a = m["a"];
        assert_eq!(
            a.lines,
            Counts {
                covered: 10,
                total: 20
            }
        );
        assert_eq!(a.branches.percent(), Some(50.0));
        assert_eq!(m["xtask"].branches.percent(), None);
        assert!(summarize("{}").is_err());
        let text = render_summary(&m, false);
        assert!(text.contains("a ") && text.contains("50.0%") && text.contains("TOTAL"));
        assert!(render_summary(&m, true).contains("| xtask | 100.0% | - |"));
    }

    #[test]
    fn floors_fail_a_crate_under_an_enforced_floor_and_note_the_rest() {
        let m = summarize(EXPORT).unwrap_or_default();
        // `a` is at 50.0% and `xtask` at 100.0%.
        let ok = check_floors(
            &m,
            r#"{"crates": {"a": {"floor": 49.0}, "xtask": {"floor": 100.0}}}"#,
            None,
        )
        .unwrap();
        assert_eq!(ok, FloorReport::default());
        let r = check_floors(
            &m,
            r#"{"crates": {"a": {"floor": 60.0}, "xtask": {"floor": 101.0, "enforce": false}, "gone": {"floor": 1.0}}}"#,
            None,
        )
        .unwrap();
        assert_eq!(
            r.failures,
            [
                "a: 50.0% is under its floor 60.0%",
                "gone: no line coverage data (floor 1.0%)"
            ]
        );
        assert_eq!(r.notes, ["xtask: 100.0% is under its floor 101.0%"]);
        // A floors file with no crates enforces nothing.
        assert_eq!(
            check_floors(&m, "{}", None).unwrap(),
            FloorReport::default()
        );
        assert!(check_floors(&m, "[]", None).is_ok());
        assert!(check_floors(&m, "not json", None).is_err());
        assert!(check_floors(&m, r#"{"crates": {"a": {}}}"#, None).is_err());
        assert!(check_floors(&m, r#"{"crates": 3}"#, None).is_err());
        assert!(check_floors(&m, r#"{"total_drop_max": "x"}"#, None).is_err());
    }

    #[test]
    fn the_total_may_fall_only_by_the_allowed_points() {
        let now = summarize(EXPORT).unwrap_or_default();
        let at = |covered: u64| {
            let mut m = now.clone();
            m.get_mut("a").unwrap().lines = Counts { covered, total: 20 };
            m
        };
        // The total is (10 + 4) / (20 + 4) = 58.33%.
        let same = check_floors(&now, "{}", Some(&now)).unwrap();
        assert!(same.failures.is_empty());
        // Before: a at 11/20 -> (11 + 4) / 24 = 62.50%, a drop of 4.17 points.
        let r = check_floors(&now, "{}", Some(&at(11))).unwrap();
        assert_eq!(r.failures.len(), 1, "{r:?}");
        assert!(r.failures[0].starts_with("total line coverage fell from 62.50% to 58.33%"));
        // The same drop is fine when the file allows 5 points; a rise never fails.
        let lenient = r#"{"total_drop_max": 5.0}"#;
        assert!(
            check_floors(&now, lenient, Some(&at(11)))
                .unwrap()
                .failures
                .is_empty()
        );
        assert!(
            check_floors(&now, "{}", Some(&at(0)))
                .unwrap()
                .failures
                .is_empty()
        );
        // A drop of exactly the allowed points passes, whatever the floating-point rounding:
        // 802/1000 lines before and 800/1000 now is 80.2 - 80.0 = 0.20000000000000284.
        let total = |covered: u64| {
            let mut m = BTreeMap::new();
            m.insert(
                "a".to_owned(),
                CrateCov {
                    lines: Counts {
                        covered,
                        total: 1000,
                    },
                    branches: Counts::default(),
                },
            );
            m
        };
        let edge = check_floors(&total(800), "{}", Some(&total(802))).unwrap();
        assert!(edge.failures.is_empty(), "{edge:?}");
        let over = check_floors(&total(799), "{}", Some(&total(802))).unwrap();
        assert_eq!(over.failures.len(), 1, "{over:?}");
    }

    #[test]
    fn the_summary_command_fails_on_a_floor_and_reads_the_previous_summary() {
        let dir = std::env::temp_dir().join(format!("krishiv-cov-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = |name: &str, text: &str| {
            let p = dir.join(name);
            std::fs::write(&p, text).unwrap();
            p.to_string_lossy().into_owned()
        };
        let summary = file("summary.json", EXPORT);
        let higher = file(
            "previous.json",
            &EXPORT.replace("\"covered\":1}", "\"covered\":9}"),
        );
        let met = file("met.json", r#"{"crates": {"a": {"floor": 50.0}}}"#);
        let missed = file("missed.json", r#"{"crates": {"a": {"floor": 51.0}}}"#);
        let root = Path::new(".");
        let run = |flags: &[&str]| run_summary(root, flags);
        assert!(run(&[&summary, "--check", &met]).is_ok());
        let e = run(&[&summary, "--check", &missed]).unwrap_err();
        assert!(e.contains("1 coverage check(s) failed"), "{e}");
        // The previous summary has more lines covered: the total fell by more than 0.2 points.
        assert!(run(&[&summary, "--check", &met, "--previous", &higher]).is_err());
        // A missing previous summary is no failure; a missing floors file or flag value is.
        let gone = dir.join("none.json").to_string_lossy().into_owned();
        assert!(run(&[&summary, "--check", &met, "--previous", &gone]).is_ok());
        assert!(run(&[&summary, "--check", &gone]).is_err());
        assert!(run(&[&summary, "--check"]).is_err());
        assert!(run(&[&summary, "--previous"]).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn diff_coverage_counts_only_instrumented_added_lines() {
        let lcov = parse_lcov(
            "SF:/w/crates/a/src/lib.rs\nDA:1,3\nDA:2,0\nDA:3,0\nDA:5,1\nend_of_record\n",
        );
        let diff = "+++ b/crates/a/src/lib.rs\n@@ -1,0 +2,2 @@\n+x\n+y\n@@ -9 +5 @@\n-a\n+b\n+++ b/README.md\n@@ -1 +1 @@\n";
        let added = parse_added_lines(diff);
        assert_eq!(added["crates/a/src/lib.rs"], vec![2, 3, 5]);
        let d = diff_coverage(&added, &lcov, "/w");
        assert_eq!((d.covered, d.total), (1, 3));
        assert_eq!(d.uncovered["crates/a/src/lib.rs"], vec![2, 3]);
        let md = render_diff(&d);
        assert!(
            md.contains("1 of 3") && md.contains("33.3%") && md.contains("uncovered lines 2, 3")
        );
    }

    #[test]
    fn lcov_specs_split_path_and_prefix() {
        assert_eq!(
            parse_lcov_spec("a/lcov.info").unwrap(),
            (PathBuf::from("a/lcov.info"), String::new())
        );
        assert_eq!(
            parse_lcov_spec("py.lcov:/bench/").unwrap(),
            (PathBuf::from("py.lcov"), "bench".to_owned())
        );
        for (bad, want) in [
            (":bench", "empty path"),
            ("x:../y", "plain repository-relative"),
            ("x:a/../b", "plain repository-relative"),
        ] {
            let e = parse_lcov_spec(bad).unwrap_err();
            assert!(e.contains(want), "{bad}: {e}");
        }
    }

    #[test]
    fn sf_paths_are_made_repository_relative() {
        assert_eq!(
            normalize_sf("/w/crates/a/lib.rs", "/w", ""),
            "crates/a/lib.rs"
        );
        assert_eq!(normalize_sf("/w/x.py", "/w/", ""), "x.py");
        // The root must end at a path boundary.
        assert_eq!(normalize_sf("/wx/y.py", "/w", ""), "/wx/y.py");
        assert_eq!(
            normalize_sf("src/krishiv_bench/a.py", "/w", "bench"),
            "bench/src/krishiv_bench/a.py"
        );
        assert_eq!(
            normalize_sf("./krishiv/a.py", "/w", "python"),
            "python/krishiv/a.py"
        );
        assert_eq!(
            normalize_sf("python/krishiv/a.py", "/w", ""),
            "python/krishiv/a.py"
        );
        assert_eq!(
            normalize_sf("/usr/lib/a.py", "/w", "bench"),
            "/usr/lib/a.py"
        );
    }

    #[test]
    fn rust_and_python_tracefiles_merge_and_gate() {
        let rust = parse_lcov("SF:/w/crates/a/src/lib.rs\nDA:1,1\nDA:2,0\nend_of_record\n");
        let bench = parse_lcov("SF:src/krishiv_bench/a.py\nDA:1,1\nDA:2,0\nend_of_record\n");
        let again = parse_lcov("SF:/w/bench/src/krishiv_bench/a.py\nDA:2,3\nend_of_record\n");
        let merged = merge_lcov(
            &[
                (rust, String::new()),
                (bench, "bench".to_owned()),
                (again, String::new()),
            ],
            "/w",
        );
        assert_eq!(merged.len(), 2);
        assert_eq!(merged["bench/src/krishiv_bench/a.py"][&2], 3);
        let diff = "+++ b/crates/a/src/lib.rs\n@@ -0,0 +1,2 @@\n+a\n+b\n+++ b/bench/src/krishiv_bench/a.py\n@@ -0,0 +1,3 @@\n+a\n+b\n+c\n";
        let d = diff_coverage(&parse_added_lines(diff), &merged, "/w");
        // Python line 3 has no DA record (not executable), so it is not counted;
        // Python line 2 was hit via the second tracefile.
        assert_eq!((d.covered, d.total), (3, 4));
        assert_eq!(d.uncovered["crates/a/src/lib.rs"], vec![2]);
    }

    #[test]
    fn diff_coverage_skips_generated_files() {
        let lcov = parse_lcov(
            "SF:/w/crates/a/src/proto/x.pb.rs\nDA:1,0\nend_of_record\nSF:/w/crates/a/src/lib.rs\nDA:1,1\nend_of_record\n",
        );
        let diff = "+++ b/crates/a/src/proto/x.pb.rs\n@@ -0,0 +1 @@\n+x\n+++ b/crates/a/src/lib.rs\n@@ -0,0 +1 @@\n+y\n";
        let d = diff_coverage(&parse_added_lines(diff), &lcov, "/w");
        assert_eq!((d.covered, d.total), (1, 1));
        assert!(d.uncovered.is_empty());
    }

    #[test]
    fn empty_diff_is_not_a_division_by_zero() {
        assert!(
            render_diff(&DiffCov::default()).contains("0 of 0 added executable lines covered (-)")
        );
    }

    #[cfg(unix)]
    #[test]
    fn the_lcov_report_tolerates_only_missing_coverage_data() {
        let sh = |script: &str| {
            let mut c = Command::new("sh");
            c.args(["-c", script]);
            c
        };
        assert_eq!(lcov_report(sh("exit 0")), Ok(true));
        let empty = "echo 'failed to load coverage: no coverage data found' >&2; exit 1";
        assert_eq!(lcov_report(sh(empty)), Ok(false));
        let other = lcov_report(sh("echo 'disk full' >&2; exit 1"));
        assert_eq!(other, Err("cargo llvm-cov report --lcov failed".to_owned()));
        let missing = lcov_report(Command::new("/nonexistent/cargo"));
        assert!(missing.is_err_and(|e| e.starts_with("failed to run")));
    }

    #[test]
    fn empty_reports_hold_no_lines_and_summarize_to_nothing() {
        let dir = tempfile::tempdir().unwrap();
        write_empty_reports(dir.path()).unwrap();
        let read = |name: &str| std::fs::read_to_string(dir.path().join(name)).unwrap();
        assert!(parse_lcov(&read("lcov.info")).is_empty());
        assert!(summarize(&read("summary.json")).unwrap().is_empty());
        assert!(write_empty_reports(&dir.path().join("absent")).is_err());
    }

    #[test]
    fn only_a_report_with_no_coverage_data_is_empty() {
        assert!(no_coverage_data(
            "error: failed to load coverage: 'a, b': no coverage data found\n"
        ));
        assert!(!no_coverage_data(
            "error: failed to load coverage: 'a': malformed instrumentation profile data\n"
        ));
        let empty = serde_json::from_str::<serde_json::Value>(EMPTY_SUMMARY).unwrap();
        assert!(empty["data"][0]["files"].as_array().unwrap().is_empty());
    }

    #[test]
    fn diff_coverage_threshold() {
        let d = |covered, total| DiffCov {
            covered,
            total,
            uncovered: BTreeMap::new(),
        };
        assert!(d(0, 0).meets(90));
        assert!(d(9, 10).meets(90));
        assert!(!d(8, 10).meets(90));
        assert!(d(899, 999).meets(90) == (899 * 100 >= 90 * 999));
        assert!(d(1, 1).meets(100));
        assert!(d(0, 5).meets(0));
    }

    fn pkg(name: &str, dir: &str, deps: &[&str]) -> crate::precheck::Pkg {
        crate::precheck::Pkg {
            name: name.to_owned(),
            dir: dir.to_owned(),
            deps: deps.iter().map(|d| (*d).to_owned()).collect(),
        }
    }

    fn paths(p: &[&str]) -> Vec<String> {
        p.iter().map(|s| (*s).to_owned()).collect()
    }

    fn workspace() -> Vec<crate::precheck::Pkg> {
        vec![
            pkg("krishiv-common", "crates/krishiv-common", &[]),
            pkg("krishiv-exec", "crates/krishiv-exec", &["krishiv-common"]),
            pkg(
                "krishiv-session",
                "crates/krishiv-session",
                &["krishiv-exec"],
            ),
            pkg("krishiv-ui", "crates/krishiv-ui", &[]),
            pkg("xtask", "xtask", &["krishiv-common"]),
        ]
    }

    #[test]
    fn docs_and_ci_only_changes_need_no_coverage_run() {
        let s = super::coverage_scope(
            &paths(&[
                "docs/guide.md",
                ".github/workflows/ci.yml",
                "README.md",
                "bench/src/krishiv_bench/run.py",
                ".claude/agents/x.md",
            ]),
            &workspace(),
        );
        assert_eq!(s, super::CoverageScope::None);
        assert_eq!(
            super::coverage_scope(&[], &workspace()),
            super::CoverageScope::None
        );
        assert_eq!(
            super::coverage_scope(&paths(&["  "]), &workspace()),
            super::CoverageScope::None
        );
    }

    #[test]
    fn a_change_selects_the_package_and_its_dependents() {
        let s = super::coverage_scope(&paths(&["crates/krishiv-exec/src/lib.rs"]), &workspace());
        assert_eq!(
            s,
            super::CoverageScope::Packages(vec![
                "krishiv-exec".to_owned(),
                "krishiv-session".to_owned()
            ])
        );
        let leaf = super::coverage_scope(&paths(&["crates/krishiv-ui/src/a.rs"]), &workspace());
        assert_eq!(
            leaf,
            super::CoverageScope::Packages(vec!["krishiv-ui".to_owned()])
        );
    }

    #[test]
    fn markdown_inside_a_crate_belongs_to_the_crate() {
        let s = super::coverage_scope(&paths(&["crates/krishiv-ui/README.md"]), &workspace());
        assert_eq!(
            s,
            super::CoverageScope::Packages(vec!["krishiv-ui".to_owned()])
        );
        let x = super::coverage_scope(&paths(&["xtask/NOTES.md"]), &workspace());
        assert_eq!(x, super::CoverageScope::Packages(vec!["xtask".to_owned()]));
    }

    #[test]
    fn a_workspace_wide_path_beside_a_crate_tests_the_workspace() {
        for p in [
            "Cargo.lock",
            "Cargo.toml",
            "rust-toolchain.toml",
            ".cargo/config.toml",
            "proto/krishiv/plan/v1/plan.proto",
            ".config/nextest.toml",
            "tests/spark-golden/known-failures.json",
            "fuzz/fuzz_targets/a.rs",
            ".github/workflows/ci.yml",
            ".github/actions/setup-rust/action.yml",
            ".github/scripts/stage-args.py",
        ] {
            assert_eq!(
                super::test_scope(&paths(&["crates/krishiv-ui/src/a.rs", p]), &workspace()),
                super::CoverageScope::Workspace,
                "{p}"
            );
        }
    }

    #[test]
    fn shared_test_inputs_stay_in_the_test_scope() {
        let mut ws = workspace();
        ws.push(pkg(
            "krishiv-cli",
            "crates/krishiv-cli",
            &["krishiv-session"],
        ));
        // A query file is read by the tests of many packages: the whole workspace, even beside a
        // crate's own change.
        assert_eq!(
            super::test_scope(
                &paths(&["bench/queries/tpch/q01.sql", "crates/krishiv-ui/src/a.rs"]),
                &ws
            ),
            super::CoverageScope::Workspace
        );
        // The bench harness is read by krishiv-cli's check_compat.
        assert_eq!(
            super::test_scope(&paths(&["bench/src/krishiv_bench/run.py"]), &ws),
            super::CoverageScope::Packages(vec!["krishiv-cli".to_owned()])
        );
        assert_eq!(
            super::test_scope(
                &paths(&[
                    "bench/src/krishiv_bench/run.py",
                    "crates/krishiv-ui/src/a.rs"
                ]),
                &ws
            ),
            super::CoverageScope::Packages(vec!["krishiv-cli".to_owned(), "krishiv-ui".to_owned()])
        );
        // Other bench paths and coverage itself are unchanged.
        assert_eq!(
            super::test_scope(&paths(&["bench/README.md", "bench/baselines/x.json"]), &ws),
            super::CoverageScope::None
        );
        assert_eq!(
            super::coverage_scope(&paths(&["bench/queries/tpch/q01.sql"]), &ws),
            super::CoverageScope::None
        );
        // ci.yml reads the test scope only when `changes.rust` is true: a bench-only pull request
        // whose test scope is not empty must also be Rust-relevant, or its tests are skipped.
        for list in [
            &["bench/queries/tpch/q01.sql"][..],
            &["bench/queries/export_queries.py"],
            &["bench/src/krishiv_bench/run.py"],
            &["bench/README.md"],
            &["bench/baselines/x.json", "bench/README.md"],
            &["bench/src/krishiv_bench/run.py", "bench/README.md"],
        ] {
            let scoped = super::test_scope(&paths(list), &ws) != super::CoverageScope::None;
            assert_eq!(
                crate::ci::rust_relevant(list.iter().copied()),
                scoped,
                "{list:?}"
            );
        }
    }

    #[test]
    fn a_test_run_otherwise_scopes_as_coverage() {
        assert_eq!(
            super::test_scope(
                &paths(&[
                    "crates/krishiv-exec/src/lib.rs",
                    "crates/krishiv-exec/Cargo.toml",
                    "docs/guide.md",
                    ".github/workflows/nightly.yml",
                    ".github/scripts/wheel-test.sh",
                    ".github/actionsX/a.yml",
                ]),
                &workspace()
            ),
            super::CoverageScope::Packages(vec![
                "krishiv-exec".to_owned(),
                "krishiv-session".to_owned()
            ])
        );
        assert_eq!(
            super::test_scope(&paths(&["docs/guide.md"]), &workspace()),
            super::CoverageScope::None
        );
    }

    #[test]
    fn paths_outside_every_package_add_no_executable_lines() {
        for p in [
            "Cargo.lock",
            "Cargo.toml",
            "rust-toolchain.toml",
            "proto/krishiv/plan/v1/plan.proto",
            "tests/spark-golden/known-failures.json",
            "fuzz/fuzz_targets/a.rs",
        ] {
            assert_eq!(
                super::coverage_scope(&paths(&[p]), &workspace()),
                super::CoverageScope::None,
                "{p}"
            );
            assert_eq!(
                super::coverage_scope(&paths(&["crates/krishiv-ui/src/a.rs", p]), &workspace()),
                super::CoverageScope::Packages(vec!["krishiv-ui".to_owned()]),
                "{p}"
            );
        }
    }

    #[test]
    fn changing_the_gate_workflow_tests_the_whole_workspace() {
        assert_eq!(
            super::coverage_scope(
                &paths(&[
                    "crates/krishiv-ui/src/a.rs",
                    ".github/workflows/coverage.yml"
                ]),
                &workspace()
            ),
            super::CoverageScope::Workspace
        );
    }

    #[test]
    fn the_gate_sources_test_the_whole_workspace() {
        assert_eq!(
            super::coverage_scope(&paths(&["xtask/src/coverage.rs"]), &workspace()),
            super::CoverageScope::Workspace
        );
    }

    #[test]
    fn a_source_change_with_a_root_manifest_change_selects_only_the_source_packages() {
        let s = super::coverage_scope(
            &paths(&["Cargo.toml", "crates/krishiv-ui/src/a.rs", "Cargo.lock"]),
            &workspace(),
        );
        assert_eq!(
            s,
            super::CoverageScope::Packages(vec!["krishiv-ui".to_owned()])
        );
    }

    #[test]
    fn dev_and_build_dependency_edges_select_their_dependents() {
        let metadata = r#"{"packages":[
            {"name":"core","manifest_path":"/r/crates/core/Cargo.toml",
             "dependencies":[]},
            {"name":"tester","manifest_path":"/r/crates/tester/Cargo.toml",
             "dependencies":[{"name":"core","kind":"dev"}]},
            {"name":"codegen","manifest_path":"/r/crates/codegen/Cargo.toml",
             "dependencies":[{"name":"core","kind":"build"}]},
            {"name":"alone","manifest_path":"/r/crates/alone/Cargo.toml",
             "dependencies":[]}]}"#;
        let pkgs = crate::precheck::parse_packages(metadata, std::path::Path::new("/r")).unwrap();
        let s = super::coverage_scope(&paths(&["crates/core/src/lib.rs"]), &pkgs);
        assert_eq!(
            s,
            super::CoverageScope::Packages(vec![
                "codegen".to_owned(),
                "core".to_owned(),
                "tester".to_owned()
            ])
        );
    }

    #[test]
    fn a_nested_package_wins_over_its_parent() {
        let mut ws = workspace();
        ws.push(pkg("inner", "crates/krishiv-ui/inner", &[]));
        let s = super::coverage_scope(&paths(&["crates/krishiv-ui/inner/src/a.rs"]), &ws);
        assert_eq!(s, super::CoverageScope::Packages(vec!["inner".to_owned()]));
    }

    #[test]
    fn scope_outputs_name_the_packages() {
        assert_eq!(
            super::scope_outputs(&super::CoverageScope::None),
            (false, String::new(), false)
        );
        assert_eq!(
            super::scope_outputs(&super::CoverageScope::Workspace),
            (true, String::new(), true)
        );
        assert_eq!(
            super::scope_outputs(&super::CoverageScope::Packages(vec![
                "a".to_owned(),
                "b".to_owned()
            ])),
            (true, "-p a -p b".to_owned(), false)
        );
    }
}
