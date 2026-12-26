// SPDX-License-Identifier: Apache-2.0
//! The function x type coverage census (FN-CENSUS). Every Spark matrix case that probes an
//! argument type (`kind` = `<seed>:type:<type>@arg<i>`) is analyzed with the production registry
//! under its release's profile, and each (function, argument, type) unit is one of:
//!
//! - `W`: Krishiv analyzes it as Spark does;
//! - `R`: Spark refuses it at analysis, and Krishiv raises the same error class (any class
//!   where Spark's is not stable API);
//! - `G`: a Krishiv gap (any case of the unit differs, in either ANSI mode);
//! - `N`: the function is not implemented (no registry entry, and no case resolves);
//! - `-`: the matrix has no case, so it is not measured.
//!
//! "Works" means analysis (types, nullability, error class), not values. The table per release is
//! `tests/fixtures/analysis/fn-census/spark-<version>.json` and the summary page is
//! `docs/reference/sql/coverage.md`; both must match the run. Every function with a `G` or `N`
//! unit needs a written reason in `fn-census/reasons.json`.
//!
//! `KRISHIV_UPDATE_MANIFEST=1` rewrites the tables and the page.
#![forbid(unsafe_code)]
#![expect(clippy::unwrap_used, reason = "test helpers sit outside #[test] fns")]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::PathBuf;

use krishiv_functions::registry::{Lookup, builtins, is_grammar_only};
use krishiv_functions::signature::SparkProfile;
use krishiv_testkit::fn_matrix::{Expected, FnMatrix, MatrixCase};
use serde_json::{Value, json};

mod analyze_case;

use analyze_case::{analyze, verdict};

/// Version of the table files. COMPAT-VER reads `spark`, `unit` and `totals`.
const FORMAT_VERSION: u64 = 1;

/// What one count in `totals` is, the same for every release.
const UNIT: &str = "function, argument position and argument type";

/// Each release line and the patch whose matrix it is measured against.
const RELEASES: [(SparkProfile, &str); 5] = [
    (SparkProfile::V3_5, "3.5.9"),
    (SparkProfile::V4_0, "4.0.5"),
    (SparkProfile::V4_1, "4.1.4"),
    (SparkProfile::V4_2, "4.2.1"),
    (SparkProfile::V4_3, "4.3.0"),
];

/// Argument types Spark has that no matrix probes.
const UNPROBED_TYPES: &str = "TIME, VARIANT, collated strings, nanosecond timestamps, geometry, \
                              geography and calendar intervals";

/// The four measured outcomes, in the order the page lists them.
const OUTCOMES: [(char, &str); 4] = [
    ('W', "works"),
    ('R', "refused"),
    ('G', "gap"),
    ('N', "not_implemented"),
];

/// The argument position and type a case probes, if it is a type probe.
fn probe(case: &MatrixCase) -> Option<(usize, &str)> {
    let mut parts = case.kind.split(':');
    let _seed = parts.next()?;
    if parts.next()? != "type" {
        return None;
    }
    let (data_type, arg) = parts.next()?.split_once("@arg")?;
    Some((arg.parse().ok()?, data_type))
}

/// The outcome of one (function, argument, type) unit from all its cases.
fn outcome(implemented: bool, cases: &[&MatrixCase], profile: SparkProfile) -> char {
    if !implemented {
        'N'
    } else if cases.iter().any(|c| verdict(c, profile, true).is_some()) {
        'G'
    } else if cases
        .iter()
        .all(|c| matches!(&c.expected, Expected::Error { error, .. } if error.phase == "analysis"))
    {
        'R'
    } else {
        'W'
    }
}

/// The measured table of one release.
struct Release {
    version: &'static str,
    /// Outcome counts per function family.
    families: BTreeMap<String, [usize; 4]>,
    /// Functions of the release without a type probe.
    unmeasured: Vec<String>,
    /// Functions with a `G` or `N` unit.
    needs_reason: BTreeSet<String>,
    /// The table file.
    table: String,
}

impl Release {
    fn totals(&self) -> [usize; 4] {
        self.families.values().fold([0; 4], |mut sum, f| {
            sum.iter_mut().zip(f).for_each(|(s, n)| *s += n);
            sum
        })
    }
}

fn measure(profile: SparkProfile, version: &'static str) -> Release {
    let dir =
        krishiv_testkit::tests_dir().join(format!("fixtures/spark-{version}/function-matrix"));
    let matrix = FnMatrix::load(dir).unwrap();
    let registry = builtins();
    let mut units: BTreeMap<&str, BTreeMap<(usize, &str), Vec<&MatrixCase>>> = BTreeMap::new();
    let mut family_of: BTreeMap<&str, &str> = BTreeMap::new();
    for case in &matrix.cases {
        if let Some(unit) = probe(case) {
            family_of.insert(&case.function, &case.family);
            units
                .entry(&case.function)
                .or_default()
                .entry(unit)
                .or_default()
                .push(case);
        }
    }
    let types: BTreeSet<&str> = units.values().flat_map(|u| u.keys().map(|k| k.1)).collect();
    let mut families: BTreeMap<String, [usize; 4]> = BTreeMap::new();
    let mut needs_reason = BTreeSet::new();
    let mut rows = Vec::new();
    for (function, probes) in &units {
        // Operators and keywords (`+`, `between`, `cast`) are lowered by the grammar and have no
        // registry entry: a name Krishiv resolves in any case is implemented. `cast` is one too, but
        // its type cases all call it with one argument, which Spark and Krishiv's parser refuse.
        let implemented = matches!(registry.lookup(function, profile), Lookup::Found(_))
            || *function == "cast"
            || probes
                .values()
                .flatten()
                .any(|c| analyze(c, profile).is_ok());
        let arguments = probes.keys().map(|k| k.0 + 1).max().unwrap_or_default();
        let counts = families.entry(family_of[function].to_owned()).or_default();
        let mut columns = Vec::new();
        for arg in 0..arguments {
            let mut column = String::new();
            for data_type in &types {
                let Some(cases) = probes.get(&(arg, *data_type)) else {
                    column.push('-');
                    continue;
                };
                let got = outcome(implemented, cases, profile);
                column.push(got);
                for (count, (symbol, _)) in counts.iter_mut().zip(OUTCOMES) {
                    *count += usize::from(symbol == got);
                }
                if matches!(got, 'G' | 'N') {
                    needs_reason.insert((*function).to_owned());
                }
            }
            columns.push(column);
        }
        rows.push(format!("    {}: {}", json!(function), json!(columns)));
    }
    let listed: BTreeSet<&str> = matrix
        .show_functions
        .iter()
        .map(String::as_str)
        .chain(
            registry
                .functions()
                .iter()
                .filter(|d| profile >= d.since && !is_grammar_only(d.name))
                .map(|d| d.name),
        )
        .collect();
    let unmeasured: Vec<String> = listed
        .iter()
        .filter(|f| !units.contains_key(**f))
        .map(|f| (*f).to_owned())
        .collect();
    let mut release = Release {
        version,
        families,
        unmeasured,
        needs_reason,
        table: String::new(),
    };
    let totals: serde_json::Map<String, Value> = OUTCOMES
        .iter()
        .zip(release.totals())
        .map(|((_, name), n)| ((*name).to_owned(), n.into()))
        .collect();
    // One line per function, so a change shows as the functions it touched.
    release.table = format!(
        "{{\n  \"format_version\": {FORMAT_VERSION},\n  \"spark\": {},\n  \"unit\": {},\n  \
         \"totals\": {},\n  \"functions_measured\": {},\n  \"types\": {},\n  \"unmeasured\": {},\n  \"functions\": {{\n{}\n  }}\n}}\n",
        json!(version),
        json!(UNIT),
        Value::Object(totals),
        units.len(),
        json!(types),
        json!(release.unmeasured),
        rows.join(",\n"),
    );
    release
}

fn row(out: &mut String, name: &str, counts: [usize; 4]) {
    let [works, refused, gap, missing] = counts;
    let total: usize = counts.iter().sum();
    let tenths = ((works + refused) * 1000).checked_div(total).unwrap_or(0);
    let _ = writeln!(
        out,
        "| {name} | {works} | {refused} | {gap} | {missing} | {}.{}% |",
        tenths / 10,
        tenths % 10
    );
}

fn page(releases: &[Release]) -> String {
    // The columns after the first one, which names the version or family.
    let header = "| Works | Spark refuses too | Krishiv gap | Not implemented | Matching |\n\
                  |---|---:|---:|---:|---:|---:|\n";
    let mut out = String::from(
        "---\ndescription: \"Measured coverage of Spark's built-in functions by argument type, \
         per Spark version.\"\n---\n\n<!-- SPDX-License-Identifier: Apache-2.0 -->\n<!-- \
         Generated by crates/krishiv-testkit/tests/fn_census.rs. -->\n\
         # Function coverage by argument type\n\n",
    );
    out.push_str(
        "Each count is one function, argument position and argument type, run against a real \
         Spark server of that version. **Only analysis is compared**: the result type, \
         nullability and error class, with ANSI mode on and off. Values are not compared here.\n\n\
         *Matching* is the share where Krishiv does what Spark does: it works, or both refuse. \
         Spark gave no stable error class for some refusals (every one in the 3.5 run); there a \
         refusal by both counts, whatever Krishiv's class.\n\n",
    );
    let _ = write!(out, "## Total per Spark version\n\n| Spark {header}");
    for r in releases {
        row(&mut out, r.version, r.totals());
    }
    for r in releases {
        let _ = write!(
            out,
            "\n## Spark {}\n\n| Function family {header}",
            r.version
        );
        for (family, counts) in &r.families {
            row(&mut out, family, *counts);
        }
    }
    let _ = writeln!(
        out,
        "\n## Not measured\n\nNo count above includes these, and none of them is claimed as \
         supported.\n\n- Argument types no case probes: {UNPROBED_TYPES}."
    );
    for r in releases {
        let names: Vec<String> = r.unmeasured.iter().map(|f| format!("`{f}`")).collect();
        let _ = writeln!(
            out,
            "- Spark {}: {} functions without a type case: {}.",
            r.version,
            names.len(),
            names.join(", ")
        );
    }
    out
}

#[test]
fn the_function_coverage_census_is_current() {
    let releases: Vec<Release> = std::thread::scope(|s| {
        let running: Vec<_> = RELEASES
            .iter()
            .map(|(profile, version)| s.spawn(|| measure(*profile, version)))
            .collect();
        running.into_iter().map(|t| t.join().unwrap()).collect()
    });
    let tests = krishiv_testkit::tests_dir();
    let dir = tests.join("fixtures/analysis/fn-census");
    let mut wanted: Vec<(PathBuf, String)> = releases
        .iter()
        .map(|r| {
            (
                dir.join(format!("spark-{}.json", r.version)),
                r.table.clone(),
            )
        })
        .collect();
    wanted.push((
        tests.join("../docs/reference/sql/coverage.md"),
        page(&releases),
    ));
    if std::env::var_os("KRISHIV_UPDATE_MANIFEST").is_some() {
        std::fs::create_dir_all(&dir).unwrap();
        for (path, text) in &wanted {
            std::fs::write(path, text).unwrap();
        }
    }
    let stale: Vec<&PathBuf> = wanted
        .iter()
        .filter(|(path, text)| std::fs::read_to_string(path).ok().as_ref() != Some(text))
        .map(|(path, _)| path)
        .collect();
    assert!(
        stale.is_empty(),
        "run this test with KRISHIV_UPDATE_MANIFEST=1: {stale:?}"
    );

    let reasons: BTreeMap<String, String> =
        serde_json::from_str(&std::fs::read_to_string(dir.join("reasons.json")).unwrap()).unwrap();
    let needed: BTreeSet<&String> = releases.iter().flat_map(|r| &r.needs_reason).collect();
    let missing: Vec<&&String> = needed
        .iter()
        .filter(|f| reasons.get(f.as_str()).is_none_or(|r| r.trim().is_empty()))
        .collect();
    let unused: Vec<&String> = reasons.keys().filter(|f| !needed.contains(f)).collect();
    assert!(
        missing.is_empty() && unused.is_empty(),
        "fn-census/reasons.json: no reason for {missing:?}; no gap left for {unused:?}"
    );
}
