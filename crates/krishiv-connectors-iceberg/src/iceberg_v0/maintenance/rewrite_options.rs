// SPDX-License-Identifier: Apache-2.0
//! The `options` map of `rewrite_data_files` (design P3-T027 PR-36e §4.3): Java's names and
//! defaults (`RewriteDataFiles`, `SizeBasedFileRewritePlanner`, `BinPackRewriteFilePlanner`,
//! apache-iceberg 1.12.0). Planning ([`super::rewrite_plan`]) reads the resolved values only.
//!
//! The unknown-option text, the texts of values that do not parse, every range check and the
//! order they run in are Java's, pinned by a Spark 4.1.0 + Iceberg 1.12.0 run
//! (`tests/scripts/gen_iceberg_rewrite_option_goldens.py`, fixture
//! `tests/fixtures/iceberg-1.12.0/rewrite_options.json`). One check is Krishiv's own: a negative
//! `partial-progress.max-failed-commits` with partial progress is refused before any commit
//! (Java commits, then fails the call).

use std::collections::BTreeMap;

use krishiv_common::error::{KrishivError, KrishivIcebergProcedureArgument};
use krishiv_kernels::text::{
    java_double_string, java_parse_double, java_parse_integral, java_parse_long,
};

/// 512 MiB: `write.target-file-size-bytes`'s default, the planner's target when the option and
/// the table property are both absent.
pub(crate) const DEFAULT_TARGET_FILE_SIZE: i64 = 512 * 1024 * 1024;

/// 64 MiB: `write.delete.target-file-size-bytes`'s default, the same for position deletes.
const DEFAULT_DELETE_TARGET_FILE_SIZE: i64 = 64 * 1024 * 1024;

const MIN_RATIO: f64 = 0.75;
const MAX_RATIO: f64 = 1.8;

/// Every name the bin-pack action accepts (`cache-delete-files` is accepted and ignored).
const KNOWN: &[&str] = &[
    "target-file-size-bytes",
    "min-file-size-bytes",
    "max-file-size-bytes",
    "min-input-files",
    "rewrite-all",
    "max-file-group-size-bytes",
    "max-file-group-input-files",
    "delete-file-threshold",
    "delete-ratio-threshold",
    "max-files-to-rewrite",
    "rewrite-job-order",
    "partial-progress.enabled",
    "partial-progress.max-commits",
    "partial-progress.max-failed-commits",
    "max-concurrent-file-group-rewrites",
    "use-starting-sequence-number",
    "remove-dangling-deletes",
    "output-spec-id",
    "cache-delete-files",
];

/// Every name `rewrite_position_delete_files` accepts (`SizeBasedFileRewritePlanner`'s, the job
/// order and the action's own three).
const KNOWN_POSITION_DELETES: &[&str] = &[
    "target-file-size-bytes",
    "min-file-size-bytes",
    "max-file-size-bytes",
    "min-input-files",
    "rewrite-all",
    "max-file-group-size-bytes",
    "max-file-group-input-files",
    "rewrite-job-order",
    "partial-progress.enabled",
    "partial-progress.max-commits",
    "max-concurrent-file-group-rewrites",
];

/// `rewrite-job-order`: the order groups are rewritten in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobOrder {
    None,
    BytesAsc,
    BytesDesc,
    FilesAsc,
    FilesDesc,
}

/// The resolved options of one `rewrite_data_files` call.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RewriteOptions {
    pub target_file_size: i64,
    pub min_file_size: i64,
    pub max_file_size: i64,
    pub min_input_files: usize,
    pub rewrite_all: bool,
    pub max_group_size: i64,
    pub max_group_input_files: usize,
    pub delete_file_threshold: usize,
    pub delete_ratio_threshold: f64,
    pub max_files_to_rewrite: Option<usize>,
    pub job_order: JobOrder,
    pub partial_progress: bool,
    pub max_commits: usize,
    pub max_failed_commits: usize,
    pub max_concurrent_groups: usize,
    pub use_starting_sequence_number: bool,
    pub remove_dangling_deletes: bool,
    pub output_spec_id: Option<i32>,
}

fn bad(message: String) -> KrishivError {
    KrishivIcebergProcedureArgument { message }.into()
}

struct Reader<'a> {
    map: &'a BTreeMap<String, String>,
}

/// The target file size and the sizes around it.
struct Sizes {
    target: i64,
    min: i64,
    max: i64,
}

impl Reader<'_> {
    fn raw(&self, name: &str) -> Option<&str> {
        self.map.get(name).map(String::as_str)
    }

    /// An option Java reads with `propertyAsLong`.
    fn long(&self, name: &str) -> Result<Option<i64>, KrishivError> {
        self.raw(name).map(java_long).transpose()
    }

    /// An option Java reads with `propertyAsInt` (`Integer.parseInt`).
    fn int(&self, name: &str) -> Result<Option<i32>, KrishivError> {
        self.raw(name).map(java_int).transpose()
    }

    /// A long that must be positive, or `default`.
    fn positive_long(&self, name: &str, default: i64) -> Result<i64, KrishivError> {
        let n = self.long(name)?.unwrap_or(default);
        require(n > 0, name, n, "> 0")?;
        Ok(n)
    }

    /// `sizeThresholds`: `0 <= min < target < max`, the target positive. The table property is
    /// read first, also when the option overrides it (Java's default argument).
    fn sizes(&self, table_target: Option<&str>, default: i64) -> Result<Sizes, KrishivError> {
        const TARGET: &str = "target-file-size-bytes";
        const MIN: &str = "min-file-size-bytes";
        const MAX: &str = "max-file-size-bytes";
        let table_target = table_target.map(java_long).transpose()?;
        let target = self.long(TARGET)?.or(table_target).unwrap_or(default);
        let min = self.long(MIN)?.unwrap_or_else(|| ratio(target, MIN_RATIO));
        let max = self.long(MAX)?.unwrap_or_else(|| ratio(target, MAX_RATIO));
        require(target > 0, TARGET, target, "> 0")?;
        require(min >= 0, MIN, min, ">= 0")?;
        if target <= min {
            return Err(bad(format!(
                "'{TARGET}' ({target}) must be > '{MIN}' ({min}), all new files will be smaller than the min threshold"
            )));
        }
        if target >= max {
            return Err(bad(format!(
                "'{TARGET}' ({target}) must be < '{MAX}' ({max}), all new files will be larger than the max threshold"
            )));
        }
        Ok(Sizes { target, min, max })
    }

    /// `delete-ratio-threshold`, in `(0, 1]`.
    fn delete_ratio(&self) -> Result<f64, KrishivError> {
        const NAME: &str = "delete-ratio-threshold";
        let Some(text) = self.raw(NAME) else {
            return Ok(0.3);
        };
        let v = java_parse_double(text).ok_or_else(|| {
            // `Double.parseDouble` trims first and has its own text for nothing left.
            match text.trim_matches(|c: char| c <= ' ') {
                "" => bad("empty String".to_owned()),
                trimmed => unparsed(trimmed),
            }
        })?;
        require(v > 0.0, NAME, java_double_string(v), "> 0")?;
        require(v <= 1.0, NAME, java_double_string(v), "<= 1")?;
        Ok(v)
    }

    /// Java's `Boolean.parseBoolean`: "true" in any case is true, every other value false.
    fn flag(&self, name: &str) -> Option<bool> {
        self.raw(name).map(|v| v.eq_ignore_ascii_case("true"))
    }
}

/// Java's `Long.parseLong` (any Unicode decimal digit of the Basic Multilingual Plane).
fn java_long(v: &str) -> Result<i64, KrishivError> {
    java_parse_long(v).ok_or_else(|| unparsed(v))
}

/// Java's `Integer.parseInt`.
fn java_int(v: &str) -> Result<i32, KrishivError> {
    java_parse_integral(v, i32::BITS)
        .and_then(|n| i32::try_from(n).ok())
        .ok_or_else(|| unparsed(v))
}

/// Java's `NumberFormatException` text.
fn unparsed(v: &str) -> KrishivError {
    bad(format!("For input string: \"{v}\""))
}

impl RewriteOptions {
    /// The options of `map` over `table_target`, the text of the table's
    /// `write.target-file-size-bytes` when it sets one; `has_spec` says whether the table has a partition spec id.
    ///
    /// The checks run in Java's order: the planner's (sizes, group limits, spec id, delete
    /// thresholds, job order, file limit), then the action's: its three int options are all
    /// read, then concurrency and partial progress are checked.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for an unknown option or an out-of-range value
    /// or a value that does not parse (Java's texts).
    pub(crate) fn parse(
        map: &BTreeMap<String, String>,
        table_target: Option<&str>,
        has_spec: &dyn Fn(i32) -> bool,
    ) -> Result<Self, KrishivError> {
        refuse_unknown(map, KNOWN)?;
        let r = Reader { map };
        let sizes = r.sizes(table_target, DEFAULT_TARGET_FILE_SIZE)?;
        let min_input_files = r.int("min-input-files")?.unwrap_or(5);
        require(
            min_input_files > 0,
            "min-input-files",
            min_input_files,
            "> 0",
        )?;
        let max_group_size =
            r.positive_long("max-file-group-size-bytes", 100 * 1024 * 1024 * 1024)?;
        let max_group_input_files = r.positive_long("max-file-group-input-files", i64::MAX)?;
        let output_spec_id = match r.int("output-spec-id")? {
            Some(id) if !has_spec(id) => {
                return Err(bad(format!(
                    "Cannot use output spec id {id} because the table does not contain a reference to this spec-id."
                )));
            }
            id => id,
        };
        let delete_file_threshold = match r.int("delete-file-threshold")? {
            None => usize::MAX,
            Some(n) => {
                require(n >= 0, "delete-file-threshold", n, ">= 0")?;
                saturating(n.into())
            }
        };
        let delete_ratio_threshold = r.delete_ratio()?;
        let job_order = job_order(r.raw("rewrite-job-order"))?;
        let max_files_to_rewrite = match r.int("max-files-to-rewrite")? {
            Some(n) if n <= 0 => {
                return Err(bad(format!(
                    "Cannot set max-files-to-rewrite to {n}, the value must be positive integer."
                )));
            }
            n => n.map(|n| saturating(n.into())),
        };
        let concurrent = r.int("max-concurrent-file-group-rewrites")?.unwrap_or(5);
        let commits = r.int("partial-progress.max-commits")?.unwrap_or(10);
        let failed = r.int("partial-progress.max-failed-commits")?;
        let partial_progress = r.flag("partial-progress.enabled").unwrap_or(false);
        check_progress(concurrent, partial_progress, commits)?;
        if let Some(n) = failed
            && partial_progress
        {
            // Java accepts it and fails the call after its commits; refused before any here.
            require(n >= 0, "partial-progress.max-failed-commits", n, ">= 0")?;
        }
        Ok(Self {
            target_file_size: sizes.target,
            min_file_size: sizes.min,
            max_file_size: sizes.max,
            min_input_files: saturating(min_input_files.into()),
            rewrite_all: r.flag("rewrite-all").unwrap_or(false),
            max_group_size,
            max_group_input_files: saturating(max_group_input_files),
            delete_file_threshold,
            delete_ratio_threshold,
            max_files_to_rewrite,
            job_order,
            partial_progress,
            max_commits: saturating(commits.into()),
            max_failed_commits: saturating(failed.unwrap_or(commits).into()),
            max_concurrent_groups: saturating(concurrent.into()),
            use_starting_sequence_number: r.flag("use-starting-sequence-number").unwrap_or(true),
            remove_dangling_deletes: r.flag("remove-dangling-deletes").unwrap_or(false),
            output_spec_id,
        })
    }

    /// The options of `rewrite_position_delete_files`, over `table_target`, the text of the
    /// table's `write.delete.target-file-size-bytes` when it sets one. The thresholds only data
    /// files have are off, so [`super::rewrite_plan::plan`] is Java's
    /// `BinPackRewritePositionDeletePlanner`.
    ///
    /// # Errors
    /// As [`Self::parse`], checked in Java's order.
    pub(crate) fn parse_position_deletes(
        map: &BTreeMap<String, String>,
        table_target: Option<&str>,
    ) -> Result<Self, KrishivError> {
        refuse_unknown(map, KNOWN_POSITION_DELETES)?;
        let r = Reader { map };
        let sizes = r.sizes(table_target, DEFAULT_DELETE_TARGET_FILE_SIZE)?;
        let min_input_files = r.int("min-input-files")?.unwrap_or(5);
        require(
            min_input_files > 0,
            "min-input-files",
            min_input_files,
            "> 0",
        )?;
        let max_group_size =
            r.positive_long("max-file-group-size-bytes", 100 * 1024 * 1024 * 1024)?;
        let max_group_input_files = r.positive_long("max-file-group-input-files", i64::MAX)?;
        let job_order = job_order(r.raw("rewrite-job-order"))?;
        let concurrent = r.int("max-concurrent-file-group-rewrites")?.unwrap_or(5);
        let commits = r.int("partial-progress.max-commits")?.unwrap_or(10);
        let partial_progress = r.flag("partial-progress.enabled").unwrap_or(false);
        check_progress(concurrent, partial_progress, commits)?;
        Ok(Self {
            target_file_size: sizes.target,
            min_file_size: sizes.min,
            max_file_size: sizes.max,
            min_input_files: saturating(min_input_files.into()),
            rewrite_all: r.flag("rewrite-all").unwrap_or(false),
            max_group_size,
            max_group_input_files: saturating(max_group_input_files),
            delete_file_threshold: usize::MAX,
            delete_ratio_threshold: 1.0,
            max_files_to_rewrite: None,
            job_order,
            partial_progress,
            max_commits: saturating(commits.into()),
            // Java has no such limit here: failed commits are only logged.
            max_failed_commits: usize::MAX,
            max_concurrent_groups: saturating(concurrent.into()),
            use_starting_sequence_number: false,
            remove_dangling_deletes: false,
            output_spec_id: None,
        })
    }
}

/// The action's checks of its concurrency and commit limits, in Java's order.
fn check_progress(concurrent: i32, partial: bool, commits: i32) -> Result<(), KrishivError> {
    if concurrent <= 0 {
        return Err(bad(format!(
            "Cannot set max-concurrent-file-group-rewrites to {concurrent}, the value must be positive."
        )));
    }
    // Without partial progress Java does not check the commit limit.
    if partial && commits <= 0 {
        return Err(bad(format!(
            "Cannot set partial-progress.max-commits to {commits}, the value must be positive when partial-progress.enabled is true"
        )));
    }
    Ok(())
}

/// Java's refusal of the options of `map` that are not in `known`.
fn refuse_unknown(map: &BTreeMap<String, String>, known: &[&str]) -> Result<(), KrishivError> {
    let unknown: Vec<&str> = map
        .keys()
        .map(String::as_str)
        .filter(|k| !known.contains(k))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    Err(bad(format!(
        "Cannot use options [{}], they are not supported by the action or the rewriter BIN-PACK",
        unknown.join(", ")
    )))
}

/// A count of an option's `n`: 0 below 0, `usize::MAX` above it.
fn saturating(n: i64) -> usize {
    usize::try_from(n.max(0)).unwrap_or(usize::MAX)
}

/// Java's `Preconditions.checkArgument` on one option: `'name' is set to value but must be rule`.
fn require(
    holds: bool,
    name: &str,
    value: impl std::fmt::Display,
    rule: &str,
) -> Result<(), KrishivError> {
    if holds {
        Ok(())
    } else {
        Err(bad(format!(
            "'{name}' is set to {value} but must be {rule}"
        )))
    }
}

/// `(long) (target * ratio)`, Java's cast: truncation.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    reason = "Java computes these as (long) (target * ratio) in double arithmetic"
)]
fn ratio(target: i64, ratio: f64) -> i64 {
    (target as f64 * ratio) as i64
}

/// Java's `RewriteJobOrder.fromName`: the first "-" read as "_", any case; the error names the
/// value as given.
fn job_order(v: Option<&str>) -> Result<JobOrder, KrishivError> {
    let Some(name) = v else {
        return Ok(JobOrder::None);
    };
    Ok(match name.replacen('-', "_", 1).to_uppercase().as_str() {
        "NONE" => JobOrder::None,
        "BYTES_ASC" => JobOrder::BytesAsc,
        "BYTES_DESC" => JobOrder::BytesDesc,
        "FILES_ASC" => JobOrder::FilesAsc,
        "FILES_DESC" => JobOrder::FilesDesc,
        _ => return Err(bad(format!("Invalid rewrite job order name: {name}"))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(pairs: &[(&str, &str)]) -> Result<RewriteOptions, KrishivError> {
        let m = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        RewriteOptions::parse(&m, None, &|id| id == 0)
    }

    #[test]
    fn defaults_follow_java() {
        let o = opts(&[]).unwrap();
        assert_eq!(o.target_file_size, 536_870_912);
        assert_eq!(o.min_file_size, 402_653_184);
        assert_eq!(o.max_file_size, 966_367_641);
        assert_eq!(o.min_input_files, 5);
        assert_eq!(o.max_commits, 10);
        assert_eq!(o.max_failed_commits, 10);
        assert_eq!(o.max_concurrent_groups, 5);
        assert!(o.use_starting_sequence_number);
        assert!(!o.rewrite_all && !o.partial_progress && !o.remove_dangling_deletes);
        assert_eq!(o.job_order, JobOrder::None);
        assert!((o.delete_ratio_threshold - 0.3).abs() < f64::EPSILON);
    }

    #[test]
    fn min_and_max_follow_an_explicit_target_and_the_table_property() {
        let o = opts(&[("target-file-size-bytes", "1000")]).unwrap();
        assert_eq!((o.min_file_size, o.max_file_size), (750, 1800));
        let m = BTreeMap::new();
        let o = RewriteOptions::parse(&m, Some("2000"), &|_| false).unwrap();
        assert_eq!(o.target_file_size, 2000);
        let o = opts(&[
            ("min-file-size-bytes", "1"),
            ("max-file-size-bytes", "900000000"),
        ])
        .unwrap();
        assert_eq!((o.min_file_size, o.max_file_size), (1, 900_000_000));
    }

    #[test]
    fn an_unknown_option_is_refused_with_javas_text() {
        let e = opts(&[("nope", "1"), ("alsonope", "2")])
            .unwrap_err()
            .to_string();
        assert!(
            e.contains(
                "Cannot use options [alsonope, nope], they are not supported by the action or the rewriter BIN-PACK"
            ),
            "{e}"
        );
        assert!(opts(&[("cache-delete-files", "true")]).is_ok());
    }

    #[test]
    fn partial_progress_failed_commits_default_to_max_commits() {
        let o = opts(&[
            ("partial-progress.enabled", "TRUE"),
            ("partial-progress.max-commits", "3"),
        ])
        .unwrap();
        assert!(o.partial_progress);
        assert_eq!(o.max_failed_commits, 3);
        let o = opts(&[("partial-progress.max-failed-commits", "1")]).unwrap();
        assert_eq!(o.max_failed_commits, 1);
    }

    #[test]
    fn job_order_names_and_booleans_read_as_java_does() {
        for (name, order) in [
            ("Bytes-Desc", JobOrder::BytesDesc),
            ("bytes_asc", JobOrder::BytesAsc),
            ("files-asc", JobOrder::FilesAsc),
            ("FILES_DESC", JobOrder::FilesDesc),
            ("None", JobOrder::None),
        ] {
            let o = opts(&[("rewrite-job-order", name)]).unwrap();
            assert_eq!(o.job_order, order, "{name}");
        }
        let o = opts(&[
            ("rewrite-all", "TRUE"),
            ("use-starting-sequence-number", "1"),
            ("remove-dangling-deletes", "yes"),
        ])
        .unwrap();
        assert!(o.rewrite_all);
        assert!(!o.use_starting_sequence_number && !o.remove_dangling_deletes);
    }

    /// Every case of the Spark run over a table with partition spec 0 only, with the whole
    /// message.
    #[test]
    fn the_checks_answer_as_spark_does() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/iceberg-1.12.0/rewrite_options.json");
        let fixture: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let mut checked = 0;
        for case in fixture["cases"].as_array().unwrap() {
            // A table without a snapshot reads no option: `plan_rewrite`'s test.
            let table_target = match case["table"].as_str().unwrap() {
                "data" => None,
                // The run's table has `write.target-file-size-bytes` = `x`.
                "bad_target" => Some("x"),
                _ => continue,
            };
            let options = case["options"].as_object().unwrap();
            let pairs: Vec<(&str, &str)> = options
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str().unwrap()))
                .collect();
            let answer = case["answer"].as_str().unwrap();
            let map = pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            match RewriteOptions::parse(&map, table_target, &|id| id == 0) {
                Ok(_) => assert_eq!(answer, "ok", "{pairs:?}"),
                Err(e) => assert_eq!(
                    e.to_string(),
                    bad(answer.to_owned()).to_string(),
                    "{pairs:?}"
                ),
            }
            checked += 1;
        }
        assert_eq!(checked, 100);
    }

    #[test]
    fn a_negative_failed_commit_limit_is_refused_with_partial_progress() {
        let e = opts(&[
            ("partial-progress.enabled", "true"),
            ("partial-progress.max-failed-commits", "-1"),
        ])
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("'partial-progress.max-failed-commits' is set to -1 but must be >= 0"),
            "{e}"
        );
    }
}
