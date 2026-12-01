// SPDX-License-Identifier: Apache-2.0
//! The `options` map of `rewrite_data_files` (design P3-T027 PR-36e §4.3): Java's names and
//! defaults (`RewriteDataFiles`, `SizeBasedFileRewritePlanner`, `BinPackRewriteFilePlanner`,
//! apache-iceberg 1.12.0). Planning ([`super::rewrite_plan`]) reads the resolved values only.
//!
//! The unknown-option text and every range check (their texts and the order they run in) are
//! Java's, pinned by a Spark 4.1.0 + Iceberg 1.12.0 run
//! (`tests/scripts/gen_iceberg_rewrite_option_goldens.py`, fixture
//! `tests/fixtures/iceberg-1.12.0/rewrite_options.json`); the texts of values that do not parse
//! are Krishiv's.

use std::collections::BTreeMap;

use krishiv_common::error::{KrishivError, KrishivIcebergProcedureArgument};
use krishiv_kernels::text::{java_double_string, java_parse_double};

/// 512 MiB: `write.target-file-size-bytes`'s default, the planner's target when the option and
/// the table property are both absent.
pub(crate) const DEFAULT_TARGET_FILE_SIZE: i64 = 512 * 1024 * 1024;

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

    fn long(&self, name: &str) -> Result<Option<i64>, KrishivError> {
        self.raw(name)
            .map(|v| {
                v.trim()
                    .parse::<i64>()
                    .map_err(|_| bad(format!("Cannot parse {name}: '{v}' is not a long")))
            })
            .transpose()
    }

    /// A long that must be positive, or `default`.
    fn positive(&self, name: &str, default: i64) -> Result<i64, KrishivError> {
        let n = self.long(name)?.unwrap_or(default);
        require(n > 0, name, n, "> 0")?;
        Ok(n)
    }

    /// `sizeThresholds`: `0 <= min < target < max`, the target positive.
    fn sizes(&self, table_target: Option<i64>) -> Result<Sizes, KrishivError> {
        const TARGET: &str = "target-file-size-bytes";
        const MIN: &str = "min-file-size-bytes";
        const MAX: &str = "max-file-size-bytes";
        let target = self
            .long(TARGET)?
            .or(table_target)
            .unwrap_or(DEFAULT_TARGET_FILE_SIZE);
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
        let v = java_parse_double(text)
            .ok_or_else(|| bad(format!("Cannot parse {NAME}: '{text}' is not a double")))?;
        require(v > 0.0, NAME, java_double_string(v), "> 0")?;
        require(v <= 1.0, NAME, java_double_string(v), "<= 1")?;
        Ok(v)
    }

    fn flag(&self, name: &str) -> Result<Option<bool>, KrishivError> {
        // Java's `Boolean.parseBoolean`-style properties: only "true"/"false", any case.
        match self.raw(name).map(str::to_ascii_lowercase).as_deref() {
            None => Ok(None),
            Some("true") => Ok(Some(true)),
            Some("false") => Ok(Some(false)),
            Some(_) => Err(bad(format!("Cannot parse {name}: not a boolean"))),
        }
    }
}

impl RewriteOptions {
    /// The options of `map` over `table_target`, the table's `write.target-file-size-bytes`
    /// when it sets one; `has_spec` says whether the table has a partition spec id.
    ///
    /// The checks run in Java's order: the planner's (sizes, group limits, spec id, delete
    /// thresholds, job order, file limit), then the action's (concurrency, partial progress).
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for an unknown option or an out-of-range value
    /// (Java's texts), or a value that does not parse.
    pub(crate) fn parse(
        map: &BTreeMap<String, String>,
        table_target: Option<i64>,
        has_spec: &dyn Fn(i32) -> bool,
    ) -> Result<Self, KrishivError> {
        let mut unknown: Vec<&str> = map
            .keys()
            .map(String::as_str)
            .filter(|k| !KNOWN.contains(k))
            .collect();
        if !unknown.is_empty() {
            unknown.sort_unstable();
            return Err(bad(format!(
                "Cannot use options [{}], they are not supported by the action or the rewriter BIN-PACK",
                unknown.join(", ")
            )));
        }
        let r = Reader { map };
        let sizes = r.sizes(table_target)?;
        let min_input_files = r.positive("min-input-files", 5)?;
        let max_group_size = r.positive("max-file-group-size-bytes", 100 * 1024 * 1024 * 1024)?;
        let max_group_input_files = r.positive("max-file-group-input-files", i64::MAX)?;
        let output_spec_id = match r.long("output-spec-id")? {
            None => None,
            Some(n) => Some(
                i32::try_from(n)
                    .ok()
                    .filter(|id| has_spec(*id))
                    .ok_or_else(|| {
                        bad(format!(
                            "Cannot use output spec id {n} because the table does not contain a reference to this spec-id."
                        ))
                    })?,
            ),
        };
        let delete_file_threshold = match r.long("delete-file-threshold")? {
            None => usize::MAX,
            Some(n) => {
                require(n >= 0, "delete-file-threshold", n, ">= 0")?;
                saturating(n)
            }
        };
        let delete_ratio_threshold = r.delete_ratio()?;
        let job_order = job_order(r.raw("rewrite-job-order"))?;
        let max_files_to_rewrite = match r.long("max-files-to-rewrite")? {
            Some(n) if n <= 0 => {
                return Err(bad(format!(
                    "Cannot set max-files-to-rewrite to {n}, the value must be positive integer."
                )));
            }
            n => n.map(saturating),
        };
        let concurrent = r.long("max-concurrent-file-group-rewrites")?.unwrap_or(5);
        if concurrent <= 0 {
            return Err(bad(format!(
                "Cannot set max-concurrent-file-group-rewrites to {concurrent}, the value must be positive."
            )));
        }
        let partial_progress = r.flag("partial-progress.enabled")?.unwrap_or(false);
        // Without partial progress Java reads neither limit.
        let commits = r.long("partial-progress.max-commits")?.unwrap_or(10);
        if partial_progress && commits <= 0 {
            return Err(bad(format!(
                "Cannot set partial-progress.max-commits to {commits}, the value must be positive when partial-progress.enabled is true"
            )));
        }
        let failed = r.long("partial-progress.max-failed-commits")?;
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
            min_input_files: saturating(min_input_files),
            rewrite_all: r.flag("rewrite-all")?.unwrap_or(false),
            max_group_size,
            max_group_input_files: saturating(max_group_input_files),
            delete_file_threshold,
            delete_ratio_threshold,
            max_files_to_rewrite,
            job_order,
            partial_progress,
            max_commits: saturating(commits),
            max_failed_commits: saturating(failed.unwrap_or(commits)),
            max_concurrent_groups: saturating(concurrent),
            use_starting_sequence_number: r.flag("use-starting-sequence-number")?.unwrap_or(true),
            remove_dangling_deletes: r.flag("remove-dangling-deletes")?.unwrap_or(false),
            output_spec_id,
        })
    }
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

fn job_order(v: Option<&str>) -> Result<JobOrder, KrishivError> {
    Ok(match v.map(str::to_ascii_lowercase).as_deref() {
        None | Some("none") => JobOrder::None,
        Some("bytes-asc") => JobOrder::BytesAsc,
        Some("bytes-desc") => JobOrder::BytesDesc,
        Some("files-asc") => JobOrder::FilesAsc,
        Some("files-desc") => JobOrder::FilesDesc,
        Some(other) => return Err(bad(format!("Invalid rewrite job order name: {other}"))),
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
        let o = RewriteOptions::parse(&m, Some(2000), &|_| false).unwrap();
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
    fn malformed_values_are_refused() {
        assert!(opts(&[("min-input-files", "x")]).is_err());
        assert!(opts(&[("min-input-files", "-1")]).is_err());
        assert!(opts(&[("rewrite-all", "yes")]).is_err());
        assert!(opts(&[("rewrite-job-order", "sideways")]).is_err());
        assert!(opts(&[("max-concurrent-file-group-rewrites", "0")]).is_err());
        assert_eq!(
            opts(&[("rewrite-job-order", "Bytes-Desc")])
                .unwrap()
                .job_order,
            JobOrder::BytesDesc
        );
    }

    /// Every case of the Spark run over a table with partition spec 0 only.
    #[test]
    fn the_checks_answer_as_spark_does() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/iceberg-1.12.0/rewrite_options.json");
        let fixture: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let mut checked = 0;
        for case in fixture["cases"].as_array().unwrap() {
            // A table without a snapshot reads no option: `plan_rewrite`'s test.
            if case["table"] != "data" {
                continue;
            }
            let options = case["options"].as_object().unwrap();
            let pairs: Vec<(&str, &str)> = options
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str().unwrap()))
                .collect();
            let answer = case["answer"].as_str().unwrap();
            match opts(&pairs) {
                Ok(_) => assert_eq!(answer, "ok", "{pairs:?}"),
                Err(e) => assert!(e.to_string().contains(answer), "{pairs:?}: {e} != {answer}"),
            }
            checked += 1;
        }
        assert_eq!(checked, 47);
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
        assert!(opts(&[("delete-ratio-threshold", "x")]).is_err());
        assert!(opts(&[("output-spec-id", "9999999999")]).is_err());
    }
}
