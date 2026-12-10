// SPDX-License-Identifier: Apache-2.0
//! The datafusion-spark records as a conformance source (DFS-4).
//!
//! `tests/sqllogictest/datafusion-spark/<tag>/` holds datafusion-spark's `.slt` files (Apache-2.0). Their SQL runs on
//! real Spark 4.2 (`tests/scripts/gen_dfspark_goldens.py`), and the result is committed in Spark's golden format under
//! `tests/spark-golden/dfspark/<tag>/`. The statements that do not pass must be exactly those of the baseline
//! `known-failures*` there (same ratchet as the 4.2 goldens: a new failure fails, a listed statement that passes must
//! leave the list). Refresh with `golden-report --engine session --tag dfspark/<tag> --spark-tag v4.2.0 --ratchet update
//! --known-failures tests/spark-golden/dfspark/<tag>/known-failures.json`.
#![forbid(unsafe_code)]

use krishiv_testkit::golden::GoldenSet;
use krishiv_testkit::golden::known_failures::KnownFailures;
use krishiv_testkit::golden::manifest::ExclusionManifest;
use krishiv_testkit::golden::run::run;
use krishiv_testkit::golden::session_engine::SessionEngine;

type R = Result<(), Box<dyn std::error::Error>>;

const TAG: &str = "dfspark/v56.1.0";

#[test]
fn datafusion_spark_records_match_the_baseline() -> R {
    let dir = GoldenSet::tag_dir(TAG);
    let known = KnownFailures::load(&dir.join("known-failures.json"))?;
    let unused = known.unused_categories();
    assert!(unused.is_empty(), "categories without cases: {unused:?}");
    let set = GoldenSet::scan(&dir)?;
    assert!(set.unpaired_inputs.is_empty() && set.unpaired_outputs.is_empty());
    let mut engine = SessionEngine::new()
        .map_err(|e| e.message)?
        .with_tag("v4.2.0");
    let result = run(&mut engine, &set, &ExclusionManifest::default())?;
    assert!(result.failed_files.is_empty(), "{:?}", result.failed_files);
    let ratchet = known.check(&result);
    assert!(ratchet.is_clean(), "{}", ratchet.describe());
    Ok(())
}
