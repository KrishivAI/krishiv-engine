// SPDX-License-Identifier: Apache-2.0
//! `random` columns are named `rand` (Spark 3.5.9 to 4.3.0), and a negative
//! `randstr` length is refused while typing the call from Spark 4.3 only.
//! Checked against real runs of those releases.
#![forbid(unsafe_code)]

use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[test]
fn random_shows_as_rand() -> R {
    let s = Session::new()?;
    let df = block_on(s.sql("SELECT random(), RANDOM(0), id + random(1) FROM range(1)"))?;
    let schema = block_on(df.schema())?;
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["rand()", "rand(0)", "(id + rand(1))"]);
    Ok(())
}

/// The error class of analyzing `sql`, or `None` when it analyzes.
fn analysis_class(profile: SparkProfile, sql: &str) -> R<Option<&'static str>> {
    let s = Session::builder().profile(profile).build()?;
    let analyzed = block_on(async { s.sql(sql).await?.schema().await });
    Ok(analyzed.err().map(|e| e.error_class().name()))
}

#[test]
fn a_negative_randstr_length_is_refused_from_spark_4_3() -> R {
    for sql in [
        "SELECT randstr(-1, 0)",
        "SELECT randstr(-1)",
        "SELECT randstr('-1', 0)",
        "SELECT randstr(-1.5, 0)",
        "SELECT randstr(1 - 3, 0)",
        "SELECT randstr(CAST(-5 AS SMALLINT), 0) FROM range(0)",
    ] {
        assert_eq!(
            analysis_class(SparkProfile::V4_3, sql)?,
            Some("DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE"),
            "{sql}"
        );
        assert_eq!(analysis_class(SparkProfile::V4_2, sql)?, None, "{sql}");
    }
    for sql in [
        "SELECT randstr(-0.5, 0)",
        "SELECT randstr(CAST(NULL AS INT), 0)",
        "SELECT randstr(3, 0)",
    ] {
        assert_eq!(analysis_class(SparkProfile::V4_3, sql)?, None, "{sql}");
    }
    Ok(())
}
