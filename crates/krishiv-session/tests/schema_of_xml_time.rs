// SPDX-License-Identifier: Apache-2.0
//! `schema_of_xml` over text that reads as a time, against the Spark 4.2.1 and 4.3.0 runs of
//! `tests/scripts/probe_xml_time_infer.py` (`tests/fixtures/spark-<v>/xml-time-infer.json`): a text
//! infers `TIME(6)` only on the 4.3 profile with `spark.sql.timeType.enabled`.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

fn quoted(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

#[test]
fn schema_of_xml_infers_times_as_spark_runs() {
    for (profile, version) in [(SparkProfile::V4_2, "4.2.1"), (SparkProfile::V4_3, "4.3.0")] {
        let path = format!(
            "{}/../../tests/fixtures/spark-{version}/xml-time-infer.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let run: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(run["spark"], version);
        for (setting, enabled) in [("default", false), ("time", true)] {
            let s = Session::builder().profile(profile).build().unwrap();
            block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
            block_on(s.sql(&format!("SET spark.sql.timeType.enabled = {enabled}"))).unwrap();
            let cases = run["schema_of_xml"][setting].as_array().unwrap();
            assert!(!cases.is_empty(), "{version} {setting}");
            for case in cases {
                let pairs: Vec<String> = case["options"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .flat_map(|(k, v)| [quoted(k), quoted(v.as_str().unwrap())])
                    .collect();
                let map = if pairs.is_empty() {
                    String::new()
                } else {
                    format!(", map({})", pairs.join(", "))
                };
                let sql = format!(
                    "SELECT schema_of_xml({}{map})",
                    quoted(case["xml"].as_str().unwrap())
                );
                let got = block_on(async { s.sql(&sql).await?.collect().await })
                    .unwrap_or_else(|e| panic!("{version} {setting} {sql}: {e}"));
                let column = got.iter().find(|b| b.num_rows() > 0).unwrap().column(0);
                assert!(!column.is_null(0), "{version} {setting} {sql}");
                assert_eq!(
                    column.as_string_view().value(0),
                    case["schema"].as_str().unwrap(),
                    "{version} {setting} {sql}"
                );
            }
        }
    }
}
