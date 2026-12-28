// SPDX-License-Identifier: Apache-2.0
//! `spark.sql.streaming.multipleWatermarkPolicy` takes what Spark 4.2.0 and 4.3.0 take
//! (`tests/spark-golden/streaming/watermark/spark-<version>.json`, `multipleWatermarkPolicy_conf`;
//! the untrimmed and mixed-case values were checked with a Spark 4.2.0 run on 2026-12-16).

use super::*;

const KEY: &str = "spark.sql.streaming.multipleWatermarkPolicy";

fn golden_cases(version: &str) -> Vec<serde_json::Value> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/spark-golden/streaming/watermark")
        .join(format!("spark-{version}.json"));
    let text = std::fs::read_to_string(&path).unwrap();
    let golden: serde_json::Value = serde_json::from_str(&text).unwrap();
    golden["multipleWatermarkPolicy_conf"]
        .as_array()
        .unwrap()
        .clone()
}

#[test]
fn the_watermark_policy_accepts_and_refuses_as_spark_does() {
    for version in ["4.2.0", "4.3.0"] {
        check_cases(golden_cases(version));
    }
}

fn check_cases(cases: Vec<serde_json::Value>) {
    assert!(cases.len() >= 5);
    for case in cases {
        let value = case["value"].as_str().unwrap();
        let observed = &case["observed"];
        let mut config = Config::new();
        let result = config.set(KEY, value);
        match observed["kind"].as_str().unwrap() {
            "ok" => {
                result.unwrap();
                assert_eq!(
                    config.get_unregistered(KEY),
                    observed["read_back"].as_str(),
                    "{value:?}"
                );
            }
            _ => {
                let e = result.unwrap_err();
                assert_eq!(
                    observed["condition"].as_str(),
                    Some("INVALID_CONF_VALUE.REQUIREMENT")
                );
                assert_eq!(
                    e.error_class(),
                    crate::error::ErrorClass::InvalidConfValueRequirement,
                    "{value:?}"
                );
                assert_eq!(e.sql_state(), observed["sqlstate"].as_str(), "{value:?}");
                let mut want: Vec<(String, String)> = observed["parameters"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
                    .collect();
                want.sort();
                let mut got: Vec<(String, String)> = e
                    .message_parameters()
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), v.clone()))
                    .collect();
                got.sort();
                assert_eq!(got, want, "{value:?}");
                assert_eq!(config.get_unregistered(KEY), None, "{value:?}: unchanged");
            }
        }
    }
}

#[test]
fn the_watermark_policy_is_not_trimmed_and_ignores_case() {
    let mut config = Config::new();
    config.set(KEY, "MAX").unwrap();
    config.set(KEY, "mIn").unwrap();
    assert!(config.set(KEY, " min").is_err());
    assert!(config.set(KEY, "min ").is_err());
    assert_eq!(config.get_unregistered(KEY), Some("mIn"));
}
