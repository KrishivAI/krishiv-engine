// SPDX-License-Identifier: Apache-2.0
//! The Spark type of every Iceberg type against a real Spark 4.1.0 + iceberg-spark-runtime 1.12.0 run
//! (`tests/scripts/gen_iceberg_type_goldens.py`, fixture `tests/fixtures/iceberg-1.12.0/types.json`): Iceberg's
//! own `SparkSchemaUtil.convert` of each schema, or the message it refused with. [`spark_schema`] gives the same
//! Spark schema (compared through Spark's JSON form) or refuses with the same message.

use std::path::Path;

use iceberg::spec::Schema;
use krishiv_types::{DataType, Srid};
use serde_json::Value;

use super::types::spark_schema;

fn goldens() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-1.12.0/types.json");
    let text = std::fs::read_to_string(path).expect("types.json");
    serde_json::from_str(&text).expect("types.json is JSON")
}

#[test]
fn every_iceberg_type_maps_as_spark_maps_it() {
    let goldens = goldens();
    assert_eq!(goldens["spark"], "4.1.0");
    assert_eq!(goldens["iceberg"], "1.12.0");
    let cases = goldens["cases"].as_array().expect("cases");
    assert!(cases.len() >= 60, "{} cases", cases.len());
    for case in cases {
        let name = case["case"].as_str().expect("case name");
        assert!(
            case.get("parse_error").is_none(),
            "{name}: Iceberg refused the schema"
        );
        let schema = serde_json::from_value::<Schema>(case["iceberg"].clone())
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let ours = spark_schema(&schema);
        // Spark 4.1.0 knows three CRS names. Krishiv has the registry of Spark 4.2.0
        // (`krishiv_types::srs`), where `EPSG:4326` is another name of `OGC:CRS84`.
        if name.ends_with(" geometry(EPSG:4326)") {
            let ours = ours.unwrap_or_else(|e| panic!("{name}: refused: {e}"));
            let srid = Srid::Fixed(4326);
            assert_eq!(ours.fields()[0].data_type(), &DataType::Geometry { srid });
            continue;
        }
        match (case.get("spark"), case.get("error")) {
            (Some(spark), None) => {
                let expected = DataType::from_json(&spark.to_string())
                    .unwrap_or_else(|e| panic!("{name}: Spark's JSON: {e}"));
                let ours = ours.unwrap_or_else(|e| panic!("{name}: refused: {e}"));
                assert_eq!(DataType::Struct(ours), expected, "{name}");
            }
            (None, Some(error)) => {
                let message = error["message"].as_str().expect("message");
                let e = ours.expect_err(name);
                assert!(
                    e.to_string().contains(message),
                    "{name}: {e} vs Spark's {message}"
                );
                // Spark's own class for a CRS it does not know.
                let class = if message.contains("ST_INVALID_CRS_VALUE") {
                    "ST_INVALID_CRS_VALUE"
                } else {
                    "KRISHIV_UNSUPPORTED_FEATURE"
                };
                assert!(e.to_string().contains(class), "{name}: {e}");
            }
            other => panic!("{name}: neither a schema nor an error: {other:?}"),
        }
    }
}
