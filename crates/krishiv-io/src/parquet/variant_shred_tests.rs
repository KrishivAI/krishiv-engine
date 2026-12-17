// SPDX-License-Identifier: Apache-2.0
//! Shredding-schema inference against the schemas Spark 4.1.0, 4.2.0 and
//! 4.3.0 wrote for the same rows
//! (`tests/scripts/variant_shredding_inference.scala`).

use std::fs::File;
use std::path::PathBuf;

use krishiv_kernels::variant::{Inference, Rules, VariantColumn};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// Spark samples a file's first rows.
const SAMPLE_ROWS: usize = 4096;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/parquet/variant-shredding-inference")
}

fn inferred(case: &str, inference: &Inference) -> String {
    let file = File::open(fixtures().join(format!("inputs/{case}.parquet"))).unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let mut columns = Vec::new();
    let mut left = SAMPLE_ROWS;
    for batch in builder.build().unwrap() {
        let batch = batch.unwrap();
        let take = left.min(batch.num_rows());
        left -= take;
        columns.push(VariantColumn::new(batch.column(0).slice(0, take).as_ref()).unwrap());
    }
    let values: Vec<_> = columns
        .iter()
        .flat_map(|c| (0..c.len()).filter_map(|i| c.get(i).unwrap()))
        .collect();
    let schemas = inference.infer([values]).unwrap();
    schemas[0].to_string()
}

fn check(version: &str, rules: Rules) {
    let expected =
        std::fs::read_to_string(fixtures().join(format!("expected-{version}.txt"))).unwrap();
    let mut wrong = Vec::new();
    let mut cases = 0;
    for line in expected.lines() {
        let [case, confs, schema] = line.split('\t').collect::<Vec<_>>()[..] else {
            panic!("a golden line with other than three fields: {line}");
        };
        let conf = |name: &str, default: i64| {
            confs
                .split(',')
                .find_map(|kv| kv.strip_prefix(name)?.strip_prefix('='))
                .map_or(default, |v| v.parse().unwrap())
        };
        let inference = Inference {
            rules,
            max_width: conf("maxSchemaWidth", 300),
            max_depth: conf("maxSchemaDepth", 50),
        };
        let got = inferred(case, &inference);
        if got != schema {
            wrong.push(format!("{case}: Spark {schema}\n    Krishiv {got}"));
        }
        cases += 1;
    }
    assert!(cases >= 70, "only {cases} cases in the {version} golden");
    assert!(wrong.is_empty(), "{version}:\n{}", wrong.join("\n"));
}

#[test]
fn infers_as_spark_4_1() {
    check("4.1.0", Rules::Fold);
}

#[test]
fn infers_as_spark_4_2() {
    check("4.2.0", Rules::Fold);
}

#[test]
fn infers_as_spark_4_3() {
    check("4.3.0", Rules::Tree);
}
