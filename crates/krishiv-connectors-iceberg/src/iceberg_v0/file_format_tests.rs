// SPDX-License-Identifier: Apache-2.0
//! Tables whose files are Avro and ORC, written by Spark 4.1.0 + iceberg-spark-runtime 1.12.0
//! (`tests/scripts/gen_iceberg_file_format_goldens.py`, fixtures in
//! `tests/fixtures/iceberg-1.12.0/file-formats/`), read through SQL against the rows Spark read back.

use std::path::PathBuf;

use serde_json::Value;

use super::oracle_tests::{Oracle, open_table_in, root as fixtures};
use crate::plan::VersionSpec;

fn root() -> PathBuf {
    fixtures().join("file-formats")
}

fn expected() -> Value {
    let text = std::fs::read_to_string(root().join("wh/EXPECTED.json")).expect("EXPECTED.json");
    serde_json::from_str(&text).expect("EXPECTED.json is JSON")
}

fn open(name: &str, exp: &Value) -> Oracle {
    open_table_in(&root(), name, exp)
}

fn strings(v: &Value) -> Vec<&str> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|c| c.as_str().unwrap())
        .collect()
}

/// The generator's rendering of column `c` of `name`.
fn rendered(name: &str, c: &str) -> String {
    let binary = matches!(c, "bin" | "fx") && !name.starts_with("mixed");
    if binary {
        format!("lower(hex({c}))")
    } else {
        format!("CAST({c} AS STRING)")
    }
}

/// Spark's text rows of `name`, a row per line.
fn want(exp: &Value, name: &str) -> Vec<String> {
    exp[name]["text"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            r.as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap_or("NULL"))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

/// Every column of `name` together, each alone, and the row count.
fn check(name: &str) {
    let exp = expected();
    let o = open(name, &exp);
    let s = o.session(&VersionSpec::Current);
    let columns = strings(&exp[name]["columns"]);
    let want = want(&exp, name);
    let select = columns
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{} AS c{i}", rendered(name, c)))
        .collect::<Vec<_>>()
        .join(", ");
    let got = s.rows(&format!("SELECT {select} FROM t ORDER BY id"));
    assert_eq!(got, want, "{name}");
    // A projection of one column may take another way through the decoder.
    for (i, c) in columns.iter().enumerate() {
        let mut got = s.rows(&format!("SELECT {} AS c FROM t", rendered(name, c)));
        let mut one: Vec<String> = exp[name]["text"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r[i].as_str().unwrap_or("NULL").to_owned())
            .collect();
        got.sort();
        one.sort();
        assert_eq!(got, one, "{name}.{c}");
    }
    let count = s.rows("SELECT count(*) FROM t");
    assert_eq!(count, [want.len().to_string()], "{name}");
}

macro_rules! tables {
    ($($test:ident: $($name:literal),+;)+) => {$(
        #[test]
        fn $test() {
            $(check($name);)+
        }
    )+};
}

tables! {
    every_type_in_avro: "avro_types";
    every_type_in_orc: "orc_types";
    uuid_and_fixed_in_avro: "avro_uuid_fixed";
    uuid_and_fixed_in_orc: "orc_uuid_fixed";
    nested_columns_in_avro: "avro_nested";
    nested_columns_in_orc: "orc_nested";
    partition_columns_come_from_the_manifest: "avro_partitioned", "orc_partitioned";
    evolved_columns_resolve_by_id_in_avro: "avro_evolved";
    evolved_columns_resolve_by_id_in_orc: "orc_evolved";
    position_deletes_in_avro: "avro_pos_deletes";
    position_deletes_in_orc: "orc_pos_deletes";
    deletion_vectors_over_avro_and_orc: "avro_dvs", "orc_dvs";
    every_codec_of_avro: "avro_codecs";
    every_codec_of_orc: "orc_codecs";
    a_column_default_for_older_avro_files: "avro_defaults";
    three_formats_in_one_table: "mixed";
    three_formats_of_position_deletes_in_one_table: "mixed_deletes";
}

/// Files of several blocks and stripes: the deleted positions count from the file's start, whichever split
/// reads the block.
#[test]
fn deletes_of_a_file_of_many_blocks() {
    let exp = expected();
    for name in ["avro_blocks", "orc_blocks"] {
        let o = open(name, &exp);
        let s = o.session(&VersionSpec::Current);
        let count = exp[name]["count"].as_u64().unwrap();
        assert_eq!(
            s.rows("SELECT count(*) FROM t"),
            [count.to_string()],
            "{name}"
        );
        assert_eq!(
            s.rows("SELECT count(DISTINCT id) FROM t"),
            [count.to_string()],
            "{name}"
        );
        let deleted: Vec<String> = exp[name]["deleted"]
            .as_array()
            .unwrap()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert!(!deleted.is_empty());
        let sql = format!("SELECT id FROM t WHERE id IN ({})", deleted.join(","));
        assert_eq!(s.rows(&sql), Vec::<String>::new(), "{name}");
    }
}
