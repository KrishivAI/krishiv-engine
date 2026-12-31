// SPDX-License-Identifier: Apache-2.0
//! Tables whose files are Avro and ORC, written by Spark 4.1.0 + iceberg-spark-runtime 1.12.0
//! (`tests/scripts/gen_iceberg_file_format_goldens.py`, fixtures in
//! `tests/fixtures/iceberg-1.12.0/file-formats/`), read through SQL against the rows Spark read back.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{Array as _, Int64Array};
use arrow_schema::DataType as A;
use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, Struct};
use krishiv_memory::{MemoryConfig, MemoryPool as _, TreePool};
use serde_json::Value;

use super::cow_tests::{add_deletes, append, create};
use super::metadata_tables::MetadataTableKind;
use super::oracle_tests::{Oracle, open_table_in, root as fixtures};
use super::provider_tests::{batch, env, id_field};
use super::sink_tests::{Catalog, expected as sink_expected, local_path, range, read_back};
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
    // The generator ordered by the text of `id`, not by its value: compare as sets of rows.
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    let got = s.rows(&format!("SELECT {select} FROM t"));
    let want = sorted(want);
    assert_eq!(sorted(got), want, "{name}");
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

/// Java's ORC reader refuses a table with a column default ("ORC cannot read default value for field s.b"). The
/// format's specification gives every file format the same defaults, so the rows are those Spark reads from the
/// Avro table that the same statements made.
#[test]
fn a_column_default_for_older_orc_files() {
    let exp = expected();
    let refusal = exp["orc_defaults"]["refused"]["read"]["message"].as_str();
    assert!(refusal.unwrap().contains("ORC cannot read default value"));
    let s = open("orc_defaults", &exp);
    let s = s.session(&VersionSpec::Current);
    let columns = strings(&exp["orc_defaults"]["columns"]);
    assert_eq!(columns, strings(&exp["avro_defaults"]["columns"]));
    let want = want(&exp, "avro_defaults");
    let select: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{} AS c{i}", rendered("orc_defaults", c)))
        .collect();
    let sql = format!("SELECT {} FROM t ORDER BY id", select.join(", "));
    assert_eq!(s.rows(&sql), want);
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

/// `position_deletes` reads the delete files of every format: as many rows as Java's manifests count.
#[test]
fn the_position_deletes_table_reads_every_format() {
    let exp = expected();
    let pool = TreePool::new(&MemoryConfig::default()).child("metadata", None);
    let mut suffixes = BTreeSet::new();
    for name in ["avro_pos_deletes", "orc_pos_deletes", "mixed_deletes"] {
        let o = open(name, &exp);
        let table = |kind| {
            o.rt.block_on(o.table.metadata_table(kind, None, &pool))
                .unwrap_or_else(|e| panic!("{name}: {e}"))
        };
        let files = table(MetadataTableKind::DeleteFiles);
        let counts = files.column_by_name("record_count").unwrap();
        let counted: i64 = counts.as_primitive::<Int64Type>().values().iter().sum();
        let rows = table(MetadataTableKind::PositionDeletes);
        assert!(counted > 0, "{name}");
        assert_eq!(rows.num_rows() as i64, counted, "{name}");
        for column in ["file_path", "pos"] {
            assert_eq!(rows.column_by_name(column).unwrap().null_count(), 0);
        }
        let paths = files.column_by_name("file_path").unwrap();
        for i in 0..files.num_rows() {
            let path = arrow_cast::display::array_value_to_string(paths, i).unwrap();
            suffixes.insert(path.rsplit('.').next().unwrap().to_owned());
        }
    }
    let suffixes: Vec<&str> = suffixes.iter().map(String::as_str).collect();
    assert_eq!(suffixes, ["avro", "orc", "parquet"]);
}

/// An Avro equality delete file (Spark writes none; Flink does) over Avro data files, one of them newer.
#[test]
fn an_avro_equality_delete_file_applies_to_older_files() {
    let env = env();
    let t = create(&env, 2, false, &[("write.format.default", "avro")]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 6));
    add_deletes(&env, &catalog, |_| {
        let path = env.at("eq.avro");
        let b = batch(
            vec![id_field("id", A::Int64, 1)],
            vec![Arc::new(Int64Array::from(vec![Some(2), Some(5), None]))],
        );
        let properties = [("delete-type", "equality"), ("equality-ids", "1")];
        let codec = krishiv_io::IcebergAvroCodec::Snappy;
        let mut encoder =
            krishiv_io::iceberg_avro_encoder(&b.schema(), codec, &properties, &path).unwrap();
        encoder.write(&b).unwrap();
        let mut bytes = Vec::new();
        while let Some(part) = encoder.take_bytes() {
            bytes.extend_from_slice(&part);
        }
        bytes.extend_from_slice(&encoder.finish().unwrap().tail);
        std::fs::write(local_path(&path), &bytes).unwrap();
        let mut d = DataFileBuilder::default();
        d.content(DataContentType::EqualityDeletes)
            .file_path(path)
            .file_format(DataFileFormat::Avro)
            .file_size_in_bytes(bytes.len() as u64)
            .record_count(3)
            .equality_ids(Some(vec![1]))
            .partition(Struct::empty())
            .partition_spec_id(0);
        vec![d.build().unwrap()]
    });
    assert_eq!(read_back(&env, &catalog), sink_expected([0, 1, 3, 4]));
    append(&env, &catalog, range(5, 7));
    assert_eq!(read_back(&env, &catalog), sink_expected([0, 1, 3, 4, 5, 6]));
}

/// An ORC equality delete file. Nothing here writes one yet, so it is a data file Spark wrote, of the ids 5, 10,
/// 15 and 20: a delete file is a file of rows, whose key columns are found by field id.
#[test]
fn an_orc_equality_delete_file_applies_to_older_files() {
    let data = root().join("wh/db/orc_pos_deletes/data");
    let source = std::fs::read_dir(data)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            let name = p.file_name().unwrap().to_str().unwrap();
            name.starts_with("00000-39-")
                && name.ends_with("-00001.orc")
                && !name.contains("deletes")
        })
        .unwrap();
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 22));
    add_deletes(&env, &catalog, |_| {
        let path = env.at("eq.orc");
        let size = std::fs::copy(&source, local_path(&path)).unwrap();
        let mut d = DataFileBuilder::default();
        d.content(DataContentType::EqualityDeletes)
            .file_path(path)
            .file_format(DataFileFormat::Orc)
            .file_size_in_bytes(size)
            .record_count(4)
            .equality_ids(Some(vec![1]))
            .partition(Struct::empty())
            .partition_spec_id(0);
        vec![d.build().unwrap()]
    });
    let kept = || (0..22).filter(|i| ![5, 10, 15, 20].contains(i));
    assert_eq!(read_back(&env, &catalog), sink_expected(kept()));
}
