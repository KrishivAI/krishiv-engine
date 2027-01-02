// SPDX-License-Identifier: Apache-2.0
//! Writes of `unknown` (`VOID`) columns where leaving them out leaves nothing of a column or file, and
//! partitions by one, as Spark 4.1.0 with Iceberg 1.12.0 wrote or refused them per file format.

use std::collections::HashMap;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray as _;
use iceberg::spec::{
    FormatVersion, PartitionSpec, Schema as IcebergSchema, TableMetadata, Transform,
};
use iceberg::{Catalog as _, NamespaceIdent, TableCreation};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use serde_json::{Value, json};

use super::metadata_tables::MetadataTableKind;
use super::provider_tests::{Env, env, provider_session, session};
use super::type_write_tests::{commit_files, committed};
use super::write::{DEFAULT_MAX_OPEN_FILES, DataFileWriter, IcebergClustering, TaskIds};
use super::write_tests::{local, write_all, writer};
use crate::plan::VersionSpec;

/// An empty v3 table `t` of the JSON `fields` writing `format`, partitioned by `identity(partition)`.
fn create(
    env: &Env,
    fields: &Value,
    format: &str,
    partition: Option<&str>,
) -> (TableMetadata, String) {
    let schema: IcebergSchema =
        serde_json::from_value(json!({"type": "struct", "schema-id": 0, "fields": fields}))
            .unwrap();
    let mut spec = PartitionSpec::builder(schema.clone()).with_spec_id(0);
    if let Some(name) = partition {
        spec = spec
            .add_partition_field(name, name, Transform::Identity)
            .unwrap();
    }
    let creation = TableCreation::builder()
        .name("t".to_owned())
        .schema(schema)
        .partition_spec(spec.build().unwrap().into_unbound())
        .properties(HashMap::from([(
            "write.format.default".to_owned(),
            format.to_owned(),
        )]))
        .format_version(FormatVersion::V3)
        .build();
    let t = env
        .rt
        .block_on(
            env.catalog
                .create_table(&NamespaceIdent::new("db".to_owned()), creation),
        )
        .unwrap();
    let location = t.metadata_location().unwrap().to_owned();
    (t.metadata().clone(), location)
}

fn source(sql: &str) -> Vec<RecordBatch> {
    session(Vec::new())
        .run(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn field(id: i32, name: &str, t: &Value) -> Value {
    json!({"id": id, "name": name, "required": false, "type": t})
}

/// One case: the table's columns, its rows, a query over them, and per format whether Spark writes it.
struct Case {
    name: &'static str,
    fields: Value,
    rows: &'static str,
    select: &'static str,
    want: &'static [&'static str],
    /// The column a refusal names; `None` for a table without any stored column.
    column: Option<&'static str>,
    written: &'static [&'static str],
}

fn cases() -> Vec<Case> {
    let id = || field(1, "id", &json!("int"));
    let void = json!("unknown");
    let bare = json!({"type": "struct", "fields": [field(10, "u", &void)]});
    let list = |t: &Value| json!({"type": "list", "element-id": 20, "element": t, "element-required": false});
    vec![
        Case {
            name: "only VOID",
            fields: json!([field(1, "u", &void)]),
            rows: "SELECT CAST(NULL AS VOID) AS u FROM range(3)",
            select: "SELECT count(*), count(u) FROM t",
            want: &["3|0"],
            column: None,
            written: &["orc", "avro"],
        },
        Case {
            name: "a struct of VOID",
            fields: json!([id(), field(2, "s", &bare)]),
            rows: "SELECT id, CASE WHEN id <> 2 THEN named_struct('u', NULL) END AS s \
                   FROM VALUES (1), (2), (3) v(id)",
            select: "SELECT id, s IS NULL, s.u IS NULL FROM t ORDER BY id",
            want: &["1|false|true", "2|true|true", "3|false|true"],
            column: Some("s"),
            written: &["orc", "avro"],
        },
        Case {
            name: "only a struct of VOID",
            fields: json!([field(2, "s", &bare)]),
            rows: "SELECT CASE WHEN id <> 2 THEN named_struct('u', NULL) END AS s \
                   FROM VALUES (1), (2), (3) v(id)",
            select: "SELECT count(*), count(s) FROM t",
            want: &["3|2"],
            column: Some("s"),
            written: &["avro"],
        },
        Case {
            name: "an array of structs of VOID",
            fields: json!([id(), field(2, "a", &list(&bare))]),
            rows: "SELECT id, CASE id WHEN 1 THEN array(named_struct('u', NULL), NULL) \
                   WHEN 2 THEN filter(array(named_struct('u', NULL)), x -> false) END AS a \
                   FROM VALUES (1), (2), (3) v(id)",
            select: "SELECT id, cardinality(a), a IS NULL, \
                     exists(a, x -> x IS NULL), exists(a, x -> x IS NOT NULL) FROM t ORDER BY id",
            want: &[
                "1|2|false|true|true",
                "2|0|false|false|false",
                "3|NULL|true|NULL|NULL",
            ],
            column: Some("a"),
            written: &["orc", "avro"],
        },
        Case {
            name: "an array of VOID",
            fields: json!([id(), field(2, "a", &list(&void))]),
            rows: "SELECT id, CASE WHEN id = 1 THEN array(NULL) END AS a FROM VALUES (1), (2) v(id)",
            select: "SELECT id, cardinality(a), a IS NULL FROM t ORDER BY id",
            want: &["1|1|false", "2|NULL|true"],
            column: Some("a"),
            written: &["avro"],
        },
    ]
}

/// The error of opening a writer of `m`.
fn refusal(env: &Env, m: &TableMetadata) -> Option<String> {
    let pool = TreePool::new(&MemoryConfig::default());
    let id = pool.register("write", None);
    let ids = TaskIds {
        partition_id: 0,
        attempt_id: 0,
        write_id: "w1",
    };
    DataFileWriter::new(m, &env.reg, ids, 1, Reservation::new(pool, id))
        .err()
        .map(|e| e.to_string())
}

/// What Spark writes is written and reads back; what its writers fail on is refused before any file, by
/// an error that names the column.
#[test]
fn columns_without_a_stored_value_are_written_or_refused_as_in_spark() {
    for c in cases() {
        for format in ["parquet", "orc", "avro"] {
            let at = format!("{} in {format}", c.name);
            let env = env();
            let (m, location) = create(&env, &c.fields, format, None);
            if !c.written.contains(&format) {
                let e = refusal(&env, &m).unwrap_or_else(|| panic!("{at} is not refused"));
                assert!(e.contains("KRISHIV_UNSUPPORTED_FEATURE"), "{at}: {e}");
                let names = c.column.map_or_else(
                    || "columns are all VOID".to_owned(),
                    |n| format!("the column {n} "),
                );
                assert!(e.contains(&names), "{at}: {e}");
                assert!(!local(m.location()).join("data").exists(), "{at}");
                continue;
            }
            let batches = source(c.rows);
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            let files = write_all(&env, writer(&env, &m, DEFAULT_MAX_OPEN_FILES), &batches);
            assert_eq!(
                files.iter().map(|f| f.rows).sum::<u64>(),
                rows as u64,
                "{at}"
            );
            let s = committed(&env, &m, &location, &files);
            assert_eq!(s.rows(c.select), c.want, "{at}");
        }
    }
}

/// Spark partitions by a `VOID` column: every row is in the partition NULL.
#[test]
fn a_void_partition_column_gives_the_null_partition() {
    let fields = json!([
        field(1, "u", &json!("unknown")),
        field(2, "id", &json!("int"))
    ]);
    for format in ["parquet", "orc", "avro"] {
        let env = env();
        let (m, location) = create(&env, &fields, format, Some("u"));
        assert!(IcebergClustering::new(&m).unwrap().is_some(), "{format}");
        let batches = source("SELECT CAST(NULL AS VOID) AS u, id FROM VALUES (1), (2) v(id)");
        let files = write_all(&env, writer(&env, &m, DEFAULT_MAX_OPEN_FILES), &batches);
        let [file] = files.as_slice() else {
            panic!("{format}: {} files", files.len());
        };
        assert!(file.location.contains("/u=null/"), "{}", file.location);
        assert_eq!(file.partition.fields(), [None], "{format}");

        let table = commit_files(&env, &m, &location, &files);
        let s = provider_session(env.provider(&table, &VersionSpec::Current).unwrap());
        assert_eq!(
            s.rows("SELECT id, u FROM t ORDER BY id"),
            ["1|NULL", "2|NULL"]
        );
        assert_eq!(s.rows("SELECT count(*) FROM t WHERE u IS NULL"), ["2"]);
        assert_eq!(s.rows("SELECT count(*) FROM t WHERE u IS NOT NULL"), ["0"]);
        // The partition column's type is `unknown` in the metadata tables too.
        let pool = TreePool::new(&MemoryConfig::default()).child("metadata", None);
        for kind in [MetadataTableKind::Files, MetadataTableKind::Partitions] {
            let b = env
                .rt
                .block_on(table.metadata_table(kind, None, &pool))
                .unwrap();
            assert_eq!(b.num_rows(), 1, "{format}: {kind:?}");
            let partition = b.column_by_name("partition").unwrap().as_struct();
            assert_eq!(partition.column_names(), ["u"], "{format}: {kind:?}");
            assert_eq!(
                *partition.column(0).data_type(),
                arrow_schema::DataType::Null,
                "{format}: {kind:?}"
            );
        }
    }
}
