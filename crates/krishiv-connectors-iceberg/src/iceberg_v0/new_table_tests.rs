// SPDX-License-Identifier: Apache-2.0
//! `create_table` over an in-memory `TableCreator`: the first metadata file against what
//! Java's `TableMetadata.newTableMetadata` builds, the refusals before anything is written,
//! and what each catalog answer leaves on disk.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use iceberg::spec::{FormatVersion, PrimitiveType, TableMetadata, Transform, Type};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::{ArrayType, DataType, MapType, Metadata, StructField, StructType};

use super::new_table::{CreateOutcome, TableDefinition, create_table, new_metadata};
use super::provider_tests::{Env, env};
use super::sink_tests::local_path;
use crate::pointer_store::{SwapOutcome, TableCreator};

const NAME: &str = "cat.db.t";

#[derive(Clone, Copy)]
pub(super) enum Answer {
    Take,
    Exists,
    Unknown,
    Failed,
}

pub(super) struct Creator {
    answer: Answer,
    /// Refuses every location that contains this text.
    refused: Option<&'static str>,
    /// The metadata locations registered or refused by the catalog.
    asked: Mutex<Vec<String>>,
}

impl Creator {
    pub(super) fn new(answer: Answer) -> Self {
        Self {
            answer,
            refused: None,
            asked: Mutex::default(),
        }
    }
}

#[async_trait]
impl TableCreator for Creator {
    fn name(&self) -> String {
        NAME.to_owned()
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        match self.refused {
            Some(r) if location.contains(r) => Err(InternalError {
                message: format!("refused {location}"),
            }
            .into()),
            _ => Ok(()),
        }
    }

    async fn create(&self, location: &str, metadata: &TableMetadata) -> SwapOutcome {
        // The file is complete before the catalog hears of it.
        let bytes = std::fs::read(local_path(location)).unwrap();
        let written: TableMetadata = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(&written, metadata);
        self.asked.lock().unwrap().push(location.to_owned());
        match self.answer {
            Answer::Take => SwapOutcome::Swapped,
            Answer::Exists => SwapOutcome::Conflict,
            Answer::Unknown => SwapOutcome::Unknown("the connection closed".to_owned()),
            Answer::Failed => SwapOutcome::Failed(
                InternalError {
                    message: "no permission".to_owned(),
                }
                .into(),
            ),
        }
    }
}

pub(super) fn columns() -> StructType {
    StructType::new([
        StructField::new("id", DataType::Long, false)
            .with_metadata(Metadata::with_comment("the key")),
        StructField::new("Day", DataType::Date, true),
    ])
}

fn properties(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn run(
    env: &Env,
    creator: &Creator,
    table: TableDefinition<'_>,
) -> Result<CreateOutcome, KrishivError> {
    let r = env.reg.registered()?;
    env.rt.block_on(create_table(creator, r.io, r.paths, table))
}

/// The metadata files under `location`.
pub(super) fn files(location: &str) -> usize {
    std::fs::read_dir(local_path(location).join("metadata")).map_or(0, Iterator::count)
}

pub(super) fn location(env: &Env) -> String {
    krishiv_exec::files::file_url(&env.dir.path().join("t"))
}

fn refusal(table: TableDefinition<'_>) -> String {
    new_metadata(NAME, table).unwrap_err().to_string()
}

#[test]
fn a_new_table_is_written_then_registered() {
    let env = env();
    let at = location(&env);
    let creator = Creator::new(Answer::Take);
    let columns = columns();
    let done = run(&env, &creator, TableDefinition::new(&at, &columns)).unwrap();
    assert_eq!(done, CreateOutcome::Created);
    let asked = creator.asked.lock().unwrap();
    let [file] = asked.as_slice() else {
        panic!("one create call: {asked:?}")
    };
    assert!(file.starts_with(&format!("{at}/metadata/00000-")), "{file}");
    assert!(local_path(file).exists());
}

#[test]
fn a_file_the_catalog_did_not_take_is_deleted_and_an_unclear_one_kept() {
    let env = env();
    let at = location(&env);
    let columns = columns();
    let go = |answer| {
        run(
            &env,
            &Creator::new(answer),
            TableDefinition::new(&at, &columns),
        )
    };
    assert_eq!(go(Answer::Exists).unwrap(), CreateOutcome::Exists);
    assert_eq!(files(&at), 0);
    let e = go(Answer::Failed).unwrap_err().to_string();
    assert!(e.contains("no permission"), "{e}");
    assert_eq!(files(&at), 0);
    let e = go(Answer::Unknown).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN"
    );
    assert_eq!(files(&at), 1);
}

#[test]
fn a_refused_location_writes_nothing() {
    let env = env();
    let at = location(&env);
    let columns = columns();
    for (refused, props) in [
        ("/t", properties(&[])),
        (
            "/elsewhere",
            properties(&[("write.metadata.path", "file:///elsewhere")]),
        ),
    ] {
        let mut creator = Creator::new(Answer::Take);
        creator.refused = Some(refused);
        let table = TableDefinition::new(&at, &columns).with_properties(props);
        let e = run(&env, &creator, table).unwrap_err().to_string();
        assert!(e.contains("refused"), "{e}");
        assert!(creator.asked.lock().unwrap().is_empty());
        assert_eq!(files(&at), 0);
    }
}

#[test]
fn metadata_defaults_match_java() {
    let columns = columns();
    let m = new_metadata(NAME, TableDefinition::new("file:///w/t", &columns)).unwrap();
    assert_eq!(m.format_version(), FormatVersion::V2);
    assert_eq!(m.location(), "file:///w/t");
    assert_eq!(m.current_schema_id(), 0);
    assert_eq!(m.default_partition_spec_id(), 0);
    assert!(m.default_partition_spec().is_unpartitioned());
    assert!(m.default_sort_order().is_unsorted());
    assert!(m.current_snapshot().is_none());
    assert_eq!(m.last_column_id(), 2);
    assert_eq!(
        m.properties()
            .clone()
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
        properties(&[("write.parquet.compression-codec", "zstd")])
    );
    let id = m.current_schema().field_by_name("id").unwrap();
    assert!(id.required);
    assert_eq!(id.doc.as_deref(), Some("the key"));
    assert!(!m.current_schema().field_by_name("Day").unwrap().required);
}

#[test]
fn properties_pick_the_version_and_reserved_names_are_not_stored() {
    let columns = columns();
    let props = properties(&[
        ("format-version", "3"),
        ("uuid", "mine"),
        ("write.parquet.compression-codec", "snappy"),
        ("write.metadata.metrics.column.id", "full"),
        ("owner", "me"),
    ]);
    let table = TableDefinition::new("file:///w/t", &columns).with_properties(props);
    let m = new_metadata(NAME, table).unwrap();
    assert_eq!(m.format_version(), FormatVersion::V3);
    assert_ne!(m.uuid().to_string(), "mine");
    assert_eq!(
        m.properties()
            .clone()
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
        properties(&[
            ("owner", "me"),
            ("write.metadata.metrics.column.id", "full"),
            ("write.parquet.compression-codec", "snappy"),
        ])
    );

    for (key, value, needle) in [
        ("format-version", "4", "format version 4"),
        ("write.metadata.metrics.column.nope", "full", "column.nope"),
    ] {
        let table = TableDefinition::new("file:///w/t", &columns)
            .with_properties(properties(&[(key, value)]));
        let e = refusal(table);
        assert!(e.contains(needle), "{e}");
    }
}

#[test]
fn partition_columns_are_identity_fields() {
    let columns = columns();
    let by = ["day".to_owned()];
    let table = TableDefinition::new("file:///w/t", &columns).partitioned_by(&by);
    let m = new_metadata(NAME, table).unwrap();
    let [field] = m.default_partition_spec().fields() else {
        panic!("one partition field")
    };
    // The column's own spelling, and Java's first partition field id.
    assert_eq!(field.name, "Day");
    assert_eq!(field.transform, Transform::Identity);
    assert_eq!((field.source_id, field.field_id), (2, 1000));

    let by = ["nope".to_owned()];
    let table = TableDefinition::new("file:///w/t", &columns).partitioned_by(&by);
    assert!(refusal(table).contains("nope"));

    // Two columns that differ in case alone: only the exact name is clear.
    let twins = StructType::new([
        StructField::new("ab", DataType::Integer, true),
        StructField::new("AB", DataType::Integer, true),
    ]);
    let by = ["AB".to_owned()];
    let m = new_metadata(
        NAME,
        TableDefinition::new("file:///w/t", &twins).partitioned_by(&by),
    )
    .unwrap();
    assert_eq!(m.default_partition_spec().fields()[0].source_id, 2);
    let by = ["Ab".to_owned()];
    refusal(TableDefinition::new("file:///w/t", &twins).partitioned_by(&by));

    let nested = StructType::new([StructField::new(
        "s",
        DataType::Struct(columns.clone()),
        true,
    )]);
    let by = ["s".to_owned()];
    let e = refusal(TableDefinition::new("file:///w/t", &nested).partitioned_by(&by));
    assert!(e.contains("nested column s"), "{e}");
}

#[test]
fn types_map_as_spark_type_to_type() {
    let ty = |t: DataType| {
        let columns = StructType::new([StructField::new("c", t, true)]);
        new_metadata(NAME, TableDefinition::new("file:///w/t", &columns)).map(|m| {
            let field = m.current_schema().field_by_name("c").unwrap();
            (*field.field_type).clone()
        })
    };
    for (spark, iceberg) in [
        (DataType::Boolean, PrimitiveType::Boolean),
        (DataType::Byte, PrimitiveType::Int),
        (DataType::Short, PrimitiveType::Int),
        (DataType::Integer, PrimitiveType::Int),
        (DataType::Long, PrimitiveType::Long),
        (DataType::Float, PrimitiveType::Float),
        (DataType::Double, PrimitiveType::Double),
        (DataType::String, PrimitiveType::String),
        (DataType::Binary, PrimitiveType::Binary),
        (DataType::Date, PrimitiveType::Date),
        (DataType::Timestamp, PrimitiveType::Timestamptz),
        (DataType::TimestampNtz, PrimitiveType::Timestamp),
    ] {
        assert_eq!(ty(spark).unwrap(), Type::Primitive(iceberg));
    }

    for refused in [DataType::Null, DataType::Variant] {
        let name = refused.simple_string();
        let e = ty(refused).unwrap_err().to_string();
        assert!(e.contains(&format!("a column of type {name}")), "{e}");
    }

    let Type::List(list) = ty(DataType::Array(Arc::new(ArrayType::new(
        DataType::Long,
        false,
    ))))
    .unwrap() else {
        panic!("a list")
    };
    assert!(list.element_field.required);
    let Type::Map(map) = ty(DataType::Map(Arc::new(MapType::new(
        DataType::String,
        DataType::Struct(columns()),
        true,
    ))))
    .unwrap() else {
        panic!("a map")
    };
    assert!(!map.value_field.required);
    let Type::Struct(inner) = &*map.value_field.field_type else {
        panic!("a struct")
    };
    assert!(inner.fields()[0].required);
    assert_eq!(inner.fields()[0].doc.as_deref(), Some("the key"));
}
