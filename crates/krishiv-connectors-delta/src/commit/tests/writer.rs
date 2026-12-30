// SPDX-License-Identifier: Apache-2.0
//! The actions Krishiv writes itself (design note `0.4-delta-actions` r4, DF-0b) on copies of
//! the delta-spark 4.4.1 oracle tables: every action the writer emits, read back by the kernel;
//! every refusal, with no new commit; the §3.4 conflict cases; and the protocol closure of each
//! injectable feature loaded by the kernel (§4 item 3, kernel side; the delta-spark side is
//! `tests/scripts/delta_df0b_roundtrip.sh`).

use std::collections::HashMap;

use delta_kernel::actions::Metadata;
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{DataType, MetadataValue, PrimitiveType, StructField, StructType};

use super::super::actions::{
    self, CdcFile, MetadataChange, ProtocolChange, RestoredFile, RestoredVector, SchemaOp,
    TableActions,
};
use super::super::column_mapping::{self, Mode};
use super::super::protocol::{self, Protocol};
use super::*;

fn oracle(name: &str) -> Env {
    Env::of(
        &fixture().parent().unwrap().join(name),
        DeltaLimits::default(),
    )
}

fn read_metadata(s: &SnapshotRef) -> Metadata {
    s.table_configuration().metadata().clone()
}

fn schema(m: &Metadata) -> StructType {
    m.parse_schema().unwrap()
}

/// A commit of `actions` only, recorded as `op`.
fn metadata_only(op: &'static str, actions: TableActions) -> StagedCommit {
    StagedCommit {
        operation: CommitOperation::Custom(op),
        operation_parameters: Vec::new(),
        actions,
        ..staged("w", Vec::new(), ReadSet::default())
    }
}

fn evolve(m: Metadata) -> TableActions {
    TableActions {
        metadata: Some(MetadataChange::Evolve(m)),
        ..TableActions::default()
    }
}

fn upgrade(add: &[&str]) -> TableActions {
    TableActions {
        protocol: Some(ProtocolChange {
            add: add.iter().map(|f| (*f).to_owned()).collect(),
            drop: Vec::new(),
        }),
        ..TableActions::default()
    }
}

fn with_config(m: &Metadata, pairs: &[(&str, &str)]) -> Metadata {
    let mut config = m.configuration().clone();
    for (k, v) in pairs {
        config.insert((*k).to_owned(), (*v).to_owned());
    }
    actions::evolve_metadata(m, None, Some(config), None).unwrap()
}

fn with_schema(m: &Metadata, s: &StructType, config: Option<HashMap<String, String>>) -> Metadata {
    actions::evolve_metadata(m, Some(s), config, None).unwrap()
}

/// The action names of a commit file, in order.
fn names(log: &[Value]) -> Vec<String> {
    log.iter()
        .map(|a| a.as_object().unwrap().keys().next().unwrap().clone())
        .collect()
}

fn has_crc(env: &Env, version: u64) -> bool {
    env.dir
        .join(format!("_delta_log/{version:020}.crc"))
        .exists()
}

/// `r` is a refusal of class `want` whose message contains `text`, and nothing was committed.
fn refused(
    env: &Env,
    before: u64,
    r: Result<Committed, KrishivError>,
    want: ErrorClass,
    text: &str,
) {
    let (c, m) = class(r);
    assert_eq!(c, want, "{m}");
    assert!(m.contains(text), "{m}");
    assert_eq!(env.latest(), before, "a refusal committed something");
}

fn field(s: &StructType, name: &str) -> StructField {
    s.field(name).unwrap().clone()
}

fn replace_field(s: &StructType, f: &StructField) -> StructType {
    StructType::try_new(s.fields().map(|g| {
        if g.name == f.name {
            f.clone()
        } else {
            g.clone()
        }
    }))
    .unwrap()
}

// ---- Every action type, read back by the kernel ------------------------------------------------

#[test]
fn a_property_change_is_a_metadata_only_commit_the_kernel_reads_back() {
    let env = Env::new();
    let s = env.snapshot();
    let m = with_config(
        &read_metadata(&s),
        &[("delta.logRetentionDuration", "interval 60 days")],
    );
    let c = env
        .commit(&s, metadata_only("SET TBLPROPERTIES", evolve(m)))
        .unwrap();
    assert_eq!(c.version, 2);
    let log = env.log(2);
    assert_eq!(names(&log), ["commitInfo", "metaData"]);
    assert_eq!(log[0]["commitInfo"]["operation"], "SET TBLPROPERTIES");
    assert_eq!(log[0]["commitInfo"]["tags"][WRITE_ID_TAG], "w");
    assert_eq!(
        log[1]["metaData"]["id"],
        "03246d81-d79c-4502-989f-051b37098478"
    );
    assert!(!has_crc(&env, 2), "no .crc after an injected commit");
    let back = env.snapshot();
    assert_eq!(back.version(), 2);
    assert_eq!(
        read_metadata(&back).configuration()["delta.logRetentionDuration"],
        "interval 60 days"
    );
    // An ordinary append on top goes through the kernel's own committer.
    let next = env
        .commit(
            &back,
            staged("b", vec![add("b.parquet", Some("x"))], ReadSet::default()),
        )
        .unwrap();
    assert_eq!(next.version, 3);
    assert_eq!(names(&env.log(3)), ["commitInfo", "add"]);
}

#[test]
fn a_comment_rides_along_with_an_append() {
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let mut id = field(&sc, "id");
    id.metadata.insert(
        "comment".to_owned(),
        MetadataValue::String("the key".to_owned()),
    );
    let m = with_schema(&m, &replace_field(&sc, &id), None);
    let c = env
        .commit(
            &s,
            StagedCommit {
                actions: evolve(m),
                ..staged("w", vec![add("a.parquet", Some("x"))], ReadSet::default())
            },
        )
        .unwrap();
    assert_eq!(
        names(&env.log(c.version)),
        ["commitInfo", "metaData", "add"]
    );
    let back = schema(&read_metadata(&env.snapshot()));
    assert_eq!(
        back.field("id").unwrap().metadata["comment"],
        MetadataValue::String("the key".to_owned())
    );
}

#[test]
fn a_protocol_upgrade_is_closed_and_read_back() {
    let env = Env::new();
    let s = env.snapshot();
    let c = env
        .commit(
            &s,
            metadata_only("UPGRADE PROTOCOL", upgrade(&["deletionVectors"])),
        )
        .unwrap();
    let log = env.log(c.version);
    assert_eq!(names(&log), ["commitInfo", "protocol"]);
    assert_eq!(
        log[1],
        json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"],
            "writerFeatures": ["appendOnly", "deletionVectors", "invariants"]}})
    );
    let back = Protocol::of_snapshot(&env.snapshot());
    assert!(back.supports("deletionVectors") && back.supports("invariants"));
    // Asking again for a supported feature writes nothing.
    let again = env.snapshot();
    let c = env
        .commit(
            &again,
            metadata_only("UPGRADE PROTOCOL", upgrade(&["deletionVectors"])),
        )
        .unwrap();
    assert_eq!(names(&env.log(c.version)), ["commitInfo"]);
}

/// A commit file larger than `krishiv.catalog.maxMetadataBytes` is never published: the reader
/// would refuse it, so every later snapshot would fail to load.
#[test]
fn a_commit_over_the_metadata_limit_is_never_written() {
    let env = Env::with_limits(DeltaLimits {
        max_metadata_bytes: 4000,
        ..DeltaLimits::default()
    });
    let s = env.snapshot();
    let m = with_config(
        &read_metadata(&s),
        &[("delta.enableChangeDataFeed", "true")],
    );
    env.commit(
        &s,
        metadata_only(
            "SET TBLPROPERTIES",
            TableActions {
                metadata: Some(MetadataChange::Evolve(m)),
                ..upgrade(&["changeDataFeed"])
            },
        ),
    )
    .unwrap();
    let s = env.snapshot();
    let before = env.latest();
    let cdc = (0..60)
        .map(|i| CdcFile {
            path: format!("_change_data/cdc-{i:05}-{}.parquet", "x".repeat(40)),
            partition_values: HashMap::new(),
            size: 1,
            tags: std::collections::BTreeMap::new(),
        })
        .collect();
    let (c, msg) = class(env.commit(
        &s,
        StagedCommit {
            actions: TableActions {
                cdc,
                ..TableActions::default()
            },
            ..staged("w", vec![add("c.parquet", Some("x"))], ReadSet::default())
        },
    ));
    assert_eq!(c, ErrorClass::KrishivCatalogLimitExceeded, "{msg}");
    assert!(msg.contains("4000 bytes"), "{msg}");
    assert_eq!(env.latest(), before, "nothing was written");
    assert_eq!(env.snapshot().version(), before, "the table still loads");
}

#[test]
fn enabling_cdf_writes_protocol_then_metadata_and_cdc_files_go_last() {
    let env = Env::new();
    let s = env.snapshot();
    let m = with_config(
        &read_metadata(&s),
        &[("delta.enableChangeDataFeed", "true")],
    );
    let c = env
        .commit(
            &s,
            metadata_only(
                "SET TBLPROPERTIES",
                TableActions {
                    metadata: Some(MetadataChange::Evolve(m)),
                    ..upgrade(&["changeDataFeed"])
                },
            ),
        )
        .unwrap();
    let log = env.log(c.version);
    assert_eq!(names(&log), ["commitInfo", "protocol", "metaData"]);
    assert_eq!(log[1]["protocol"]["minWriterVersion"], 7);

    let s = env.snapshot();
    let cdc = CdcFile {
        path: "_change_data/cdc-00000.parquet".to_owned(),
        partition_values: [("p".to_owned(), Some("x".to_owned()))]
            .into_iter()
            .collect(),
        size: 42,
        tags: std::collections::BTreeMap::new(),
    };
    let c = env
        .commit(
            &s,
            StagedCommit {
                actions: TableActions {
                    cdc: vec![cdc],
                    ..TableActions::default()
                },
                ..staged("w2", vec![add("c.parquet", Some("x"))], ReadSet::default())
            },
        )
        .unwrap();
    let log = env.log(c.version);
    assert_eq!(names(&log), ["commitInfo", "add", "cdc"]);
    assert_eq!(
        log[2],
        json!({"cdc": {"path": "_change_data/cdc-00000.parquet",
            "partitionValues": {"p": "x"}, "size": 42, "dataChange": false}})
    );
    assert_eq!(env.snapshot().version(), c.version);

    // cdc paths stay under `_change_data/`; `..` inside a file name is only a name.
    let s = env.snapshot();
    let cdc_at = |path: &str| TableActions {
        cdc: vec![CdcFile {
            path: path.to_owned(),
            partition_values: HashMap::new(),
            size: 1,
            tags: std::collections::BTreeMap::new(),
        }],
        ..TableActions::default()
    };
    let before = env.latest();
    for bad in [
        "x.parquet",
        "_change_data/../x.parquet",
        "_change_data/./x.parquet",
        "_change_data//x.parquet",
    ] {
        refused(
            &env,
            before,
            env.commit(&s, metadata_only("WRITE CDC", cdc_at(bad))),
            ErrorClass::InternalError,
            "is not under",
        );
    }
    let c = env
        .commit(
            &s,
            metadata_only("WRITE CDC", cdc_at("_change_data/a..b.parquet")),
        )
        .unwrap();
    assert_eq!(
        env.log(c.version)[1]["cdc"]["path"],
        "_change_data/a..b.parquet"
    );
}

#[test]
fn restored_files_are_written_whole_and_stay_inside_the_table() {
    let env = Env::new();
    let s = env.snapshot();
    let file = |path: &str| RestoredFile {
        path: path.to_owned(),
        partition_values: [("p".to_owned(), Some("x".to_owned()))]
            .into_iter()
            .collect(),
        size: 42,
        modification_time: 7,
        stats: Some(r#"{"numRecords":3}"#.to_owned()),
        tags: [("k".to_owned(), "v".to_owned())].into_iter().collect(),
        deletion_vector: None,
    };
    let restored = |files: Vec<RestoredFile>| TableActions {
        restored: files,
        ..TableActions::default()
    };
    let with_vector = RestoredFile {
        stats: None,
        tags: std::collections::BTreeMap::new(),
        deletion_vector: Some(RestoredVector {
            storage_type: "u".to_owned(),
            path_or_inline_dv: "ab^-aqEH.-t@S}K{vb[*k^".to_owned(),
            offset: Some(4),
            size_in_bytes: 40,
            cardinality: 1,
        }),
        ..file("p=x/old%20b.parquet")
    };
    let c = env
        .commit(
            &s,
            StagedCommit {
                actions: restored(vec![file("p=x/old-a.parquet"), with_vector]),
                ..staged("w2", vec![add("c.parquet", Some("x"))], ReadSet::default())
            },
        )
        .unwrap();
    let log = env.log(c.version);
    assert_eq!(names(&log), ["commitInfo", "add", "add", "add"]);
    assert_eq!(
        log[2],
        json!({"add": {"path": "p=x/old-a.parquet", "partitionValues": {"p": "x"}, "size": 42,
            "modificationTime": 7, "dataChange": true, "stats": "{\"numRecords\":3}",
            "tags": {"k": "v"}}})
    );
    assert_eq!(
        log[3],
        json!({"add": {"path": "p=x/old%20b.parquet", "partitionValues": {"p": "x"}, "size": 42,
            "modificationTime": 7, "dataChange": true,
            "deletionVector": {"storageType": "u", "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
                "offset": 4, "sizeInBytes": 40, "cardinality": 1}}})
    );

    let s = env.snapshot();
    let before = env.latest();
    for bad in [
        "",
        "/x.parquet",
        "../x.parquet",
        "p=x/./x.parquet",
        "s3://b/x.parquet",
    ] {
        refused(
            &env,
            before,
            env.commit(&s, metadata_only("RESTORE", restored(vec![file(bad)]))),
            ErrorClass::InternalError,
            "is not a path inside the table",
        );
    }
}

#[test]
fn column_mapping_add_rename_and_drop_keep_ids_and_physical_names() {
    let env = oracle("column-mapping-name");
    let s = env.snapshot();
    let start = s.version();
    let m = read_metadata(&s);
    let before = schema(&m);
    let a2 = field(&before, "a2");

    // Add: a new column gets id maxColumnId + 1 and a fresh physical name.
    let mut config = m.configuration().clone();
    let added = StructType::try_new(
        before
            .fields()
            .cloned()
            .chain([StructField::nullable("c", DataType::INTEGER)]),
    )
    .unwrap();
    let added = column_mapping::assign_new_fields(added, &mut config).unwrap();
    env.commit(
        &s,
        metadata_only("ADD COLUMNS", evolve(with_schema(&m, &added, Some(config)))),
    )
    .unwrap();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let c = field(&sc, "c");
    assert_eq!(c.column_mapping_id(), Some(9));
    assert_eq!(m.configuration()[column_mapping::MAX_ID_KEY], "9");

    // Rename: same id and physical name.
    let renamed = column_mapping::rename(sc, Mode::Name, &["a2".to_owned()], "a3").unwrap();
    env.commit(
        &s,
        metadata_only("RENAME COLUMN", evolve(with_schema(&m, &renamed, None))),
    )
    .unwrap();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let a3 = field(&sc, "a3");
    assert_eq!(a3.column_mapping_id(), a2.column_mapping_id());
    assert_eq!(
        a3.metadata[column_mapping::PHYSICAL_NAME_KEY],
        a2.metadata[column_mapping::PHYSICAL_NAME_KEY]
    );

    // Drop: gone, and maxColumnId stays.
    let dropped = column_mapping::drop(sc, Mode::Name, &["c".to_owned()]).unwrap();
    env.commit(
        &s,
        metadata_only("DROP COLUMNS", evolve(with_schema(&m, &dropped, None))),
    )
    .unwrap();
    let back = env.snapshot();
    assert_eq!(back.version(), start + 3);
    let m = read_metadata(&back);
    assert!(schema(&m).field("c").is_none());
    assert_eq!(m.configuration()[column_mapping::MAX_ID_KEY], "9");

    // A later column never reuses the dropped id.
    let mut config = m.configuration().clone();
    let again = StructType::try_new(
        schema(&m)
            .fields()
            .cloned()
            .chain([StructField::nullable("c", DataType::INTEGER)]),
    )
    .unwrap();
    let again = column_mapping::assign_new_fields(again, &mut config).unwrap();
    assert_eq!(again.field("c").unwrap().column_mapping_id(), Some(10));
}

#[test]
fn a_rename_on_a_mapped_table_rides_along_with_an_append() {
    let env = oracle("column-mapping-name");
    let s = env.snapshot();
    let m = read_metadata(&s);
    let before = schema(&m).field("a2").unwrap().clone();
    let renamed = column_mapping::rename(schema(&m), Mode::Name, &["a2".to_owned()], "a9").unwrap();
    let c = env
        .commit(
            &s,
            StagedCommit {
                actions: evolve(with_schema(&m, &renamed, None)),
                ..staged(
                    "w",
                    vec![add_values(
                        "x.parquet",
                        &[("col-c624472b-8b37-406f-827b-ac59740023c1", Some("x"))],
                    )],
                    ReadSet::default(),
                )
            },
        )
        .unwrap();
    assert_eq!(
        names(&env.log(c.version)),
        ["commitInfo", "metaData", "add"]
    );
    let back = schema(&read_metadata(&env.snapshot()));
    assert!(back.field("a2").is_none());
    let a9 = back.field("a9").unwrap();
    assert_eq!(a9.data_type(), before.data_type());
    assert_eq!(a9.metadata, before.metadata, "id and physical name kept");
    assert_eq!(a9.column_mapping_id(), before.column_mapping_id());
}

#[test]
fn widening_records_the_type_change() {
    let env = oracle("type-widening");
    let s = env.snapshot();
    let m = read_metadata(&s);
    let to = PrimitiveType::Decimal(delta_kernel::schema::DecimalType::try_new(20, 0).unwrap());
    let widened = column_mapping::widen(schema(&m), &["id".to_owned()], &to).unwrap();
    let c = env
        .commit(
            &s,
            metadata_only("CHANGE COLUMN", evolve(with_schema(&m, &widened, None))),
        )
        .unwrap();
    let back = schema(&read_metadata(&env.snapshot()));
    let id = field(&back, "id");
    assert_eq!(id.data_type, DataType::Primitive(to.clone()));
    assert!(column_mapping::records_change(
        &id,
        &PrimitiveType::Long,
        &to
    ));
    assert_eq!(names(&env.log(c.version)), ["commitInfo", "metaData"]);
}

#[test]
fn a_partition_column_widens_only_in_a_metadata_only_commit() {
    let env = Env::new();
    let s = env.snapshot();
    env.commit(
        &s,
        metadata_only("UPGRADE PROTOCOL", upgrade(&["typeWidening"])),
    )
    .unwrap();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let widened =
        column_mapping::widen(schema(&m), &["n".to_owned()], &PrimitiveType::Long).unwrap();
    let wide = with_schema(&m, &widened, None);

    // Inside a write: refused, nothing committed.
    let before = env.latest();
    refused(
        &env,
        before,
        env.commit(
            &s,
            StagedCommit {
                actions: evolve(wide.clone()),
                ..staged("w", vec![add("a.parquet", Some("x"))], ReadSet::default())
            },
        ),
        ErrorClass::KrishivUnsupportedFeature,
        actions::WIDEN_PARTITION_IN_WRITE_FEATURE,
    );

    // Alone: committed.
    let c = env
        .commit(&s, metadata_only("CHANGE COLUMN", evolve(wide)))
        .unwrap();
    assert_eq!(c.version, before + 1);
    let back = schema(&read_metadata(&env.snapshot()));
    assert_eq!(back.field("n").unwrap().data_type, DataType::LONG);
}

#[test]
fn a_replace_keeping_partitioning_rewrites_the_schema_with_its_files() {
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let new_schema = StructType::try_new(
        [StructField::nullable("v", DataType::STRING)]
            .into_iter()
            .chain(sc.fields().filter(|f| f.name != "id").cloned()),
    )
    .unwrap();
    let new = with_schema(&m, &new_schema, None);
    let removes = env.removes(&s, "p=a%20b");
    let c = env
        .commit(
            &s,
            StagedCommit {
                operation_parameters: vec![
                    ("mode".to_owned(), Some("Overwrite".to_owned())),
                    ("overwriteSchema".to_owned(), Some("true".to_owned())),
                ],
                removes: vec![removes],
                actions: TableActions {
                    metadata: Some(MetadataChange::Replace(new)),
                    ..TableActions::default()
                },
                ..staged("w", vec![add("r.parquet", Some("a b"))], whole_table())
            },
        )
        .unwrap();
    assert_eq!(
        names(&env.log(c.version)),
        ["commitInfo", "metaData", "add", "remove"]
    );
    let back = schema(&read_metadata(&env.snapshot()));
    assert!(back.field("id").is_none());
    assert_eq!(
        back.field("v"),
        Some(&StructField::nullable("v", DataType::STRING))
    );
}

#[test]
fn a_kernel_schema_operation_counts_as_a_metadata_change() {
    let env = Env::new();
    let s = env.snapshot();
    let c = env
        .commit(
            &s,
            StagedCommit {
                operation: CommitOperation::AlterTable,
                operation_parameters: Vec::new(),
                actions: TableActions {
                    schema_ops: vec![SchemaOp::AddColumn(StructField::nullable(
                        "extra",
                        DataType::STRING,
                    ))],
                    ..TableActions::default()
                },
                ..staged("w", Vec::new(), ReadSet::default())
            },
        )
        .unwrap();
    let log = env.log(c.version);
    assert!(names(&log).contains(&"metaData".to_owned()), "{log:?}");
    assert_eq!(
        schema(&read_metadata(&env.snapshot())).field("extra"),
        Some(&StructField::nullable("extra", DataType::STRING))
    );

    // ... so a winning metaData conflicts with it.
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(
        2,
        &[
            json!({"commitInfo": {"operation": "SET TBLPROPERTIES"}}),
            metadata_partitioned_by(&["p", "n", "d", "ts"]),
        ],
    );
    let (c, m) = class(env.commit(
        &s,
        StagedCommit {
            operation: CommitOperation::AlterTable,
            operation_parameters: Vec::new(),
            actions: TableActions {
                schema_ops: vec![SchemaOp::SetNullable(ColumnName::new(["id"]))],
                ..TableActions::default()
            },
            ..staged("w", Vec::new(), ReadSet::default())
        },
    ));
    assert_eq!(c, ErrorClass::DeltaMetadataChanged, "{m}");
}

// ---- Refusals: each before any commit ---------------------------------------------------------

#[test]
fn enabling_in_commit_timestamps_is_refused_by_every_route() {
    // Property alone, property with the protocol, and inside a write.
    for (with_protocol, with_files) in [(false, false), (true, false), (true, true)] {
        let env = Env::new();
        let s = env.snapshot();
        let m = with_config(
            &read_metadata(&s),
            &[("delta.enableInCommitTimestamps", "true")],
        );
        let mut a = evolve(m);
        if with_protocol {
            a.protocol = upgrade(&["inCommitTimestamp"]).protocol;
        }
        let adds = if with_files {
            vec![add("a.parquet", Some("x"))]
        } else {
            Vec::new()
        };
        let before = env.latest();
        refused(
            &env,
            before,
            env.commit(
                &s,
                StagedCommit {
                    actions: a,
                    ..staged("w", adds, ReadSet::default())
                },
            ),
            ErrorClass::KrishivUnsupportedFeature,
            actions::ENABLE_ICT_FEATURE,
        );
    }
}

#[test]
fn nested_timestamp_ntz_needs_its_feature_and_variant_is_refused() {
    use delta_kernel::schema::{ArrayType, MapType};
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let before = env.latest();
    let with_column = |f: StructField| {
        with_schema(
            &m,
            &StructType::try_new(sc.fields().cloned().chain([f])).unwrap(),
            None,
        )
    };
    let ntz = DataType::Primitive(PrimitiveType::TimestampNtz);
    for column in [
        StructField::nullable("a", ArrayType::new(ntz.clone(), true)),
        StructField::nullable("k", MapType::new(ntz.clone(), DataType::STRING, true)),
        StructField::nullable(
            "v",
            MapType::new(
                DataType::STRING,
                ArrayType::new(
                    DataType::try_struct_type([StructField::nullable("t", ntz.clone())]).unwrap(),
                    true,
                ),
                true,
            ),
        ),
    ] {
        let what = column.name.clone();
        let (c, msg) = class(env.commit(
            &s,
            metadata_only("ADD COLUMNS", evolve(with_column(column))),
        ));
        assert_eq!(c, ErrorClass::InternalError, "{what}: {msg}");
        assert!(msg.contains("[timestampNtz]"), "{what}: {msg}");
        assert_eq!(env.latest(), before, "{what}");
    }
    // With the feature in the same commit, the nested column commits.
    let mut both = evolve(with_column(StructField::nullable(
        "a",
        ArrayType::new(ntz, true),
    )));
    both.protocol = upgrade(&["timestampNtz"]).protocol;
    let c = env.commit(&s, metadata_only("ADD COLUMNS", both)).unwrap();
    assert_eq!(
        names(&env.log(c.version)),
        ["commitInfo", "protocol", "metaData"]
    );
    let back = env.snapshot();
    assert_eq!(
        schema(&read_metadata(&back))
            .field("a")
            .map(StructField::data_type),
        Some(&DataType::from(ArrayType::new(
            DataType::TIMESTAMP_NTZ,
            true
        )))
    );
    assert!(Protocol::of_snapshot(&back).supports("timestampNtz"));

    // A variant column, top level or nested, is refused for writes.
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let before = env.latest();
    for column in [
        StructField::nullable("var", DataType::unshredded_variant()),
        StructField::nullable("arr", ArrayType::new(DataType::unshredded_variant(), true)),
    ] {
        let new = with_schema(
            &m,
            &StructType::try_new(sc.fields().cloned().chain([column])).unwrap(),
            None,
        );
        refused(
            &env,
            before,
            env.commit(&s, metadata_only("ADD COLUMNS", evolve(new))),
            ErrorClass::DeltaUnsupportedFeaturesForWrite,
            "variantType",
        );
    }
}

#[test]
fn turning_column_mapping_on_keeps_existing_names_and_only_goes_to_name() {
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let before = env.latest();
    let enable = |mode: &str, own_names: bool| {
        let mut config = m.configuration().clone();
        config.insert(column_mapping::MODE_KEY.to_owned(), mode.to_owned());
        let mapped = if own_names {
            column_mapping::enable_on_existing(sc.clone(), &mut config).unwrap()
        } else {
            column_mapping::assign_new_fields(sc.clone(), &mut config).unwrap()
        };
        let mut a = evolve(with_schema(&m, &mapped, Some(config)));
        a.protocol = upgrade(&["columnMapping"]).protocol;
        metadata_only("SET TBLPROPERTIES", a)
    };

    // Fresh physical names would leave every existing file reading as NULLs.
    let (c, msg) = class(env.commit(&s, enable("name", false)));
    assert_eq!(c, ErrorClass::InternalError, "{msg}");
    assert!(msg.contains("keeps its own name"), "{msg}");
    assert_eq!(env.latest(), before);
    // delta-spark allows only none to name.
    refused(
        &env,
        before,
        env.commit(&s, enable("id", true)),
        ErrorClass::KrishivUnsupportedFeature,
        "from 'none' to 'id'",
    );

    // none to name with each column's own name as physical name commits and reads back.
    env.commit(&s, enable("name", true)).unwrap();
    let s = env.snapshot();
    assert!(Protocol::of_snapshot(&s).supports("columnMapping"));
    let m = read_metadata(&s);
    assert_eq!(Mode::of(m.configuration()), Mode::Name);
    for f in column_mapping::walk(&schema(&m)) {
        assert_eq!(
            f.physical_name(),
            Some(f.field.name.as_str()),
            "{}",
            f.dotted()
        );
        assert!(f.id().is_some(), "{}", f.dotted());
    }
    assert_eq!(m.configuration()[column_mapping::MAX_ID_KEY], "5");

    // An existing mapped table's mode stays.
    let env = oracle("column-mapping-name");
    let s = env.snapshot();
    let m = read_metadata(&s);
    let before = env.latest();
    refused(
        &env,
        before,
        env.commit(
            &s,
            metadata_only(
                "SET TBLPROPERTIES",
                evolve(with_config(&m, &[(column_mapping::MODE_KEY, "id")])),
            ),
        ),
        ErrorClass::KrishivUnsupportedFeature,
        "from 'name' to 'id'",
    );
    assert_eq!(
        column_mapping::enable_on_existing(schema(&m), &mut m.configuration().clone()).unwrap_err(),
        column_mapping::MappingError::Invalid(
            "column `id` already carries column mapping metadata".to_owned()
        ),
    );
}

#[test]
fn constraints_generated_and_identity_columns_are_refused() {
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let before = env.latest();

    let constraint = with_config(&m, &[("delta.constraints.positive", "id > 0")]);
    refused(
        &env,
        before,
        env.commit(&s, metadata_only("ADD CONSTRAINT", evolve(constraint))),
        ErrorClass::DeltaUnsupportedFeaturesForWrite,
        "checkConstraints",
    );

    let sc = schema(&m);
    for (key, value, feature) in [
        (
            "delta.generationExpression",
            MetadataValue::String("id + 1".to_owned()),
            "generatedColumns",
        ),
        (
            "delta.identity.start",
            MetadataValue::Number(1),
            "identityColumns",
        ),
    ] {
        let mut id = field(&sc, "id");
        id.metadata.insert(key.to_owned(), value);
        let new = with_schema(&m, &replace_field(&sc, &id), None);
        refused(
            &env,
            before,
            env.commit(&s, metadata_only("CHANGE COLUMN", evolve(new))),
            ErrorClass::DeltaUnsupportedFeaturesForWrite,
            feature,
        );
    }

    for feature in [
        "checkConstraints",
        "generatedColumns",
        "identityColumns",
        "rowTracking",
    ] {
        refused(
            &env,
            before,
            env.commit(&s, metadata_only("UPGRADE PROTOCOL", upgrade(&[feature]))),
            ErrorClass::DeltaUnsupportedFeaturesForWrite,
            feature,
        );
    }
}

#[test]
fn a_replace_changing_partitioning_with_files_is_refused() {
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let new = Metadata::from_parts(
        m.id().to_owned(),
        None,
        None,
        m.format_provider().to_owned(),
        m.format_options().clone(),
        m.schema_string().clone(),
        vec!["p".to_owned()],
        m.created_time(),
        m.configuration().clone(),
    );
    let before = env.latest();
    refused(
        &env,
        before,
        env.commit(
            &s,
            StagedCommit {
                actions: TableActions {
                    metadata: Some(MetadataChange::Replace(new)),
                    ..TableActions::default()
                },
                ..staged("w", vec![add("a.parquet", Some("x"))], whole_table())
            },
        ),
        ErrorClass::UnsupportedFeatureTableOperation,
        "partitioning",
    );
}

/// A replace with data files of `new` on `env`'s table.
fn replace_with_files(
    env: &Env,
    s: &SnapshotRef,
    new: Metadata,
) -> Result<Committed, KrishivError> {
    env.commit(
        s,
        StagedCommit {
            actions: TableActions {
                metadata: Some(MetadataChange::Replace(new)),
                ..TableActions::default()
            },
            ..staged("w", vec![add("r.parquet", Some("x"))], whole_table())
        },
    )
}

#[test]
fn a_replace_with_files_keeps_the_mapping_mode_and_partition_layout() {
    // A partition column's type.
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let retyped = replace_field(&sc, &StructField::nullable("p", DataType::INTEGER));
    let before = env.latest();
    refused(
        &env,
        before,
        replace_with_files(&env, &s, with_schema(&m, &retyped, None)),
        ErrorClass::UnsupportedFeatureTableOperation,
        "physical name or type",
    );

    // Turning column mapping on: the adds would be keyed by the old (logical) names.
    let mut config = m.configuration().clone();
    config.insert(column_mapping::MODE_KEY.to_owned(), "name".to_owned());
    let mapped = column_mapping::assign_new_fields(sc, &mut config).unwrap();
    refused(
        &env,
        before,
        replace_with_files(&env, &s, with_schema(&m, &mapped, Some(config))),
        ErrorClass::UnsupportedFeatureTableOperation,
        "column mapping mode",
    );

    // A mapped table's partition column with a new physical name.
    let env = oracle("column-mapping-name");
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let mut p = field(&sc, "p");
    p.metadata.insert(
        column_mapping::PHYSICAL_NAME_KEY.to_owned(),
        MetadataValue::String("col-new-p".to_owned()),
    );
    let before = env.latest();
    refused(
        &env,
        before,
        replace_with_files(&env, &s, with_schema(&m, &replace_field(&sc, &p), None)),
        ErrorClass::UnsupportedFeatureTableOperation,
        "physical name or type",
    );
}

#[test]
fn rename_and_drop_without_column_mapping_are_refused() {
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let before = env.latest();
    let renamed = StructType::try_new(sc.fields().map(|f| {
        if f.name == "id" {
            f.clone().with_name("key")
        } else {
            f.clone()
        }
    }))
    .unwrap();
    refused(
        &env,
        before,
        env.commit(
            &s,
            metadata_only("RENAME COLUMN", evolve(with_schema(&m, &renamed, None))),
        ),
        ErrorClass::DeltaUnsupportedRenameColumn,
        "Column rename is not supported for your Delta table.",
    );
    let dropped = StructType::try_new(sc.fields().filter(|f| f.name != "id").cloned()).unwrap();
    refused(
        &env,
        before,
        env.commit(
            &s,
            metadata_only("DROP COLUMNS", evolve(with_schema(&m, &dropped, None))),
        ),
        ErrorClass::DeltaUnsupportedDropColumn,
        "DROP COLUMN is not supported for your Delta table.",
    );
    // delta-spark 4.4.1's SQLSTATE for both, and the advice it gives without mapping.
    assert_eq!(
        ErrorClass::DeltaUnsupportedRenameColumn.sql_state(),
        Some("0AKDC")
    );
    assert_eq!(
        ErrorClass::DeltaUnsupportedDropColumn.sql_state(),
        Some("0AKDC")
    );
    let (_, m) = class(env.commit(
        &s,
        metadata_only("DROP COLUMNS", evolve(with_schema(&m, &dropped, None))),
    ));
    assert!(m.contains("'delta.columnMapping.mode' = 'name'"), "{m}");
    assert!(m.contains("SQLSTATE: 0AKDC"), "{m}");
}

#[test]
fn stagings_that_break_the_one_action_and_shape_rules_are_internal_errors() {
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let before = env.latest();
    let add_op = SchemaOp::AddColumn(StructField::nullable("x", DataType::STRING));

    // Kernel schema operations beside an injected metaData or protocol.
    for a in [
        TableActions {
            schema_ops: vec![add_op.clone()],
            ..evolve(m.clone())
        },
        TableActions {
            schema_ops: vec![add_op],
            ..upgrade(&["deletionVectors"])
        },
    ] {
        refused(
            &env,
            before,
            env.commit(&s, metadata_only("ALTER", a)),
            ErrorClass::InternalError,
            "per commit",
        );
    }
    // A metadata change needing a feature the protocol lacks.
    let cdf = with_config(&m, &[("delta.enableChangeDataFeed", "true")]);
    refused(
        &env,
        before,
        env.commit(&s, metadata_only("SET TBLPROPERTIES", evolve(cdf))),
        ErrorClass::InternalError,
        "changeDataFeed",
    );
    // A cdc file on a table without the change data feed.
    let cdc = TableActions {
        cdc: vec![CdcFile {
            path: "_change_data/a.parquet".to_owned(),
            partition_values: HashMap::new(),
            size: 1,
            tags: std::collections::BTreeMap::new(),
        }],
        ..TableActions::default()
    };
    refused(
        &env,
        before,
        env.commit(&s, metadata_only("WRITE CDC", cdc)),
        ErrorClass::InternalError,
        "change data feed",
    );
    // A row-tracking property inside a write.
    let rt = with_config(
        &m,
        &[("delta.rowTracking.materializedRowIdColumnName", "x")],
    );
    refused(
        &env,
        before,
        env.commit(
            &s,
            StagedCommit {
                actions: evolve(rt),
                ..staged("w", vec![add("a.parquet", Some("x"))], ReadSet::default())
            },
        ),
        ErrorClass::InternalError,
        "metadata-only commit",
    );
}

// ---- §3.4 conflict cases ----------------------------------------------------------------------

fn winner_upgrade() -> Vec<Value> {
    vec![
        json!({"commitInfo": {"operation": "UPGRADE PROTOCOL", "timestamp": 1}}),
        json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"],
            "writerFeatures": ["appendOnly", "invariants", "deletionVectors"]}}),
    ]
}

#[test]
fn a_winning_metadata_change_conflicts_with_ours() {
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(
        2,
        &[
            json!({"commitInfo": {"operation": "SET TBLPROPERTIES", "timestamp": 1}}),
            metadata_partitioned_by(&["p", "n", "d", "ts"]),
        ],
    );
    let m = with_config(&read_metadata(&s), &[("a", "b")]);
    let (c, m) = class(env.commit(&s, metadata_only("SET TBLPROPERTIES", evolve(m))));
    assert_eq!(c, ErrorClass::DeltaMetadataChanged, "{m}");
    assert_eq!(env.latest(), 2);
}

#[test]
fn a_winning_protocol_change_conflicts_with_ours() {
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(2, &winner_upgrade());
    let (c, m) = class(env.commit(
        &s,
        metadata_only("UPGRADE PROTOCOL", upgrade(&["changeDataFeed"])),
    ));
    assert_eq!(c, ErrorClass::DeltaProtocolChanged, "{m}");
    assert_eq!(env.latest(), 2);
}

#[test]
fn a_winning_protocol_upgrade_does_not_abort_an_append() {
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(2, &winner_upgrade());
    let c = env
        .commit(
            &s,
            staged("b", vec![add("b.parquet", Some("x"))], ReadSet::default()),
        )
        .unwrap();
    assert_eq!(c.version, 3);
    let log = env.log(3);
    assert_eq!(names(&log), ["commitInfo", "add"]);
    assert_eq!(log[1]["add"]["path"], "b.parquet");
    assert_eq!(log[1]["add"]["partitionValues"]["p"], "x");
    assert_eq!(log[1]["add"]["dataChange"], true);
}

#[test]
fn a_winning_append_lets_an_injected_commit_retry() {
    let env = Env::new();
    let s = env.snapshot();
    env.write_commit(2, &other_append("o.parquet", "x"));
    let m = with_config(&read_metadata(&s), &[("a", "b")]);
    let c = env
        .commit(&s, metadata_only("SET TBLPROPERTIES", evolve(m)))
        .unwrap();
    assert_eq!(c.version, 3);
    assert_eq!(names(&env.log(3)), ["commitInfo", "metaData"]);
    assert_eq!(read_metadata(&env.snapshot()).configuration()["a"], "b");
}

// ---- Protocol closure, loaded by the kernel ---------------------------------------------------

/// Every feature the writer may add, closed from the oracle's (1, 2), written as a commit and
/// loaded by the kernel; the (1, 2) + rowTracking and (2, 5) cases of §4 item 3 are in
/// `protocol::tests`.
#[test]
fn every_closed_protocol_loads_in_the_kernel() {
    let read = Protocol::new(1, 2, None, None);
    for f in protocol::FEATURES {
        let Some(closed) = protocol::close(&read, &[f.name.to_owned()], &[]).unwrap() else {
            assert!(
                f.legacy.is_some_and(|(r, w)| r <= 1 && w <= 2),
                "{}",
                f.name
            );
            continue;
        };
        // Loading runs the kernel's requirement check, writable feature or not.
        let s = load_protocol(&closed, f.name);
        assert!(Protocol::of_snapshot(&s).supports(f.name), "{}", f.name);
    }
}

/// A copy of the `partitioned` oracle with `protocol` committed at version 2, loaded by the kernel.
fn load_protocol(protocol: &Protocol, what: &str) -> SnapshotRef {
    let env = Env::new();
    env.write_commit(
        2,
        &[
            json!({"commitInfo": {"operation": "UPGRADE PROTOCOL", "timestamp": 1}}),
            protocol.to_action(),
        ],
    );
    let s = env.snapshot();
    assert_eq!(s.version(), 2, "{what}");
    s
}

#[test]
fn reader_two_column_mapping_protocols_load_in_the_kernel() {
    let s = |v: &[&str]| v.iter().map(|x| (*x).to_owned()).collect::<Vec<_>>();
    let read = Protocol::new(2, 7, None, Some(s(&["columnMapping", "invariants"])));
    for (add, drop, reader) in [
        (s(&["deletionVectors"]), Vec::new(), 3),
        (s(&["changeDataFeed"]), Vec::new(), 2),
        (Vec::new(), s(&["invariants"]), 2),
        (Vec::new(), s(&["columnMapping"]), 1),
    ] {
        let what = format!("add {add:?} drop {drop:?}");
        let closed = protocol::close(&read, &add, &drop).unwrap().unwrap();
        let loaded = Protocol::of_snapshot(&load_protocol(&closed, &what));
        assert_eq!(loaded.reader, reader, "{what}");
        assert_eq!(loaded, closed, "{what}");
        // Column mapping is never an orphan writer feature: at reader 3 it is in both lists.
        if loaded.reader >= 3 && loaded.supports("columnMapping") {
            assert!(loaded.reader_features.contains("columnMapping"), "{what}");
        }
    }
}

// ---- delta-spark round trip (tests/scripts/delta_df0b_roundtrip.sh) --------------------------

/// Where `delta_df0b_roundtrip.sh` wants the tables.
const DF0B_OUT: &str = "KRISHIV_DF0B_OUT";

/// What the kernel reads back of one table Krishiv wrote, for Spark to compare.
fn record(env: &Env) -> Value {
    let s = env.snapshot();
    let m = read_metadata(&s);
    let p = Protocol::of_snapshot(&s);
    let fields: Vec<Value> = schema(&m)
        .fields()
        .map(|f| json!({"name": f.name, "type": serde_json::to_value(&f.data_type).unwrap()}))
        .collect();
    json!({
        "version": s.version(),
        "fields": fields,
        "partitionColumns": m.partition_columns(),
        "configuration": m.configuration(),
        "minReaderVersion": p.reader,
        "minWriterVersion": p.writer,
        "readerFeatures": p.reader_features,
        "writerFeatures": p.writer_features,
        "operations": (0..=s.version())
            .filter_map(|v| env.log(v).into_iter().find_map(|a| a["commitInfo"]["operation"].as_str().map(str::to_owned)))
            .collect::<Vec<_>>(),
    })
}

/// Step 1 of `tests/scripts/delta_df0b_roundtrip.sh`: Krishiv's writer commits each §4 item 3
/// case on a copy of a delta-spark oracle table (metadata-only commits and a replace that only
/// removes files, so every data file Spark reads exists), and records what the kernel reads back
/// in `KRISHIV-DF0B.json`. Spark (step 2) reads each table, compares, and appends on top.
#[test]
#[ignore = "step 1 of tests/scripts/delta_df0b_roundtrip.sh (needs KRISHIV_DF0B_OUT)"]
fn krishiv_writes_df0b_tables() {
    let out = PathBuf::from(std::env::var(DF0B_OUT).expect("KRISHIV_DF0B_OUT"));
    let mut records = serde_json::Map::new();
    // `oracle`: the fixture the table was copied from; Spark reads its rows, renames `renames`,
    // keeps the rows `filter` selects and casts each column to the written table's type, and
    // compares them with the rows it reads from the written table.
    let mut keep =
        |name: &str, env: &Env, oracle: &str, renames: &[(&str, &str)], filter: Option<&str>| {
            let target = out.join("delta").join(name);
            let _ = std::fs::remove_dir_all(&target);
            copy_dir(&env.dir, &target);
            let mut r = record(env);
            r["oracle"] = json!(oracle);
            r["renames"] = json!(renames.iter().copied().collect::<HashMap<_, _>>());
            r["filter"] = json!(filter);
            records.insert(name.to_owned(), r);
        };

    // A property change.
    let env = Env::new();
    let s = env.snapshot();
    let m = with_config(
        &read_metadata(&s),
        &[("delta.logRetentionDuration", "interval 60 days")],
    );
    env.commit(&s, metadata_only("SET TBLPROPERTIES", evolve(m)))
        .unwrap();
    keep("property", &env, "partitioned", &[], None);

    // A protocol upgrade (deletion vectors: reader 3, writer 7).
    let env = Env::new();
    let s = env.snapshot();
    env.commit(
        &s,
        metadata_only("UPGRADE PROTOCOL", upgrade(&["deletionVectors"])),
    )
    .unwrap();
    keep("protocol", &env, "partitioned", &[], None);

    // Change data feed enabled: protocol and metaData in one commit.
    let env = Env::new();
    let s = env.snapshot();
    let m = with_config(
        &read_metadata(&s),
        &[("delta.enableChangeDataFeed", "true")],
    );
    let a = TableActions {
        metadata: Some(MetadataChange::Evolve(m)),
        ..upgrade(&["changeDataFeed"])
    };
    env.commit(&s, metadata_only("SET TBLPROPERTIES", a))
        .unwrap();
    keep("cdf", &env, "partitioned", &[], None);

    // Column mapping: add, rename, drop.
    let env = oracle("column-mapping-name");
    let s = env.snapshot();
    let m = read_metadata(&s);
    let mut config = m.configuration().clone();
    let added = StructType::try_new(
        schema(&m)
            .fields()
            .cloned()
            .chain([StructField::nullable("c", DataType::INTEGER)]),
    )
    .unwrap();
    let added = column_mapping::assign_new_fields(added, &mut config).unwrap();
    env.commit(
        &s,
        metadata_only("ADD COLUMNS", evolve(with_schema(&m, &added, Some(config)))),
    )
    .unwrap();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let renamed = column_mapping::rename(schema(&m), Mode::Name, &["a2".to_owned()], "a3").unwrap();
    env.commit(
        &s,
        metadata_only("RENAME COLUMN", evolve(with_schema(&m, &renamed, None))),
    )
    .unwrap();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let dropped = column_mapping::drop(schema(&m), Mode::Name, &["b".to_owned()]).unwrap();
    env.commit(
        &s,
        metadata_only("DROP COLUMNS", evolve(with_schema(&m, &dropped, None))),
    )
    .unwrap();
    keep(
        "column_mapping",
        &env,
        "column-mapping-name",
        &[("a2", "a3")],
        None,
    );

    // Type widening of a data column.
    let env = oracle("type-widening");
    let s = env.snapshot();
    let m = read_metadata(&s);
    let to = PrimitiveType::Decimal(delta_kernel::schema::DecimalType::try_new(20, 0).unwrap());
    let widened = column_mapping::widen(schema(&m), &["id".to_owned()], &to).unwrap();
    env.commit(
        &s,
        metadata_only("CHANGE COLUMN", evolve(with_schema(&m, &widened, None))),
    )
    .unwrap();
    keep("widening", &env, "type-widening", &[], None);

    // Type widening of a partition column: protocol, then a metadata-only commit.
    let env = Env::new();
    let s = env.snapshot();
    env.commit(
        &s,
        metadata_only("UPGRADE PROTOCOL", upgrade(&["typeWidening"])),
    )
    .unwrap();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let widened =
        column_mapping::widen(schema(&m), &["n".to_owned()], &PrimitiveType::Long).unwrap();
    env.commit(
        &s,
        metadata_only("CHANGE COLUMN", evolve(with_schema(&m, &widened, None))),
    )
    .unwrap();
    keep("partition_widening", &env, "partitioned", &[], None);

    // Column mapping turned on (none to name): existing files keep reading by their names.
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let mut config = m.configuration().clone();
    config.insert(column_mapping::MODE_KEY.to_owned(), "name".to_owned());
    let mapped = column_mapping::enable_on_existing(schema(&m), &mut config).unwrap();
    let mut a = evolve(with_schema(&m, &mapped, Some(config)));
    a.protocol = upgrade(&["columnMapping"]).protocol;
    env.commit(&s, metadata_only("SET TBLPROPERTIES", a))
        .unwrap();
    keep("column_mapping_on", &env, "partitioned", &[], None);

    // A replace keeping partitioning (overwriteSchema): a new data column, one file removed.
    let env = Env::new();
    let s = env.snapshot();
    let m = read_metadata(&s);
    let sc = schema(&m);
    let new_schema = StructType::try_new(
        sc.fields()
            .cloned()
            .chain([StructField::nullable("v", DataType::STRING)]),
    )
    .unwrap();
    let removes = env.removes(&s, "p=a%20b");
    env.commit(
        &s,
        StagedCommit {
            operation_parameters: vec![
                ("mode".to_owned(), Some("Overwrite".to_owned())),
                ("overwriteSchema".to_owned(), Some("true".to_owned())),
            ],
            removes: vec![removes],
            actions: TableActions {
                metadata: Some(MetadataChange::Replace(with_schema(&m, &new_schema, None))),
                ..TableActions::default()
            },
            ..staged("w", Vec::new(), whole_table())
        },
    )
    .unwrap();
    keep(
        "replace",
        &env,
        "partitioned",
        &[],
        Some("p IS DISTINCT FROM 'a b'"),
    );

    std::fs::write(
        out.join("KRISHIV-DF0B.json"),
        serde_json::to_string_pretty(&Value::Object(records)).unwrap(),
    )
    .unwrap();
}
