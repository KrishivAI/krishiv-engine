// SPDX-License-Identifier: Apache-2.0
//! `mergeSchema` appends (`merge_schema.rs`): new columns committed with the rows in one
//! snapshot, columns matched by name, the refusals, and another writer's commit under the write.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int16Array, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType as A, Field, Schema, SchemaRef};
use iceberg::spec::{PrimitiveType, TableMetadata, Type};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::{TableProvider, WriteMode, WriteRequest};

use super::provider::IcebergTableProvider;
use super::provider_tests::{Env, env, ixn_schema, provider_session, render};
use super::sink_tests::{
    Catalog, PerDriver, create, expected, input_schema, parquet_files, provider, range, read_back,
    request, required_id_schema, run,
};
use super::table::IcebergTable;
use crate::plan::VersionSpec;

fn merging(schema: &SchemaRef) -> WriteRequest {
    let mut r = WriteRequest::new(WriteMode::Append, "`db`.`t`", Arc::clone(schema));
    r.options
        .insert("mergeSchema".to_owned(), "true".to_owned());
    r
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true)))
        .unwrap()
}

fn int(v: i32) -> ArrayRef {
    Arc::new(Int32Array::from(vec![v]))
}

fn long(v: i64) -> ArrayRef {
    Arc::new(Int64Array::from(vec![v]))
}

/// Appends `data` with `mergeSchema` through a provider pinned earlier.
fn append(env: &Env, p: &IcebergTableProvider, data: RecordBatch) -> Result<(), KrishivError> {
    let schema = data.schema();
    let sink = p.writer(&merging(&schema))?;
    let input = Arc::new(PerDriver {
        schema,
        batches: vec![data],
        stall: false,
    });
    run(env, sink, input, None).0
}

fn select(env: &Env, catalog: &Catalog, sql: &str) -> Vec<String> {
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
        .unwrap();
    let p = env.provider(&table, &VersionSpec::Current).unwrap();
    render(&provider_session(p).run(sql).unwrap())
}

fn columns(m: &TableMetadata) -> Vec<(i32, String, bool)> {
    m.current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| (f.id, f.name.clone(), f.required))
        .collect()
}

/// A table of `ixn_schema` with the rows of ids 0 to 2 in it.
fn filled(env: &Env, partitioned: bool) -> Arc<Catalog> {
    let t = create(env, ixn_schema(), partitioned, &[("platform.made", "yes")]);
    let catalog = Catalog::new(&t);
    let p = provider(env, &catalog.location(), &catalog);
    let input = Arc::new(PerDriver {
        schema: input_schema(),
        batches: vec![range(0, 3)],
        stall: false,
    });
    run(env, p.writer(&request(None)).unwrap(), input, None)
        .0
        .unwrap();
    catalog
}

/// The new columns come with the rows in one commit: one snapshot more, stamped with the new
/// schema; the old rows read NULL, the old columns keep their ids, the properties stay.
#[test]
fn new_columns_are_added_in_the_appends_commit() {
    for partitioned in [false, true] {
        let env = env();
        let catalog = filled(&env, partitioned);
        let before = catalog.metadata();
        let p = provider(&env, &catalog.location(), &catalog);
        let data = batch(vec![
            ("v", long(70)),
            ("id", long(7)),
            ("small", Arc::new(Int16Array::from(vec![5_i16]))),
        ]);
        append(&env, &p, data).unwrap();

        let after = catalog.metadata();
        assert_eq!(after.snapshots().count(), before.snapshots().count() + 1);
        let last = before.last_column_id();
        let mut want = columns(&before);
        want.push((last + 1, "v".to_owned(), false));
        want.push((last + 2, "small".to_owned(), false));
        assert_eq!(columns(&after), want);
        assert_eq!(after.last_column_id(), last + 2);
        let small = after.current_schema().field_by_id(last + 2).unwrap();
        assert_eq!(*small.field_type, Type::Primitive(PrimitiveType::Int));
        let snapshot = after.current_snapshot().unwrap();
        assert_eq!(snapshot.schema_id(), Some(after.current_schema_id()));
        assert_eq!(
            snapshot.parent_snapshot_id(),
            before.current_snapshot().map(|s| s.snapshot_id())
        );
        assert_eq!(after.properties().get("platform.made").unwrap(), "yes");
        assert_eq!(
            select(
                &env,
                &catalog,
                "SELECT id, x, name, v, small FROM t ORDER BY id"
            ),
            [
                "0|0|n0|NULL|NULL",
                "1|1|n1|NULL|NULL",
                "2|2|n2|NULL|NULL",
                "7|NULL|NULL|70|5",
            ]
        );
        // The same rows again: nothing to add.
        let p = provider(&env, &catalog.location(), &catalog);
        append(&env, &p, batch(vec![("v", long(80)), ("id", long(8))])).unwrap();
        assert_eq!(
            catalog.metadata().current_schema_id(),
            after.current_schema_id()
        );
        assert_eq!(
            select(
                &env,
                &catalog,
                "SELECT id, v FROM t WHERE v IS NOT NULL ORDER BY id"
            ),
            ["7|70", "8|80"]
        );
    }
}

/// Columns are matched by name, a name that differs in case alone included; without a new column
/// the schema stays the table's.
#[test]
fn columns_are_matched_by_name() {
    let env = env();
    let catalog = filled(&env, false);
    let before = catalog.metadata();
    let p = provider(&env, &catalog.location(), &catalog);
    append(&env, &p, batch(vec![("X", int(9)), ("ID", long(3))])).unwrap();
    let after = catalog.metadata();
    assert_eq!(after.current_schema_id(), before.current_schema_id());
    assert_eq!(after.schemas_iter().count(), before.schemas_iter().count());
    let mut want = expected(0..3);
    want.push("3|9|NULL".to_owned());
    assert_eq!(read_back(&env, &catalog), want);
}

/// Rows that already are the table's columns take the plain append.
#[test]
fn the_tables_own_columns_change_nothing() {
    let env = env();
    let catalog = filled(&env, false);
    let before = catalog.metadata();
    let p = provider(&env, &catalog.location(), &catalog);
    append(&env, &p, range(3, 5)).unwrap();
    assert_eq!(
        catalog.metadata().current_schema_id(),
        before.current_schema_id()
    );
    assert_eq!(read_back(&env, &catalog), expected(0..5));
}

/// What cannot be matched is refused when the sink is built, before any file.
#[test]
fn unmatched_rows_are_refused_before_any_file() {
    let env = env();
    let t = create(&env, required_id_schema(), false, &[]);
    let catalog = Catalog::new(&t);
    let p = provider(&env, &catalog.location(), &catalog);
    let id = || Field::new("id", A::Int64, true);
    let cases = [
        // The required column is missing.
        (
            vec![Field::new("v", A::Int64, true)],
            ErrorClass::IncompatibleDataForTableCannotFindData,
        ),
        // Two columns for one, and one new column twice.
        (
            vec![id(), Field::new("ID", A::Int64, true)],
            ErrorClass::IncompatibleDataForTableAmbiguousColumnName,
        ),
        (
            vec![
                id(),
                Field::new("v", A::Int64, true),
                Field::new("V", A::Int64, true),
            ],
            ErrorClass::IncompatibleDataForTableAmbiguousColumnName,
        ),
        // A type is never widened.
        (
            vec![id(), Field::new("x", A::Int64, true)],
            ErrorClass::KrishivUnsupportedFeature,
        ),
        // A type Iceberg does not have.
        (
            vec![
                id(),
                Field::new(
                    "i",
                    A::Interval(arrow_schema::IntervalUnit::YearMonth),
                    true,
                ),
            ],
            ErrorClass::KrishivUnsupportedFeature,
        ),
    ];
    for (fields, class) in cases {
        let schema = Arc::new(Schema::new(fields));
        let e = p.writer(&merging(&schema)).err().unwrap();
        assert_eq!(e.error_class(), class, "{schema}: {e}");
    }
    assert_eq!(parquet_files(&env, false), Vec::<String>::new());
}

/// Without the option, or with `false`, a new column is refused as before; the option's name and
/// value are read in any case.
#[test]
fn only_the_option_adds_columns() {
    let env = env();
    let t = create(&env, ixn_schema(), false, &[]);
    let catalog = Catalog::new(&t);
    let p = provider(&env, &catalog.location(), &catalog);
    let schema = batch(vec![("id", long(1)), ("v", long(1))]).schema();
    for (key, value, taken) in [
        ("mergeSchema", "false", false),
        ("other", "true", false),
        ("mergeschema", "TRUE", true),
        ("merge-schema", "true", true),
    ] {
        let mut r = WriteRequest::new(WriteMode::Append, "`db`.`t`", Arc::clone(&schema));
        r.options.insert(key.to_owned(), value.to_owned());
        assert_eq!(p.writer(&r).is_ok(), taken, "{key}={value}");
    }
}

/// Another writer's plain append under the write is rebased onto; another writer's new column is
/// a conflict, as the field ids of the files written may now name its column.
#[test]
fn a_concurrent_schema_change_is_a_conflict() {
    let env = env();
    let catalog = filled(&env, false);
    let pinned = provider(&env, &catalog.location(), &catalog);
    let late = provider(&env, &catalog.location(), &catalog);
    let other = provider(&env, &catalog.location(), &catalog);
    append(&env, &other, range(3, 4)).unwrap();
    append(&env, &pinned, batch(vec![("id", long(4)), ("v", long(40))])).unwrap();
    assert_eq!(
        select(
            &env,
            &catalog,
            "SELECT id, v FROM t WHERE id > 2 ORDER BY id"
        ),
        ["3|NULL", "4|40"]
    );

    let before = catalog.metadata();
    let files = parquet_files(&env, false);
    let e = append(&env, &late, batch(vec![("id", long(5)), ("w", int(50))])).unwrap_err();
    assert!(e.to_string().contains("schema"), "{e}");
    assert_eq!(catalog.metadata(), before);
    // The conflict is a known outcome: the write's file is deleted, in the background.
    for _ in 0..500 {
        if parquet_files(&env, false) == files {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(parquet_files(&env, false), files);
}

/// Columns in table order whose names differ only in case are matched, with nothing to add.
#[test]
fn names_in_another_case_are_appended_under_the_tables_names() {
    let env = env();
    let catalog = filled(&env, false);
    let before = catalog.metadata();
    let p = provider(&env, &catalog.location(), &catalog);
    let rows = range(7, 8);
    let data = RecordBatch::try_from_iter_with_nullable(
        rows.schema()
            .fields()
            .iter()
            .zip(rows.columns())
            .map(|(f, a)| (f.name().to_uppercase(), Arc::clone(a), true)),
    )
    .unwrap();
    append(&env, &p, data).unwrap();
    assert_eq!(columns(&catalog.metadata()), columns(&before));
    assert_eq!(
        select(&env, &catalog, "SELECT id FROM t ORDER BY id"),
        ["0", "1", "2", "7"]
    );
}

/// A spatial column's Arrow type is one for every kind and SRID, and a file calls each value the table's: both
/// the plain append and the `mergeSchema` one refuse another kind or SRID, at any depth.
#[test]
fn a_geometry_of_another_srid_is_refused_before_any_file() {
    use krishiv_types::{DataType as Spark, Srid};
    let geometry = |srid| {
        Spark::Geometry {
            srid: Srid::Fixed(srid),
        }
        .to_arrow_field("g".to_owned(), true)
    };
    let geography = Spark::Geography {
        srid: Srid::Fixed(4326),
    }
    .to_arrow_field("g".to_owned(), true);
    let input = |g: &Field| {
        Arc::new(Schema::new(vec![
            g.clone(),
            Field::new("s", A::Struct(vec![g.clone()].into()), true),
        ]))
    };
    let nested = |g: &Field, s: &Field| {
        Arc::new(Schema::new(vec![
            g.clone(),
            Field::new("s", A::Struct(vec![s.clone()].into()), true),
        ]))
    };
    let env = env();
    let schema: iceberg::spec::Schema = serde_json::from_value(serde_json::json!({
        "type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "g", "required": false, "type": "geometry(EPSG:3857)"},
            {"id": 2, "name": "s", "required": false, "type": {"type": "struct", "fields": [
                {"id": 3, "name": "g", "required": false, "type": "geometry(EPSG:3857)"}]}},
        ]
    }))
    .unwrap();
    let creation = iceberg::TableCreation::builder()
        .name("t".to_owned())
        .schema(schema)
        .format_version(iceberg::spec::FormatVersion::V3)
        .build();
    let namespace = iceberg::NamespaceIdent::new("db".to_owned());
    let t = env
        .rt
        .block_on(iceberg::Catalog::create_table(
            &env.catalog,
            &namespace,
            creation,
        ))
        .unwrap();
    let catalog = Catalog::new(&t);
    let p = provider(&env, &catalog.location(), &catalog);
    let plain = |s: &SchemaRef| WriteRequest::new(WriteMode::Append, "`db`.`t`", Arc::clone(s));
    let table = geometry(3857);
    for request in [merging, plain] {
        p.writer(&request(&input(&table))).unwrap();
        for (wrong, shown) in [
            (input(&geometry(4326)), "GEOMETRY(4326)"),
            (input(&geography), "GEOGRAPHY(4326)"),
            (nested(&table, &geometry(4326)), "GEOMETRY(4326)"),
        ] {
            let e = p.writer(&request(&wrong)).err().unwrap();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivUnsupportedFeature,
                "{e}"
            );
            let e = e.to_string();
            assert!(e.contains(shown) && e.contains("GEOMETRY(3857)"), "{e}");
        }
    }
    assert_eq!(parquet_files(&env, false), Vec::<String>::new());
}
