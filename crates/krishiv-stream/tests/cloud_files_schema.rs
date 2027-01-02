// SPDX-License-Identifier: Apache-2.0
//! Schema evolution, schema hints and the schema log of the `cloudFiles` format (CF-PARITY PR 1a).
//!
//! `cloudFiles` is not in Apache Spark, so there is no Spark golden to compare with: the expected
//! behaviour is the one this page documents (read 2026-12-24, last updated 2026-11-05):
//! <https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema>. The tests of type
//! widening name their own page.

use std::error::Error;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_stream::WriterId;
use krishiv_stream::checkpoint_file;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::sources::file::FileEntry;
use krishiv_stream::sources::schema_evolution::{
    SchemaEvolutionMode, SchemaHints, Widening, merge_new_columns, new_columns_error,
};
use krishiv_stream::sources::schema_inference::{
    SAMPLE_MAX_BYTES, SAMPLE_MAX_FILES, all_strings, merge_file_schemas, sample,
};
use krishiv_stream::sources::schema_log::{SchemaLog, schema_for_batch};
use krishiv_types::stream::{QueryId, SourceId};
use krishiv_types::{DataType, StructType, parse_data_type};
use object_store::memory::InMemory;
use object_store::path::Path;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn now<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(out) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return out;
        }
    }
}

fn schema(fields: &str) -> TestResult<StructType> {
    match parse_data_type(&format!("STRUCT<{fields}>"))? {
        DataType::Struct(schema) => Ok(schema),
        other => Err(format!("not a struct: {}", other.sql()).into()),
    }
}

fn root() -> CheckpointRoot {
    CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("schemas"))
}

fn log(root: &CheckpointRoot, query: u128, source: u32) -> SchemaLog {
    SchemaLog::new(
        root.clone(),
        QueryId(query),
        SourceId(source),
        WriterId::random(),
    )
}

fn class<T>(result: Result<T, KrishivError>) -> Option<ErrorClass> {
    result.err().map(|e| e.error_class())
}

const BAD_OPTION: Option<ErrorClass> = Some(ErrorClass::KrishivInvalidFormatOptionValue);

// Page, "How does ... schema evolution work?": the mode table and its defaults.
#[test]
fn the_mode_defaults_depend_on_a_user_schema() -> TestResult {
    use SchemaEvolutionMode::{
        AddNewColumns, AddNewColumnsWithTypeWidening, FailOnNewColumns, None as Ignore, Rescue,
    };
    let parse = SchemaEvolutionMode::parse;
    assert_eq!(parse(None, false)?, AddNewColumns);
    assert_eq!(parse(None, true)?, Ignore);
    assert_eq!(parse(Some("addnewcolumns"), false)?, AddNewColumns);
    assert_eq!(parse(Some("failOnNewColumns"), true)?, FailOnNewColumns);
    assert_eq!(parse(Some("none"), false)?, Ignore);
    // "addNewColumns ... is not allowed when the schema of the stream is provided".
    assert_eq!(class(parse(Some("addNewColumns"), true)), BAD_OPTION);
    let widening = Some("addNewColumnsWithTypeWidening");
    assert_eq!(parse(widening, false)?, AddNewColumnsWithTypeWidening);
    assert_eq!(class(parse(widening, true)), BAD_OPTION);
    for with_schema in [false, true] {
        assert_eq!(parse(Some("rescue"), with_schema)?, Rescue);
    }
    // Unknown: refused by name, never ignored.
    for mode in ["merge", ""] {
        let error = parse(Some(mode), false).err().ok_or("accepted")?;
        assert_eq!(Some(error.error_class()), BAD_OPTION);
        let text = error.to_string();
        assert!(text.contains(&format!("'{mode}'")), "{text}");
        assert!(text.contains("schemaEvolutionMode"), "{text}");
    }
    Ok(())
}

// "new columns are merged to the end of the schema. Existing columns do not evolve data types."
#[test]
fn new_columns_go_to_the_end_and_types_stay() -> TestResult {
    let merged = merge_new_columns(
        &schema("b: INT, a: STRING")?,
        &schema("a: BIGINT, `x y`: STRING, b: STRING, c: INT NOT NULL")?,
        true,
        Widening::Off,
    );
    assert_eq!(
        merged.schema,
        schema("b: INT, a: STRING, `x y`: STRING, c: INT")?
    );
    assert_eq!(merged.added, ["`x y`", "c"]);
    assert_eq!(merged.refused, []);
    Ok(())
}

// The page does not say where a new nested field goes; ours is the end of its own struct.
#[test]
fn new_nested_fields_go_to_the_end_of_their_struct() -> TestResult {
    let merged = merge_new_columns(
        &schema(
            "s: STRUCT<x: INT, y: INT>, l: ARRAY<STRUCT<x: INT>>, m: MAP<STRUCT<k: INT>, \
             STRUCT<x: INT>>, t: STRING",
        )?,
        &schema(
            "s: STRUCT<z: INT, x: STRING>, l: ARRAY<STRUCT<z: INT>>, m: MAP<STRUCT<k: INT, \
             n: INT>, STRUCT<z: INT>>, t: STRUCT<z: INT>",
        )?,
        true,
        Widening::Off,
    );
    assert_eq!(
        merged.schema,
        schema(
            "s: STRUCT<x: INT, y: INT, z: INT>, l: ARRAY<STRUCT<x: INT, z: INT>>, \
             m: MAP<STRUCT<k: INT>, STRUCT<x: INT, z: INT>>, t: STRING",
        )?
    );
    assert_eq!(merged.added, ["s.z", "l.element.z", "m.value.z"]);
    Ok(())
}

/// The mode `addNewColumnsWithTypeWidening`, for `format`.
fn widening(format: &str) -> Widening {
    SchemaEvolutionMode::AddNewColumnsWithTypeWidening.widening(format)
}

// <https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/type-widening>
// (read 2026-12-25, last updated 2026-12-23): the table of supported type changes, the starting
// precisions of the decimals (10 for BYTE, SHORT and INT, 20 for LONG) and its example of an INT
// column that meets DECIMAL(5,2).
#[test]
fn the_documented_type_changes_widen_and_no_others() -> TestResult {
    let widened = |from: &str, data: &str, format: &str| -> TestResult<Option<StructType>> {
        let (current, inferred) = (
            schema(&format!("c: {from}"))?,
            schema(&format!("c: {data}"))?,
        );
        let merged = merge_new_columns(&current, &inferred, true, widening(format));
        assert_eq!((merged.added.len(), merged.refused.len()), (0, 0));
        assert_eq!(merged.widened.is_empty(), merged.schema == current);
        // Without the mode the types stay.
        let off = merge_new_columns(&current, &inferred, true, Widening::Off);
        assert_eq!((&off.schema, off.widened.len()), (&current, 0));
        Ok((merged.schema != current).then_some(merged.schema))
    };
    for (from, data, to) in [
        ("BYTE", "SHORT", "SHORT"),
        ("BYTE", "INT", "INT"),
        ("BYTE", "BIGINT", "BIGINT"),
        ("BYTE", "DOUBLE", "DOUBLE"),
        ("BYTE", "DECIMAL(10,0)", "DECIMAL(10,0)"),
        ("SHORT", "INT", "INT"),
        ("SHORT", "BIGINT", "BIGINT"),
        ("SHORT", "DOUBLE", "DOUBLE"),
        ("SHORT", "DECIMAL(3,1)", "DECIMAL(11,1)"),
        ("INT", "BIGINT", "BIGINT"),
        ("INT", "DOUBLE", "DOUBLE"),
        ("INT", "DECIMAL(5,2)", "DECIMAL(12,2)"),
        ("BIGINT", "DECIMAL(5,2)", "DECIMAL(22,2)"),
        ("BIGINT", "DECIMAL(20,0)", "DECIMAL(20,0)"),
        ("FLOAT", "DOUBLE", "DOUBLE"),
        ("DECIMAL(5,2)", "DECIMAL(7,2)", "DECIMAL(7,2)"),
        ("DECIMAL(5,2)", "DECIMAL(5,3)", "DECIMAL(6,3)"),
        ("DECIMAL(5,2)", "INT", "DECIMAL(12,2)"),
        ("DECIMAL(5,2)", "BIGINT", "DECIMAL(22,2)"),
    ] {
        for format in ["json", "csv", "xml", "avro", "parquet"] {
            let expected = Some(schema(&format!("c: {to}"))?);
            assert_eq!(widened(from, data, format)?, expected, "{from} {data}");
        }
    }
    for (from, data) in [
        ("INT", "INT"),
        ("INT", "SHORT"),
        ("INT", "STRING"),
        ("INT", "FLOAT"),
        ("BIGINT", "INT"),
        ("BIGINT", "DOUBLE"),
        ("DOUBLE", "FLOAT"),
        ("DOUBLE", "DECIMAL(5,2)"),
        ("STRING", "INT"),
        ("BOOLEAN", "INT"),
        ("DECIMAL(7,2)", "DECIMAL(5,2)"),
        ("DATE", "TIMESTAMP"),
        ("INT", "ARRAY<INT>"),
    ] {
        assert_eq!(widened(from, data, "parquet")?, None, "{from} {data}");
    }
    // "only supported for Parquet files".
    let ntz = Some(schema("c: TIMESTAMP_NTZ")?);
    assert_eq!(widened("DATE", "TIMESTAMP_NTZ", "parquet")?, ntz);
    assert_eq!(widened("DATE", "TIMESTAMP_NTZ", "json")?, None);
    // No decimal has room for 20 whole digits and 30 of a fraction: the type stays.
    assert_eq!(widened("BIGINT", "DECIMAL(38,30)", "json")?, None);
    Ok(())
}

// The page does not speak of nested fields: ours widen like columns, except in the key of a map.
#[test]
fn nested_types_widen_and_map_keys_do_not() -> TestResult {
    let merged = merge_new_columns(
        &schema("s: STRUCT<x: INT, y: INT>, l: ARRAY<INT>, m: MAP<INT, INT>")?,
        &schema("s: STRUCT<x: BIGINT, z: INT>, l: ARRAY<BIGINT>, m: MAP<BIGINT, BIGINT>")?,
        true,
        widening("json"),
    );
    assert_eq!(
        merged.schema,
        schema("s: STRUCT<x: BIGINT, y: INT, z: INT>, l: ARRAY<BIGINT>, m: MAP<INT, BIGINT>")?
    );
    assert_eq!(merged.added, ["s.z"]);
    let paths: Vec<&str> = merged.widened.iter().map(|(path, _)| &**path).collect();
    assert_eq!(paths, ["s.x", "l.element", "m.value"]);
    Ok(())
}

#[test]
fn a_name_in_another_case_is_never_a_second_column() -> TestResult {
    let (current, inferred) = (schema("id: INT, Id2: INT")?, schema("ID: INT, id2: INT")?);
    let strict = merge_new_columns(&current, &inferred, true, Widening::Off);
    assert_eq!(strict.schema, current);
    assert_eq!(strict.added, Vec::<String>::new());
    let refused: Vec<&str> = strict.refused.iter().map(|(path, _)| &**path).collect();
    assert_eq!(refused, ["ID", "id2"]);
    let loose = merge_new_columns(&current, &inferred, false, Widening::Off);
    assert_eq!(loose.schema, current);
    assert_eq!((loose.added.len(), loose.refused.len()), (0, 0));

    let empty = StructType::new([krishiv_types::StructField::new("", DataType::Integer, true)]);
    let unnamed = merge_new_columns(&current, &empty, false, Widening::Off);
    assert_eq!(unnamed.schema, current);
    assert_eq!(unnamed.refused.len(), 1);
    Ok(())
}

// The page's "Override schema inference with schema hints" examples.
#[test]
fn the_documented_hints_apply() -> TestResult {
    let inferred = schema(
        "date: STRING, quantity: INT, user_info: STRUCT<id: STRING, name: STRING, dob: STRING>, \
         purchase_options: STRUCT<delivery_address: STRING>",
    )?;
    let hints = SchemaHints::parse(
        "date DATE, user_info.dob DATE, purchase_options MAP<STRING,STRING>, time TIMESTAMP",
    )?;
    assert_eq!(
        hints.apply(&inferred)?,
        schema(
            "date: DATE, quantity: INT, user_info: STRUCT<id: STRING, name: STRING, dob: DATE>, \
             purchase_options: MAP<STRING, STRING>, time: TIMESTAMP",
        )?
    );

    let inferred = schema(
        "products: ARRAY<STRING>, locations: ARRAY<STRING>, users: ARRAY<STRUCT<id: STRING, \
         name: STRING>>, ids: MAP<STRING, STRING>, names: MAP<STRING, STRING>, \
         prices: MAP<STRING, STRING>, discounts: MAP<STRUCT<id: STRING>, STRING>, \
         descriptions: MAP<STRING, STRUCT<content: INT>>",
    )?;
    let hints = SchemaHints::parse(
        "products ARRAY<INT>, locations.element STRING, users.element.id INT, \
         ids MAP<STRING,INT>, names.key INT, prices.value INT, discounts.key.id INT, \
         descriptions.value.content STRING",
    )?;
    assert_eq!(
        hints.apply(&inferred)?,
        schema(
            "products: ARRAY<INT>, locations: ARRAY<STRING>, users: ARRAY<STRUCT<id: INT, \
             name: STRING>>, ids: MAP<STRING, INT>, names: MAP<INT, STRING>, \
             prices: MAP<STRING, INT>, discounts: MAP<STRUCT<id: INT>, STRING>, \
             descriptions: MAP<STRING, STRUCT<content: STRING>>",
        )?
    );
    Ok(())
}

#[test]
fn a_hint_sets_the_case_the_comment_and_new_columns() -> TestResult {
    let hints = SchemaHints::parse(
        " ID decimal(10, 2) NOT NULL COMMENT 'a, b', `x.``y` int , s.New STRUCT<`a,b`: INT> ",
    )?;
    let applied = hints.apply(&schema("id: STRING, s: STRUCT<old: INT>")?)?;
    assert_eq!(
        applied,
        schema(
            "ID: DECIMAL(10, 2) COMMENT 'a, b', s: STRUCT<old: INT, New: STRUCT<`a,b`: INT>>, \
             `x.``y`: INT"
        )?
    );
    let plain = schema("a: INT")?;
    assert_eq!(SchemaHints::parse("  ")?.apply(&plain)?, plain);
    Ok(())
}

#[test]
fn malformed_and_impossible_hints_are_refused() -> TestResult {
    for text in [
        "a",
        "a INT,",
        ",a INT",
        "a NOTATYPE",
        "a INT, A STRING",
        "a STRUCT<x: INT>, a.x STRING",
        "a.x STRING, a STRUCT<x: INT>",
        "a ARRAY<INT",
        "a INT>",
        "a INT> , b ARRAY<INT",
        "`a INT",
        "a. INT",
        "a-b INT",
        "a INT COMMENT 'x",
    ] {
        assert_eq!(class(SchemaHints::parse(text)), BAD_OPTION, "{text}");
    }
    let inferred = schema("t: STRING, l: ARRAY<INT>, m: MAP<STRING, INT>")?;
    for text in [
        "gone.x INT",
        "t.x INT",
        "l.x INT",
        "m.x INT",
        "l.element INT COMMENT 'no place for it'",
    ] {
        let applied = SchemaHints::parse(text)?.apply(&inferred);
        assert_eq!(class(applied), BAD_OPTION, "{text}");
    }
    Ok(())
}

// "the stream fails with UnknownFieldException ... performs schema inference on the latest
// micro-batch and updates the schema location with the latest schema"; started again it continues.
#[test]
fn the_wider_schema_is_stored_before_the_query_fails() -> TestResult {
    let root = root();
    let first = log(&root, 1, 0);
    assert_eq!(now(first.read_all())?, []);
    let v0 = now(first.create_first(&schema("a: STRING NOT NULL")?))?;
    assert_eq!(v0, schema("a: STRING")?);

    let wider = schema("b: STRING, a: STRING, c: STRING")?;
    let error = now(first.evolve(5, &v0, &wider, true, Widening::Off, false))
        .err()
        .ok_or("no error")?;
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamColumnsAdded);
    assert!(error.to_string().contains("b, c"), "{error}");

    // The restart: another writer of the same source.
    let again = log(&root, 1, 0);
    let versions = now(again.read_all())?;
    let v1 = schema("a: STRING, b: STRING, c: STRING")?;
    let of = |batch| schema_for_batch(&versions, batch).map(|v| &v.schema);
    assert_eq!((of(0), of(4)), (Some(&v0), Some(&v0)));
    assert_eq!((of(5), of(9)), (Some(&v1), Some(&v1)));

    // A second report for the same batch, from a task still on the old schema, stores nothing.
    let error = now(again.evolve(5, &v0, &wider, true, Widening::Off, false))
        .err()
        .ok_or("no error")?;
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamColumnsAdded);
    assert_eq!(now(again.read_all())?.len(), 2);
    Ok(())
}

#[test]
fn an_earlier_batch_read_again_can_still_add_columns() -> TestResult {
    let log = log(&root(), 1, 0);
    let v0 = now(log.create_first(&schema("a: INT")?))?;
    assert!(now(log.evolve(9, &v0, &schema("b: INT")?, true, Widening::Off, false)).is_err());
    // Batch 4 has a column only the version of batch 9 knows, then one no version knows.
    for (inferred, count) in [("b: INT", 3), ("c: INT", 4)] {
        let versions = now(log.read_all())?;
        let used = schema_for_batch(&versions, 4).ok_or("no version")?;
        let error = now(log.evolve(
            4,
            &used.schema,
            &schema(inferred)?,
            true,
            Widening::Off,
            false,
        ))
        .err()
        .ok_or("no error")?;
        assert_eq!(error.error_class(), ErrorClass::KrishivStreamColumnsAdded);
        assert_eq!(now(log.read_all())?.len(), count);
    }
    let versions = now(log.read_all())?;
    let all = schema("a: INT, b: INT, c: INT")?;
    for batch in [4, 9] {
        let used = schema_for_batch(&versions, batch).ok_or("no version")?;
        assert_eq!(used.schema, all);
    }
    Ok(())
}

#[test]
fn a_column_that_cannot_be_added_does_not_ask_for_a_restart() -> TestResult {
    let log = log(&root(), 1, 0);
    let v0 = now(log.create_first(&schema("a: INT")?))?;
    let error = now(log.evolve(
        1,
        &v0,
        &schema("A: INT, b: INT")?,
        true,
        Widening::Off,
        false,
    ))
    .err()
    .ok_or("no error")?;
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivStreamColumnsNotAddable
    );
    assert!(error.to_string().contains("only by case"), "{error}");
    // Reported as unknown but not found by the inference: a bug here, not the user's data.
    let error = now(log.evolve(1, &v0, &v0, true, Widening::Off, false))
        .err()
        .ok_or("no error")?;
    assert_eq!(error.error_class(), ErrorClass::InternalError);
    assert_eq!(now(log.read_all())?.len(), 1);

    let error = new_columns_error(SourceId(2), 7, &["b".to_owned()]);
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamNewColumns);
    Ok(())
}

// Type widening page: on a supported change the stream stops after the schema location has the new
// type; an unsupported change "is added to the rescued data column" and the stream goes on.
#[test]
fn a_wider_type_is_stored_and_asks_for_a_restart() -> TestResult {
    let log = log(&root(), 1, 0);
    let v0 = now(log.create_first(&schema("a: INT, t: INT")?))?;
    let widen = widening("json");
    let data = schema("a: BIGINT, t: STRING")?;
    let error = now(log.evolve(3, &v0, &data, true, widen, true))
        .err()
        .ok_or("no error")?;
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamColumnsAdded);
    assert!(error.to_string().contains("a (now BIGINT)"), "{error}");
    let versions = now(log.read_all())?;
    let v1 = schema("a: BIGINT, t: INT")?;
    let of = |batch| schema_for_batch(&versions, batch).map(|v| &v.schema);
    assert_eq!((of(2), of(3)), (Some(&v0), Some(&v1)));
    // The batch read again: only the change nobody supports is left.
    now(log.evolve(3, &v1, &data, true, widen, true))?;
    assert_eq!(now(log.read_all())?.len(), 2);
    Ok(())
}

// Design note 0.4-cloudfiles-parity, 3.2: a field that cannot be added is rescued.
#[test]
fn a_column_that_cannot_be_added_is_rescued_when_rescue_is_on() -> TestResult {
    let log = log(&root(), 1, 0);
    let v0 = now(log.create_first(&schema("a: INT")?))?;
    now(log.evolve(1, &v0, &schema("A: INT")?, true, Widening::Off, true))?;
    assert_eq!(now(log.read_all())?.len(), 1);
    // Next to a column that can be added, that one is stored.
    let data = schema("A: INT, b: INT")?;
    let error = now(log.evolve(1, &v0, &data, true, Widening::Off, true))
        .err()
        .ok_or("no error")?;
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamColumnsAdded);
    let versions = now(log.read_all())?;
    let used = schema_for_batch(&versions, 1).ok_or("no version")?;
    assert_eq!(used.schema, schema("a: INT, b: INT")?);
    now(log.evolve(1, &used.schema, &data, true, Widening::Off, true))?;
    Ok(())
}

#[test]
fn a_location_of_another_source_is_refused() -> TestResult {
    let root = root();
    now(log(&root, 1, 0).create_first(&schema("a: INT")?))?;
    for (query, source) in [(1, 1), (2, 0)] {
        assert_eq!(
            class(now(log(&root, query, source).read_all())),
            Some(ErrorClass::KrishivStreamSchemaLocationInUse)
        );
    }
    // Two starts at once: the second write of version 0 loses.
    assert_eq!(
        class(now(log(&root, 1, 0).create_first(&schema("b: INT")?))),
        Some(ErrorClass::ConcurrentStreamLogUpdate)
    );
    Ok(())
}

#[test]
fn damaged_missing_and_newer_versions_are_refused() -> TestResult {
    let read = |root: &CheckpointRoot| class(now(log(root, 1, 0).read_all()));
    let body = |first_batch: u64, schema: &str| {
        serde_json::json!({
            "query_id": QueryId(1).to_string(),
            "source": 0,
            "first_batch": first_batch,
            "schema": schema,
        })
    };
    let good = DataType::from(schema("a: INT")?).json();
    let file = |version, body: &serde_json::Value| {
        checkpoint_file::encode("source_schema", version, WriterId::random(), body)
    };
    let internal = Some(ErrorClass::InternalError);
    for (path, version, body, expected) in [
        ("_schemas/0", 1, body(0, &good), None),
        // Names that are not plain numbers are not versions.
        ("_schemas/00", 1, body(3, &good), None),
        ("_schemas/1", 1, body(0, &good), internal),
        ("_schemas/0", 1, body(3, &good), internal),
        ("_schemas/0", 1, body(0, "\"integer\""), internal),
        ("_schemas/0", 1, body(0, "{"), internal),
        ("_schemas/0", 1, serde_json::json!({}), internal),
        (
            "_schemas/0",
            2,
            body(0, &good),
            Some(ErrorClass::InvalidLogVersionMaxSupportedVersion),
        ),
    ] {
        let root = root();
        now(root.create(path, file(version, &body)?))?;
        assert_eq!(read(&root), expected, "{path} v{version} {body}");
    }
    let garbage = root();
    now(garbage.create("_schemas/0", b"garbage".to_vec()))?;
    assert_eq!(read(&garbage), internal);
    // Without a first version there is nothing to add columns to.
    let error = now(log(&root(), 1, 0).evolve(
        0,
        &schema("a: INT")?,
        &schema("b: INT")?,
        true,
        Widening::Off,
        false,
    ))
    .err()
    .ok_or("no error")?;
    assert_eq!(error.error_class(), ErrorClass::InternalError);
    Ok(())
}

fn entry(path: &str, size: u64, modified_ms: i64) -> FileEntry {
    FileEntry {
        path: path.to_owned(),
        size,
        modified_ms,
    }
}

/// "samples the first 50 GB or 1000 files that it discovers, whichever limit is crossed first".
#[test]
fn the_sample_ends_at_the_first_limit_crossed() {
    let paths = |files: Vec<FileEntry>| -> Vec<String> {
        sample(files).into_iter().map(|f| f.path).collect()
    };
    assert!(paths(Vec::new()).is_empty());
    // Oldest first, then by path, whatever order the store lists them in.
    let listed = vec![entry("c", 1, 1), entry("a", 1, 2), entry("b", 1, 1)];
    assert_eq!(paths(listed), ["b", "c", "a"]);

    let many = |n: usize| (0..n).map(|i| entry(&format!("{i:05}"), 1, 0)).collect();
    assert_eq!(paths(many(SAMPLE_MAX_FILES)).len(), SAMPLE_MAX_FILES);
    let over = paths(many(SAMPLE_MAX_FILES + 1));
    assert_eq!(over.len(), SAMPLE_MAX_FILES);
    assert_eq!(over.last().map(String::as_str), Some("00999"));

    // The file that crosses the byte limit is the last one, also when it is the first file.
    let half = SAMPLE_MAX_BYTES / 2;
    let sized = |sizes: &[u64]| {
        let files = sizes.iter().zip(0i64..);
        files
            .map(|(size, i)| entry(&i.to_string(), *size, i))
            .collect()
    };
    assert_eq!(paths(sized(&[half, half, 1])), ["0", "1"]);
    assert_eq!(paths(sized(&[half, half - 1, 5, 1])), ["0", "1", "2"]);
    assert_eq!(paths(sized(&[u64::MAX, 1])), ["0"]);
}

/// "infers all columns as strings"; hints work "whether cloudFiles.inferColumnTypes is enabled or
/// disabled", so a column a hint reaches into stays nested.
#[test]
fn columns_are_strings_unless_a_hint_reaches_into_them() -> TestResult {
    let inferred = schema(
        "id: BIGINT, tags: ARRAY<BIGINT>, \
         user: STRUCT<id: BIGINT, dob: STRING, seen: ARRAY<STRUCT<at: TIMESTAMP>>>",
    )?;
    let none = SchemaHints::default();
    assert_eq!(
        all_strings(&inferred, |c| none.reach_into(c)),
        schema("id: STRING, tags: STRING, user: STRING")?
    );
    // A hint for a whole column replaces its type; it does not keep the column nested.
    let hints = SchemaHints::parse("USER.dob DATE, tags ARRAY<INT>")?;
    assert!(hints.reach_into("user") && !hints.reach_into("tags"));
    let strings = all_strings(&inferred, |c| hints.reach_into(c));
    let user = "STRUCT<id: STRING, dob: STRING, seen: ARRAY<STRUCT<at: STRING>>>";
    assert_eq!(
        strings,
        schema(&format!("id: STRING, tags: STRING, user: {user}"))?
    );
    let user = user.replace("dob: STRING", "dob: DATE");
    assert_eq!(
        hints.apply(&strings)?,
        schema(&format!("id: STRING, tags: ARRAY<INT>, USER: {user}"))?
    );
    Ok(())
}

// Page, "How does ... infer schema?": for Parquet the widest type is chosen.
#[test]
fn file_schemas_join_with_the_widest_type() -> TestResult {
    let merged = |files: &[&str]| -> TestResult<StructType> {
        let files = files
            .iter()
            .map(|f| schema(f))
            .collect::<TestResult<Vec<_>>>()?;
        Ok(merge_file_schemas(&files, true)?)
    };
    for (a, b, wider) in [
        ("TINYINT", "SMALLINT", "SMALLINT"),
        ("INT", "BIGINT", "BIGINT"),
        ("INT", "FLOAT", "DOUBLE"),
        ("FLOAT", "DOUBLE", "DOUBLE"),
        ("DATE", "TIMESTAMP_NTZ", "TIMESTAMP_NTZ"),
        ("DECIMAL(10,2)", "DECIMAL(8,4)", "DECIMAL(12,4)"),
        ("INT", "DECIMAL(5,2)", "DECIMAL(12,2)"),
        ("BIGINT", "DECIMAL(38,18)", "DECIMAL(38,18)"),
        ("ARRAY<INT>", "ARRAY<BIGINT>", "ARRAY<BIGINT>"),
        (
            "MAP<STRING, INT>",
            "MAP<STRING, BIGINT>",
            "MAP<STRING, BIGINT>",
        ),
        (
            "STRUCT<x: INT, y: STRING>",
            "STRUCT<z: DATE, x: BIGINT>",
            "STRUCT<x: BIGINT, y: STRING, z: DATE>",
        ),
    ] {
        let (a, b) = (format!("c {a}"), format!("c {b}"));
        let wider = schema(&format!("c {wider}"))?;
        assert_eq!(merged(&[&a, &b])?, wider, "{a} and {b}");
        if !a.contains("STRUCT") {
            assert_eq!(merged(&[&b, &a])?, wider, "{b} and {a}");
        }
    }
    assert_eq!(
        merged(&[
            "id INT NOT NULL, a STRING",
            "b DATE NOT NULL, id BIGINT",
            "c INT"
        ])?,
        schema("id BIGINT, a STRING, b DATE, c INT")?
    );
    assert_eq!(merged(&[])?, StructType::new([]));
    Ok(())
}

#[test]
fn file_types_nothing_reads_both_of_are_refused() -> TestResult {
    for (a, b) in [
        ("INT", "STRING"),
        ("BIGINT", "DOUBLE"),
        ("DATE", "TIMESTAMP"),
        ("BIGINT", "DECIMAL(38,19)"),
        ("DECIMAL(38,0)", "DECIMAL(10,2)"),
        ("MAP<INT, INT>", "MAP<BIGINT, INT>"),
        ("ARRAY<INT>", "INT"),
    ] {
        let files = [schema(&format!("c {a}"))?, schema(&format!("c {b}"))?];
        let got = class(merge_file_schemas(&files, true));
        assert_eq!(got, Some(ErrorClass::CannotMergeSchemas), "{a} and {b}");
    }
    Ok(())
}

#[test]
fn a_file_column_in_another_case_is_never_a_second_column() -> TestResult {
    let files = [schema("id INT")?, schema("ID BIGINT, b INT")?];
    assert_eq!(merge_file_schemas(&files, true)?, schema("id INT, b INT")?);
    assert_eq!(
        merge_file_schemas(&files, false)?,
        schema("id BIGINT, b INT")?
    );
    Ok(())
}
