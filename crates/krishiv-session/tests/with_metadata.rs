// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::with_metadata` and `Column::alias_with_metadata`: the metadata shows in
//! `schema_with_metadata`, follows the column through later steps, and never reaches a batch.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::functions::col;
use krishiv_session::{DataFrame, Session};
use krishiv_types::arrow::SPARK_METADATA_KEY;
use krishiv_types::parse_metadata;

const UNIT: &str = r#"{"unit":"m"}"#;

fn frame(session: &Session) -> DataFrame {
    session.range(0, 3, 1, None)
}

fn metadata_of(df: &DataFrame) -> Vec<Option<String>> {
    let schema = block_on(df.schema_with_metadata()).unwrap();
    let json =
        |f: &std::sync::Arc<arrow_schema::Field>| f.metadata().get(SPARK_METADATA_KEY).cloned();
    schema.fields().iter().map(json).collect()
}

#[test]
fn metadata_shows_in_the_schema_and_not_in_the_batches() {
    let session = Session::new().unwrap();
    let df = frame(&session).with_metadata("id", parse_metadata(UNIT).unwrap());
    assert_eq!(metadata_of(&df), [Some(UNIT.to_owned())]);
    let plain = block_on(df.schema()).unwrap();
    assert!(!plain.field(0).metadata().contains_key(SPARK_METADATA_KEY));
    let batches = block_on(df.collect()).unwrap();
    assert_eq!(
        batches
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        3
    );
    for batch in batches {
        let schema = batch.schema();
        assert!(!schema.field(0).metadata().contains_key(SPARK_METADATA_KEY));
    }
}

#[test]
fn a_column_reference_keeps_it_and_an_expression_does_not() {
    let session = Session::new().unwrap();
    let df = frame(&session).with_metadata("id", parse_metadata(UNIT).unwrap());
    let out = df.select([
        col("id"),
        col("id").alias("b"),
        (col("id") + col("id")).alias("c"),
    ]);
    let unit = Some(UNIT.to_owned());
    assert_eq!(metadata_of(&out), [unit.clone(), unit, None]);
}

#[test]
fn the_last_metadata_replaces_the_one_before() {
    let session = Session::new().unwrap();
    let first = frame(&session).with_metadata("id", parse_metadata(UNIT).unwrap());
    let second = first.with_metadata("id", parse_metadata(r#"{"k":1}"#).unwrap());
    assert_eq!(metadata_of(&second), [Some(r#"{"k":1}"#.to_owned())]);
    let none = second.with_metadata("id", parse_metadata("{}").unwrap());
    assert_eq!(metadata_of(&none), [None]);
}

#[test]
fn an_alias_carries_its_metadata() {
    let session = Session::new().unwrap();
    let named = col("id").alias_with_metadata("x", parse_metadata(UNIT).unwrap());
    let out = frame(&session).select([named]);
    assert_eq!(metadata_of(&out), [Some(UNIT.to_owned())]);
    assert_eq!(block_on(out.schema()).unwrap().field(0).name(), "x");
}

#[test]
fn an_unknown_column_and_bad_json_are_refused() {
    let session = Session::new().unwrap();
    let df = frame(&session).with_metadata("nope", parse_metadata(UNIT).unwrap());
    let error = block_on(df.schema()).unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "UNRESOLVED_COLUMN.WITH_SUGGESTION"
    );
    let error = parse_metadata("[1]").unwrap_err();
    assert_eq!(error.error_class().name(), "INVALID_JSON_DATA_TYPE");
}

/// Spark 4.2.0 lifts the generator whatever metadata its alias carries, and drops the metadata
/// (`AliasedGenerator` keeps the names only).
#[test]
fn a_generator_alias_with_metadata_is_lifted_and_the_metadata_dropped() {
    let session = Session::new().unwrap();
    let items = krishiv_session::functions::expr("array(1, 2)").unwrap();
    let named = krishiv_session::functions::explode(items)
        .alias_with_metadata("item", parse_metadata(UNIT).unwrap());
    let out = frame(&session).select([col("id"), named]);
    assert_eq!(metadata_of(&out), [None, None]);
    assert_eq!(block_on(out.schema()).unwrap().field(1).name(), "item");
    let batches = block_on(out.collect()).unwrap();
    assert_eq!(
        batches
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        6
    );
}

#[test]
fn a_temporary_view_keeps_the_metadata() {
    let session = Session::new().unwrap();
    let df = frame(&session)
        .with_metadata("id", parse_metadata(UNIT).unwrap())
        .select([
            col("id"),
            col("id").alias_with_metadata("a.b`c", parse_metadata(r#"{"comment":"c"}"#).unwrap()),
        ]);
    block_on(df.create_or_replace_temp_view("v")).unwrap();
    block_on(df.create_or_replace_global_temp_view("g")).unwrap();
    let kept = [Some(UNIT.to_owned()), Some(r#"{"comment":"c"}"#.to_owned())];
    for name in ["v", "global_temp.g"] {
        assert_eq!(metadata_of(&session.table(name)), kept, "{name}");
    }
}
