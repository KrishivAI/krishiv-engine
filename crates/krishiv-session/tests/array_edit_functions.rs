// SPDX-License-Identifier: Apache-2.0
//! The array element-access and editing functions end to end: output names
//! and error classes of Spark 4.2.0 (`array.sql`, and a Spark 4.2.0 run for
//! the type errors), over a session.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType as ArrowDataType, Field};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{
    ArgField, InvokeContext, ReturnField, ScalarUdf, Session, Signature, UdfArg, UdfError,
};
use krishiv_types::{ArrayType, DataType};

fn session() -> Session {
    Session::new().unwrap()
}

fn error_of(s: &Session, sql: &str) -> KrishivError {
    match block_on(s.sql(sql)) {
        Ok(df) => match block_on(df.collect()) {
            Ok(b) => panic!("{sql} ran: {b:?}"),
            Err(e) => e,
        },
        Err(e) => e,
    }
}

fn first_name(s: &Session, sql: &str) -> String {
    let df = block_on(s.sql(sql)).unwrap();
    block_on(df.schema()).unwrap().field(0).name().clone()
}

/// An item that does not meet the element type, or a first argument that is
/// not an array, is `DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES`.
#[test]
fn mismatched_items_are_refused() {
    let s = session();
    for sql in [
        "SELECT array_append(array(1), 'x')",
        "SELECT array_prepend(array(1), 2.5)",
        "SELECT array_insert(array(1, 2, 3), 3, '4')",
        "SELECT array_insert(1, 1, 2)",
    ] {
        let class = error_of(&s, sql).error_class();
        assert_eq!(
            class.name(),
            "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
            "{sql}"
        );
    }
    // Spark 4.2.0: an append or prepend to a non-array, and a position that
    // is not an integer, are input-type errors.
    for sql in [
        "SELECT array_append(1, 2)",
        "SELECT array_prepend(NULL, NULL)",
        "SELECT array_insert(array(1), 'a', 2)",
    ] {
        assert_eq!(
            error_of(&s, sql).error_class().name(),
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "{sql}"
        );
    }
    let e = error_of(&s, "SELECT array_insert(array(1, 2, 3), 3, '4')");
    let text = e.to_string();
    assert!(
        text.contains("array_insert") && text.contains("ARRAY<INT>"),
        "{text}"
    );
}

#[test]
fn compact_and_size_refuse_non_arrays() {
    let s = session();
    for sql in [
        "SELECT array_compact(1)",
        "SELECT array_size(map('a', 1))",
        "SELECT get(1, 0)",
        "SELECT get(NULL, 0)",
        "SELECT element_at(1, 1)",
    ] {
        assert_eq!(
            error_of(&s, sql).error_class().name(),
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "{sql}"
        );
    }
}

/// The widening of the item shows in the result: `array_append(array(1), 5L)`
/// is `array<bigint>`; a typed NULL item keeps the element type.
#[test]
fn items_widen_to_the_element_type() {
    let s = session();
    let df = block_on(
        s.sql("SELECT array_append(array(1), 5L), array_prepend(array('a'), CAST(NULL AS STRING))"),
    )
    .unwrap();
    let schema = block_on(df.schema()).unwrap();
    assert!(
        matches!(schema.field(0).data_type(), arrow_schema::DataType::List(f) if f.data_type() == &arrow_schema::DataType::Int64)
    );
    let batches = block_on(df.collect()).unwrap();
    let col = batches[0].column(0).as_list::<i32>();
    assert_eq!(col.value_length(0), 2);
    assert!(batches[0].column(1).as_list::<i32>().value(0).is_null(0));
}

/// Output names: the omitted pieces print as Spark prints them.
#[test]
fn output_names_follow_spark() {
    let s = session();
    assert_eq!(
        first_name(&s, "SELECT array_append(array(1, 2), 3)"),
        "array_append(array(1, 2), 3)"
    );
    assert_eq!(
        first_name(&s, "SELECT element_at(array(1, 2), 1)"),
        "element_at(array(1, 2), 1)"
    );
    assert_eq!(
        first_name(&s, "SELECT array_size(array(1))"),
        "array_size(array(1))"
    );
    assert_eq!(
        first_name(
            &s,
            "SELECT array_append(CAST(array() AS ARRAY<STRING>), 'a')"
        ),
        "array_append(array(), a)"
    );
}

/// Spark 4.2.0 shows a cast to an array, map or struct type as its operand,
/// written or not: the output name and the quoted expression of a refused
/// cast (`CAST(1 AS ARRAY<INT>)` quotes `"1"`).
#[test]
fn nested_casts_show_their_operand() {
    let s = session();
    assert_eq!(
        first_name(&s, "SELECT CAST(array(1) AS ARRAY<BIGINT>)"),
        "array(1)"
    );
    for (sql, quoted) in [
        ("SELECT CAST(1 AS ARRAY<INT>)", "\"1\""),
        ("SELECT CAST(array(1) AS MAP<INT, INT>)", "\"array(1)\""),
        ("SELECT CAST(map(1, 2) AS ARRAY<INT>)", "\"map(1, 2)\""),
    ] {
        let e = error_of(&s, sql);
        assert_eq!(
            e.error_class().name(),
            "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
            "{sql}"
        );
        let shown = e
            .message_parameters()
            .iter()
            .find(|(k, _)| *k == "sqlExpr")
            .map(|(_, v)| v.as_str());
        assert_eq!(shown, Some(quoted), "{sql}");
    }
}

/// Spark 4.2.0 types the result of `array_append`, `array_prepend` and
/// `array_insert` with `containsNull = true` whatever the inputs (padding adds
/// NULLs), and `array_compact`'s with `false`.
#[test]
fn result_elements_are_nullable_as_spark_types_them() {
    let s = session();
    let element_nullable = |sql: &str| {
        let df = block_on(s.sql(sql)).unwrap();
        match block_on(df.schema()).unwrap().field(0).data_type() {
            arrow_schema::DataType::List(f) => f.is_nullable(),
            other => panic!("{sql}: {other}"),
        }
    };
    for sql in [
        "SELECT array_append(array(1), 2)",
        "SELECT array_prepend(array(1), 2)",
        "SELECT array_insert(array(1), 1, 2)",
        "SELECT array_insert(array(1), 5, 2)",
    ] {
        assert!(element_nullable(sql), "{sql}");
    }
    assert!(!element_nullable("SELECT array_compact(array(1, NULL))"));
}

/// Whether an element read can be NULL, as a Spark 4.1.0 run types it: a
/// constant index into `array(..)` has that element's nullability.
#[test]
fn element_reads_are_nullable_as_spark_types_them() {
    const A: &str = "array(1, 2, 3)";
    const N: &str = "array(1, CAST(NULL AS INT))";
    const T: &str = "try_cast('1' AS INT)";
    // (expression, nullable with ANSI on, with ANSI off)
    let cases = [
        (format!("element_at({A}, 1)"), false, false),
        (format!("element_at({A}, -1)"), false, false),
        (format!("element_at({A}, 0)"), false, false),
        (format!("element_at({A}, 5)"), false, true),
        (
            format!("element_at({A}, CAST(1 AS SMALLINT))"),
            false,
            false,
        ),
        (format!("element_at({N}, 1)"), false, false),
        (format!("element_at({N}, 2)"), true, true),
        (format!("element_at({N}, -2)"), false, false),
        (format!("element_at({A}, 1 + 1)"), false, false),
        (format!("element_at({A}, CAST(NULL AS INT))"), true, true),
        (format!("element_at({N}, CAST(NULL AS INT))"), true, true),
        (format!("try_element_at({A}, 1)"), false, false),
        (format!("try_element_at({A}, 5)"), true, true),
        (format!("try_element_at({A}, 0)"), false, false),
        (format!("try_element_at({N}, 2)"), true, true),
        (
            format!("try_element_at({A}, CAST(NULL AS INT))"),
            true,
            true,
        ),
        ("element_at(array_repeat(1, 3), 1)".to_owned(), true, true),
        (format!("{A}[0]"), false, false),
        (format!("{A}[5]"), false, true),
        (format!("get({A}, 0)"), false, false),
        ("mask('a')".to_owned(), true, true),
        // Spark reads what the element and the index are typed, not what they fold to.
        (format!("element_at(array({T}), 1)"), true, true),
        (format!("try_element_at(array(1), {T})"), true, true),
        (format!("element_at(array(1), {T})"), false, true),
        (format!("get(array(1), {T})"), true, true),
        (format!("array(1, 2)[{T}]"), false, true),
        (
            "element_at(array(CAST(1 AS BIGINT), NULL), 1)".to_owned(),
            false,
            false,
        ),
        ("element_at(array(1, 2.5), 1)".to_owned(), false, false),
        (
            "element_at(array(CAST('1' AS INT), NULL), 1)".to_owned(),
            true,
            true,
        ),
        ("element_at(array(1 + 1, NULL), 1)".to_owned(), false, false),
        (
            "element_at(array(abs(1), NULL), 1)".to_owned(),
            false,
            false,
        ),
        ("element_at(array(nullif(1, 1)), 1)".to_owned(), true, true),
    ];
    for ansi in [true, false] {
        let s = session();
        s.conf()
            .set(
                "spark.sql.ansi.enabled",
                if ansi { "true" } else { "false" },
            )
            .unwrap();
        for (expr, on, off) in &cases {
            let df = block_on(s.sql(&format!("SELECT {expr}"))).unwrap();
            let nullable = block_on(df.schema()).unwrap().field(0).is_nullable();
            assert_eq!(
                nullable,
                if ansi { *on } else { *off },
                "{expr}, ANSI {ansi}"
            );
        }
    }
}

/// The same reads, by what they return.
#[test]
fn element_reads_of_a_computed_element_or_index_return_the_element() {
    const T: &str = "try_cast('1' AS INT)";
    let cases = [
        (format!("element_at(array({T}), 1)"), Some(1)),
        (format!("try_element_at(array(1), {T})"), Some(1)),
        (format!("element_at(array(1), {T})"), Some(1)),
        (format!("get(array(1), {T})"), None),
        (format!("array(1, 2)[{T}]"), Some(2)),
    ];
    let s = session();
    for (expr, want) in &cases {
        let df = block_on(s.sql(&format!("SELECT {expr}"))).unwrap();
        let batches = block_on(df.collect()).unwrap();
        let column = batches[0].column(0);
        let got = column.as_primitive::<arrow_array::types::Int32Type>();
        assert_eq!(got.iter().collect::<Vec<_>>(), [*want], "{expr}");
    }
}

/// Spark types some reads of a NULL index "never NULL"; they still return NULL here.
#[test]
fn a_null_index_reads_null() {
    let s = session();
    s.conf().set("spark.sql.ansi.enabled", "true").unwrap();
    for sql in [
        "SELECT element_at(array(1, 2, 3), CAST(NULL AS INT))",
        "SELECT element_at(array(1, 2, 3), i) FROM VALUES (CAST(NULL AS INT)) t(i)",
        "SELECT array(1, 2, 3)[i] FROM VALUES (CAST(NULL AS INT)) t(i)",
    ] {
        let df = block_on(s.sql(sql)).unwrap();
        let batches = block_on(df.collect()).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let nulls: usize = batches.iter().map(|b| b.column(0).null_count()).sum();
        assert_eq!(nulls, 1, "{sql}");
    }
}

/// A session function named `array`, whose arrays are empty.
#[derive(Debug)]
struct EmptyArray(Signature);

impl ScalarUdf for EmptyArray {
    fn name(&self) -> &str {
        "array"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Array(Arc::new(ArrayType::new(DataType::Integer, false))),
            nullable: false,
        })
    }

    fn invoke(
        &self,
        _: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        let mut out = ListBuilder::new(Int32Builder::new()).with_field(Field::new(
            "element",
            ArrowDataType::Int32,
            false,
        ));
        (0..rows).for_each(|_| out.append(true));
        Ok(Arc::new(out.finish()))
    }
}

/// Only the built-in `array` says what its elements are.
#[test]
fn a_session_function_named_array_is_not_the_constructor() {
    let s = session();
    s.register_udf(EmptyArray(Signature::Exact(vec![
        krishiv_session::UdfInputType::Exact(DataType::Integer),
    ])))
    .unwrap();
    let df = block_on(s.sql("SELECT get(session.array(1), 0)")).unwrap();
    assert!(block_on(df.schema()).unwrap().field(0).is_nullable());
    let batches = block_on(df.collect()).unwrap();
    let nulls: usize = batches.iter().map(|b| b.column(0).null_count()).sum();
    assert_eq!(nulls, 1);
}
