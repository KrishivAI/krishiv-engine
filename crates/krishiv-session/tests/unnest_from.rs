// SPDX-License-Identifier: Apache-2.0
//! `FROM UNNEST(arrays) [WITH ORDINALITY]` (Spark 4.3): rows, schema nullability and one evaluation per array.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::Session;

fn run(sql: &str) -> Vec<arrow_array::RecordBatch> {
    let s = Session::builder().build().expect("session");
    block_on(async { s.sql(sql).await?.collect().await }).expect("runs")
}

#[test]
fn ordinality_is_not_nullable_and_col_follows_the_arrays_own_nullability() {
    let batches = run("select * from unnest(array(1, 2)) with ordinality");
    let schema = batches[0].schema();
    assert_eq!(schema.field(0).name(), "col");
    assert!(!schema.field(0).is_nullable(), "{schema:?}");
    assert_eq!(schema.field(1).name(), "ordinality");
    assert!(!schema.field(1).is_nullable(), "{schema:?}");
    let with_null = run("select * from unnest(array(1, null)) with ordinality");
    assert!(with_null[0].schema().field(0).is_nullable());
}

#[test]
fn a_nondeterministic_argument_is_evaluated_once() {
    // Two evaluations of the slice length would give a values array and a positions array of different
    // lengths, so some rows would hold a NULL `col` or a NULL `ordinality`.
    for _ in 0..20 {
        let sql = "select count(*) c, count(col) v, count(ordinality) o from \
                   unnest(slice(array(1, 2, 3), 1, cast(rand() * 3 as int) + 1)) with ordinality";
        let b = run(sql);
        let col = |i: usize| {
            arrow_array::cast::as_primitive_array::<arrow_array::types::Int64Type>(b[0].column(i))
                .value(0)
        };
        assert!(col(0) >= 1, "slice keeps at least one element: {b:?}");
        assert_eq!((col(0), col(0)), (col(1), col(2)), "{b:?}");
    }
    // The shorter array pads with NULL; ordinality counts 1, 2.
    let b = run(
        "select col0, col1, ordinality from unnest(array(1, 2), array('a')) with ordinality \
         order by ordinality",
    );
    let cell = |i: usize, r: usize| {
        arrow_cast::display::array_value_to_string(b[0].column(i), r).expect("cell")
    };
    assert_eq!(b[0].num_rows(), 2, "{b:?}");
    let got: Vec<[String; 3]> = (0..2)
        .map(|r| [cell(0, r), cell(1, r), cell(2, r)])
        .collect();
    let want = [["1", "a", "1"], ["2", "", "2"]].map(|r| r.map(str::to_owned));
    assert_eq!(got, want);
}

/// An argument that is not an array is `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` naming its position
/// (Spark 4.3.0 runs; the same with `WITH ORDINALITY`).
#[test]
fn an_argument_that_is_not_an_array_is_a_type_mismatch() {
    let s = Session::builder().build().expect("session");
    for (sql, expr, index, input, ty) in [
        (
            "select * from unnest(1)",
            "\"unnest(1)\"",
            "first",
            "\"1\"",
            "\"INT\"",
        ),
        (
            "select * from unnest(array(1), 'a')",
            "\"unnest(array(1), a)\"",
            "second",
            "\"a\"",
            "\"STRING\"",
        ),
        (
            "select * from unnest(array(1), 'a') with ordinality",
            "\"unnest(array(1), a)\"",
            "second",
            "\"a\"",
            "\"STRING\"",
        ),
    ] {
        let err = block_on(s.sql(sql)).expect_err(sql);
        assert_eq!(
            err.error_class().name(),
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "{sql}: {err}"
        );
        let params: std::collections::BTreeMap<&str, &str> = err
            .message_parameters()
            .iter()
            .map(|(k, v)| (*k, v.as_str()))
            .collect();
        assert_eq!(params.get("sqlExpr"), Some(&expr), "{sql}: {params:?}");
        assert_eq!(params.get("paramIndex"), Some(&index), "{sql}");
        assert_eq!(params.get("inputSql"), Some(&input), "{sql}");
        assert_eq!(params.get("inputType"), Some(&ty), "{sql}");
        assert_eq!(params.get("requiredType"), Some(&"\"ARRAY\""), "{sql}");
    }
}
