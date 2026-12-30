// SPDX-License-Identifier: Apache-2.0
//! `VECTOR_SEARCH` (feature `lance`), exact form. The table and the expected rows are those lance-spark 0.9.0
//! gave on Spark 4.2.0 (`tests/fixtures/lance-spark-0.9.0/VECTOR.json`); a refused argument that lance-spark ignores is
//! a documented difference.
#![cfg(test)]

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Int32Type};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

/// The nearest ten rows to `[3, 3]`, by distance and id.
const TEN: [(i32, f32); 10] = [
    (3, 1.0),
    (2, 2.0),
    (4, 2.0),
    (5, 5.0),
    (1, 8.0),
    (6, 13.0),
    (0, 18.0),
    (7, 25.0),
    (8, 29.0),
    (9, 37.0),
];

fn session() -> Session {
    let s = Session::new().unwrap();
    for sql in [
        "CREATE TEMP VIEW v AS SELECT cast(id AS int) AS id, concat('w', id % 5) AS s, \
         array(cast(id AS float), cast(id * id % 7 AS float)) AS v FROM range(0, 40, 1, 1)",
        "CREATE TEMP VIEW w AS SELECT * FROM VALUES (1, array(1.0F, 1.0F)), (2, NULL), \
         (3, array(5.0F, 5.0F)) AS t(id, vector)",
        "CREATE TEMP VIEW dbl AS SELECT * FROM VALUES (1, array(1.0D, 1.0D)), \
         (2, array(5.0D, 5.0D)) AS t(id, v)",
    ] {
        run(&s, sql).unwrap();
    }
    s
}

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// `(id, _distance)` of `sql`, in the order returned.
fn rows(s: &Session, sql: &str) -> Result<Vec<(i32, f32)>, KrishivError> {
    let batches = run(s, sql)?;
    Ok(batches
        .iter()
        .flat_map(|b| {
            assert_eq!(b.column(0).null_count(), 0, "{sql}: NULL id");
            assert_eq!(b.column(1).null_count(), 0, "{sql}: NULL _distance");
            let ids = b.column(0).as_primitive::<Int32Type>().values().to_vec();
            let distances = b.column(1).as_primitive::<Float32Type>().values().to_vec();
            ids.into_iter().zip(distances)
        })
        .collect())
}

/// The rows of `VECTOR_SEARCH(args)`, by distance and id.
fn search(s: &Session, args: &str) -> Result<Vec<(i32, f32)>, KrishivError> {
    rows(
        s,
        &format!("SELECT id, _distance FROM VECTOR_SEARCH({args}) ORDER BY _distance, id"),
    )
}

#[test]
fn the_nearest_rows_and_their_distance_are_those_of_lance_spark() {
    let s = session();
    let q = "array(cast(3 as float), cast(3 as float))";
    for (args, count) in [
        (format!("'v', {q}, 'v'"), 10),
        (
            format!("table => 'v', query_vector => {q}, vector_column => 'v'"),
            10,
        ),
        (
            format!("'v', {q}, VECTOR_COLUMN => 'v', num_results => 1"),
            1,
        ),
        (format!("'v', {q}, 'v', num_results => 1 + 0"), 1),
        ("'v', array(3, 3), 'v'".to_owned(), 10),
        ("'v', array(3.0, 3.0), 'v'".to_owned(), 10),
        (
            "'v', array(3.0D, 3.0F), 'v', distance_type => 'L2'".to_owned(),
            10,
        ),
        (format!("'v', {q}, 'v', bypass_vector_index => true"), 10),
        (format!("'v', {q}, 'v', bypass_vector_index => false"), 10),
    ] {
        assert_eq!(search(&s, &args).unwrap(), TEN[..count], "{args}");
    }
}

#[test]
fn the_output_is_the_columns_of_the_table_and_the_distance() {
    let s = session();
    let batches = run(
        &s,
        "SELECT * FROM VECTOR_SEARCH('v', array(3, 3), 'v', num_results => 1)",
    )
    .unwrap();
    let schema = batches.first().unwrap().schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", "s", "v", "_distance"]);
}

#[test]
fn cosine_and_dot_are_one_minus_the_similarity() {
    let s = session();
    let cosine = search(
        &s,
        "'v', array(3, 3), 'v', num_results => 2, distance_type => 'cosine'",
    )
    .unwrap();
    // The two engines sum in a different order, so the last digits may differ.
    for ((id, distance), (want, near)) in cosine.iter().zip([(1, 0.0), (5, 0.006_116_271)]) {
        assert_eq!(*id, want);
        assert!((distance - near).abs() < 1e-6, "{id}: {distance}");
    }
    assert_eq!(cosine.len(), 2);
    assert_eq!(
        search(
            &s,
            "'v', array(3, 3), 'v', num_results => 2, distance_type => 'dot'"
        )
        .unwrap(),
        [(37, -122.0), (39, -122.0)]
    );
}

/// Pushing the filter below the search would find other rows.
#[test]
fn a_filter_runs_after_the_nearest_rows_are_picked() {
    let s = session();
    assert_eq!(
        search(&s, "'v', array(3, 3), 'v', filter => 'id > 9'").unwrap(),
        []
    );
    assert_eq!(
        search(&s, "'v', array(3, 3), 'v', filter => 'id > 7'").unwrap(),
        [(8, 29.0), (9, 37.0)]
    );
    assert_eq!(
        rows(
            &s,
            "SELECT id, _distance FROM VECTOR_SEARCH('v', array(3, 3), 'v', num_results => 1) WHERE id > 3"
        )
        .unwrap(),
        []
    );
}

#[test]
fn null_vectors_are_skipped_and_double_vectors_are_searched() {
    let s = session();
    // `vector` is the default column.
    assert_eq!(
        search(&s, "'w', array(3, 3)").unwrap(),
        [(1, 8.0), (3, 8.0)]
    );
    assert_eq!(
        search(&s, "'dbl', array(3, 3), 'v'").unwrap(),
        [(1, 8.0), (2, 8.0)]
    );
}

#[test]
fn a_call_in_a_subquery_and_in_a_view_is_rewritten() {
    let s = session();
    let call = "VECTOR_SEARCH('v', array(3, 3), 'v', num_results => 1)";
    assert_eq!(
        rows(
            &s,
            &format!("SELECT id, 0.0F FROM v WHERE id IN (SELECT id FROM {call})")
        )
        .unwrap(),
        [(3, 0.0)]
    );
    run(
        &s,
        &format!("CREATE TEMP VIEW nearest AS SELECT * FROM {call}"),
    )
    .unwrap();
    assert_eq!(
        rows(&s, "SELECT id, _distance FROM nearest").unwrap(),
        [(3, 1.0)]
    );
}

#[test]
fn a_bad_argument_is_refused() {
    let s = session();
    for (args, class) in [
        ("", ErrorClass::RequiredParameterNotFound),
        ("'v'", ErrorClass::RequiredParameterNotFound),
        ("'v', NULL, 'v'", ErrorClass::InvalidParameterValueNull),
        ("'v', array(), 'v'", ErrorClass::KrishivUnsupportedFeature),
        ("'v', '[3, 3]', 'v'", ErrorClass::KrishivUnsupportedFeature),
        (
            "'v', array(3, NULL), 'v'",
            ErrorClass::InvalidParameterValueNull,
        ),
        (
            "'v', array(3, 'x'), 'v'",
            ErrorClass::InvalidParameterValueDouble,
        ),
        (
            "'v', array(3, 1e300D), 'v'",
            ErrorClass::InvalidParameterValueDouble,
        ),
        (
            "'v', array(3, 3), 'v', 10",
            ErrorClass::WrongNumArgsWithoutSuggestion,
        ),
        (
            "'v', array(3, 3), 'v', num_results => 0",
            ErrorClass::InvalidParameterValueOccurrence,
        ),
        (
            "'v', array(3, 3), 'v', num_results => -1",
            ErrorClass::InvalidParameterValueOccurrence,
        ),
        (
            "'v', array(3, 3), 'v', num_results => '2'",
            ErrorClass::InvalidParameterValueOccurrence,
        ),
        (
            "'v', array(3, 3), 'v', num_results => NULL",
            ErrorClass::InvalidParameterValueNull,
        ),
        (
            "'v', array(3, 3), 'v', distance_type => 'hamming'",
            ErrorClass::KrishivUnsupportedFeature,
        ),
        // lance-spark ignores these four and answers by the defaults.
        (
            "'v', array(3, 3), 'v', metric => 'cosine'",
            ErrorClass::UnrecognizedParameterName,
        ),
        (
            "'v', array(3, 3), 'v', k => 1",
            ErrorClass::UnrecognizedParameterName,
        ),
        (
            "'v', array(3, 3), 'v', nprobes => 2",
            ErrorClass::KrishivUnsupportedFeature,
        ),
        (
            "'v', array(3, 3), 'v', table => 'w'",
            ErrorClass::DuplicateRoutineParameterAssignmentBothPositionalAndNamed,
        ),
        (
            "'v', array(3, 3), 'v', num_results => 1, num_results => 2",
            ErrorClass::DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference,
        ),
        (
            "'nosuch', array(3, 3), 'v'",
            ErrorClass::TableOrViewNotFound,
        ),
        (
            "'v', array(3, 3), 's'",
            ErrorClass::DatatypeMismatchCastWithoutSuggestion,
        ),
        (
            "'v', array(3, 3, 3), 'v'",
            ErrorClass::VectorDimensionMismatch,
        ),
    ] {
        let e = search(&s, args).expect_err(args);
        assert_eq!(e.error_class(), class, "{args}: {e}");
    }
    // An unknown column, and the default one where the table has none.
    for args in ["'v', array(3, 3), 'nosuch'", "'v', array(3, 3)"] {
        let e = search(&s, args).expect_err(args);
        assert!(e.to_string().contains("UNRESOLVED_COLUMN"), "{args}: {e}");
    }
}

/// Krishiv's own `vector_search` has the same name; its `TABLE` argument tells the two apart, also inside a subquery and by
/// parameter name.
#[test]
fn a_call_with_a_table_argument_is_krishivs_own_function() {
    let s = session();
    let scores = |sql: &str| -> Vec<(i32, f64)> {
        run(&s, sql)
            .unwrap()
            .iter()
            .flat_map(|b| {
                let ids = b.column(0).as_primitive::<Int32Type>().values().to_vec();
                let scores = b
                    .column(1)
                    .as_primitive::<arrow_array::types::Float64Type>()
                    .values()
                    .to_vec();
                ids.into_iter().zip(scores)
            })
            .collect()
    };
    let want = [(1, 1.0), (3, 1.0)];
    let mut got =
        scores("SELECT id, score FROM VECTOR_SEARCH(TABLE(w), 'vector', array(2.0F, 2.0F))");
    got.sort_by_key(|r| r.0);
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(want) {
        assert_eq!(g.0, w.0);
        assert!((g.1 - w.1).abs() < 1e-6, "{g:?}");
    }
    let named = scores(
        "SELECT * FROM (SELECT id, score FROM vector_search(input => TABLE(w), column => 'vector', \
         query => array(2.0F, 2.0F), top_k => 1))",
    );
    // A view of a search, read again inside a query that uses the ids of the searched table.
    run(
        &s,
        "CREATE TEMP VIEW nearest AS SELECT id FROM vector_search(TABLE(w), 'vector', array(2.0F, 2.0F))",
    )
    .unwrap();
    let inner = "SELECT count(*) FROM nearest WHERE nearest.id <= w.id";
    let counted = run(&s, &format!("SELECT ({inner}) FROM w WHERE id = 3")).unwrap();
    assert_eq!(
        counted[0]
            .column(0)
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(0),
        2
    );
    // The two best rows tie, so either may be the one returned.
    assert_eq!(named.len(), 1);
    assert!([1, 3].contains(&named[0].0), "{named:?}");
    assert!((named[0].1 - 1.0).abs() < 1e-6, "{named:?}");
}
