// SPDX-License-Identifier: Apache-2.0
//! SQL-bodied temporary functions through `Session::sql`: the Spark 4.2.0
//! goldens (`sql-udf.sql`, `sql-udf-name-precedence.sql` and its legacy
//! variant) replayed in file order in one session each, statement by
//! statement, and the behaviour around them.
//!
//! A golden file is replayed by its `.sql.out`, which holds every statement
//! with its schema and output (or its error class and message parameters).
//! Only the statements a test lists are replayed; each listed statement must
//! match exactly: the schema string, every row, the error class, SQLSTATE
//! and message parameters. The statements left out of each list, and why:
//!
//! - **`VALUES`** (`CREATE TEMPORARY VIEW t AS VALUES (0) t(a)` and the
//!   functions reading `t`): not claimed yet; the statements that need only
//!   temporary functions are the ones replayed.
//! - **Stored functions** (`CREATE FUNCTION` without `TEMPORARY`) live in the
//!   session's in-memory catalog and are run by the golden-report ratchet
//!   (`known-failures-cases/sql-udf*.json` lists the statements that still
//!   differ); the tests at the end of this file pin the behaviour.
//! - **Table functions** (`RETURNS TABLE`, `FROM f(...)`): not implemented
//!   yet.
//! - **`foo3_3b` under ANSI** (`SELECT foo3_3b(0)` after the function was
//!   created with ANSI on and called with it off): Spark runs the body with
//!   the SQL configuration captured when the function was created; here the
//!   body runs under the caller's.
//! - **Session variables** in `sql-udf.sql`: not claimed. The precedence
//!   file's `DECLARE x = 999` and the statements around it are replayed.
//! - **`outer_vs_param`** (`(SELECT (SELECT x) FROM v1)`): the engine does not
//!   decorrelate a scalar subquery without an aggregate, which this one
//!   becomes where the column `x` of `v1` wins over the parameter.
//! - **`typeof`, `current_time` and `grouping__id`** (the parameters named
//!   like them, and the statements around those): the engine has no
//!   `typeof` and no `TIME` type, and does not read a bare `grouping__id`
//!   as a function (in the legacy variant, where the parameter wins, the
//!   statements run).

#![cfg(test)]

use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;
use krishiv_types::DataType;

/// One statement of a golden `.out` file.
struct Block {
    query: String,
    schema: String,
    output: String,
}

fn blocks(file: &str) -> Vec<Block> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/spark-golden/v4.2.0/results")
        .join(file);
    let text = std::fs::read_to_string(&path).unwrap();
    text.split("-- !query\n")
        .skip(1)
        .map(|b| {
            let (query, rest) = b.split_once("\n-- !query schema\n").unwrap();
            let (schema, output) = rest.split_once("\n-- !query output\n").unwrap();
            Block {
                query: query.to_owned(),
                schema: schema.to_owned(),
                output: output.trim_end_matches('\n').to_owned(),
            }
        })
        .collect()
}

/// A cell as Spark's golden files print it.
fn cell(column: &ArrayRef, row: usize) -> String {
    if column.is_null(row) {
        return "NULL".to_owned();
    }
    match column.data_type() {
        ArrowType::Int32 => column.as_primitive::<Int32Type>().value(row).to_string(),
        ArrowType::Int64 => column.as_primitive::<Int64Type>().value(row).to_string(),
        ArrowType::Float64 => column.as_primitive::<Float64Type>().value(row).to_string(),
        ArrowType::Boolean => column.as_boolean().value(row).to_string(),
        ArrowType::Utf8 => column.as_string::<i32>().value(row).to_owned(),
        ArrowType::Utf8View => column.as_string_view().value(row).to_owned(),
        other => panic!("a {other} cell"),
    }
}

/// The schema as Spark prints it (`struct<a:int,b:string>`) and the rows.
fn run(s: &Session, sql: &str) -> Result<(String, Vec<String>), KrishivError> {
    let df = block_on(s.sql(sql))?;
    let schema = block_on(df.schema())?;
    let fields: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| {
            let t = DataType::from_arrow_field(f)?;
            Ok(format!("{}:{}", f.name(), t.simple_string()))
        })
        .collect::<Result<_, KrishivError>>()?;
    let mut rows = Vec::new();
    for batch in block_on(df.collect())? {
        for i in 0..batch.num_rows() {
            let cells: Vec<String> = batch.columns().iter().map(|c| cell(c, i)).collect();
            rows.push(cells.join("\t"));
        }
    }
    Ok((format!("struct<{}>", fields.join(",")), rows))
}

/// Replays the statements `claimed` of `file` (their positions in the file
/// and the text they must have, so a change of the golden shows) in order
/// in `s`, checking each against the golden.
fn replay(s: &Session, file: &str, claimed: &[(usize, &str)]) {
    let all = blocks(file);
    for &(i, query) in claimed {
        let b = &all[i];
        assert_eq!(b.query, query, "{file} #{i} is not the statement claimed");
        check(s, b, &format!("{file} #{i}: {query}"));
    }
}

fn check(s: &Session, b: &Block, what: &str) {
    let result = run(s, &b.query);
    if let Some((header, json)) = b.output.split_once('\n')
        && header.starts_with("org.apache.spark")
    {
        let expected: serde_json::Value = serde_json::from_str(json).unwrap();
        let e = match result {
            Err(e) => e,
            Ok(ok) => panic!("{what}: expected an error, got {ok:?}"),
        };
        assert_eq!(
            e.error_class().name(),
            expected["errorClass"].as_str().unwrap(),
            "{what}: {e}"
        );
        assert_eq!(e.sql_state(), expected["sqlState"].as_str(), "{what}");
        let want: BTreeMap<String, String> = expected["messageParameters"]
            .as_object()
            .map(|m| {
                m.iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
                    .collect()
            })
            .unwrap_or_default();
        let got: BTreeMap<String, String> = e
            .message_parameters()
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect();
        assert_eq!(got, want, "{what}");
        return;
    }
    let (schema, rows) = result.unwrap_or_else(|e| panic!("{what}: {e}"));
    assert_eq!(schema, b.schema, "{what}");
    assert_eq!(rows.join("\n"), b.output, "{what}");
}

#[test]
fn sql_udf_golden_temporary_functions() {
    let s = Session::new().unwrap();
    replay(
        &s,
        "sql-udf.sql.out",
        &[
            (
                34,
                "CREATE OR REPLACE TEMPORARY FUNCTION foo1d3(a INT DEFAULT 7 COMMENT 'hello') RETURNS INT RETURN a",
            ),
            (35, "SELECT foo1d3(5), foo1d3()"),
            (331, "SET spark.sql.ansi.enabled=true"),
            (
                334,
                "CREATE TEMPORARY FUNCTION foo3_3b(x INT) RETURNS DOUBLE RETURN 1 / x",
            ),
            (335, "SET spark.sql.ansi.enabled=false"),
            (
                341,
                "CREATE OR REPLACE TEMPORARY FUNCTION foo3_3b(x INT) RETURNS DOUBLE RETURN 1 / x",
            ),
            (343, "SELECT foo3_3b(0)"),
            (
                365,
                "CREATE OR REPLACE TEMP FUNCTION foo3_4g(x INT) RETURN x + 1",
            ),
            (
                366,
                "CREATE OR REPLACE TEMP FUNCTION foo3_4h(x INT) RETURN foo3_4g(x) + 1",
            ),
            (
                374,
                "CREATE OR REPLACE TEMP FUNCTION foo3_4g(x INT) RETURN foo3_4h(x) + 1",
            ),
            (
                376,
                "CREATE TEMPORARY FUNCTION foo3_5a(x INT) RETURNS INT RETURN x",
            ),
            (565, "DROP TEMPORARY FUNCTION IF EXISTS foo1d3"),
            (566, "DROP TEMPORARY FUNCTION IF EXISTS foo3_3b"),
            (567, "DROP TEMPORARY FUNCTION IF EXISTS foo3_5a"),
            (568, "DROP TEMPORARY FUNCTION IF EXISTS foo3_5b"),
            (569, "DROP TEMPORARY FUNCTION IF EXISTS foo3_5c"),
        ],
    );
}

/// The statements of `sql-udf-name-precedence.sql` both variants replay
/// (positions in the `.out` file).
const PRECEDENCE: &[(usize, &str)] = &[
    (0, "CREATE OR REPLACE TEMPORARY VIEW v1 AS SELECT 1 AS x"),
    (
        1,
        "CREATE OR REPLACE TEMPORARY FUNCTION identity_fn(x INT) RETURNS INT RETURN x",
    ),
    (2, "SELECT identity_fn(42)"),
    (
        3,
        "CREATE OR REPLACE TEMPORARY FUNCTION col_vs_param(x INT) RETURNS INT RETURN (SELECT x FROM v1)",
    ),
    (4, "SELECT col_vs_param(42)"),
    (
        5,
        "CREATE OR REPLACE TEMPORARY FUNCTION paramless_vs_param(current_user STRING)\nRETURNS STRING RETURN current_user",
    ),
    (
        6,
        "SELECT paramless_vs_param('should_be_ignored') = current_user() AS function_won",
    ),
    (
        13,
        "CREATE OR REPLACE TEMPORARY FUNCTION lca_vs_param(x INT)\nRETURNS INT RETURN (SELECT y FROM (SELECT 999 AS x, x + 1 AS y))",
    ),
    (14, "SELECT lca_vs_param(42)"),
    (
        17,
        "CREATE OR REPLACE TEMPORARY FUNCTION outer_param_pure(x INT)\nRETURNS INT RETURN (SELECT (SELECT x))",
    ),
    (18, "SELECT outer_param_pure(42)"),
    (19, "DECLARE x = 999"),
    (20, "SELECT identity_fn(42)"),
    (
        21,
        "CREATE OR REPLACE TEMPORARY FUNCTION inner_fn(y INT) RETURNS INT RETURN x",
    ),
    (
        22,
        "CREATE OR REPLACE TEMPORARY FUNCTION outer_fn(x INT) RETURNS INT RETURN inner_fn(x)",
    ),
    (23, "SELECT outer_fn(42)"),
    (27, "DROP VIEW v1"),
    (28, "DROP TEMPORARY FUNCTION identity_fn"),
    (29, "DROP TEMPORARY FUNCTION col_vs_param"),
    (30, "DROP TEMPORARY FUNCTION paramless_vs_param"),
    (34, "DROP TEMPORARY FUNCTION lca_vs_param"),
    (36, "DROP TEMPORARY FUNCTION outer_param_pure"),
];

#[test]
fn sql_udf_name_precedence_golden() {
    let s = Session::new().unwrap();
    replay(&s, "sql-udf-name-precedence.sql.out", PRECEDENCE);
}

#[test]
fn sql_udf_name_precedence_legacy_golden() {
    let s = Session::new().unwrap();
    s.conf()
        .set(
            "spark.sql.legacy.allowUdfParameterToShadowParameterlessFunction",
            "true",
        )
        .unwrap();
    // The variant's own output: the parameter shadows `current_user`, so
    // that call differs; a bare `grouping__id` is the parameter too (the
    // call returns its argument).
    let mut claimed: Vec<(usize, &str)> = PRECEDENCE.to_vec();
    claimed.extend([
        (
            11,
            "CREATE OR REPLACE TEMPORARY FUNCTION paramless_vs_param_grouping(grouping__id INT)\nRETURNS INT RETURN grouping__id",
        ),
        (12, "SELECT paramless_vs_param_grouping(42)"),
        (33, "DROP TEMPORARY FUNCTION paramless_vs_param_grouping"),
    ]);
    claimed.sort_by_key(|(i, _)| *i);
    replay(&s, "sql-udf-name-precedence-legacy.sql.out", &claimed);
}

// ---- behaviour beyond the goldens --------------------------------------

use arrow_array::{Int32Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use std::sync::Arc;

fn session() -> Session {
    let s = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", ArrowType::Int32, false),
        Field::new("name", ArrowType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![3, 1, 2])),
            Arc::new(StringArray::from(vec![Some("c"), None, Some("b")])),
        ],
    )
    .unwrap();
    s.register_batches("people", schema, vec![batch]).unwrap();
    s
}

fn ok(s: &Session, sql: &str) -> Vec<String> {
    run(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}")).1
}

fn fails(s: &Session, sql: &str) -> KrishivError {
    match run(s, sql) {
        Err(e) => e,
        Ok(r) => panic!("{sql} ran: {r:?}"),
    }
}

fn class_and_params(e: &KrishivError) -> (String, BTreeMap<String, String>) {
    (
        e.error_class().name().to_owned(),
        e.message_parameters()
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )
}

#[test]
fn functions_run_over_columns() {
    let s = session();
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION plus(a INT, b INT) RETURNS INT RETURN a + b",
    );
    assert_eq!(
        ok(&s, "SELECT plus(id, 10) FROM people ORDER BY id"),
        ["11", "12", "13"]
    );
    // Calls nest, and a function calls another.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION twice(a INT) RETURNS INT RETURN plus(a, a)",
    );
    assert_eq!(
        ok(&s, "SELECT twice(plus(id, 1)) FROM people WHERE id = 1"),
        ["4"]
    );
    // The result is cast to the declared type.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION d(a INT) RETURNS DOUBLE RETURN a",
    );
    let (schema, rows) = run(&s, "SELECT d(2)").unwrap();
    assert_eq!(schema, "struct<d(2):double>");
    assert_eq!(rows, ["2"]);
    // In WHERE; ORDER BY refuses a SQL function (Spark's sql-udf golden).
    assert_eq!(
        ok(
            &s,
            "SELECT id FROM people WHERE plus(id, 0) > 1 ORDER BY id DESC"
        ),
        ["3", "2"]
    );
    let e = fails(&s, "SELECT id FROM people ORDER BY plus(0, id) DESC");
    assert!(format!("{e:?}").contains("UnsupportedSqlUdfUsage"), "{e:?}");
}

#[test]
fn defaults_and_named_arguments() {
    let s = session();
    let e = fails(
        &s,
        "CREATE TEMPORARY FUNCTION f(a INT, b INT DEFAULT a) RETURNS INT RETURN a + b",
    );
    assert_eq!(
        e.error_class().name(),
        "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION"
    );
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION g(a INT, b INT DEFAULT 7, c STRING DEFAULT 'x') RETURNS STRING RETURN a || '-' || b || c",
    );
    assert_eq!(
        ok(&s, "SELECT g(1), g(1, 2), g(1, 2, 'y')"),
        ["1-7x\t1-2x\t1-2y"]
    );
    assert_eq!(
        ok(&s, "SELECT g(c => 'z', a => 5), g(1, c => 'q')"),
        ["5-7z\t1-7q"]
    );
    let e = fails(&s, "SELECT g(b => 2)");
    assert_eq!(class_and_params(&e).0, "REQUIRED_PARAMETER_NOT_FOUND");
    assert_eq!(class_and_params(&e).1["parameterName"], "`a`");
    let e = fails(&s, "SELECT g(1, a => 2)");
    assert_eq!(
        e.error_class().name(),
        "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED"
    );
    let e = fails(&s, "SELECT g(a => 1, 2)");
    assert_eq!(e.error_class().name(), "UNEXPECTED_POSITIONAL_ARGUMENT");
    let e = fails(&s, "SELECT g(1, 2, 'x', 4)");
    let (class, params) = class_and_params(&e);
    assert_eq!(class, "WRONG_NUM_ARGS.WITHOUT_SUGGESTION");
    assert_eq!(params["expectedNum"], "3");
    assert_eq!(params["actualNum"], "4");
    assert_eq!(params["functionName"], "`g`");
    // Named arguments are for functions that declare parameters.
    let e = fails(&s, "SELECT abs(x => 1)");
    assert_eq!(e.error_class().name(), "NAMED_PARAMETERS_NOT_SUPPORTED");
}

#[test]
fn recursion_is_rejected_when_the_function_is_created() {
    let s = session();
    let e = fails(
        &s,
        "CREATE TEMPORARY FUNCTION loopy(a INT) RETURNS INT RETURN loopy(a)",
    );
    let (class, params) = class_and_params(&e);
    assert_eq!(class, "CYCLIC_FUNCTION_REFERENCE");
    assert_eq!(params["path"], "loopy -> loopy");
    // Nothing was defined.
    let e = fails(&s, "SELECT loopy(1)");
    assert_eq!(e.error_class().name(), "UNRESOLVED_ROUTINE");
    // A replacement that closes a cycle fails and leaves the function as
    // it was.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION a1(x INT) RETURNS INT RETURN x",
    );
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION a2(x INT) RETURNS INT RETURN a1(x) + 1",
    );
    let e = fails(
        &s,
        "CREATE OR REPLACE TEMPORARY FUNCTION a1(x INT) RETURNS INT RETURN a2(x)",
    );
    assert_eq!(class_and_params(&e).1["path"], "a1 -> a2 -> a1");
    assert_eq!(ok(&s, "SELECT a2(1)"), ["2"]);
}

#[test]
fn create_replace_and_drop_lifecycle() {
    let s = session();
    ok(&s, "CREATE TEMPORARY FUNCTION One() RETURNS INT RETURN 1");
    // Names are case-insensitive.
    assert_eq!(ok(&s, "SELECT one(), ONE()"), ["1\t1"]);
    let e = fails(&s, "CREATE TEMPORARY FUNCTION one() RETURNS INT RETURN 2");
    let (class, params) = class_and_params(&e);
    assert_eq!(class, "ROUTINE_ALREADY_EXISTS");
    assert_eq!(params["routineName"], "`one`");
    ok(
        &s,
        "CREATE OR REPLACE TEMPORARY FUNCTION one() RETURNS INT RETURN 2",
    );
    assert_eq!(ok(&s, "SELECT one()"), ["2"]);
    ok(&s, "DROP TEMPORARY FUNCTION ONE");
    assert_eq!(
        fails(&s, "SELECT one()").error_class().name(),
        "UNRESOLVED_ROUTINE"
    );
    let e = fails(&s, "DROP TEMPORARY FUNCTION one");
    let (class, params) = class_and_params(&e);
    assert_eq!(class, "ROUTINE_NOT_FOUND");
    assert_eq!(params["routineName"], "`one`");
    ok(&s, "DROP TEMPORARY FUNCTION IF EXISTS one");
    // A database never qualifies a temporary function.
    for sql in [
        "DROP TEMPORARY FUNCTION IF EXISTS db.one",
        "DROP TEMPORARY FUNCTION db.one",
    ] {
        assert_eq!(
            fails(&s, sql).error_class().name(),
            "INVALID_TEMP_OBJ_QUALIFIER",
            "{sql}"
        );
    }
    // A function calling a dropped one fails when used.
    ok(&s, "CREATE TEMPORARY FUNCTION base1() RETURNS INT RETURN 1");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION top1() RETURNS INT RETURN base1() + 1",
    );
    ok(&s, "DROP TEMPORARY FUNCTION base1");
    assert_eq!(
        fails(&s, "SELECT top1()").error_class().name(),
        "UNRESOLVED_ROUTINE"
    );
}

#[test]
fn functions_belong_to_their_session() {
    let a = session();
    let b = session();
    ok(&a, "CREATE TEMPORARY FUNCTION mine() RETURNS INT RETURN 1");
    assert_eq!(ok(&a, "SELECT mine()"), ["1"]);
    assert_eq!(
        fails(&b, "SELECT mine()").error_class().name(),
        "UNRESOLVED_ROUTINE"
    );
}

#[test]
fn a_function_cannot_take_the_name_of_a_built_in() {
    let s = session();
    let e = fails(
        &s,
        "CREATE TEMPORARY FUNCTION abs(x INT) RETURNS INT RETURN 100",
    );
    assert_eq!(e.error_class().name(), "ROUTINE_ALREADY_EXISTS");
    let e = fails(
        &s,
        "CREATE OR REPLACE TEMPORARY FUNCTION abs(x INT) RETURNS INT RETURN 100",
    );
    assert_eq!(
        e.error_class().name(),
        "USER_DEFINED_FUNCTIONS.CANNOT_REPLACE_NON_SQL_UDF_WITH_SQL_UDF"
    );
    assert_eq!(ok(&s, "SELECT abs(-5)"), ["5"]);
}

#[test]
fn the_return_type_is_inferred_when_omitted() {
    let s = session();
    ok(&s, "CREATE TEMPORARY FUNCTION inc(a INT) RETURN a + 1");
    let (schema, rows) = run(&s, "SELECT inc(1)").unwrap();
    assert_eq!(schema, "struct<inc(1):int>");
    assert_eq!(rows, ["2"]);
    ok(&s, "CREATE TEMPORARY FUNCTION greet() RETURN 'hi'");
    assert_eq!(
        run(&s, "SELECT greet()").unwrap().0,
        "struct<greet():string>"
    );
}

#[test]
fn a_body_that_is_a_query_is_a_scalar_subquery() {
    let s = session();
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION q() RETURNS INT RETURN SELECT 5",
    );
    assert_eq!(ok(&s, "SELECT q()"), ["5"]);
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION cnt() RETURNS BIGINT RETURN (SELECT count(*) FROM people)",
    );
    assert_eq!(ok(&s, "SELECT cnt()"), ["3"]);
    let e = fails(
        &s,
        "CREATE TEMPORARY FUNCTION two() RETURNS INT RETURN (SELECT 1, 2)",
    );
    assert_eq!(
        e.error_class().name(),
        "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN"
    );
}

#[test]
fn bodies_read_temporary_views_as_they_are_when_called() {
    let s = session();
    ok(&s, "CREATE TEMPORARY VIEW five AS SELECT 5 AS x");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION v() RETURNS INT RETURN (SELECT max(x) FROM five)",
    );
    assert_eq!(ok(&s, "SELECT v()"), ["5"]);
    ok(&s, "CREATE OR REPLACE TEMPORARY VIEW five AS SELECT 6 AS x");
    assert_eq!(ok(&s, "SELECT v()"), ["6"]);
    ok(&s, "DROP VIEW five");
    let e = fails(&s, "SELECT v()");
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
    // The error points into the statement that defined the function.
    let fragment = &e.query_contexts()[0].fragment;
    assert_eq!(fragment, "five");
    // A body reading a view that does not exist is refused at creation.
    let e = fails(
        &s,
        "CREATE TEMPORARY FUNCTION w() RETURNS INT RETURN (SELECT max(x) FROM five)",
    );
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
}

#[test]
fn a_changed_function_is_seen_by_a_dataframe_analysed_before() {
    let s = session();
    ok(&s, "CREATE TEMPORARY FUNCTION n() RETURNS INT RETURN 1");
    let df = block_on(s.sql("SELECT n()")).unwrap();
    let first = block_on(df.collect()).unwrap();
    assert_eq!(first[0].column(0).as_primitive::<Int32Type>().value(0), 1);
    ok(
        &s,
        "CREATE OR REPLACE TEMPORARY FUNCTION n() RETURNS INT RETURN 2",
    );
    // The cached analysis is not reused: the function's version changed.
    let again = block_on(df.collect()).unwrap();
    assert_eq!(again[0].column(0).as_primitive::<Int32Type>().value(0), 2);
}

#[test]
fn declarations_are_checked_as_spark_checks_them() {
    let s = session();
    let case = |sql: &str, class: &str, want: &[(&str, &str)]| {
        let e = fails(&s, sql);
        let (got_class, got) = class_and_params(&e);
        assert_eq!(got_class, class, "{sql}");
        for (k, v) in want {
            assert_eq!(got.get(*k).map(String::as_str), Some(*v), "{sql}: {k}");
        }
    };
    // golden: foo1c1, foo1c2
    case(
        "CREATE TEMPORARY FUNCTION foo1c1(duplicate INT, DUPLICATE INT) RETURNS INT RETURN 1",
        "DUPLICATE_ROUTINE_PARAMETER_NAMES",
        &[("routineName", "foo1c1"), ("names", "`duplicate`")],
    );
    // golden: foo1d1 (the cast error shows the default)
    case(
        "CREATE OR REPLACE TEMPORARY FUNCTION foo1d1(a INT DEFAULT array(55, 17)) RETURNS INT RETURN a",
        "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
        &[("srcType", "\"ARRAY<INT>\""), ("targetType", "\"INT\"")],
    );
    // golden: foo1d1 with a subquery
    case(
        "CREATE OR REPLACE TEMPORARY FUNCTION foo1d1(a INT DEFAULT (SELECT max(id) FROM people)) RETURNS INT RETURN a",
        "USER_DEFINED_FUNCTIONS.NOT_A_VALID_DEFAULT_EXPRESSION",
        &[("functionName", "foo1d1"), ("parameterName", "a")],
    );
    // golden: foo1d2
    case(
        "CREATE OR REPLACE TEMPORARY FUNCTION foo1d2(a INT DEFAULT 5, b INT, c INT DEFAULT 8) RETURNS STRING RETURN 'x'",
        "USER_DEFINED_FUNCTIONS.NOT_A_VALID_DEFAULT_PARAMETER_POSITION",
        &[
            ("functionName", "foo1d2"),
            ("parameterName", "a"),
            ("nextParameterName", "b"),
        ],
    );
    // golden: foo1e1, foo1e2
    case(
        "CREATE TEMPORARY FUNCTION foo1e1(x INT NOT NULL, y INT) RETURNS INT RETURN 1",
        "USER_DEFINED_FUNCTIONS.NOT_NULL_ON_FUNCTION_PARAMETERS",
        &[("input", "x INT NOT NULL, y INT")],
    );
    // golden: foo1f1
    case(
        "CREATE TEMPORARY FUNCTION foo1f1(x INT, y INT GENERATED ALWAYS AS (x + 10)) RETURNS INT RETURN y + 1",
        "INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_GENERATED_COLUMNS_AS_PARAMETERS",
        &[],
    );
    // golden: foo31, foo9i
    case(
        "CREATE TEMPORARY FUNCTION foo9i(a VARCHAR(10)) RETURNS VARCHAR(12) RETURN a",
        "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING",
        &[],
    );
    // golden: foo3_2b5: an aggregate in the body; an unknown name.
    case(
        "CREATE TEMPORARY FUNCTION foo3_2b5(x INT) RETURNS BOOLEAN RETURN SUM(1) + IF(x IN (SELECT 1), 1, 0)",
        "USER_DEFINED_FUNCTIONS.CANNOT_CONTAIN_COMPLEX_FUNCTIONS",
        &[("queryText", "SUM(1) + IF(x IN (SELECT 1), 1, 0)")],
    );
    case(
        "CREATE TEMPORARY FUNCTION foo3_2b5(x INT) RETURNS BOOLEAN RETURN y IN (SELECT 1)",
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        &[("objectName", "`y`"), ("proposal", "`x`")],
    );
    // golden: foo42
    case(
        "CREATE TEMPORARY FUNCTION foo42() RETURNS TABLE(a INT) RETURN 1",
        "USER_DEFINED_FUNCTIONS.SQL_TABLE_UDF_BODY_MUST_BE_A_QUERY",
        &[("name", "foo42")],
    );
    // A body that cannot be cast to the return type.
    case(
        "CREATE TEMPORARY FUNCTION bad() RETURNS INT RETURN DATE '2020-01-01'",
        "DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION",
        &[],
    );
}

#[test]
fn what_is_not_supported_is_named() {
    let s = session();
    for (sql, feature) in [
        (
            "CREATE TEMPORARY FUNCTION p() RETURNS INT LANGUAGE python RETURN 1",
            "LANGUAGE python functions",
        ),
        (
            "EXPLAIN CREATE TEMPORARY FUNCTION p() RETURN 1",
            "EXPLAIN of this statement in sessions",
        ),
    ] {
        let (class, params) = class_and_params(&fails(&s, sql));
        assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE", "{sql}");
        assert_eq!(params["feature"], feature, "{sql}");
    }
    assert!(ok(&s, "SELECT 1").len() == 1);
}

#[test]
fn parse_errors_come_before_anything_runs() {
    let s = session();
    let e = fails(
        &s,
        "CREATE TEMPORARY FUNCTION f() RETURNS TABLE() RETURN SELECT 1",
    );
    assert_eq!(e.error_class().name(), "PARSE_SYNTAX_ERROR");
    let e = fails(&s, "CREATE TEMPORARY FUNCTION IF NOT EXISTS f() RETURN 1");
    assert_eq!(
        e.error_class().name(),
        "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS"
    );
}

#[test]
fn an_argument_is_read_as_often_as_the_body_reads_it() {
    let s = session();
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION dbl(x DOUBLE) RETURNS DOUBLE RETURN x + x",
    );
    assert_eq!(
        ok(&s, "SELECT dbl(2.0), dbl(id) FROM people WHERE id = 1"),
        ["4\t2"]
    );
}

#[test]
fn a_table_functions_declaration_is_checked_before_it_is_refused() {
    let s = session();
    let case = |sql: &str, class: &str, key: &str, want: &str| {
        let (got, params) = class_and_params(&fails(&s, sql));
        assert_eq!(got, class, "{sql}");
        assert_eq!(params[key], want, "{sql}");
    };
    // golden: foo2b1, foo2b2
    case(
        "CREATE TEMPORARY FUNCTION foo2b1() RETURNS TABLE(DuPLiCatE INT, duplicate INT) RETURN SELECT 1, 2",
        "DUPLICATE_ROUTINE_RETURNS_COLUMNS",
        "columns",
        "`duplicate`",
    );
    // golden: foo1e2, foo1e3
    case(
        "CREATE TEMPORARY FUNCTION foo1e2(x INT, y INT NOT NULL) RETURNS TABLE (x INT) RETURN SELECT 1",
        "USER_DEFINED_FUNCTIONS.NOT_NULL_ON_FUNCTION_PARAMETERS",
        "input",
        "x INT, y INT NOT NULL",
    );
    case(
        "CREATE TEMPORARY FUNCTION foo1e3(x INT, y INT) RETURNS TABLE (x INT NOT NULL) RETURN SELECT 1",
        "USER_DEFINED_FUNCTIONS.NOT_NULL_ON_FUNCTION_PARAMETERS",
        "input",
        "x INT NOT NULL",
    );
}

#[test]
fn parameter_names_compare_as_the_session_does() {
    let s = session();
    s.conf().set("spark.sql.caseSensitive", "true").unwrap();
    // Case sensitive: `a` and `A` are two parameters.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION cs(a INT, A INT) RETURNS INT RETURN a + A",
    );
    assert_eq!(ok(&s, "SELECT cs(1, 2)"), ["3"]);
    s.conf().set("spark.sql.caseSensitive", "false").unwrap();
    let e = fails(
        &s,
        "CREATE TEMPORARY FUNCTION ci(a INT, A INT) RETURNS INT RETURN 1",
    );
    assert_eq!(e.error_class().name(), "DUPLICATE_ROUTINE_PARAMETER_NAMES");
}

/// Both uses of a parameter, written bare and qualified by the function's
/// name, are the argument.
#[test]
fn a_qualified_parameter_is_the_argument() {
    let s = session();
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION q(x INT) RETURNS INT RETURN q.x + x",
    );
    assert_eq!(ok(&s, "SELECT q(21)"), ["42"]);
}

/// A lambda variable of the calling query is not visible in the body, even
/// when it is named like the function's parameter.
#[test]
fn the_body_does_not_see_the_callers_lambda_variables() {
    let s = session();
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION times10(a INT) RETURNS INT RETURN a * 10",
    );
    assert_eq!(
        ok(
            &s,
            "SELECT aggregate(transform(array(1, 2, 3), a -> times10(a + 1)), 0, (acc, v) -> acc + v)"
        ),
        ["90"]
    );
}

#[test]
fn a_stored_function_lives_in_the_catalog_of_the_session() {
    let s = session();
    ok(
        &s,
        "CREATE FUNCTION stored_add(a INT, b INT) RETURNS INT RETURN a + b",
    );
    // Bare, namespace-qualified and fully qualified calls reach it, in any
    // letter case.
    assert_eq!(ok(&s, "SELECT stored_add(1, 2)"), ["3"]);
    assert_eq!(ok(&s, "SELECT default.STORED_ADD(1, 2)"), ["3"]);
    assert_eq!(
        ok(&s, "SELECT spark_catalog.default.stored_add(1, 2)"),
        ["3"]
    );
    // Spark names the column after the catalog's identifier.
    let (schema, _) = run(&s, "SELECT stored_add(1, 2)").unwrap();
    assert_eq!(schema, "struct<spark_catalog.default.stored_add(1, 2):int>");
    // Another session has not got it.
    let other = Session::new().unwrap();
    let (class, _) = class_and_params(&fails(&other, "SELECT stored_add(1, 2)"));
    assert_eq!(class, "UNRESOLVED_ROUTINE");
    // It follows `USE`: bare names resolve in the current namespace only.
    ok(&s, "CREATE SCHEMA other_ns");
    ok(&s, "USE other_ns");
    let (class, _) = class_and_params(&fails(&s, "SELECT stored_add(1, 2)"));
    assert_eq!(class, "UNRESOLVED_ROUTINE");
    assert_eq!(ok(&s, "SELECT default.stored_add(1, 2)"), ["3"]);
    ok(
        &s,
        "CREATE FUNCTION stored_add(a INT) RETURNS INT RETURN a * 10",
    );
    assert_eq!(ok(&s, "SELECT stored_add(4)"), ["40"]);
    assert_eq!(ok(&s, "SELECT default.stored_add(4, 5)"), ["9"]);
}

#[test]
fn a_stored_function_is_created_replaced_and_dropped_as_spark_does() {
    let s = session();
    ok(&s, "CREATE FUNCTION f1() RETURNS INT RETURN 1");
    let (class, params) = class_and_params(&fails(&s, "CREATE FUNCTION f1() RETURNS INT RETURN 2"));
    assert_eq!(class, "ROUTINE_ALREADY_EXISTS");
    assert_eq!(params["routineName"], "`spark_catalog`.`default`.`f1`");
    ok(&s, "CREATE OR REPLACE FUNCTION f1() RETURNS INT RETURN 2");
    assert_eq!(ok(&s, "SELECT f1()"), ["2"]);
    // A stored and a temporary function of one name coexist; the temporary
    // one is found first, and the stored one by its qualified name.
    ok(&s, "CREATE TEMPORARY FUNCTION f1() RETURNS INT RETURN 3");
    assert_eq!(ok(&s, "SELECT f1()"), ["3"]);
    assert_eq!(ok(&s, "SELECT default.f1()"), ["2"]);
    ok(&s, "DROP TEMPORARY FUNCTION f1");
    assert_eq!(ok(&s, "SELECT f1()"), ["2"]);
    ok(&s, "DROP FUNCTION f1");
    let (class, _) = class_and_params(&fails(&s, "SELECT f1()"));
    assert_eq!(class, "UNRESOLVED_ROUTINE");
    let (class, _) = class_and_params(&fails(&s, "DROP FUNCTION f1"));
    assert_eq!(class, "ROUTINE_NOT_FOUND");
    ok(&s, "DROP FUNCTION IF EXISTS f1");
    // A namespace the catalog lacks.
    let (class, _) = class_and_params(&fails(&s, "CREATE FUNCTION nope.f() RETURNS INT RETURN 1"));
    assert_eq!(class, "SCHEMA_NOT_FOUND");
    let (class, _) = class_and_params(&fails(&s, "DROP FUNCTION nope.f"));
    assert_eq!(class, "SCHEMA_NOT_FOUND");
}

#[test]
fn a_namespace_with_functions_is_not_empty() {
    let s = session();
    ok(&s, "CREATE SCHEMA ns1");
    ok(&s, "CREATE FUNCTION ns1.f() RETURNS INT RETURN 1");
    assert_eq!(ok(&s, "SELECT ns1.f()"), ["1"]);
    let (class, _) = class_and_params(&fails(&s, "DROP SCHEMA ns1 RESTRICT"));
    assert_eq!(class, "SCHEMA_NOT_EMPTY");
    ok(&s, "DROP SCHEMA ns1 CASCADE");
    let (class, _) = class_and_params(&fails(&s, "SELECT ns1.f()"));
    assert_eq!(class, "UNRESOLVED_ROUTINE");
}

#[test]
fn stored_functions_call_each_other_but_not_themselves() {
    let s = session();
    ok(
        &s,
        "CREATE FUNCTION inner_f(x INT) RETURNS INT RETURN x + 1",
    );
    ok(
        &s,
        "CREATE FUNCTION outer_f(x INT) RETURNS INT RETURN inner_f(x) * 2",
    );
    assert_eq!(ok(&s, "SELECT outer_f(4)"), ["10"]);
    // The caller reads the callee as it is when called.
    ok(
        &s,
        "CREATE OR REPLACE FUNCTION inner_f(x INT) RETURNS INT RETURN x + 100",
    );
    assert_eq!(ok(&s, "SELECT outer_f(4)"), ["208"]);
    let (class, _) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION rec(x INT) RETURNS INT RETURN rec(x)",
    ));
    assert_eq!(class, "CYCLIC_FUNCTION_REFERENCE");
    // Arity errors name the stored function by the catalog's identifier.
    let (class, params) = class_and_params(&fails(&s, "SELECT inner_f()"));
    assert_eq!(class, "WRONG_NUM_ARGS.WITHOUT_SUGGESTION");
    assert_eq!(
        params["functionName"],
        "`spark_catalog`.`default`.`inner_f`"
    );
}

#[test]
fn a_stored_function_cannot_read_a_temporary_view() {
    let s = session();
    ok(&s, "CREATE TEMPORARY VIEW tv AS SELECT 1 AS x");
    let (class, params) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION reads_tv() RETURNS INT RETURN (SELECT max(x) FROM tv)",
    ));
    assert_eq!(class, "INVALID_TEMP_OBJ_REFERENCE");
    // Spark's parameters (sql-udf.sql.out, foo3_5d).
    assert_eq!(params["obj"], "FUNCTION");
    assert_eq!(params["objName"], "`default`.`reads_tv`");
    assert_eq!(params["tempObj"], "VIEW");
    assert_eq!(params["tempObjName"], "`tv`");
    // Nor a temporary function.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION tmp_f(x INT) RETURNS INT RETURN x",
    );
    let (class, params) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION calls_tmp(x INT) RETURNS INT RETURN tmp_f(x)",
    ));
    assert_eq!(class, "INVALID_TEMP_OBJ_REFERENCE");
    assert_eq!(params["tempObj"], "FUNCTION");
    assert_eq!(params["tempObjName"], "`tmp_f`");
    // A temporary function may read it.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION reads_tv() RETURNS INT RETURN (SELECT max(x) FROM tv)",
    );
    assert_eq!(ok(&s, "SELECT reads_tv()"), ["1"]);
}

#[test]
fn a_temporary_function_in_a_subquery_filter_is_found() {
    let s = session();
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION tmp_g(x INT) RETURNS INT RETURN x",
    );
    let (class, params) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION g() RETURNS INT RETURN (SELECT max(c) FROM (SELECT 1 AS c) WHERE c > tmp_g(0))",
    ));
    assert_eq!(class, "INVALID_TEMP_OBJ_REFERENCE");
    assert_eq!(params["tempObj"], "FUNCTION");
    assert_eq!(params["tempObjName"], "`tmp_g`");
}

#[test]
fn a_table_function_returns_its_declared_columns() {
    let s = session();
    ok(
        &s,
        "CREATE FUNCTION tf(a INT) RETURNS TABLE (c1 BIGINT, c2 STRING) RETURN SELECT a + 1, 'x'",
    );
    // Columns are renamed and cast to the declared ones.
    let (schema, rows) = run(&s, "SELECT * FROM tf(1)").unwrap();
    assert_eq!(schema, "struct<c1:bigint,c2:string>");
    assert_eq!(rows, ["2\tx"]);
    assert_eq!(ok(&s, "SELECT * FROM default.tf(5)"), ["6\tx"]);
    assert_eq!(
        ok(&s, "SELECT * FROM spark_catalog.default.tf(7)"),
        ["8\tx"]
    );
    assert_eq!(
        ok(&s, "SELECT t.c1 FROM tf(2) AS t WHERE t.c2 = 'x'"),
        ["3"]
    );
    // A table function reads the table of the session by its own name and
    // joins like any relation.
    assert_eq!(
        ok(
            &s,
            "SELECT p.id, t.c1 FROM people p JOIN tf(0) t ON p.id = t.c1"
        ),
        ["1\t1"]
    );
    // Defaults and the arity check are the scalar ones.
    ok(
        &s,
        "CREATE FUNCTION tf_d(a INT, b INT DEFAULT 10) RETURNS TABLE (s INT) RETURN SELECT a + b",
    );
    assert_eq!(ok(&s, "SELECT * FROM tf_d(1)"), ["11"]);
    assert_eq!(ok(&s, "SELECT * FROM tf_d(1, 2)"), ["3"]);
    let (class, _) = class_and_params(&fails(&s, "SELECT * FROM tf_d()"));
    assert_eq!(class, "WRONG_NUM_ARGS.WITHOUT_SUGGESTION");
    // Without a column list the columns are the query's own.
    ok(
        &s,
        "CREATE FUNCTION tf_i() RETURNS TABLE RETURN SELECT 1 AS id, 'hello' AS name",
    );
    let (schema, rows) = run(&s, "SELECT * FROM tf_i()").unwrap();
    assert_eq!(schema, "struct<id:int,name:string>");
    assert_eq!(rows, ["1\thello"]);
    // A temporary table function.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION tt() RETURNS TABLE (c BIGINT) RETURN SELECT 7",
    );
    assert_eq!(ok(&s, "SELECT c + 1 FROM tt()"), ["8"]);
    ok(&s, "DROP TEMPORARY FUNCTION tt");
    let (class, _) = class_and_params(&fails(&s, "SELECT * FROM tt()"));
    assert_eq!(class, "UNRESOLVABLE_TABLE_VALUED_FUNCTION");
}

#[test]
fn a_table_function_is_checked_when_it_is_created() {
    let s = session();
    // Spark's parameters (sql-udf.sql.out, foo32 and foo33).
    let (class, params) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION foo32() RETURNS TABLE(a INT) RETURN SELECT 1, 2",
    ));
    assert_eq!(class, "USER_DEFINED_FUNCTIONS.RETURN_COLUMN_COUNT_MISMATCH");
    assert_eq!(params["name"], "spark_catalog.default.foo32");
    assert_eq!(params["outputSize"], "2");
    assert_eq!(params["returnParamSize"], "1");
    let (_, params) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION foo33() RETURNS TABLE(a INT, b INT) RETURN SELECT 1",
    ));
    assert_eq!(params["outputSize"], "1");
    assert_eq!(params["returnParamSize"], "2");
    // A body that is not a query.
    let (class, _) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION foo42() RETURNS TABLE(a INT) RETURN 1",
    ));
    assert_eq!(
        class,
        "USER_DEFINED_FUNCTIONS.SQL_TABLE_UDF_BODY_MUST_BE_A_QUERY"
    );
    // Recursion, directly and through another function.
    let (class, _) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION rec(x INT) RETURNS TABLE (a INT) RETURN SELECT * FROM rec(x)",
    ));
    assert_eq!(class, "CYCLIC_FUNCTION_REFERENCE");
    // A table function is not a scalar one, nor the other way round.
    ok(
        &s,
        "CREATE FUNCTION tf2() RETURNS TABLE (a INT) RETURN SELECT 1",
    );
    ok(&s, "CREATE FUNCTION sf2() RETURNS INT RETURN 1");
    // Spark's classes and parameters (sql-udf.sql.out, foo3_14a and foo3_14b).
    let (class, params) = class_and_params(&fails(&s, "SELECT tf2()"));
    assert_eq!(class, "NOT_A_SCALAR_FUNCTION");
    assert_eq!(params["functionName"], "`spark_catalog`.`default`.`tf2`");
    let (class, params) = class_and_params(&fails(&s, "SELECT * FROM sf2()"));
    assert_eq!(class, "NOT_A_TABLE_FUNCTION");
    assert_eq!(params["functionName"], "`spark_catalog`.`default`.`sf2`");
    // A table function over another.
    ok(
        &s,
        "CREATE FUNCTION tf3(x INT) RETURNS TABLE (a INT) RETURN SELECT a + x FROM tf2()",
    );
    assert_eq!(ok(&s, "SELECT * FROM tf3(10)"), ["11"]);
}

#[test]
fn a_table_function_takes_deterministic_arguments_and_no_temporary_ones() {
    let s = session();
    ok(
        &s,
        "CREATE FUNCTION tf_r(x DOUBLE) RETURNS TABLE (a DOUBLE, b DOUBLE) RETURN SELECT x, x",
    );
    let e = fails(&s, "SELECT * FROM tf_r(rand())");
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    // A stored function cannot call a temporary table function.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION tmp_t() RETURNS TABLE (a INT) RETURN SELECT 1",
    );
    let (class, params) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION calls_tmp_t() RETURNS TABLE (a INT) RETURN SELECT * FROM tmp_t()",
    ));
    assert_eq!(class, "INVALID_TEMP_OBJ_REFERENCE");
    assert_eq!(params["tempObj"], "FUNCTION");
    assert_eq!(params["tempObjName"], "`tmp_t`");
    // A stored function's body reads a written `session` as a database (Spark 4.2.0 run).
    let (class, _) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION calls_tmp_q() RETURNS TABLE (a INT) RETURN SELECT * FROM session.tmp_t()",
    ));
    assert_eq!(class, "SCHEMA_NOT_FOUND");
    // A quoted name with a dot is one name.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION `d.t`() RETURNS TABLE (a INT) RETURN SELECT 5",
    );
    assert_eq!(ok(&s, "SELECT * FROM `d.t`()"), ["5"]);
}

#[test]
fn contains_sql_functions_may_not_read_data() {
    let s = session();
    ok(&s, "CREATE TABLE pt USING PARQUET AS SELECT 1 AS id");
    // Bodies that read no relation (sql-udf.sql.out, foo3_12a..j).
    for sql in [
        "CREATE FUNCTION f_a(x INT) RETURNS INT CONTAINS SQL RETURN (SELECT COUNT(*) FROM range(0, 3))",
        "CREATE FUNCTION f_b(x INT) RETURNS INT CONTAINS SQL RETURN (SELECT COUNT(*) FROM VALUES (0, 1))",
        "CREATE FUNCTION f_c(x INT) RETURNS TABLE (a INT, b INT) CONTAINS SQL RETURN SELECT x, x + 1",
        "CREATE FUNCTION f_d(x INT) RETURNS TABLE (a INT) CONTAINS SQL RETURN WITH c AS (SELECT x AS a) SELECT a FROM c",
        "CREATE FUNCTION f_reads(x INT) RETURNS INT READS SQL DATA RETURN x",
        "CREATE FUNCTION f_reads_t(x INT) RETURNS TABLE (a INT, b INT) READS SQL DATA RETURN SELECT x, x + 1",
        "CREATE FUNCTION f_infer(x INT) RETURNS INT RETURN (SELECT max(id) FROM pt)",
    ] {
        ok(&s, sql);
    }
    // Bodies that do, directly or through a function that reads data.
    for sql in [
        "CREATE FUNCTION g1(x INT) RETURNS INT CONTAINS SQL RETURN (SELECT SUM(id) FROM pt)",
        "CREATE FUNCTION g2(x INT) RETURNS INT CONTAINS SQL RETURN 1 + (SELECT SUM(id) FROM pt)",
        "CREATE FUNCTION g3(x INT) RETURNS INT CONTAINS SQL RETURN f_reads(x) + 1",
        "CREATE FUNCTION g4(x INT) RETURNS INT CONTAINS SQL RETURN f_infer(x)",
        "CREATE FUNCTION g5(x INT) RETURNS TABLE (a INT) CONTAINS SQL RETURN SELECT * FROM f_reads_t(x)",
        "CREATE FUNCTION g6(x INT) RETURNS TABLE (a INT) CONTAINS SQL RETURN SELECT id FROM pt",
        "CREATE FUNCTION g8(x INT) RETURNS INT CONTAINS SQL RETURN (SELECT max(a) FROM (WITH pt AS (SELECT 1 AS a) SELECT a FROM pt)) + (SELECT max(id) FROM pt)",
        "CREATE TEMPORARY FUNCTION g7(x INT) RETURNS INT CONTAINS SQL RETURN f_reads(x)",
    ] {
        let (class, params) = class_and_params(&fails(&s, sql));
        assert_eq!(class, "INVALID_SQL_FUNCTION_DATA_ACCESS", "{sql}");
        assert!(params.is_empty(), "{sql}");
    }
    // Nothing was created by the refused statements.
    assert_eq!(
        class_and_params(&fails(&s, "SELECT g1(1)")).0,
        "UNRESOLVED_ROUTINE"
    );
}

#[test]
fn function_bodies_read_permanent_views() {
    let s = session();
    ok(
        &s,
        "CREATE VIEW v2(c1, c2) AS VALUES (0, 2), (0, 3), (1, 5)",
    );
    // sql-udf.sql.out, foo3_1d..f: a scalar subquery over a view, correlated
    // with a parameter; the view is read where the function is called.
    ok(
        &s,
        "CREATE FUNCTION sum_c2(x INT) RETURNS INT RETURN (SELECT SUM(c2) FROM v2 WHERE c1 = x)",
    );
    ok(
        &s,
        "CREATE FUNCTION sum_c2_0() RETURNS INT RETURN sum_c2(0)",
    );
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION tmp_sum() RETURNS INT RETURN SELECT SUM(c2) FROM v2",
    );
    ok(
        &s,
        "CREATE FUNCTION rows_of(x INT) RETURNS TABLE (a INT) RETURN SELECT c2 FROM v2 WHERE c1 = x",
    );
    assert_eq!(ok(&s, "SELECT sum_c2(0), sum_c2(1)"), ["5\t5"]);
    assert_eq!(ok(&s, "SELECT sum_c2_0()"), ["5"]);
    assert_eq!(ok(&s, "SELECT tmp_sum()"), ["10"]);
    assert_eq!(ok(&s, "SELECT * FROM rows_of(0) ORDER BY a"), ["2", "3"]);
    // A stored function reads its own namespace, not the caller's.
    ok(&s, "CREATE DATABASE other");
    ok(&s, "CREATE VIEW other.v2(c1, c2) AS VALUES (0, 100)");
    ok(&s, "USE other");
    assert_eq!(ok(&s, "SELECT default.sum_c2(0)"), ["5"]);
    // A view that is not there is not found when the function is called.
    ok(&s, "USE default");
    ok(&s, "DROP VIEW v2");
    let (class, _) = class_and_params(&fails(&s, "SELECT sum_c2(0)"));
    assert_eq!(class, "TABLE_OR_VIEW_NOT_FOUND");
}

#[test]
fn a_struct_parameter_has_fields() {
    let s = session();
    // sql-udf.sql.out, foo3_1x.
    ok(
        &s,
        "CREATE FUNCTION sum_fields(x STRUCT<a: INT, b: INT>) RETURNS INT RETURN x.a + x.b",
    );
    assert_eq!(
        ok(&s, "SELECT sum_fields(named_struct('a', 1, 'b', 2))"),
        ["3"]
    );
    ok(
        &s,
        "CREATE FUNCTION deep(x STRUCT<a: STRUCT<c: INT>>) RETURNS INT RETURN deep.x.a.c",
    );
    assert_eq!(
        ok(&s, "SELECT deep(named_struct('a', named_struct('c', 7)))"),
        ["7"]
    );
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION in_subquery(x STRUCT<a: INT>) RETURNS INT RETURN (SELECT x.a + max(id) FROM people)",
    );
    assert_eq!(ok(&s, "SELECT in_subquery(named_struct('a', 10))"), ["13"]);
    let (class, _) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION bad_field(x STRUCT<a: INT>) RETURNS INT RETURN x.nope",
    ));
    assert_eq!(class, "FIELD_NOT_FOUND");
    let (class, _) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION bad_base(x INT) RETURNS INT RETURN x.a",
    ));
    assert_eq!(class, "INVALID_EXTRACT_BASE_FIELD_TYPE");
    let (_, params) = class_and_params(&fails(
        &s,
        "CREATE FUNCTION bad_deep(x STRUCT<a: INT>) RETURNS INT RETURN x.a.b",
    ));
    assert_eq!(params["base"], "\"a\"");
}

#[test]
fn a_stored_body_resolves_its_bare_names_in_its_own_namespace() {
    let s = session();
    ok(&s, "CREATE FUNCTION inner_f() RETURNS INT RETURN 1");
    ok(
        &s,
        "CREATE FUNCTION outer_f() RETURNS INT RETURN inner_f() + 10",
    );
    // A temporary function of the caller's does not shadow the stored one
    // the body names.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION inner_f() RETURNS INT RETURN 100",
    );
    assert_eq!(ok(&s, "SELECT inner_f()"), ["100"]);
    assert_eq!(ok(&s, "SELECT outer_f()"), ["11"]);
    // Built-ins in the body stay built-ins.
    ok(
        &s,
        "CREATE FUNCTION abs_f(x INT) RETURNS INT RETURN abs(x) + 1",
    );
    assert_eq!(ok(&s, "SELECT abs_f(-4)"), ["5"]);
}

#[test]
fn a_table_function_takes_named_arguments() {
    let s = session();
    ok(
        &s,
        "CREATE FUNCTION two(x INT, y INT DEFAULT 5) RETURNS TABLE (a INT, b INT) RETURN SELECT x, y",
    );
    assert_eq!(ok(&s, "SELECT * FROM two(x => 1)"), ["1\t5"]);
    assert_eq!(ok(&s, "SELECT * FROM two(y => 2, x => 1)"), ["1\t2"]);
    assert_eq!(ok(&s, "SELECT * FROM two(1, y => 3)"), ["1\t3"]);
    // A built-in table function takes none.
    fails(&s, "SELECT * FROM range(end => 3)");
}

/// Spark's sql-udf-name-precedence golden: a parameter named `grouping__id`
/// loses to the grouping id, which is unsupported outside an aggregate, so the
/// function is never created.
#[test]
fn a_parameter_named_grouping_id_is_refused() {
    let s = session();
    let e = fails(
        &s,
        "CREATE OR REPLACE TEMPORARY FUNCTION g(grouping__id INT) RETURNS INT RETURN grouping__id",
    );
    assert!(
        format!("{e:?}").contains("UnsupportedGroupingExpression"),
        "{e:?}"
    );
    let e = fails(&s, "SELECT g(42)");
    assert!(format!("{e:?}").contains("UnresolvedRoutine"), "{e:?}");
    let e = fails(&s, "DROP TEMPORARY FUNCTION g");
    assert!(format!("{e:?}").contains("RoutineNotFound"), "{e:?}");
}

/// Spark's sql-udf golden (foo3_2e1): a lambda variable in a function body
/// takes a field, and a parameter hidden below the subquery depth it is
/// visible at is reported without proposals.
#[test]
fn a_lambda_variable_takes_a_field_in_a_function_body() {
    let s = session();
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION first_start(occ ARRAY<STRUCT<t: INT, id: STRING>>) \
         RETURNS INT RETURN aggregate(transform(occ, x -> x.t + 1), 0, (a, b) -> a + b)",
    );
    assert_eq!(
        ok(
            &s,
            "SELECT first_start(array(named_struct('t', 1, 'id', 'a'), named_struct('t', 2, 'id', 'b')))"
        ),
        ["5"]
    );
    let e = fails(
        &s,
        "CREATE TEMPORARY FUNCTION deep(a INT) RETURNS INT RETURN 1 + (SELECT (SELECT a))",
    );
    assert!(format!("{e:?}").contains("WithoutSuggestion"), "{e:?}");
}

/// T184: a SQL function body evaluates in the ANSI mode it was created under, whatever the
/// caller's mode is (the arguments keep the caller's).
#[test]
fn a_body_evaluates_in_the_ansi_mode_it_was_created_under() {
    let s = session();
    ok(&s, "SET spark.sql.ansi.enabled=true");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION on_div(x INT) RETURNS DOUBLE RETURN 1 / x",
    );
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION on_arg(x INT) RETURNS INT RETURN x + 1",
    );
    ok(&s, "SET spark.sql.ansi.enabled=false");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION off_div(x INT) RETURNS DOUBLE RETURN 1 / x",
    );
    // Created under ANSI, called without it: the body still raises.
    let e = fails(&s, "SELECT on_div(0)");
    assert_eq!(class_and_params(&e).0, "DIVIDE_BY_ZERO");
    // Created without ANSI, called under it: the body yields NULL.
    ok(&s, "SET spark.sql.ansi.enabled=true");
    assert_eq!(ok(&s, "SELECT off_div(0)"), vec!["NULL".to_owned()]);
    // An argument keeps the caller's mode: `1 / 0` raises under ANSI even in a lenient body.
    let e = fails(&s, "SELECT off_div(1 / 0)");
    assert_eq!(class_and_params(&e).0, "DIVIDE_BY_ZERO");
    // And the other way round: a lenient caller's `1 / 0` argument is NULL in a strict body.
    ok(&s, "SET spark.sql.ansi.enabled=false");
    assert_eq!(ok(&s, "SELECT on_arg(1 / 0)"), vec!["NULL".to_owned()]);
    // Over columns, in a filter: the body's mode decides whether the row raises.
    let e = fails(&s, "SELECT id FROM people WHERE on_div(id - 1) > 0");
    assert_eq!(class_and_params(&e).0, "DIVIDE_BY_ZERO");
    // A table function body follows the same rule, in its projection and its filter.
    ok(&s, "SET spark.sql.ansi.enabled=true");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION on_tab(x INT) RETURNS TABLE (a DOUBLE) RETURN SELECT 1 / x",
    );
    ok(&s, "SET spark.sql.ansi.enabled=false");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION off_tab(x INT) RETURNS TABLE (a DOUBLE) RETURN SELECT 1 / x",
    );
    let e = fails(&s, "SELECT * FROM on_tab(0)");
    assert_eq!(class_and_params(&e).0, "DIVIDE_BY_ZERO");
    ok(&s, "SET spark.sql.ansi.enabled=true");
    assert_eq!(ok(&s, "SELECT * FROM off_tab(0)"), vec!["NULL".to_owned()]);
}

/// T184 review B1-B3: a pinned body is not mixed with the query's mode by common
/// subexpression elimination, grouping by a flipped call works, and an expression computed over
/// an aggregate argument keeps the caller's mode.
#[test]
fn pinned_bodies_survive_the_optimizer_and_grouping() {
    let s = session();
    ok(&s, "SET spark.sql.ansi.enabled=true");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION on_add(x INT) RETURNS INT RETURN x + 1",
    );
    ok(&s, "SET spark.sql.ansi.enabled=false");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION off_add(x INT) RETURNS INT RETURN x + 1",
    );
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION off_div2(x INT) RETURNS DOUBLE RETURN 1 / x",
    );
    // A plain INT column holding the maximum: the body's `x + 1` and the caller's `z + 1` are
    // the same expression, which common subexpression elimination would share.
    let schema = Arc::new(Schema::new(vec![Field::new("z", ArrowType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![i32::MAX]))],
    )
    .unwrap();
    s.register_batches("big", schema, vec![batch]).unwrap();
    // B1, lenient caller: the strict body raises although the caller's own `z + 1` wraps.
    let e = fails(&s, "SELECT on_add(z), z + 1 FROM big");
    assert_eq!(class_and_params(&e).0, "ARITHMETIC_OVERFLOW");
    // B1, strict caller: two equal calls of a lenient body wrap, they do not raise.
    ok(&s, "SET spark.sql.ansi.enabled=true");
    let rows = ok(&s, "SELECT z, off_add(z), off_add(z) FROM big");
    assert_eq!(rows.len(), 1, "{rows:?}");
    // B2: grouping by a call whose body runs in the other mode.
    let rows = ok(&s, "SELECT off_div2(id) FROM people GROUP BY off_div2(id)");
    assert_eq!(rows.len(), 3, "{rows:?}");
    // B3: an expression over an aggregate in the argument keeps the caller's (strict) mode.
    let e = fails(
        &s,
        "SELECT off_add(cast(max(0 * id + 2147483647) AS INT) + 1) FROM people",
    );
    assert_eq!(class_and_params(&e).0, "ARITHMETIC_OVERFLOW");
}

/// A session UDF `udf_r8(x)` returning `x` (a Rust UDF, a temporary function to Spark).
#[derive(Debug)]
struct Same;

impl krishiv_session::ScalarUdf for Same {
    fn name(&self) -> &str {
        "udf_r8"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &krishiv_session::Signature {
        static SIG: std::sync::OnceLock<krishiv_session::Signature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| {
            krishiv_session::Signature::Exact(vec![krishiv_session::UdfInputType::Exact(
                DataType::Integer,
            )])
        })
    }

    fn return_field(
        &self,
        _: &[krishiv_session::ArgField],
    ) -> Result<krishiv_session::ReturnField, krishiv_session::UdfError> {
        Ok(krishiv_session::ReturnField {
            data_type: DataType::Integer,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[krishiv_session::UdfArg<'_>],
        _: usize,
        _: &krishiv_session::InvokeContext,
    ) -> Result<ArrayRef, krishiv_session::UdfError> {
        Ok(args[0].array())
    }
}

/// Review r7 concern 3 (r8 item 2): `CREATE [OR REPLACE] FUNCTION` of a stored function whose
/// body references an object of the session is refused, and nothing is stored or replaced. Spark
/// v4.2.0 `CreateSQLFunctionCommand.scala` lines 256-258 and 371-394
/// (`verifyTemporaryObjectsNotExists`: temporary views, then temporary functions, then temporary
/// variables) raises `INVALID_TEMP_OBJ_REFERENCE` with the parameters of
/// `UserDefinedFunctionErrors.invalidTemp{View,Func,Var}Reference` (lines 67-99): `obj`
/// `FUNCTION`, `tempObj` `VIEW` / `FUNCTION` / `VARIABLE`; a registered UDF is a temporary
/// function there. `objName` as `sql-udf.sql.out` prints it (`foo3_5d`).
#[test]
fn a_stored_function_body_may_reference_no_object_of_the_session() {
    let s = session();
    ok(&s, "CREATE TEMPORARY VIEW tv_r8 AS SELECT 1 AS x");
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION tf_r8(x INT) RETURNS INT RETURN x",
    );
    ok(&s, "DECLARE VARIABLE var_r8 INT DEFAULT 7");
    s.register_udf(Same).unwrap();
    // `OR REPLACE` over an existing function leaves it as it was.
    ok(&s, "CREATE FUNCTION r8_old() RETURNS INT RETURN 1");
    let cases = [
        ("RETURN (SELECT max(x) FROM tv_r8)", "VIEW", "`tv_r8`"),
        ("RETURN tf_r8(1)", "FUNCTION", "`tf_r8`"),
        ("RETURN udf_r8(1)", "FUNCTION", "`udf_r8`"),
        (
            "RETURN (SELECT max(c) FROM (SELECT 1 AS c) WHERE c < udf_r8(2))",
            "FUNCTION",
            "`udf_r8`",
        ),
        ("RETURN var_r8", "VARIABLE", "`var_r8`"),
        ("RETURN (SELECT var_r8 + 1)", "VARIABLE", "`var_r8`"),
        (
            "RETURN session.var_r8 + 1",
            "VARIABLE",
            "`session`.`var_r8`",
        ),
    ];
    for (head, name) in [
        ("CREATE FUNCTION", "r8_new"),
        ("CREATE OR REPLACE FUNCTION", "r8_old"),
    ] {
        for (body, kind, temp) in cases {
            let sql = format!("{head} {name}() RETURNS INT {body}");
            let (class, params) = class_and_params(&fails(&s, &sql));
            assert_eq!(class, "INVALID_TEMP_OBJ_REFERENCE", "{sql}: {params:?}");
            assert_eq!(params["obj"], "FUNCTION", "{sql}");
            assert_eq!(params["objName"], format!("`default`.`{name}`"), "{sql}");
            assert_eq!(params["tempObj"], kind, "{sql}");
            assert_eq!(params["tempObjName"], temp, "{sql}");
        }
    }
    let (class, _) = class_and_params(&fails(&s, "SELECT r8_new()"));
    assert_eq!(class, "UNRESOLVED_ROUTINE");
    assert_eq!(ok(&s, "SELECT r8_old()"), ["1"]);
    // A parameter of a variable's name is the parameter; a temporary function may read them all.
    ok(
        &s,
        "CREATE FUNCTION r8_param(var_r8 INT) RETURNS INT RETURN var_r8",
    );
    assert_eq!(ok(&s, "SELECT r8_param(3)"), ["3"]);
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION r8_tmp() RETURNS INT RETURN var_r8 + udf_r8(1) + tf_r8(1)",
    );
    assert_eq!(ok(&s, "SELECT r8_tmp()"), ["9"]);
}

/// Spark 4.2.1 (run 2026-11-22; `SQLFunctionExpression`'s children): an argument the body never
/// reads is still checked against the GROUP BY. Probe: `probe-sqlfn/p.py` (`out-4.2.1.txt`).
#[test]
fn an_unread_argument_is_still_checked_against_the_group_by() {
    let s = session();
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION seven(x BIGINT) RETURNS BIGINT RETURN 7",
    );
    let e = fails(&s, "SELECT name, seven(id) FROM people GROUP BY name");
    let (class, params) = class_and_params(&e);
    assert_eq!(class, "MISSING_AGGREGATION");
    assert_eq!(params["expression"], "\"id\"");
    let e = fails(&s, "SELECT seven(id), count(*) FROM people");
    assert_eq!(e.error_class().name(), "MISSING_GROUP_BY");
    // A grouped or aggregated argument is fine, and so is a call that is itself grouped.
    assert_eq!(
        ok(
            &s,
            "SELECT id, seven(id) FROM people GROUP BY id ORDER BY id"
        ),
        ["1\t7", "2\t7", "3\t7"]
    );
    assert_eq!(ok(&s, "SELECT seven(sum(id)) FROM people"), ["7"]);
    assert_eq!(
        ok(&s, "SELECT seven(id) FROM people GROUP BY seven(id)"),
        ["7"]
    );
    // Nested: the unread argument of an inner call inside an outer one.
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION wrap(y BIGINT) RETURNS BIGINT RETURN y + 1",
    );
    let e = fails(&s, "SELECT name, wrap(seven(id)) FROM people GROUP BY name");
    assert_eq!(e.error_class().name(), "MISSING_AGGREGATION");
    // HAVING reads the aggregate's output, where `id` is not a column.
    let e = fails(
        &s,
        "SELECT name FROM people GROUP BY name HAVING seven(id) > 0",
    );
    assert_eq!(
        e.error_class().name(),
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        "{e:?}"
    );
}

/// Spark 4.2.1 (run 2026-11-22, probe `probe-sqlfn/p2.py`, `out2-4.2.1.txt`): a call is grouped
/// only as the whole call `f(a, b)`. A body shared by every call (no cast needed) or one that is
/// the caller's argument itself does not stand in for the call, whatever the order of the calls.
#[test]
fn a_call_with_an_unread_argument_is_grouped_only_as_a_whole() {
    let s = session();
    for f in [
        "CREATE TEMPORARY FUNCTION seven_i(x INT) RETURNS INT RETURN 7",
        "CREATE TEMPORARY FUNCTION seven_n(x INT) RETURN 7",
        "CREATE TEMPORARY FUNCTION first_s(a STRING, b INT) RETURNS STRING RETURN a",
        "CREATE TEMPORARY FUNCTION first_of(a INT, b INT) RETURNS INT RETURN a",
    ] {
        ok(&s, f);
    }
    for q in [
        "SELECT name, seven_i(id), seven_i(1) FROM people GROUP BY name",
        "SELECT name, seven_i(1), seven_i(id) FROM people GROUP BY name",
        "SELECT name, seven_n(id), seven_n(1) FROM people GROUP BY name",
        "SELECT name, first_s(name, id) FROM people GROUP BY name",
        "SELECT seven_i(id) FROM people GROUP BY seven_i(1)",
        "SELECT seven_i(id) + 1 FROM people GROUP BY seven_i(1) + 1",
    ] {
        let e = fails(&s, q);
        let (class, params) = class_and_params(&e);
        assert_eq!(class, "MISSING_AGGREGATION", "{q}");
        assert_eq!(params["expression"], "\"id\"", "{q}");
    }
    assert_eq!(
        ok(
            &s,
            "SELECT name, first_s(name, 1) FROM people GROUP BY name ORDER BY name"
        ),
        ["NULL\tNULL", "b\tb", "c\tc"]
    );
    assert_eq!(
        ok(&s, "SELECT seven_i(id) FROM people GROUP BY seven_i(id)"),
        ["7"]
    );
    assert_eq!(
        ok(
            &s,
            "SELECT seven_i(id) + 1 FROM people GROUP BY seven_i(id) + 1"
        ),
        ["8"]
    );
    assert_eq!(
        ok(
            &s,
            "SELECT first_of(id, id + 0) FROM people GROUP BY id ORDER BY 1"
        ),
        ["1", "2", "3"]
    );
}

/// Spark 4.2.0 and 4.3.0 (review of 364760722, 2026-11-22; the outcomes are the asserts below):
/// a call that is not grouped as a whole is checked by its inputs, never by its body, and a call
/// is keyed by its function and its inputs (Spark's canonicalized `SQLFunctionExpression`), so a
/// body equal to a grouping expression, or two functions with the same body, never match.
#[test]
fn a_call_is_checked_by_its_inputs_never_its_body() {
    let s = session();
    for f in [
        "CREATE TEMPORARY FUNCTION up1(a STRING) RETURN upper(a)",
        "CREATE TEMPORARY FUNCTION up2(a STRING, b INT) RETURN upper(a)",
        "CREATE TEMPORARY FUNCTION first_s(a STRING, b INT) RETURNS STRING RETURN a",
        "CREATE TEMPORARY FUNCTION plus1(a INT, b INT) RETURN a + 1",
        "CREATE TEMPORARY FUNCTION inc_a(a INT) RETURN a + 1",
        "CREATE TEMPORARY FUNCTION inc_b(a INT) RETURN a + 1",
    ] {
        ok(&s, f);
    }
    for (q, expression) in [
        ("SELECT plus1(id, 1) FROM people GROUP BY id + 1", "\"id\""),
        (
            "SELECT up2(name, 1) FROM people GROUP BY upper(name)",
            "\"name\"",
        ),
        (
            "SELECT up1(name) FROM people GROUP BY upper(name)",
            "\"name\"",
        ),
        (
            "SELECT upper(name) FROM people GROUP BY up1(name)",
            "\"name\"",
        ),
        (
            "SELECT first_s(first_s(name, id), id) FROM people GROUP BY first_s(name, id)",
            "\"id\"",
        ),
        ("SELECT inc_b(id) FROM people GROUP BY inc_a(id)", "\"id\""),
    ] {
        let e = fails(&s, q);
        let (class, params) = class_and_params(&e);
        assert_eq!(class, "MISSING_AGGREGATION", "{q}");
        assert_eq!(params["expression"], expression, "{q}");
    }
    assert_eq!(
        ok(
            &s,
            "SELECT plus1(id + 0, 1) FROM people GROUP BY id + 0 ORDER BY 1"
        ),
        ["2", "3", "4"]
    );
    assert_eq!(
        ok(
            &s,
            "SELECT first_s(first_s(name, id), 1) FROM people \
             GROUP BY first_s(name, id) ORDER BY 1"
        ),
        ["NULL", "b", "c"]
    );
    assert_eq!(
        ok(
            &s,
            "SELECT up1(name) FROM people GROUP BY up1(name) ORDER BY 1"
        ),
        ["NULL", "B", "C"]
    );
    // HAVING matches the call against the aggregate's outputs as before.
    assert_eq!(
        ok(
            &s,
            "SELECT up1(name) FROM people GROUP BY up1(name) HAVING up1(name) > 'B'"
        ),
        ["C"]
    );
}

/// A call's inputs are its arguments as written, before the cast to the parameter type
/// (Spark's `SQLFunctionExpression.inputs`; the cast comes later, in `makeSQLFunctionPlan`):
/// `fs(id)` with `id INT` is not grouped by `CAST(id AS STRING)` (Spark 4.3.0 probe, review of
/// 1c2627c64).
#[test]
fn a_call_s_inputs_are_its_arguments_before_the_parameter_cast() {
    let s = session();
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION fs(a STRING) RETURNS STRING RETURN a",
    );
    ok(
        &s,
        "CREATE TEMPORARY FUNCTION fl(a BIGINT) RETURNS BIGINT RETURN a",
    );
    for q in [
        "SELECT fs(id) FROM people GROUP BY CAST(id AS STRING)",
        "SELECT fs(id) FROM people GROUP BY fs(CAST(id AS STRING))",
        "SELECT fl(id) FROM people GROUP BY fl(CAST(id AS BIGINT))",
    ] {
        let e = fails(&s, q);
        let (class, params) = class_and_params(&e);
        assert_eq!(class, "MISSING_AGGREGATION", "{q}");
        assert_eq!(params["expression"], "\"id\"", "{q}");
    }
    assert_eq!(
        ok(&s, "SELECT fl(id) FROM people GROUP BY id ORDER BY 1"),
        ["1", "2", "3"]
    );
    assert_eq!(
        ok(&s, "SELECT fs(id) FROM people GROUP BY fs(id) ORDER BY 1"),
        ["1", "2", "3"]
    );
}

/// Spark 4.2.1 and 4.3.0 (probe `probe-sqlfn/p3.py`, `out3-<ver>.txt`, 2026-11-25): an item
/// computed above the aggregate (a window, a lateral alias) and an item under the DISTINCT
/// rewrite check a call by its inputs too, and a call over grouped inputs still lifts.
#[test]
fn a_call_above_the_aggregate_or_under_the_distinct_rewrite_is_checked_by_its_inputs() {
    let s = session();
    for f in [
        "CREATE TEMPORARY FUNCTION seven_i(x INT) RETURNS INT RETURN 7",
        "CREATE TEMPORARY FUNCTION first_s(a STRING, b INT) RETURNS STRING RETURN a",
        "CREATE TEMPORARY FUNCTION first_of(a INT, b INT) RETURNS INT RETURN a",
    ] {
        ok(&s, f);
    }
    for q in [
        "SELECT seven_i(id) + row_number() OVER (ORDER BY name) FROM people GROUP BY name",
        "SELECT length(name) AS l, seven_i(id) + l FROM people GROUP BY name",
        "SELECT first_s(name, id), count(DISTINCT id), count(DISTINCT name) FROM people GROUP BY name",
    ] {
        let e = fails(&s, q);
        let (class, params) = class_and_params(&e);
        assert_eq!(class, "MISSING_AGGREGATION", "{q}");
        assert_eq!(params["expression"], "\"id\"", "{q}");
    }
    assert_eq!(
        ok(
            &s,
            "SELECT first_of(id, 1) + row_number() OVER (ORDER BY id) FROM people \
             GROUP BY id ORDER BY 1"
        ),
        ["2", "4", "6"]
    );
    assert_eq!(
        ok(
            &s,
            "SELECT first_s(name, 1), count(DISTINCT id), count(DISTINCT name) FROM people \
             GROUP BY name ORDER BY 1"
        ),
        ["NULL\t1\t0", "b\t1\t1", "c\t1\t1"]
    );
}

#[test]
fn create_function_if_not_exists_leaves_an_existing_stored_function_alone() {
    let s = session();
    ok(&s, "CREATE FUNCTION qa39(x INT) RETURNS INT RETURN x");
    ok(
        &s,
        "CREATE FUNCTION IF NOT EXISTS qa39(x INT) RETURNS INT RETURN x + 100",
    );
    assert_eq!(ok(&s, "SELECT qa39(1)"), ["1"]);
    ok(
        &s,
        "CREATE FUNCTION IF NOT EXISTS qa39b(x INT) RETURNS INT RETURN x + 100",
    );
    assert_eq!(ok(&s, "SELECT qa39b(1)"), ["101"]);
    // The new body is analysed all the same (Spark 4.0.0 and 4.2.0; the self-reference is refused
    // by 4.2.0 only, 4.0.0 accepts it).
    for (sql, class) in [
        (
            "CREATE FUNCTION IF NOT EXISTS qa39(x INT) RETURNS INT RETURN nosuch",
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
        (
            "CREATE FUNCTION IF NOT EXISTS qa39(x INT) RETURNS INT RETURN qa39(x)",
            "CYCLIC_FUNCTION_REFERENCE",
        ),
        (
            "CREATE FUNCTION qa39(x INT) RETURNS INT RETURN x",
            "ROUTINE_ALREADY_EXISTS",
        ),
    ] {
        assert_eq!(class_and_params(&fails(&s, sql)).0, class, "{sql}");
    }
    assert_eq!(ok(&s, "SELECT qa39(1)"), ["1"]);
}

#[test]
fn group_by_a_variant_is_refused_as_spark_does() {
    let s = session();
    let (class, params) = class_and_params(&fails(
        &s,
        "SELECT i, count(*) FROM (SELECT 1 i, parse_json('1') v UNION ALL SELECT 2, parse_json('1')) GROUP BY v, i",
    ));
    assert_eq!(class, "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE");
    assert_eq!(params["sqlExpr"], "\"v\"");
    assert_eq!(params["dataType"], "\"VARIANT\"");
    let (class, _) = class_and_params(&fails(
        &s,
        "SELECT count(*) FROM (SELECT array(parse_json('1')) a) GROUP BY a",
    ));
    assert_eq!(class, "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE");
    // Nested in a map value or a struct, as an expression, and in a ROLLUP (Spark 4.0.0 and 4.2.0).
    for (sql, expr, data_type) in [
        (
            "SELECT count(*) FROM (SELECT map('k', parse_json('1')) m) GROUP BY m",
            "\"m\"",
            "\"MAP<STRING, VARIANT>\"",
        ),
        (
            "SELECT count(*) FROM (SELECT '1' j) GROUP BY parse_json(j)",
            "\"parse_json(j)\"",
            "\"VARIANT\"",
        ),
        (
            "SELECT count(*) FROM (SELECT 1 i, parse_json('1') v) GROUP BY ROLLUP(i, v)",
            "\"v\"",
            "\"VARIANT\"",
        ),
    ] {
        let (class, params) = class_and_params(&fails(&s, sql));
        assert_eq!(class, "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE", "{sql}");
        assert_eq!(params["sqlExpr"], expr, "{sql}");
        assert_eq!(params["dataType"], data_type, "{sql}");
    }
}
