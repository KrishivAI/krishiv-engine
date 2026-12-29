// SPDX-License-Identifier: Apache-2.0
//! `SEARCH` and `HYBRID_SEARCH` (feature `lance`), answered by a scan. The tables and the expected rows are those
//! lance-spark 0.9.0 gave on Spark 4.2.0 for a table without an index (`tests/fixtures/lance-spark-0.9.0/SEARCH.json`
//! and `VECTOR.json`), and those of its predicates, `lance_match` and the like; a refused argument that lance-spark ignores is a documented difference.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Int32Type};
use arrow_array::{Array, RecordBatch};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{BoxFuture, Catalog, NameForm, PolicyVersion, TableIdent, TableMeta};
use krishiv_session::auth::{Role, RolePolicy};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogDeps, CatalogFactory, CatalogSetup, ServerIdentity,
};
use krishiv_session::{EngineRuntime, Principal, PrincipalKind, Session};

/// A row's `id` and its `FLOAT` columns.
type Row = (i32, Vec<Option<f32>>);

fn session() -> Session {
    let s = Session::new().unwrap();
    create_views(&s);
    s
}

fn create_views(s: &Session) {
    for sql in [
        "CREATE TEMP VIEW n AS SELECT * FROM VALUES \
         (1, 'red fox', 'the quick brown fox jumps over the lazy dog'), \
         (2, 'blue dog', 'a lazy dog sleeps'), (3, 'fox', 'fox fox fox'), (4, NULL, NULL), \
         (5, 'Red', 'brown bread and brown butter'), (6, '', 'Foxes running, FOX!') \
         AS t(id, title, body)",
        "CREATE TEMP VIEW h AS SELECT * FROM VALUES (1, 'red fox', array(3.0F, 3.0F)), \
         (2, 'fox fox', array(9.0F, 9.0F)), (3, 'dog', array(3.0F, 4.0F)), \
         (4, NULL, array(4.0F, 4.0F)), (5, 'fox', NULL) AS t(id, body, v)",
    ] {
        run(s, sql).unwrap();
    }
}

/// A declared catalog without tables: the predicates need only its name.
#[derive(Debug)]
struct Empty(String);

impl Catalog for Empty {
    fn name(&self) -> &str {
        &self.0
    }

    fn epoch(&self) -> u64 {
        0
    }

    fn load_table<'a>(
        &'a self,
        _id: &'a TableIdent,
        _version: Option<TableVersion>,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async { Ok(None) })
    }
}

#[derive(Debug)]
struct EmptyCatalogs;

impl CatalogFactory for EmptyCatalogs {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Ok(Arc::new(ServerIdentity(Arc::new(Empty(decl.name.clone())))))
    }
}

/// [`session`] with a declared catalog `lance`, through which the predicates are called.
fn catalog_session() -> Session {
    let setup = CatalogSetup::new(DeclMode::Server)
        .factory(Arc::new(EmptyCatalogs))
        .setting("krishiv.catalog.lance.type", "memory");
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let base = Session::builder().runtime(runtime).build().unwrap();
    let s = base.new_session_as(
        Principal::new("u", PrincipalKind::User),
        Arc::new(RolePolicy::new(
            Some(Role::Admin),
            Role::Admin,
            PolicyVersion(1),
        )),
    );
    create_views(&s);
    run(
        &s,
        "CREATE TEMP VIEW d AS SELECT * FROM VALUES (1, 'red fox', 'a bird'), (2, 'dog', NULL), \
         (3, NULL, 'cat'), (6, 'x', 'fox and dog'), (7, 'fox', 'dog') AS t(id, title, body)",
    )
    .unwrap();
    s
}

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// The first column, an `INT`, and the `FLOAT` columns after it, in the order returned.
fn rows(s: &Session, sql: &str) -> Result<Vec<Row>, KrishivError> {
    let mut out = Vec::new();
    for b in run(s, sql)? {
        for i in 0..b.num_rows() {
            let floats = b.columns()[1..].iter().map(|c| {
                let c = c.as_primitive::<Float32Type>();
                c.is_valid(i).then(|| c.value(i))
            });
            let id = b.column(0).as_primitive::<Int32Type>().value(i);
            out.push((id, floats.collect()));
        }
    }
    Ok(out)
}

/// `(id, _score)` of `SEARCH(args)`, in the order returned.
fn search(s: &Session, args: &str) -> Result<Vec<Row>, KrishivError> {
    rows(s, &format!("SELECT id, _score FROM SEARCH({args})"))
}

/// `(id, _distance, _score, _relevance_score)` of `HYBRID_SEARCH(args)` over `h`, by id.
fn hybrid(s: &Session, args: &str) -> Result<Vec<Row>, KrishivError> {
    rows(
        s,
        &format!(
            "SELECT id, _distance, _score, _relevance_score FROM HYBRID_SEARCH(table => 'h', \
             query_vector => array(3.0, 3.0), vector_column => 'v', \
             search_columns => array('body'), {args}) ORDER BY id"
        ),
    )
}

fn row(id: i32, floats: &[Option<f32>]) -> Row {
    (id, floats.to_vec())
}

fn assert_rows(actual: &[Row], expected: &[Row], of: &str) {
    let ids = |rows: &[Row]| rows.iter().map(|r| r.0).collect::<Vec<_>>();
    assert_eq!(ids(actual), ids(expected), "{of}");
    for ((id, a), (_, e)) in actual.iter().zip(expected) {
        assert_eq!(a.len(), e.len(), "{of}, row {id}");
        for (a, e) in a.iter().zip(e) {
            let same = match (a, e) {
                (Some(a), Some(e)) => (a - e).abs() < 1e-5,
                (a, e) => a == e,
            };
            assert!(same, "{of}, row {id}: {a:?} is not {e:?}");
        }
    }
}

#[test]
fn the_rows_found_and_their_scores_are_those_of_lance_spark() {
    let s = session();
    let fox = [row(3, &[Some(1.495_946_8)]), row(1, &[Some(0.644_696_7)])];
    let lazy_dog = [row(2, &[Some(1.879_054_8)]), row(1, &[Some(1.289_393_3)])];
    for (args, expected) in [
        ("query => 'fox', search_columns => array('body')", &fox[..]),
        // The best column counts, not the sum.
        (
            "query => 'fox', search_columns => array('title', 'body')",
            &fox,
        ),
        (
            "query => 'lazy dog', search_columns => array('body')",
            &lazy_dog,
        ),
        // Quotes and signs are not operators.
        (
            "query => '\"lazy\" +dog', search_columns => array('body')",
            &lazy_dog,
        ),
        // Constant expressions are folded.
        (
            "query => concat('f', 'ox'), search_columns => array('body')",
            &fox,
        ),
        (
            "query => 'fox', search_columns => array('body'), num_results => 1",
            &fox[..1],
        ),
        (
            "query => 'fox', search_columns => array('body'), num_results => 0",
            &[],
        ),
        ("query => 'nosuch', search_columns => array('body')", &[]),
        ("query => '+-', search_columns => array('body')", &[]),
    ] {
        let found = search(&s, &format!("table => 'n', {args}")).unwrap();
        assert_rows(&found, expected, args);
    }
}

#[test]
fn a_word_written_twice_counts_twice() {
    let s = session();
    let score = |query: &str| {
        let args = format!("table => 'n', query => '{query}', search_columns => array('body')");
        search(&s, &args).unwrap()[0].1[0].unwrap()
    };
    assert!((score("fox fox") - 2.0 * score("fox")).abs() < 1e-5);
}

#[test]
fn a_condition_around_the_call_applies_to_the_rows_found() {
    let s = session();
    let sql = |rest: &str| {
        format!(
            "SELECT id, _score FROM search(table => 'n', query => 'fox', \
             search_columns => array('body'), num_results => 1) {rest}"
        )
    };
    assert_eq!(rows(&s, &sql("WHERE id = 1")).unwrap(), []);
    let joined = "SELECT n.id FROM n JOIN SEARCH(table => 'n', query => 'fox', \
                  search_columns => array('body')) f ON n.id = f.id ORDER BY n.id";
    assert_rows(
        &rows(&s, joined).unwrap(),
        &[row(1, &[]), row(3, &[])],
        joined,
    );
}

#[test]
fn hybrid_search_merges_the_two_lists_by_rank() {
    let s = session();
    let fox = |relevance: [f32; 5]| {
        let [first, second, third, fourth, fifth] = relevance.map(Some);
        [
            row(1, &[Some(0.0), Some(0.313_874), first]),
            row(2, &[Some(72.0), Some(0.448_39), second]),
            row(3, &[Some(1.0), None, third]),
            row(4, &[Some(2.0), None, fourth]),
            row(5, &[None, Some(0.412_99), fifth]),
        ]
    };
    let close = |args: &str, expected: &[Row]| {
        assert_rows(&hybrid(&s, args).unwrap(), expected, args);
    };
    close(
        "query => 'fox'",
        &fox([
            0.032_795_7,
            0.032_539_7,
            0.016_393_4,
            0.016_129,
            0.016_393_4,
        ]),
    );
    close(
        "query => 'fox', rrf_k => 1",
        &fox([1.333_333_4, 1.25, 0.5, 0.333_333_34, 0.5]),
    );
    close(
        "query => 'fox', rrf_k => 1.5",
        &fox([0.952_380_96, 0.888_888_9, 0.4, 0.285_714_3, 0.4]),
    );
    // Each list is cut before the merge: row 1 is the nearest, row 2 the best scored.
    let one = Some(0.016_666_7);
    close(
        "query => 'fox', num_results => 2",
        &[
            row(1, &[Some(0.0), None, one]),
            row(2, &[None, Some(0.448_39), one]),
        ],
    );
    // A tie, which the nearest row wins.
    close(
        "query => 'fox', num_results => 1",
        &[row(1, &[Some(0.0), None, one])],
    );
    close(
        "query => 'nosuch'",
        &[
            row(1, &[Some(0.0), None, one]),
            row(2, &[Some(72.0), None, Some(0.015_873)]),
            row(3, &[Some(1.0), None, Some(0.016_393_4)]),
            row(4, &[Some(2.0), None, Some(0.016_129)]),
        ],
    );
}

#[test]
fn the_result_has_the_columns_of_the_table_and_the_scores() {
    let s = session();
    let names = |sql: &str| -> Vec<String> {
        let batches = run(&s, sql).unwrap();
        let schema = batches[0].schema();
        schema.fields().iter().map(|f| f.name().clone()).collect()
    };
    assert_eq!(
        names(
            "SELECT * FROM SEARCH(table => 'n', query => 'fox', search_columns => array('body'))"
        ),
        ["id", "title", "body", "_score"]
    );
    assert_eq!(
        names(
            "SELECT * FROM HYBRID_SEARCH(table => 'h', query_vector => array(3, 3), \
             vector_column => 'v', query => 'fox', search_columns => array('body'))"
        ),
        ["id", "body", "v", "_distance", "_score", "_relevance_score"]
    );
}

#[test]
fn bad_arguments_are_refused_by_name() {
    let s = session();
    let class = |sql: &str| run(&s, sql).unwrap_err().error_class();
    let body = "search_columns => array('body')";
    for (args, expected) in [
        (
            "'n', 'fox', array('body')".to_owned(),
            ErrorClass::KrishivUnsupportedFeature,
        ),
        (
            format!("query => 'fox', {body}"),
            ErrorClass::RequiredParameterNotFound,
        ),
        (
            format!("table => 'n', {body}"),
            ErrorClass::RequiredParameterNotFound,
        ),
        (
            "table => 'n', query => 'fox'".to_owned(),
            ErrorClass::RequiredParameterNotFound,
        ),
        (
            format!("table => 'n', query => '', {body}"),
            ErrorClass::KrishivUnsupportedFeature,
        ),
        (
            "table => 'n', query => 'fox', search_columns => array()".to_owned(),
            ErrorClass::KrishivUnsupportedFeature,
        ),
        (
            "table => 'n', query => 'fox', search_columns => 'body'".to_owned(),
            ErrorClass::KrishivUnsupportedFeature,
        ),
        (
            format!("table => 'n', query => 'fox', {body}, limit => 3"),
            ErrorClass::UnrecognizedParameterName,
        ),
        (
            format!("table => 'n', query => 'fox', {body}, num_results => '2'"),
            ErrorClass::InvalidParameterValueInteger,
        ),
        (
            format!("table => 'n', query => 'fox', {body}, num_results => -1"),
            ErrorClass::InvalidLimitLikeExpressionIsNegative,
        ),
        (
            format!("table => 'nosuch', query => 'fox', {body}"),
            ErrorClass::TableOrViewNotFound,
        ),
        // A column that is not a string is refused, not cast.
        (
            "table => 'n', query => '1', search_columns => array('id')".to_owned(),
            ErrorClass::DatatypeMismatchArrayFunctionDiffTypes,
        ),
    ] {
        assert_eq!(
            class(&format!("SELECT * FROM SEARCH({args})")),
            expected,
            "{args}"
        );
    }
    for (args, expected) in [
        ("rrf_k => 0", ErrorClass::KrishivUnsupportedFeature),
        ("rrf_k => -1", ErrorClass::KrishivUnsupportedFeature),
        (
            "num_results => 0",
            ErrorClass::InvalidParameterValueOccurrence,
        ),
        (
            "distance_type => 'dot'",
            ErrorClass::UnrecognizedParameterName,
        ),
    ] {
        let error = hybrid(&s, &format!("query => 'fox', {args}")).unwrap_err();
        assert_eq!(error.error_class(), expected, "{args}");
    }
}

/// The ids of `sql`, whose first column is an `INT`.
fn ids(s: &Session, sql: &str) -> Vec<i32> {
    let mut ids = Vec::new();
    for b in run(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        ids.extend(b.column(0).as_primitive::<Int32Type>().values());
    }
    ids
}

#[test]
fn a_predicate_keeps_the_rows_lance_spark_keeps() {
    let s = catalog_session();
    for (of, predicate, expected) in [
        ("n", "lance_match(body, 'fox')", vec![1, 3]),
        ("n", "LANCE_MATCH('body', 'fox')", vec![1, 3]),
        ("n", "lance_match(n.body, 'lazy fox')", vec![1, 2, 3]),
        ("n AS a", "lance_match(a.body, 'fox')", vec![1, 3]),
        (
            "n",
            "lance_match(body, 'lazy fox', 'operator=and')",
            vec![1],
        ),
        (
            "n",
            "lance_match(body, 'fox', 'operator=AND, Operator = or, boost=2')",
            vec![1, 3],
        ),
        ("n", "lance_match(body, 'fox', 'fuzziness=0')", vec![1, 3]),
        ("n", "lance_match(body, 'fox', '')", vec![1, 3]),
        ("n", "lance_match(body, 'cat')", vec![]),
        ("n", "lance_match_phrase(body, 'lazy dog')", vec![1, 2]),
        ("n", "lance_match_phrase(body, 'quick fox')", vec![]),
        ("n", "lance_match_phrase(body, 'quick fox', 1)", vec![1]),
        ("n", "lance_match_phrase(body, 'dog lazy')", vec![]),
        ("d", "lance_multi_match('fox', title, body)", vec![1, 6, 7]),
        (
            "d",
            "lance_multi_match('fox dog', title, body)",
            vec![1, 2, 6, 7],
        ),
        // All words must be in one column, as Lance runs one query for each column.
        (
            "d",
            "lance_multi_match('fox dog', 'operator=AND', title, body)",
            vec![6],
        ),
    ] {
        let sql = format!("SELECT id FROM {of} WHERE lance.{predicate} ORDER BY id");
        assert_eq!(ids(&s, &sql), expected, "{sql}");
    }
}

#[test]
fn a_predicate_goes_with_other_conditions_and_clauses() {
    let s = catalog_session();
    let fox = "lance.lance_match(body, 'fox')";
    for (sql, expected) in [
        (format!("SELECT id FROM n WHERE {fox} AND id > 1"), vec![3]),
        (
            format!("SELECT id FROM n WHERE id > 1 AND ({fox} AND id < 9)"),
            vec![3],
        ),
        (
            format!("SELECT id FROM n WHERE {fox} ORDER BY id DESC LIMIT 1"),
            vec![3],
        ),
        (
            format!("SELECT * FROM n WHERE {fox} ORDER BY id"),
            vec![1, 3],
        ),
        (format!("SELECT max(id) FROM n WHERE {fox}"), vec![3]),
        (
            format!("SELECT id FROM h WHERE id IN (SELECT id FROM n WHERE {fox}) ORDER BY id"),
            vec![1, 3],
        ),
        (
            format!("WITH c AS (SELECT * FROM n WHERE {fox}) SELECT id FROM c ORDER BY id"),
            vec![1, 3],
        ),
    ] {
        assert_eq!(ids(&s, &sql), expected, "{sql}");
    }
    run(
        &s,
        &format!("CREATE TEMP VIEW found AS SELECT id FROM n WHERE {fox}"),
    )
    .unwrap();
    assert_eq!(ids(&s, "SELECT id FROM found ORDER BY id"), [1, 3]);
}

#[test]
fn the_score_of_a_predicate_is_a_hidden_column() {
    let s = catalog_session();
    let fox = [row(3, &[Some(1.495_946_8)]), row(1, &[Some(0.644_696_7)])];
    let double: Vec<Row> = [2.991_893_6, 1.289_393_4]
        .iter()
        .zip([3, 1])
        .map(|(v, id)| row(id, &[Some(*v)]))
        .collect();
    let matched = "lance.lance_match(body, 'fox')";
    for (sql, expected) in [
        (
            format!("SELECT id, _score FROM n WHERE {matched} ORDER BY _score DESC"),
            &fox[..],
        ),
        (
            format!("SELECT id, _SCORE FROM n AS a WHERE {matched} ORDER BY id DESC"),
            &fox[..],
        ),
        // The statistics are those of the table, not of the rows that other conditions keep.
        (
            format!("SELECT id, _score FROM n WHERE {matched} AND id > 1"),
            &fox[..1],
        ),
        (
            format!("SELECT id, _score FROM n WHERE {matched} AND _score > 1"),
            &fox[..1],
        ),
        (
            format!("SELECT id, max(_score) FROM n WHERE {matched} GROUP BY id ORDER BY id DESC"),
            &fox[..],
        ),
        (
            "SELECT id, _score FROM n WHERE lance.lance_match(body, 'fox', 'boost=2') \
             ORDER BY _score DESC"
                .to_owned(),
            &double[..],
        ),
    ] {
        assert_rows(&rows(&s, &sql).unwrap(), expected, &sql);
    }

    let sql = format!("SELECT * FROM n WHERE {matched} ORDER BY _score DESC");
    assert_eq!(ids(&s, &sql), [3, 1]);
    for b in run(&s, &sql).unwrap() {
        assert_eq!(b.num_columns(), 3, "`*` does not show the score");
    }
    let sql = format!("SELECT count(*) FROM n WHERE {matched} AND _score > 1");
    let batches = run(&s, &sql).unwrap();
    let count = batches[0]
        .column(0)
        .as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!(count.value(0), 1);
}

#[test]
fn a_predicate_that_cannot_be_answered_is_refused() {
    let s = catalog_session();
    let refused = |sql: &str, expected: ErrorClass| {
        let Err(e) = run(&s, sql) else {
            panic!("{sql} is not refused");
        };
        assert_eq!(e.error_class(), expected, "{sql}: {e}");
    };
    let fox = "lance.lance_match(body, 'fox')";
    for sql in [
        format!("SELECT id FROM n WHERE {fox} OR id = 2"),
        format!("SELECT id FROM n WHERE NOT {fox}"),
        format!("SELECT id FROM n WHERE {fox} AND lance.lance_match(title, 'red')"),
        format!("SELECT id, {fox} FROM n"),
        format!("SELECT n.id FROM n JOIN h ON n.id = h.id WHERE {fox}"),
        format!("SELECT id FROM (SELECT * FROM n LIMIT 2) WHERE {fox}"),
    ] {
        refused(&sql, ErrorClass::KrishivUnsupportedFeature);
    }
    for call in [
        "lance_match(body, '')",
        "lance_match(body, 'fox', 'operator')",
        "lance_match(body, 'fox', 'operator=XOR')",
        "lance_match(body, 'fox', 'slop=1')",
        "lance_match(body, 'fox', 'boost=inf')",
        "lance_match(body, 'fox', 'fuzziness=1')",
        "lance_match(body, 'fox', 'fuzziness=-1')",
        "lance_match(body, 'fox', 'prefix_length=1')",
        "lance_match(body, 'fox', 'max_expansions=0')",
        "lance_match_phrase(body, 'fox', -1)",
        "lance_match_phrase(body, 'fox', 'a')",
        "lance_multi_match('fox', 'boost=2', title, body)",
    ] {
        let sql = format!("SELECT id FROM n WHERE lance.{call}");
        refused(&sql, ErrorClass::KrishivUnsupportedFeature);
    }
    // The query is a constant: a column there is refused as any other non-string is.
    refused(
        "SELECT id FROM n WHERE lance.lance_match(body, title)",
        ErrorClass::InvalidParameterValueString,
    );
    for call in [
        "lance_match(body)",
        "lance_match(body, 'fox', '', '')",
        "lance_match_phrase(body)",
        "lance_multi_match('fox', body)",
        "lance_multi_match('fox', 'operator=OR', body)",
    ] {
        let sql = format!("SELECT id FROM n WHERE lance.{call}");
        refused(&sql, ErrorClass::WrongNumArgsWithoutSuggestion);
    }
    // Without the catalog's name there is no such function, and without a predicate no score.
    refused(
        "SELECT id FROM n WHERE lance_match(body, 'fox')",
        ErrorClass::UnresolvedRoutine,
    );
    refused(
        "SELECT _score FROM n",
        ErrorClass::UnresolvedColumnWithSuggestion,
    );
    refused(
        "SELECT id FROM n WHERE lance.lance_match(id, 'fox')",
        ErrorClass::DatatypeMismatchArrayFunctionDiffTypes,
    );
}
