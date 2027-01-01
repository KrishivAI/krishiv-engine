// SPDX-License-Identifier: Apache-2.0
//! What the tests of both types share, and type 1: batches against the tables of a real Spark 4.3.0 run, replays, and batches split in other ways.

#![cfg(feature = "delta")]

use std::collections::BTreeMap;

use arrow_schema::DataType as ArrowType;
use serde::Deserialize;

use super::*;

#[path = "auto_cdc/type2_tests.rs"]
mod history;

#[derive(Deserialize)]
struct Fixture {
    spark: String,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    name: String,
    keys: Vec<String>,
    sequence_by: String,
    delete_when: Option<String>,
    track_columns: Option<Vec<String>>,
    track_except_columns: Option<Vec<String>>,
    columns: Option<Vec<String>>,
    except_columns: Option<Vec<String>>,
    batches: Vec<String>,
    /// The id of each batch, in the cases of type 2.
    #[serde(default)]
    batch_ids: Vec<u64>,
    /// The batches that stop after the auxiliary merge.
    #[serde(default)]
    stops: Vec<usize>,
    /// A case whose flow Spark cannot make tables for has no schemas and no rows.
    #[serde(default)]
    target_schema: String,
    #[serde(default)]
    auxiliary_schema: String,
    steps: Vec<Step>,
}

#[derive(Deserialize)]
struct Step {
    #[serde(default)]
    target: Vec<String>,
    #[serde(default)]
    auxiliary: Vec<String>,
    error: Option<Refused>,
}

#[derive(Deserialize)]
struct Refused {
    condition: String,
    sqlstate: String,
    parameters: BTreeMap<String, String>,
}

impl Case {
    fn spec(&self, scd_type: ScdType) -> AutoCdcSpec {
        let selection = |only: &Option<Vec<String>>, except: &Option<Vec<String>>| {
            let only = only.clone().map(CdcColumns::Only);
            only.or_else(|| except.clone().map(CdcColumns::Except))
        };
        AutoCdcSpec {
            source: "STREAM changes".to_owned(),
            keys: self.keys.clone(),
            sequence_by: CdcExpr::Sql(self.sequence_by.clone()),
            delete_when: self.delete_when.clone().map(CdcExpr::Sql),
            columns: selection(&self.columns, &self.except_columns),
            scd_type,
            track_history: selection(&self.track_columns, &self.track_except_columns),
            case_sensitive: false,
        }
    }
}

impl Step {
    /// Checks that the batch ended as in Spark, with its error if it had one.
    fn check(&self, applied: Result<(), KrishivError>, at: &str) {
        match (&self.error, applied) {
            (None, applied) => applied.unwrap_or_else(|e| panic!("{at}: {e}")),
            (Some(expected), Ok(())) => panic!("{at}: not refused, {}", expected.condition),
            (Some(expected), Err(error)) => {
                let text = error.to_string();
                assert!(text.contains(&expected.condition), "{at}: {text}");
                assert_eq!(error.sql_state(), Some(expected.sqlstate.as_str()), "{at}");
                // The tables of the two runs have other names.
                let values = expected
                    .parameters
                    .iter()
                    .filter(|(k, _)| *k != "tableName");
                for (_, value) in values {
                    assert!(text.contains(value), "{at}: {value} in {text}");
                }
            }
        }
    }
}

/// The two tables of one flow, in a session of their own.
struct Tables {
    session: Session,
    flow: CdcFlow,
    _dir: tempfile::TempDir,
}

impl Tables {
    async fn new(spec: AutoCdcSpec, target: &str, auxiliary: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let session = Session::builder()
            .config(
                "spark.sql.warehouse.dir",
                dir.path().join("wh").display().to_string(),
            )
            .build()
            .unwrap();
        let name = ["spark_catalog", "default", "t"].map(str::to_owned);
        let flow = CdcFlow::new(name.to_vec(), spec).unwrap();
        for (table, columns) in [(&flow.target, target), (&flow.auxiliary, auxiliary)] {
            if columns.is_empty() {
                continue;
            }
            let create = format!(
                "CREATE TABLE {} ({}) USING delta",
                quote_parts(table),
                columns_of(columns)
            );
            let created = session.sql(&create).await.unwrap();
            created.collect().await.unwrap();
        }
        Self {
            session,
            flow,
            _dir: dir,
        }
    }

    async fn apply(&self, batch: u64, query: &str) -> Result<(), KrishivError> {
        let (schema, rows) = self.read(query).await?;
        self.flow.apply(&self.session, batch, schema, rows).await
    }

    async fn read(&self, query: &str) -> Result<(SchemaRef, Vec<RecordBatch>), KrishivError> {
        let frame = self.session.sql(query).await?;
        Ok((frame.schema().await?, frame.collect().await?))
    }

    async fn run(&self, statement: &str) {
        let frame = self.session.sql(statement).await.unwrap();
        frame.collect().await.unwrap();
    }

    /// The rows of `table` as JSON texts, sorted.
    async fn rows(&self, table: &[String]) -> Vec<String> {
        // The options of Spark's recorded rows: timestamps to the microsecond.
        let query = format!(
            "SELECT to_json(struct(*), map('ignoreNullFields', 'false', \
             'timestampNTZFormat', \"yyyy-MM-dd'T'HH:mm:ss.SSSSSS\")) FROM {}",
            quote_parts(table)
        );
        let found = self.session.sql(&query).await.unwrap();
        let found = found.collect().await.unwrap();
        let mut rows: Vec<String> = found
            .iter()
            .flat_map(|batch| {
                let texts = arrow_cast::cast(batch.column(0), &ArrowType::Utf8).unwrap();
                let texts = texts.as_string::<i32>().iter();
                texts.map(|t| t.unwrap().to_owned()).collect::<Vec<_>>()
            })
            .collect();
        rows.sort();
        rows
    }

    async fn state(&self) -> (Vec<String>, Vec<String>) {
        (
            self.rows(&self.flow.target).await,
            self.rows(&self.flow.auxiliary).await,
        )
    }
}

/// The column list of a `CREATE TABLE` from a `struct<name:type,...>` text.
fn columns_of(schema: &str) -> String {
    let inner = schema
        .strip_prefix("struct<")
        .and_then(|s| s.strip_suffix('>'))
        .unwrap();
    let mut depth = 0;
    let mut columns = vec![String::new()];
    for c in inner.chars() {
        match c {
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            ',' if depth == 0 => {
                columns.push(String::new());
                continue;
            }
            _ => {}
        }
        columns.last_mut().unwrap().push(c);
    }
    let columns = columns.iter().map(|column| {
        let (name, data_type) = column.split_once(':').unwrap();
        format!("`{name}` {data_type}")
    });
    columns.collect::<Vec<_>>().join(", ")
}

fn sorted(rows: &[String]) -> Vec<String> {
    let mut rows = rows.to_vec();
    rows.sort();
    rows
}

fn fixture() -> Fixture {
    let text = include_str!("../../../../tests/fixtures/spark-4.3.0/auto-cdc-scd1.json");
    let fixture: Fixture = serde_json::from_str(text).unwrap();
    assert_eq!(fixture.spark, "4.3.0");
    assert!(!fixture.cases.is_empty());
    fixture
}

#[tokio::test]
async fn each_batch_gives_the_tables_of_spark() {
    for case in fixture().cases {
        let tables = Tables::new(
            case.spec(ScdType::Type1),
            &case.target_schema,
            &case.auxiliary_schema,
        )
        .await;
        assert_eq!(case.batches.len(), case.steps.len(), "{}", case.name);
        for (n, (batch, step)) in case.batches.iter().zip(&case.steps).enumerate() {
            let at = format!("{}, batch {n}", case.name);
            let applied = tables.apply(n as u64, batch).await;
            step.check(applied, &at);
            if case.target_schema.is_empty() {
                continue;
            }
            let (target, auxiliary) = tables.state().await;
            assert_eq!(target, sorted(&step.target), "{at}: target");
            assert_eq!(auxiliary, sorted(&step.auxiliary), "{at}: auxiliary");
        }
    }
}

#[tokio::test]
async fn a_batch_applied_again_changes_nothing() {
    for case in fixture().cases {
        let tables = Tables::new(
            case.spec(ScdType::Type1),
            &case.target_schema,
            &case.auxiliary_schema,
        )
        .await;
        for (n, (batch, step)) in case.batches.iter().zip(&case.steps).enumerate() {
            if step.error.is_some() {
                continue;
            }
            tables.apply(n as u64, batch).await.unwrap();
            let once = tables.state().await;
            tables.apply(n as u64, batch).await.unwrap();
            assert_eq!(tables.state().await, once, "{}, batch {n}", case.name);
        }
    }
}

const TARGET: &str = "struct<id:int,v:string,__spark_autocdc_metadata:\
                      struct<deleteSequence:int,upsertSequence:int>>";
const AUXILIARY: &str = "struct<id:int,__spark_autocdc_metadata:\
                         struct<deleteSequence:int,upsertSequence:int>>";

fn plain_spec() -> AutoCdcSpec {
    AutoCdcSpec {
        source: "STREAM changes".to_owned(),
        keys: vec!["id".to_owned()],
        sequence_by: CdcExpr::Sql("seq".to_owned()),
        delete_when: Some(CdcExpr::Sql("op = 'D'".to_owned())),
        columns: Some(CdcColumns::Except(vec!["seq".to_owned(), "op".to_owned()])),
        scd_type: ScdType::Type1,
        track_history: None,
        case_sensitive: false,
    }
}

fn query(rows: &[String]) -> String {
    let rows = rows.join(", ");
    format!("SELECT * FROM VALUES {rows} AS t(id, v, seq, op)")
}

/// A batch that cannot be applied is refused before either table changes.
#[tokio::test]
async fn a_null_key_a_null_sequence_and_a_sequence_without_an_order_are_refused() {
    let tables = Tables::new(plain_spec(), TARGET, AUXILIARY).await;
    tables
        .apply(0, &query(&["(1, 'a', 1, 'U')".to_owned()]))
        .await
        .unwrap();
    let before = tables.state().await;
    let fails = async |tables: &Tables, query: &str, class: &str| {
        let error = tables.apply(1, query).await.unwrap_err();
        assert_eq!(error.error_class().name(), class, "{error}");
    };
    let good = "(3, 'c', 3, 'U')".to_owned();
    fails(
        &tables,
        &query(&[good.clone(), "(CAST(NULL AS INT), 'b', 2, 'U')".to_owned()]),
        "AUTOCDC_MICROBATCH_VALIDATION.NULL_KEY",
    )
    .await;
    fails(
        &tables,
        &query(&[good, "(2, 'b', CAST(NULL AS INT), 'U')".to_owned()]),
        "AUTOCDC_MICROBATCH_VALIDATION.NULL_SEQUENCE",
    )
    .await;
    assert_eq!(tables.state().await, before);

    let mut unordered = plain_spec();
    unordered.sequence_by = CdcExpr::Sql("map(1, 2)".to_owned());
    let tables = Tables::new(unordered, TARGET, AUXILIARY).await;
    fails(
        &tables,
        &query(&["(1, 'a', 1, 'U')".to_owned()]),
        "AUTOCDC_MICROBATCH_VALIDATION.NON_ORDERABLE_SEQUENCE",
    )
    .await;
}

/// A stop between the two merges leaves the tombstones without the target's deletes. The batch is applied again.
#[tokio::test]
async fn a_batch_stopped_between_its_merges_is_completed_by_its_replay() {
    let first = query(&["(1, 'a', 1, 'U')".to_owned(), "(2, 'b', 1, 'U')".to_owned()]);
    let second = query(&["(1, 'a', 2, 'D')".to_owned(), "(3, 'c', 2, 'U')".to_owned()]);
    let whole = Tables::new(plain_spec(), TARGET, AUXILIARY).await;
    whole.apply(0, &first).await.unwrap();
    whole.apply(1, &second).await.unwrap();

    let stopped = Tables::new(plain_spec(), TARGET, AUXILIARY).await;
    stopped.apply(0, &first).await.unwrap();
    let insert = format!(
        "INSERT INTO {} SELECT 1, named_struct('deleteSequence', 2, 'upsertSequence', CAST(NULL AS INT))",
        quote_parts(&stopped.flow.auxiliary)
    );
    let inserted = stopped.session.sql(&insert).await.unwrap();
    inserted.collect().await.unwrap();
    stopped.apply(1, &second).await.unwrap();
    assert_eq!(stopped.state().await, whole.state().await);
}

/// A fixed linear congruential generator of numbers below a bound: the same on every run.
fn numbers(mut seed: u64) -> impl FnMut(u64) -> u64 {
    move |below| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % below
    }
}

/// `changes` in another order, cut into batches of one to six.
fn cut(mut changes: Vec<String>, next: &mut impl FnMut(u64) -> u64) -> Vec<Vec<String>> {
    for i in (1..changes.len()).rev() {
        let j = usize::try_from(next(i as u64 + 1)).unwrap();
        changes.swap(i, j);
    }
    let mut batches = Vec::new();
    while !changes.is_empty() {
        let size = usize::try_from(next(6) + 1).unwrap().min(changes.len());
        batches.push(changes.drain(..size).collect());
    }
    batches
}

/// Changes with distinct sequences end in one target, however they are cut into batches and ordered.
#[tokio::test]
async fn any_split_and_order_gives_the_target_of_one_batch() {
    let mut next = numbers(20_270_101);
    for round in 0..6 {
        let changes: Vec<String> = (0..24)
            .map(|seq| {
                let op = if next(3) == 0 { 'D' } else { 'U' };
                format!("({}, 'v{seq}', {seq}, '{op}')", next(5))
            })
            .collect();
        let one = Tables::new(plain_spec(), TARGET, AUXILIARY).await;
        one.apply(0, &query(&changes)).await.unwrap();

        let many = Tables::new(plain_spec(), TARGET, AUXILIARY).await;
        for (batch, rows) in cut(changes, &mut next).iter().enumerate() {
            many.apply(batch as u64, &query(rows)).await.unwrap();
        }
        let (expected, _) = one.state().await;
        assert_eq!(many.state().await.0, expected, "round {round}");
    }
}

/// Two rows of one key and one sequence: the result does not depend on the order or on the batches.
#[tokio::test]
async fn equal_sequences_end_the_same_in_any_order() {
    let rows = ["(1, 'x', 1, 'U')", "(1, 'y', 1, 'U')", "(1, 'z', 1, 'D')"].map(str::to_owned);
    let mut results = Vec::new();
    for order in [[0, 1, 2], [2, 1, 0], [1, 2, 0]] {
        let tables = Tables::new(plain_spec(), TARGET, AUXILIARY).await;
        let rows: Vec<String> = order.iter().map(|&i| rows[i].clone()).collect();
        tables.apply(0, &query(&rows)).await.unwrap();
        results.push(tables.state().await);
    }
    let (target, auxiliary) = &results[0];
    assert!(target[0].contains("\"v\":\"y\""), "{target:?}");
    assert!(auxiliary.is_empty(), "{auxiliary:?}");
    assert!(results.iter().all(|r| r == &results[0]), "{results:?}");
}

#[tokio::test]
async fn the_target_frame_has_the_selected_columns_and_the_metadata() {
    let session = Session::new().unwrap();
    let source = |query: &'static str| {
        let session = session.clone();
        async move { session.sql(query).await.unwrap() }
    };
    let changes = source("SELECT 1 AS id, 'a' AS v, 2L AS seq, 'U' AS op").await;
    let frame = target_frame(&plain_spec(), &changes).await.unwrap();
    let schema = frame.schema().await.unwrap();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", "v", METADATA]);
    let metadata = DataType::from_arrow_field(schema.field(2)).unwrap();
    assert_eq!(
        metadata.catalog_string(),
        "struct<deleteSequence:bigint,upsertSequence:bigint>"
    );

    for (query, class) in [
        (
            "SELECT 1 AS id, 2 AS seq, 'U' AS op, 3 AS __SPARK_autocdc_x",
            "AUTOCDC_RESERVED_COLUMN_NAME_PREFIX_CONFLICT",
        ),
        (
            "SELECT 1 AS id, 2 AS seq",
            "AUTOCDC_COLUMNS_NOT_FOUND_IN_SCHEMA",
        ),
        (
            "SELECT 1 AS x, 2 AS seq, 'U' AS op",
            "AUTOCDC_KEY_NOT_IN_SELECTED_SCHEMA",
        ),
    ] {
        let error = target_frame(&plain_spec(), &source(query).await).await;
        let error = error.err().unwrap().to_string();
        assert!(error.contains(class), "{query}: {error}");
    }
}

#[test]
fn case_sensitive_names_are_refused() {
    let spec = AutoCdcSpec {
        case_sensitive: true,
        ..plain_spec()
    };
    let error = CdcFlow::new(vec!["t".to_owned()], spec).unwrap_err();
    assert!(error.to_string().contains("case-sensitive"), "{error}");
}
