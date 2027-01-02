// SPDX-License-Identifier: Apache-2.0
//! Type 2 batches against the tables of a real Spark 4.3.0 run, with stops between the merges, replays, and batches
//! split in other ways.

use super::*;

/// Spark 4.3.0 fails on every batch of this case. It is applied here, see `a_sequence_can_be_a_struct`.
const STRUCT_SEQUENCE: &str = "a sequence of two columns";

const TARGET: &str = "struct<id:int,v:string,w:int,seq:int,__START_AT:int,__END_AT:int,\
                      __spark_autocdc_metadata:struct<__RECORD_START_AT:int>>";

fn cases() -> Vec<Case> {
    let text = include_str!("../../../../../tests/fixtures/spark-4.3.0/auto-cdc-scd2.json");
    let fixture: Fixture = serde_json::from_str(text).unwrap();
    assert_eq!(fixture.spark, "4.3.0");
    assert!(fixture.cases.iter().any(|case| !case.stops.is_empty()));
    assert!(
        fixture
            .cases
            .iter()
            .any(|case| case.name == STRUCT_SEQUENCE)
    );
    fixture.cases
}

/// A flow that tracks `tracked`, or every column.
fn spec(tracked: Option<&[&str]>) -> AutoCdcSpec {
    let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
    AutoCdcSpec {
        columns: Some(CdcColumns::Except(vec!["op".to_owned()])),
        scd_type: ScdType::Type2,
        track_history: tracked.map(|tracked| CdcColumns::Only(names(tracked))),
        ..plain_spec()
    }
}

/// The schema of the auxiliary table beside a target with the schema `target`.
fn auxiliary(target: &str) -> String {
    let columns = target.strip_suffix('>').unwrap();
    format!("{columns},{}:bigint>", type2::DELETED_BY)
}

fn changes(rows: &[String]) -> String {
    let rows = rows.join(", ");
    format!("SELECT * FROM VALUES {rows} AS t(id, v, w, seq, op)")
}

impl Tables {
    async fn of_case(case: &Case) -> Self {
        let spec = case.spec(ScdType::Type2);
        Self::new(spec, &case.target_schema, &case.auxiliary_schema).await
    }

    async fn history(tracked: Option<&[&str]>) -> Self {
        Self::new(spec(tracked), TARGET, &auxiliary(TARGET)).await
    }

    /// The first merge of a batch, as if the process stopped after it.
    async fn stop_between(&self, batch: u64, query: &str) -> Result<(), KrishivError> {
        let (schema, rows) = self.read(query).await?;
        let shape = self.flow.shape(&schema)?;
        let rows = self.session.script_result(schema, rows).await?.internal();
        let typed = typed(&self.flow.spec, &rows, &shape.source)?;
        let frames = self
            .flow
            .frames(&self.session, batch, &typed, &shape)
            .await?;
        self.flow.merge_auxiliary(&self.session, &frames).await
    }
}

#[tokio::test]
async fn each_batch_gives_the_tables_of_spark() {
    for case in cases() {
        if case.name == STRUCT_SEQUENCE {
            continue;
        }
        let tables = Tables::of_case(&case).await;
        assert_eq!(case.batches.len(), case.steps.len(), "{}", case.name);
        assert_eq!(case.batches.len(), case.batch_ids.len(), "{}", case.name);
        let batches = case.batch_ids.iter().zip(&case.batches).zip(&case.steps);
        for (n, ((id, batch), step)) in batches.enumerate() {
            let at = format!("{}, step {n}", case.name);
            let applied = if case.stops.contains(&n) {
                tables.stop_between(*id, batch).await
            } else {
                tables.apply(*id, batch).await
            };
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

/// Each batch of each case three times: stopped between the merges, in full, and again after that.
#[tokio::test]
async fn a_batch_applied_again_changes_nothing() {
    for case in cases() {
        // The cases with stops have them in their expected tables already.
        if case.steps.iter().any(|step| step.error.is_some()) || !case.stops.is_empty() {
            continue;
        }
        let tables = Tables::of_case(&case).await;
        let batches = case.batch_ids.iter().zip(&case.batches).zip(&case.steps);
        for (n, ((id, batch), step)) in batches.enumerate() {
            let at = format!("{}, step {n}", case.name);
            tables.stop_between(*id, batch).await.unwrap();
            for _ in 0..2 {
                tables.apply(*id, batch).await.unwrap();
                let (target, auxiliary) = tables.state().await;
                assert_eq!(target, sorted(&step.target), "{at}: target");
                assert_eq!(auxiliary, sorted(&step.auxiliary), "{at}: auxiliary");
            }
        }
    }
}

/// Changes with distinct sequences end in one history, however they are cut into batches and ordered. Few values, so
/// that runs of changes that the tracked columns do not tell apart begin, end and are cut.
#[tokio::test]
async fn any_split_and_order_gives_the_target_of_one_batch() {
    let mut next = numbers(20_270_102);
    for round in 0..8 {
        let tracked = (round % 2 == 0).then_some(&["v"][..]);
        let rows: Vec<String> = (0..24)
            .map(|seq| {
                let op = if next(4) == 0 { 'D' } else { 'U' };
                format!("({}, 'v{}', {}, {seq}, '{op}')", next(3), next(2), next(2))
            })
            .collect();
        let one = Tables::history(tracked).await;
        one.apply(0, &changes(&rows)).await.unwrap();

        let many = Tables::history(tracked).await;
        let batches = cut(rows, &mut next);
        for (batch, rows) in batches.iter().enumerate() {
            many.apply(batch as u64, &changes(rows)).await.unwrap();
        }
        let (expected, _) = one.state().await;
        assert_eq!(many.state().await.0, expected, "round {round}: {batches:?}");
    }
}

/// In one batch a delete counts before an upsert, and of two upserts the one with the greater JSON text. A stored row
/// stays.
#[tokio::test]
async fn equal_sequences_end_the_same_in_any_order() {
    let rows = [
        "(1, 'x', 1, 1, 'U')",
        "(1, 'y', 1, 1, 'U')",
        "(1, 'z', 1, 1, 'D')",
    ];
    let batch = |order: &[usize]| {
        let rows: Vec<String> = order.iter().map(|&i| rows[i].to_owned()).collect();
        changes(&rows)
    };
    for order in [[0, 1], [1, 0]] {
        let tables = Tables::history(None).await;
        tables.apply(0, &batch(&order)).await.unwrap();
        let (target, auxiliary) = tables.state().await;
        assert_eq!(target.len(), 1, "{target:?}");
        assert!(target[0].contains("\"v\":\"y\""), "{target:?}");
        assert!(auxiliary.is_empty(), "{auxiliary:?}");
    }
    for order in [[0, 1, 2], [2, 1, 0], [1, 2, 0]] {
        let tables = Tables::history(None).await;
        tables.apply(0, &batch(&order)).await.unwrap();
        let (target, auxiliary) = tables.state().await;
        assert!(target.is_empty(), "{target:?}");
        assert_eq!(auxiliary.len(), 1, "{auxiliary:?}");
        assert!(auxiliary[0].contains("\"v\":\"z\""), "{auxiliary:?}");
    }
    let tables = Tables::history(None).await;
    tables.apply(0, &batch(&[0])).await.unwrap();
    let before = tables.state().await;
    tables.apply(1, &batch(&[1])).await.unwrap();
    assert_eq!(tables.state().await, before);
}

/// Spark 4.3.0 cannot cast such a metadata column, so these tables follow from its rules, not from a run.
#[tokio::test]
async fn a_sequence_can_be_a_struct() {
    let case = cases()
        .into_iter()
        .find(|case| case.name == STRUCT_SEQUENCE);
    let case = case.unwrap();
    let tables = Tables::of_case(&case).await;
    for (id, batch) in case.batch_ids.iter().zip(&case.batches) {
        tables.apply(*id, batch).await.unwrap();
    }
    let at = |s1: i32, s2: Option<i32>| {
        let s2 = s2.map_or("null".to_owned(), |s2| s2.to_string());
        format!("{{\"s1\":{s1},\"s2\":{s2}}}")
    };
    let row = |id: i32, v: &str, start: &str, end: &str| {
        format!(
            "{{\"id\":{id},\"v\":\"{v}\",\"__START_AT\":{start},\"__END_AT\":{end},\
             \"__spark_autocdc_metadata\":{{\"__RECORD_START_AT\":{start}}}}}"
        )
    };
    // A null field sorts first: key 2 is written again just before the change that was stored first.
    let expected = [
        row(1, "a", &at(1, Some(5)), &at(1, Some(6))),
        row(1, "b", &at(1, Some(6)), &at(2, Some(0))),
        row(2, "c", &at(2, Some(0)), "null"),
        row(2, "h", &at(2, None), &at(2, Some(0))),
        row(3, "f", &at(1, None), &at(1, Some(0))),
        row(3, "g", &at(1, Some(0)), "null"),
    ];
    let (target, auxiliary) = tables.state().await;
    assert_eq!(target, sorted(&expected));
    assert_eq!(auxiliary.len(), 1, "{auxiliary:?}");
    let delete = format!("\"v\":\"e\",\"__START_AT\":{}", at(1, Some(9)));
    assert!(auxiliary[0].contains(&delete), "{auxiliary:?}");
}

/// A row someone wrote by hand that no batch can have made. Nothing is written.
#[tokio::test]
async fn a_stored_row_of_an_unknown_shape_fails_the_batch() {
    let tables = Tables::history(None).await;
    let insert = format!(
        "INSERT INTO {} SELECT 1, 'a', 1, 1, 5, CAST(NULL AS INT), named_struct('__RECORD_START_AT', 1)",
        quote_parts(&tables.flow.target)
    );
    tables.run(&insert).await;
    let before = tables.state().await;
    let batch = changes(&["(1, 'b', 1, 10, 'U')".to_owned()]);
    let error = tables.apply(7, &batch).await.unwrap_err().to_string();
    assert!(error.contains("USER_RAISED_EXCEPTION"), "{error}");
    let shape = "microbatch [id=7], encountered a post-decomposition row of unexpected shape: \
                 __RECORD_START_AT=1, __START_AT=5, __END_AT=null.";
    assert!(error.contains(shape), "{error}");
    assert_eq!(tables.state().await, before);
}

/// An open row without the sequence its values are from has no place in time. Spark 4.3.0 passes over it, and the key
/// then has two open rows.
#[tokio::test]
async fn a_stored_open_row_without_a_sequence_fails_the_batch() {
    let tables = Tables::history(None).await;
    let insert = format!(
        "INSERT INTO {} SELECT 1, 'a', 1, 1, 1, CAST(NULL AS INT), \
         named_struct('__RECORD_START_AT', CAST(NULL AS INT))",
        quote_parts(&tables.flow.target)
    );
    tables.run(&insert).await;
    let before = tables.state().await;
    let batch = changes(&["(1, 'b', 1, 10, 'U')".to_owned()]);
    let error = tables.apply(7, &batch).await.unwrap_err().to_string();
    assert!(error.contains("USER_RAISED_EXCEPTION"), "{error}");
    let shape = "__RECORD_START_AT=null, __START_AT=1, __END_AT=null.";
    assert!(error.contains(shape), "{error}");
    assert_eq!(tables.state().await, before);

    // The batch of another key does not read it.
    let other = changes(&["(2, 'b', 1, 10, 'U')".to_owned()]);
    tables.apply(8, &other).await.unwrap();
}

/// A target declared with the interval columns in another letter case: they are no tracked columns, so a change of the
/// sequence alone does not start a version.
#[tokio::test]
async fn interval_columns_in_another_letter_case_are_not_tracked() {
    let target = TARGET
        .replace("__START_AT", "__start_at")
        .replace("__END_AT", "__End_At");
    let spec = AutoCdcSpec {
        columns: Some(CdcColumns::Except(vec!["op".to_owned(), "seq".to_owned()])),
        ..spec(None)
    };
    let target = target.replace("seq:int,", "");
    let tables = Tables::new(spec, &target, &auxiliary(&target)).await;
    for (batch, seq) in [1, 2, 3].into_iter().enumerate() {
        let rows = changes(&[format!("(1, 'a', 1, {seq}, 'U')")]);
        tables.apply(batch as u64, &rows).await.unwrap();
    }
    let (rows, _) = tables.state().await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(
        rows[0].contains("\"__start_at\":1,\"__End_At\":null"),
        "{rows:?}"
    );
}

/// A batch column the tables do not have fails the batch, it is not left out.
#[tokio::test]
async fn a_new_column_fails_the_batch() {
    let tables = Tables::history(None).await;
    let batch = "SELECT 1 AS id, 'a' AS v, 1 AS w, 1 AS seq, 'U' AS op, 2 AS extra";
    tables.apply(0, batch).await.unwrap_err();
    assert_eq!(tables.state().await, (Vec::new(), Vec::new()));
}

#[tokio::test]
async fn the_target_frame_has_the_interval_columns() {
    let session = Session::new().unwrap();
    let source = |query: &'static str| {
        let session = session.clone();
        async move { session.sql(query).await.unwrap() }
    };
    let query = "SELECT 1 AS id, 'a' AS v, 2L AS seq, 'U' AS op";
    let frame = target_frame(&spec(Some(&["V"])), &source(query).await).await;
    let schema = frame.unwrap().schema().await.unwrap();
    let columns: Vec<(&str, String)> = schema
        .fields()
        .iter()
        .map(|field| {
            let data_type = DataType::from_arrow_field(field).unwrap();
            (field.name().as_str(), data_type.catalog_string())
        })
        .collect();
    let long = "bigint".to_owned();
    let expected = [
        ("id", "int".to_owned()),
        ("v", "string".to_owned()),
        ("seq", long.clone()),
        (START_AT, long.clone()),
        (END_AT, long),
        (METADATA, "struct<__RECORD_START_AT:bigint>".to_owned()),
    ];
    assert_eq!(columns, expected);

    for (tracked, query, class) in [
        (
            None,
            "SELECT 1 AS id, 2 AS seq, 'U' AS op, 3 AS __start_at",
            "AUTOCDC_RESERVED_COLUMN_NAME_CONFLICT",
        ),
        (Some(&["id"][..]), query, "trackHistorySelection"),
        (Some(&["op"][..]), query, "trackHistorySelection"),
        (Some(&["nope"][..]), query, "trackHistorySelection"),
    ] {
        let error = target_frame(&spec(tracked), &source(query).await).await;
        let error = error.err().unwrap().to_string();
        assert!(error.contains(class), "{tracked:?}, {query}: {error}");
    }
}
