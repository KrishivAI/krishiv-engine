// SPDX-License-Identifier: Apache-2.0
//! Incremental reads of tables that Spark wrote. The expected rows and messages are those of
//! paimon-spark 2.1.1 on Spark 4.1.0.

use super::*;

const BETWEEN: &str = "incremental-between";
const TIMES: &str = "incremental-between-timestamp";
const MODE: &str = "incremental-between-scan-mode";

/// The rows as `<k><v>`, sorted.
pub(super) fn texts(batches: &[Batch]) -> String {
    let mut rows = Vec::new();
    for batch in batches {
        let text = |i: usize| arrow_cast::cast(batch.data().column(i), &DataType::Utf8).unwrap();
        let (k, v) = (text(0), text(1));
        let (k, v) = (k.as_string::<i32>(), v.as_string::<i32>());
        rows.extend((0..k.len()).map(|i| format!("{}{}", k.value(i), v.value(i))));
    }
    rows.sort_unstable();
    rows.join(" ")
}

async fn rows(name: &str, options: &[(&str, &str)]) -> Result<String, KrishivError> {
    let table = open(name, options).await?;
    Ok(texts(&run(&table, None).await?))
}

async fn check(name: &str, options: &[(&str, &str)], expected: &str) {
    let rows = rows(name, options).await;
    assert_eq!(rows.unwrap(), expected, "{name} {options:?}");
}

#[tokio::test]
async fn added_rows_are_not_merged() {
    let all = "0a0 1a1 1a1 2a2 3a3 4a4 4b4 5a5 5b5 5c5 6b6 7b7";
    check("inc", &[(BETWEEN, "0,4")], all).await;
    for name in ["inc", "clog"] {
        check(name, &[(BETWEEN, "1,4")], "1a1 4b4 5b5 5c5 6b6 7b7").await;
    }
    check("inc", &[(BETWEEN, "1,1")], "").await;
}

#[tokio::test]
async fn only_appends_count_and_only_a_producer_has_a_changelog() {
    check("inv", &[(BETWEEN, "1,2")], "").await;
    check("inv", &[(BETWEEN, "1,4")], "4b4 5b5 6b6 7b7").await;
    check("log", &[(BETWEEN, "4,5")], "").await;
    check("log", &[(BETWEEN, "3,5")], "3a3").await;
    check("inc", &[(BETWEEN, "1,4"), (MODE, "changelog")], "").await;
}

#[tokio::test]
async fn a_diff_has_the_rows_after_the_change() {
    let diff = (MODE, "diff");
    check("inc", &[(BETWEEN, "1,2"), diff], "4b4 5b5 6b6 7b7").await;
    check("inc", &[(BETWEEN, "1,4"), diff], "4b4 5c5 6b6 7b7").await;
    check("inc", &[(BETWEEN, "2,4"), diff], "5c5").await;
    check("log", &[(BETWEEN, "1,4"), diff], "1a1 2a2 3a3").await;
    check("log", &[(BETWEEN, "3,5"), diff], "9o9").await;
}

#[tokio::test]
async fn two_tags_are_compared_whatever_the_mode() {
    let tags = (BETWEEN, "one,four");
    check("inc", &[tags, (MODE, "delta")], "4b4 5c5 6b6 7b7").await;
    check("log", &[tags], "1a1 2a2 3a3").await;
    let as_snapshots = ("incremental-between-tag-to-snapshot", "true");
    check("inc", &[tags, as_snapshots], "1a1 4b4 5b5 5c5 6b6 7b7").await;
    // `3` is a tag of snapshot 2, but `1` is none: both are snapshot ids.
    check("inc", &[(BETWEEN, "1,3")], "1a1 4b4 5b5 6b6 7b7").await;
    check("inc", &[(BETWEEN, "3,3")], "").await;
}

#[tokio::test]
async fn times_name_the_snapshots_at_or_before_them() {
    let first = 1_798_187_592_848_i64;
    let one = "0a0 1a1 2a2 3a3 4a4 5a5";
    check("inc", &[(TIMES, &format!("0,{first}"))], one).await;
    check("inc", &[(TIMES, &format!("{},{first}", first - 1))], one).await;
    let rest = "1a1 4b4 5b5 5c5 6b6 7b7";
    check("inc", &[(TIMES, &format!("{first},{}", i64::MAX))], rest).await;
    check("inc", &[(TIMES, "2020-01-01,2020-01-01 00:00:00")], "").await;
}

#[tokio::test]
async fn a_filter_on_a_diff_does_not_bring_back_unchanged_rows() {
    // Key 5 is `b5`, then `c5`: with `v = 'b5'` nothing is new.
    let table = open("inc", &[(BETWEEN, "2,4"), (MODE, "diff")]).await;
    let table = table.unwrap();
    assert_eq!(table.snapshot_id(), Some(4));
    for value in ["b5", "c5"] {
        let value = ScalarValue::Utf8(value.to_owned());
        let expr = PushdownExpr::eq(ColumnPath(vec!["v".to_owned()]), value);
        let filter = PushedFilter::typed(Arc::new(Every), expr);
        let batches = run_filtered(&table, None, vec![filter]).await.unwrap();
        assert_eq!(texts(&batches), "5c5");
    }
}

#[tokio::test]
async fn bad_ranges_are_refused_with_paimons_words() {
    let cases = [
        (
            "four,one",
            "Tag end one with snapshot id 1 should be >= tag start four with snapshot id 4",
        ),
        ("one,4", "Didn't find two tags for start 'one' and end '4'"),
        ("1 , 2", "Didn't find two tags for start '1 ' and end ' 2'"),
        (
            "4,1",
            "Ending snapshotId should >= starting snapshotId 1. [4]",
        ),
        (
            "1,99",
            "snapshotId range [1, 99] is out of available snapshotId range [1, 4].",
        ),
        (
            "-1,2",
            "snapshotId range [-1, 2] is out of available snapshotId range [1, 4].",
        ),
    ];
    for (range, message) in cases {
        let error = open("inc", &[(BETWEEN, range)])
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(message), "{error}");
    }
    let from_zero = open("inc", &[(BETWEEN, "0,4"), (MODE, "diff")]).await;
    assert!(from_zero.is_err());
    let both = open("inc", &[(BETWEEN, "1,2"), ("scan.snapshot-id", "1")]).await;
    assert_eq!(
        both.unwrap_err().error_class(),
        ErrorClass::MultipleTimeTravelSpec
    );
}
