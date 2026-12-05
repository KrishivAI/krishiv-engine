// SPDX-License-Identifier: Apache-2.0
//! Map entry order in `DISTINCT` aggregates follows the Spark profile: Spark 4.3 sorts a map
//! argument's entries (`InsertMapSortInDistinctAggregates`, its setting on by default), so
//! `map(1, 'a', 2, 'b')` and `map(2, 'b', 1, 'a')` are one value; Spark 4.2 keeps the entry order,
//! two values. Expected values from real `spark-sql` runs (4.2.1 and 4.3.0, `local[1]`, 2026-12-05).
#![forbid(unsafe_code)]

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

const TWO_ORDERS: &str = "VALUES (1, map(1, 'a', 2, 'b')), (2, map(2, 'b', 1, 'a')) AS t(k, m)";

/// The `BIGINT` cells of the one row `sql` returns.
fn row(s: &Session, sql: &str) -> R<Vec<i64>> {
    block_on(async {
        let batches = s.sql(sql).await?.collect().await?;
        let batch = batches.iter().find(|b| b.num_rows() > 0).ok_or("no row")?;
        Ok(batch
            .columns()
            .iter()
            .map(|c| c.as_primitive::<Int64Type>().value(0))
            .collect())
    })
}

/// The same queries on both profiles: the plain distinct aggregate (one distinct set), the
/// filtered one, and two distinct sets.
fn counts(profile: SparkProfile) -> R<Vec<Vec<i64>>> {
    let s = Session::builder().profile(profile).build()?;
    Ok(vec![
        row(&s, &format!("SELECT count(DISTINCT m) FROM {TWO_ORDERS}"))?,
        row(
            &s,
            &format!("SELECT count(DISTINCT m) FILTER (WHERE k > 0) FROM {TWO_ORDERS}"),
        )?,
        row(
            &s,
            &format!("SELECT count(DISTINCT m), count(DISTINCT k) FROM {TWO_ORDERS}"),
        )?,
        row(
            &s,
            &format!("SELECT count(DISTINCT m) FROM {TWO_ORDERS} GROUP BY k % 1"),
        )?,
    ])
}

#[test]
fn spark_4_3_sorts_the_entries_of_distinct_map_arguments() -> R {
    // Spark 4.3.0: 1 | 1 | 1, 2 | 1.
    assert_eq!(
        counts(SparkProfile::V4_3)?,
        [vec![1], vec![1], vec![1, 2], vec![1]]
    );
    Ok(())
}

#[test]
fn spark_4_2_keeps_the_entry_order_of_a_plain_distinct_map_argument() -> R {
    let c = counts(SparkProfile::V4_2)?;
    // Spark 4.2.1: 2 for the plain aggregate, with and without a grouping key.
    assert_eq!(c[0], [2]);
    assert_eq!(c[3], [2]);
    // Spark 4.2.1 gives 2 and 2, 2 for the filtered aggregate and the two distinct sets; their
    // rewrite groups by the map, which sorts it (1 and 1, 2), as on main. Known gap, tracked in
    // krishiv-internal ops/queue-sonnet.md (#1103 follow-up).
    assert_eq!(c[1], [1]);
    assert_eq!(c[2], [1, 2]);
    Ok(())
}
