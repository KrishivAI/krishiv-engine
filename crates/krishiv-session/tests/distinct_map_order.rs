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
        let total: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        if total != 1 {
            return Err(format!("{sql}: expected one row, got {total}").into());
        }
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
    counts_in(&Session::builder().profile(profile).build()?)
}

/// [`counts`] in a session already set up.
fn counts_in(s: &Session) -> R<Vec<Vec<i64>>> {
    Ok(vec![
        row(s, &format!("SELECT count(DISTINCT m) FROM {TWO_ORDERS}"))?,
        row(
            s,
            &format!("SELECT count(DISTINCT m) FILTER (WHERE k > 0) FROM {TWO_ORDERS}"),
        )?,
        row(
            s,
            &format!("SELECT count(DISTINCT m), count(DISTINCT k) FROM {TWO_ORDERS}"),
        )?,
        row(
            s,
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
fn spark_4_2_keeps_the_entry_order_of_distinct_map_arguments() -> R {
    // Spark 4.2.1: 2 | 2 | 2, 2 | 2. The filtered aggregate and the two distinct sets go through
    // the distinct rewrite, whose first aggregate groups by the map in entry order.
    assert_eq!(
        counts(SparkProfile::V4_2)?,
        [vec![2], vec![2], vec![2, 2], vec![2]]
    );
    Ok(())
}

#[test]
fn spark_4_3_with_the_setting_off_keeps_the_entry_order() -> R {
    // Spark 4.3.0 with `spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled=false`
    // gives 4.2.1's numbers (golden `distinct-map-aggregates` cases 21-23).
    let s = Session::builder().profile(SparkProfile::V4_3).build()?;
    block_on(async {
        s.sql("SET spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled=false")
            .await?
            .collect()
            .await
    })?;
    assert_eq!(counts_in(&s)?, [vec![2], vec![2], vec![2, 2], vec![2]]);
    // And on again: sorted.
    block_on(async {
        s.sql("SET spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled=true")
            .await?
            .collect()
            .await
    })?;
    assert_eq!(counts_in(&s)?, [vec![1], vec![1], vec![1, 2], vec![1]]);
    Ok(())
}

/// The `BIGINT` cells of every row `sql` returns, in order.
fn rows(s: &Session, sql: &str) -> R<Vec<Vec<i64>>> {
    block_on(async {
        let batches = s.sql(sql).await?.collect().await?;
        let mut out = Vec::new();
        for b in &batches {
            for r in 0..b.num_rows() {
                out.push(
                    b.columns()
                        .iter()
                        .map(|c| c.as_primitive::<Int64Type>().value(r))
                        .collect(),
                );
            }
        }
        Ok(out)
    })
}

const GROUPED: &str = "VALUES (2, map('a', 1, 'b', 2), 1), (2, map('b', 2, 'a', 1), 1), \
    (1, map('a', 1, 'b', 2), 1), (1, map('a', 3), 2) AS d(g, m, id)";

/// Where maps keep their entry order (Spark 4.2, or 4.3 with the setting off), a distinct
/// argument that is a grouping column still compares as the key, sorted: Spark's
/// `InsertMapSortInAggregate` puts the key's sorted alias in its place. A computed key is not
/// matched. Spark 4.2.1 and 4.3.0 (setting off) give the same rows (`local[1]`, 2026-12-06).
fn grouped(s: &Session) -> R<Vec<Vec<Vec<i64>>>> {
    let mut sorted_maps = rows(
        s,
        &format!("SELECT COUNT(DISTINCT map('k', m)) FROM {GROUPED} GROUP BY map('k', m)"),
    )?;
    sorted_maps.sort();
    Ok(vec![
        rows(
            s,
            &format!(
                "SELECT COUNT(DISTINCT m) FROM {GROUPED} GROUP BY m ORDER BY element_at(m, 'a')"
            ),
        )?,
        rows(
            s,
            &format!("SELECT COUNT(DISTINCT m) FROM {GROUPED} GROUP BY g ORDER BY g"),
        )?,
        rows(
            s,
            &format!(
                "SELECT COUNT(DISTINCT m), COUNT(DISTINCT id) FROM {GROUPED} GROUP BY m \
                 ORDER BY element_at(m, 'a')"
            ),
        )?,
        rows(
            s,
            &format!(
                "SELECT COUNT(DISTINCT m) FILTER (WHERE id > 0) FROM {GROUPED} GROUP BY m \
                 ORDER BY element_at(m, 'a')"
            ),
        )?,
        rows(
            s,
            &format!("SELECT COUNT(DISTINCT m, g) FROM {GROUPED} GROUP BY id, m ORDER BY id"),
        )?,
        sorted_maps,
        rows(
            s,
            &format!(
                "SELECT COUNT(DISTINCT m) FROM {GROUPED} GROUP BY g, m \
                 ORDER BY g, element_at(m, 'a')"
            ),
        )?,
    ])
}

fn grouped_expected() -> Vec<Vec<Vec<i64>>> {
    vec![
        vec![vec![1], vec![1]],
        vec![vec![2], vec![2]],
        vec![vec![1, 1], vec![1, 1]],
        vec![vec![1], vec![1]],
        vec![vec![2], vec![1]],
        vec![vec![1], vec![2]],
        vec![vec![1], vec![1], vec![1]],
    ]
}

#[test]
fn a_grouping_column_argument_compares_sorted_under_spark_4_2() -> R {
    let s = Session::builder().profile(SparkProfile::V4_2).build()?;
    assert_eq!(grouped(&s)?, grouped_expected());
    Ok(())
}

#[test]
fn a_grouping_column_argument_compares_sorted_with_the_setting_off() -> R {
    let s = Session::builder().profile(SparkProfile::V4_3).build()?;
    block_on(async {
        s.sql("SET spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled=false")
            .await?
            .collect()
            .await
    })?;
    assert_eq!(grouped(&s)?, grouped_expected());
    Ok(())
}

/// A correlated subquery's rebuilt aggregate keeps the entry order of its distinct map argument
/// (Spark 4.2.1 and 4.3.0 with the setting off, real runs 2026-12-10: q3 2, q4 2, q6 2, q7 one row).
fn correlated(s: &Session) -> R<Vec<Vec<i64>>> {
    const D: &str = "(SELECT * FROM VALUES (1, map('a',1,'b',2)), (1, map('b',2,'a',1)), \
                     (1, map('a',1,'b',2)) AS d(g, m))";
    let q = [
        format!(
            "SELECT (SELECT count(DISTINCT m) FROM {D} d WHERE d.g = o.g) FROM VALUES (1) AS o(g)"
        ),
        format!(
            "SELECT c FROM VALUES (1) AS o(g), LATERAL \
             (SELECT count(DISTINCT m) c FROM {D} d WHERE d.g = o.g)"
        ),
        format!(
            "SELECT (SELECT count(DISTINCT m) FROM {D} d WHERE d.g = o.g GROUP BY g) \
             FROM VALUES (1) AS o(g)"
        ),
        format!(
            "SELECT CAST(o.g AS BIGINT) FROM VALUES (1) AS o(g) \
             WHERE (SELECT count(DISTINCT m) FROM {D} d WHERE d.g = o.g) = 2"
        ),
    ];
    q.iter().map(|sql| row(s, sql)).collect()
}

#[test]
fn a_correlated_subquery_keeps_the_entry_order_of_distinct_map_arguments() -> R {
    let expected = [vec![2], vec![2], vec![2], vec![1]];
    assert_eq!(
        correlated(&Session::builder().profile(SparkProfile::V4_2).build()?)?,
        expected
    );
    let s = Session::builder().profile(SparkProfile::V4_3).build()?;
    block_on(async {
        s.sql("SET spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled=false")
            .await?
            .collect()
            .await
    })?;
    assert_eq!(correlated(&s)?, expected);
    Ok(())
}

/// A distinct argument that is a grouping column stays sorted when another distinct argument is
/// a map off the key (Spark 4.2.1 and 4.3.0 with the setting off, real runs 2026-12-10:
/// q1 2, q2 1 and 2, q8 1 and 2; the two review queries 2 and 3).
fn key_beside_off_key(s: &Session) -> R<Vec<Vec<Vec<i64>>>> {
    const D: &str = "(SELECT * FROM VALUES (map('a',1,'b',2), map('x',1,'y',2)), \
                     (map('b',2,'a',1), map('x',1,'y',2)), \
                     (map('a',1,'b',2), map('y',2,'x',1)) AS d(m, m2))";
    let mut out = Vec::new();
    for sql in [
        format!("SELECT count(DISTINCT m), count(DISTINCT m2) FROM {D} GROUP BY m"),
        format!(
            "SELECT count(DISTINCT m) FILTER (WHERE m2 IS NOT NULL), count(DISTINCT m2) \
             FROM {D} GROUP BY m"
        ),
        format!("SELECT count(DISTINCT m, m2) FROM {D} GROUP BY m"),
        // The expansion declines these (a lateral alias, a window): the plain plan keeps the key-equal
        // argument inside the boundary (Spark 2 and 3, real runs 2026-12-11).
        format!("SELECT count(DISTINCT m, m2) AS c, c + 1 FROM {D} GROUP BY m"),
        format!("SELECT count(DISTINCT m, m2), sum(count(*)) OVER () FROM {D} GROUP BY m"),
    ] {
        let mut r = rows(s, &sql)?;
        r.sort();
        out.push(r);
    }
    Ok(out)
}

#[test]
fn a_key_argument_stays_sorted_beside_an_off_key_map_argument() -> R {
    let on_42 = Session::builder().profile(SparkProfile::V4_2).build()?;
    let off_43 = Session::builder().profile(SparkProfile::V4_3).build()?;
    block_on(async {
        off_43
            .sql("SET spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled=false")
            .await?
            .collect()
            .await
    })?;
    for s in [&on_42, &off_43] {
        let got = key_beside_off_key(s)?;
        assert_eq!(
            got,
            [
                vec![vec![1, 2]],
                vec![vec![1, 2]],
                vec![vec![2]],
                vec![vec![2, 3]],
                vec![vec![2, 3]],
            ],
            "{got:?}"
        );
    }
    Ok(())
}
