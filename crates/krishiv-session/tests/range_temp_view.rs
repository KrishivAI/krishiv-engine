// SPDX-License-Identifier: Apache-2.0
//! A temporary view over `range()` can be queried (SQL-25: it failed with
//! `INTERNAL_ERROR attribute #0 is not an input column`).
#![forbid(unsafe_code)]

use futures::executor::block_on;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[test]
fn a_temp_view_over_range_is_queryable() -> R {
    let s = Session::new()?;
    block_on(s.sql("CREATE TEMPORARY VIEW v AS SELECT id * 2 AS a FROM range(5)"))?;
    let batches = block_on(block_on(s.sql("SELECT a FROM v ORDER BY a"))?.collect())?;
    let rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
    assert_eq!(rows, 5);
    Ok(())
}

#[test]
fn a_dataframe_temp_view_over_range_is_queryable() -> R {
    let s = Session::new()?;
    block_on(
        block_on(s.sql("SELECT id * 2 AS a FROM range(5)"))?.create_or_replace_temp_view("v"),
    )?;
    let batches = block_on(block_on(s.sql("SELECT a FROM v ORDER BY a"))?.collect())?;
    let rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
    assert_eq!(rows, 5);
    Ok(())
}

/// BLOG1-16: two `createOrReplaceTempView` views over `range()` of different
/// sizes, combined by JOIN, CROSS JOIN and UNION ALL.
#[test]
fn temp_views_over_ranges_of_different_sizes_combine() -> R {
    let s = Session::new()?;
    block_on(block_on(s.sql("SELECT id AS k FROM range(4)"))?.create_or_replace_temp_view("a"))?;
    block_on(block_on(s.sql("SELECT id AS k FROM range(3)"))?.create_or_replace_temp_view("b"))?;
    for (q, want) in [
        ("SELECT a.k FROM a JOIN b ON a.k = b.k", 3),
        ("SELECT a.k FROM a CROSS JOIN b", 12),
        ("SELECT k FROM a UNION ALL SELECT k FROM b", 7),
    ] {
        let batches = block_on(block_on(s.sql(q))?.collect())?;
        let rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(rows, want, "{q}");
    }
    Ok(())
}

/// Two built `range` frames carry the leaf id of their builder; a cross join and a union of them
/// still resolve (the leaf keeps its id and the join or set operation renumbers one side).
#[test]
fn built_ranges_combine() -> R {
    let s = Session::new()?;
    let (a, b) = (s.range(0, 4, 1, None), s.range(0, 3, 1, None));
    for (df, want) in [(a.cross_join(&b), 12), (a.union(&b), 7)] {
        let batches = block_on(df.collect())?;
        let rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(rows, want);
    }
    Ok(())
}
