// SPDX-License-Identifier: Apache-2.0
//! `first`, `last` and `any_value` over array, struct and map values, (QA3-22; `dropDuplicates(subset)` plans as `first`): the row is kept, as Spark keeps it.
#![forbid(unsafe_code)]

use futures::executor::block_on;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn rows(s: &Session, sql: &str) -> R<usize> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
}

#[test]
fn nested_values_are_picked() -> R {
    let s = Session::new()?;
    for q in [
        "select c, first(v), last(v), any_value(v), first(v, true) from \
         (select 1 c, array(n) v from values (1),(2) x(n)) group by c",
        "select c, first(v) from (select 1 c, named_struct('a',1) v) group by c",
        "select c, first(v) from (select 1 c, map('a', 1) v) group by c",
        "select c, first(v), last(v) from (select 1 c, null v) group by c",
    ] {
        assert_eq!(rows(&s, q)?, 1, "{q}");
    }
    Ok(())
}
