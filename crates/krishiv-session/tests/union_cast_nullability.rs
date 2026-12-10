// SPDX-License-Identifier: Apache-2.0
//! A `UNION ALL` whose branch casts `array()` to the other branch's array type with ANSI off (found by
//! dbt-spark's `TestArrayConstruct`): Spark's cast of an `ARRAY<VOID>` is not nullable in any mode
//! (`Cast.forceNullable` is false from `NullType`), so both branches are non-null and the union runs.
//! The executor's cast called itself nullable in every non-ANSI mode, so the branches differed and the
//! query failed with `INTERNAL_ERROR` (union inputs of different physical types).
#![cfg(test)]

use arrow_array::RecordBatch;
use futures::executor::block_on;
use krishiv_session::Session;

fn run(s: &Session, sql: &str) -> Vec<RecordBatch> {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

const BODY: &str = "select 1 as id, array(1, 2, 3) as array_col union all \
                    select 2 as id, array() as array_col";

#[test]
fn a_union_over_an_empty_array_runs_with_ansi_off() {
    for ansi in ["false", "true"] {
        let s = Session::new().unwrap();
        run(&s, &format!("set spark.sql.ansi.enabled = {ansi}"));
        let out = run(&s, BODY);
        assert_eq!(rows(&out), 2, "ansi {ansi}");
        let field = out[0].schema().field(1).clone();
        assert!(!field.is_nullable(), "ansi {ansi}: {field:?}");
        run(&s, &format!("create or replace temporary view v as {BODY}"));
        let diff = run(
            &s,
            "select array_col, id from v except select array_col, id from v",
        );
        assert_eq!(rows(&diff), 0, "ansi {ansi}");
    }
}
