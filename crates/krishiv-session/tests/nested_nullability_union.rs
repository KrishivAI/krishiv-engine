// SPDX-License-Identifier: Apache-2.0
//! R1-D-16: rows that differ only in nested nullability under ANSI off are two rows in `VALUES` and
//! `UNION ALL`, not an `INTERNAL_ERROR`.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;

/// The rows of `sql`'s single column as text (NULL as `NULL`), sorted: `UNION ALL` fixes no order.
fn rows(s: &Session, sql: &str) -> Vec<String> {
    let batches = block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    let options = arrow_cast::display::FormatOptions::default().with_null("NULL");
    let mut out = Vec::new();
    for b in &batches {
        let f =
            arrow_cast::display::ArrayFormatter::try_new(b.column(0).as_ref(), &options).unwrap();
        out.extend((0..b.num_rows()).map(|i| f.value(i).to_string()));
    }
    out.sort();
    out
}

#[test]
fn nested_nullability_differences_give_rows_with_ansi_off() -> Result<(), KrishivError> {
    let s = Session::new()?;
    s.conf().set("spark.sql.ansi.enabled", "false")?;
    let arrays = ["[1, 2]", "[NULL, 1]"];
    let structs = ["{a: 1}", "{a: NULL}"];
    for (sql, want) in [
        (
            "select v from values (array(1,2)),(array(cast(null as int),1)) t(v)",
            arrays,
        ),
        (
            "select array(1,2) v union all select array(cast(null as int),1)",
            arrays,
        ),
        (
            "select v from values (named_struct('a',1)),(named_struct('a',cast(null as int))) t(v)",
            structs,
        ),
        (
            "select named_struct('a',1) v union all select named_struct('a',cast(null as int))",
            structs,
        ),
    ] {
        assert_eq!(rows(&s, sql), want, "{sql}");
    }
    Ok(())
}
