// SPDX-License-Identifier: Apache-2.0
//! `first`, `last` and `any_value` over array, struct and map values, (QA3-22; `dropDuplicates(subset)` plans as `first`): the row is kept, as Spark keeps it.
#![forbid(unsafe_code)]

use arrow_array::Array;
use futures::executor::block_on;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Every row of `sql`, each column cast to a string (`NULL` for a NULL).
fn rows(s: &Session, sql: &str) -> R<Vec<Vec<String>>> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let mut out = Vec::new();
    for b in &batches {
        let cols = b
            .columns()
            .iter()
            .map(|c| arrow_cast::cast(c, &arrow_schema::DataType::Utf8))
            .collect::<Result<Vec<_>, _>>()?;
        for i in 0..b.num_rows() {
            out.push(
                cols.iter()
                    .map(|c| {
                        let c = arrow_array::cast::as_string_array(c);
                        if c.is_null(i) {
                            "NULL".to_owned()
                        } else {
                            c.value(i).to_owned()
                        }
                    })
                    .collect(),
            );
        }
    }
    Ok(out)
}

#[test]
fn picked_nested_values_are_the_right_rows() -> R {
    let s = Session::new()?;
    let src = "(select * from values (1, array(1)), (1, array(2)), (2, array(3)) x(g, v))";
    assert_eq!(
        strings(
            &s,
            &format!("select cast(first(v) as string) from {src} group by g")
        )?,
        ["[1]", "[3]"]
    );
    assert_eq!(
        strings(
            &s,
            &format!("select cast(last(v) as string) from {src} group by g")
        )?,
        ["[2]", "[3]"]
    );
    assert_eq!(
        strings(
            &s,
            "select cast(first(v) as string) from (select 1 c, map('a', 1) v) group by c"
        )?,
        ["{a -> 1}"]
    );
    assert_eq!(
        strings(
            &s,
            "select cast(first(v) as string) from (select 1 c, named_struct('a', 1) v) group by c"
        )?,
        ["{1}"]
    );
    Ok(())
}

#[test]
fn nested_values_are_picked() -> R {
    let s = Session::new()?;
    // `any_value` over one row is that row's value; NULL picks stay NULL.
    for (q, want) in [
        (
            "select c, cast(first(v) as string), cast(last(v) as string), cast(first(v, true) as string) from \
             (select 1 c, array(n) v from values (1),(2) x(n)) group by c",
            vec!["1", "[1]", "[2]", "[1]"],
        ),
        (
            "select c, cast(any_value(v) as string) from (select 1 c, array(7) v) group by c",
            vec!["1", "[7]"],
        ),
        (
            "select c, cast(first(v) as string) from (select 1 c, named_struct('a',1) v) group by c",
            vec!["1", "{1}"],
        ),
        (
            "select c, cast(first(v) as string) from (select 1 c, map('a', 1) v) group by c",
            vec!["1", "{a -> 1}"],
        ),
        (
            "select c, first(v), last(v) from (select 1 c, null v) group by c",
            vec!["1", "NULL", "NULL"],
        ),
    ] {
        assert_eq!(rows(&s, q)?, [want], "{q}");
    }
    Ok(())
}

/// The one-column result of `sql` as strings (`NULL` for a NULL).
fn strings(s: &Session, sql: &str) -> R<Vec<String>> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let mut out = Vec::new();
    for b in &batches {
        let col = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8)?;
        let col = arrow_array::cast::as_string_array(&col);
        out.extend((0..col.len()).map(|i| {
            if col.is_null(i) {
                "NULL".to_owned()
            } else {
                col.value(i).to_owned()
            }
        }));
    }
    out.sort();
    Ok(out)
}

#[test]
fn max_by_and_min_by_take_nested_values() -> R {
    let s = Session::new()?;
    let src = "(select * from values (1, array(1), 5), (1, array(2, 3), 9), (1, cast(null as array<int>), 7), \
               (2, array(4), 1) x(g, v, o))";
    assert_eq!(
        strings(
            &s,
            &format!("select cast(max_by(v, o) as string) from {src} group by g")
        )?,
        ["[2, 3]", "[4]"]
    );
    assert_eq!(
        strings(
            &s,
            &format!("select cast(min_by(v, o) as string) from {src} group by g")
        )?,
        ["[1]", "[4]"]
    );
    // A NULL key never wins: the struct with a NULL field (key 8) does.
    assert_eq!(
        strings(
            &s,
            "select cast(max_by(named_struct('a', n), k) as string) from \
                     (select * from values (1, 3), (null, 8), (2, null) x(n, k))"
        )?,
        ["{null}"]
    );
    // A string key (the key column is a string view): not a running frame, so it works.
    assert_eq!(
        strings(
            &s,
            "select cast(max_by(v, k) as string) from (select * from values (array(1), 'a'), (array(2), 'b') x(v, k))"
        )?,
        ["[2]"]
    );
    assert_eq!(
        strings(
            &s,
            "select cast(min_by(v, k) as string) from (select * from values (1, array(1), 'a'), (1, array(2), 'b'), (2, array(3), 'c') x(g, v, k)) group by g"
        )?,
        ["[1]", "[3]"]
    );
    // A NULL value (not a struct with a NULL field) is a NULL result.
    assert_eq!(
        strings(
            &s,
            "select cast(max_by(v, k) as string) from (select * from values (array(1), 3), (cast(null as array<int>), 8) x(v, k))"
        )?,
        ["NULL"]
    );
    Ok(())
}
