// SPDX-License-Identifier: Apache-2.0
//! The `approx_top_k` family under memory limits and over hostile sketch bytes (Fable review of
//! `p4/st-time-i2-functions` @ 746faf2f1: P1-1, P1-2, P2, P3-2).
#![forbid(unsafe_code)]

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use futures::executor::block_on;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The first column of every row as text, or the error's text.
fn run(s: &Session, sql: &str) -> Result<Vec<String>, String> {
    block_on(async {
        let frame = s.sql(sql).await.map_err(|e| e.to_string())?;
        let batches: Vec<RecordBatch> = frame.collect().await.map_err(|e| e.to_string())?;
        let mut rows = Vec::new();
        for b in &batches {
            let c = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8)
                .map_err(|e| e.to_string())?;
            let c = c.as_string::<i32>();
            rows.extend((0..c.len()).map(|i| c.value(i).to_owned()));
        }
        Ok(rows)
    })
}

/// P1-1: a group is charged the strings its sketch holds, not every string it read. Ten distinct 39-byte strings
/// over 2,000,000 rows were charged 78 MB and refused under 32 MiB.
#[test]
fn a_string_top_k_is_charged_what_its_sketch_holds() -> R {
    let s = Session::builder()
        .config("krishiv.memory.limit", "32m")
        .build()?;
    let rows = run(
        &s,
        "SELECT approx_top_k(concat('customer-name-padding-padding-padding-', cast(id % 10 as string)), 3, 100) \
         FROM range(2000000)",
    )?;
    assert_eq!(rows.len(), 1);
    assert!(rows[0].contains("200000"), "{rows:?}");
    Ok(())
}

/// The state of `approx_top_k_estimate` over a sketch given as bytes.
fn estimate_of(hex: &str) -> String {
    format!(
        "SELECT approx_top_k_estimate(named_struct('sketch', X'{hex}', 'maxItemsTracked', 10, 'itemDataType', \
         cast(null as bigint), 'itemDataTypeDDL', 'item bigint not null'), 2)"
    )
}

/// A non-empty sketch's hex from a raw header, with `bigint` items 0..n of count 1, then the NULL count.
fn raw_sketch(lg_max: u8, lg_cur: u8, n: i64) -> String {
    let mut b = vec![4, 1, 10, lg_max, lg_cur, 0, 0, 0];
    b.extend_from_slice(&n.to_le_bytes());
    b.extend_from_slice(&n.to_le_bytes());
    b.extend_from_slice(&0_i64.to_le_bytes());
    for _ in 0..n {
        b.extend_from_slice(&1_i64.to_le_bytes());
    }
    for v in 0..n {
        b.push(4);
        b.extend_from_slice(&v.to_le_bytes());
    }
    b.extend_from_slice(&0_i64.to_be_bytes());
    b.iter().map(|x| format!("{x:02X}")).collect()
}

/// P1-2 and P2: bytes that asked for a map of 2^26 slots (1.6 GB from 40 bytes), and a `lgMaxMapSize` of 0 that
/// panicked a task, are refused as undecodable sketches. Spark 4.2.0 fails on such bytes with a Java error.
#[test]
fn hostile_sketch_headers_are_refused_without_allocating_or_panicking() -> R {
    let s = Session::new()?;
    let huge = "04010A1A1A000000000000000000000000000000000000000000000000000000".to_owned()
        + "0000000000000000";
    for hex in [huge, raw_sketch(0, 3, 9)] {
        let error = run(&s, &estimate_of(&hex)).expect_err("refused");
        assert!(error.contains("do not decode"), "{error}");
        assert!(!error.contains("panicked"), "{error}");
    }
    // The same bytes through the aggregate merge path.
    let combine = format!(
        "SELECT approx_top_k_estimate(approx_top_k_combine(s), 2) FROM (SELECT named_struct('sketch', \
         if(id >= 0, X'{}', X''), 'maxItemsTracked', 10, 'itemDataType', cast(null as bigint), \
         'itemDataTypeDDL', 'item bigint not null') AS s FROM range(4))",
        raw_sketch(0, 3, 9)
    );
    let error = run(&s, &combine).expect_err("refused");
    assert!(!error.contains("panicked"), "{error}");
    Ok(())
}

/// P3-2: Spark 4.2.0 names the plan's (widened) type first: `"BIGINT" and "INT"`.
#[test]
fn a_union_of_two_item_types_names_them_as_spark() -> R {
    let s = Session::new()?;
    let error = run(
        &s,
        "SELECT approx_top_k_estimate(approx_top_k_combine(s), 2) FROM (SELECT approx_top_k_accumulate(id, 10) s \
         FROM range(3) UNION ALL SELECT approx_top_k_accumulate(cast(id as int), 10) s FROM range(3))",
    )
    .expect_err("two item types");
    assert!(
        error.contains("APPROX_TOP_K_SKETCH_TYPE_NOT_MATCH"),
        "{error}"
    );
    let (big, int) = (error.find("\"BIGINT\""), error.find("\"INT\""));
    assert!(matches!((big, int), (Some(b), Some(i)) if b < i), "{error}");
    Ok(())
}

/// Fable P2 (I2 @9b2b3b618): a sketch whose header asks for `2^21` slots over no items (40 bytes) cost
/// `approx_top_k_estimate` a 71 MB map per row, unreserved: 2,000 rows took 16 s at 1.1 GB peak under `256m`. The
/// estimate now reads such bytes without building the map; 500 rows under `64m` answer within seconds.
#[test]
fn an_estimate_over_large_headers_builds_no_map_per_row() -> R {
    let s = Session::builder()
        .config("krishiv.memory.limit", "64m")
        .build()?;
    let sketch = "04010A1515000000".to_owned() + &"00".repeat(32);
    let started = std::time::Instant::now();
    let rows = run(
        &s,
        &format!(
            "SELECT concat(count(*), ':', max(size(approx_top_k_estimate(named_struct('sketch', \
             if(id >= 0, X'{sketch}', X''), 'maxItemsTracked', 10, 'itemDataType', cast(null as string), \
             'itemDataTypeDDL', 'item string not null'), 2)))) FROM range(500)"
        ),
    )?;
    assert_eq!(rows, ["500:0"]);
    let took = started.elapsed();
    assert!(took < std::time::Duration::from_secs(5), "{took:?}");
    Ok(())
}
