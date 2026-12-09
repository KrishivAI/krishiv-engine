// SPDX-License-Identifier: Apache-2.0
//! `hash` and `xxhash64` of an argument holding a map (at the top, in an
//! array or in a struct, a NULL map too) are `DATATYPE_MISMATCH.HASH_MAP_TYPE`
//! unless `spark.sql.legacy.allowHashOnMapType` is set. Expected values: a
//! Spark 4.2.0 run (2026-12-09, Spark Connect).

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

fn one(session: &Session, sql: &str) -> Result<arrow_array::ArrayRef, KrishivError> {
    let b = block_on(async { session.sql(sql).await?.collect().await })?;
    Ok(std::sync::Arc::clone(b[0].column(0)))
}

/// (call, Spark's SQL text of the call in the message).
const REFUSED: [(&str, &str); 7] = [
    ("hash(map(1,1))", "\"hash(map(1, 1))\""),
    ("xxhash64(map(1,1))", "\"xxhash64(map(1, 1))\""),
    ("hash(array(map(1,1)))", "\"hash(array(map(1, 1)))\""),
    (
        "hash(named_struct('a',map(1,1)))",
        "\"hash(named_struct(a, map(1, 1)))\"",
    ),
    ("hash(cast(null as map<int,int>))", "\"hash(NULL)\""),
    ("xxhash64(1, map('a',1))", "\"xxhash64(1, map(a, 1))\""),
    ("hash(map(1,1), map(1,1))", "\"hash(map(1, 1), map(1, 1))\""),
];

#[test]
fn a_map_argument_is_refused_by_default() {
    let s = Session::new().unwrap();
    for (call, sql) in REFUSED {
        let e = one(&s, &format!("select {call}")).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::DatatypeMismatchHashMapType,
            "{call}: {e}"
        );
        let m = e.to_string();
        assert!(m.contains(sql), "{call}: {m}");
        let name = call.split('(').next().unwrap();
        assert!(m.contains(&format!("`{name}`")), "{call}: {m}");
    }
}

#[test]
fn the_legacy_switch_hashes_maps() {
    let s = Session::new().unwrap();
    one(&s, "set spark.sql.legacy.allowHashOnMapType=true").unwrap();
    let int = |sql: &str| one(&s, sql).unwrap().as_primitive::<Int32Type>().value(0);
    assert_eq!(int("select hash(map(1,1))"), 245_521_047);
    assert_eq!(int("select hash(array(map(1,1)))"), 245_521_047);
    assert_eq!(int("select hash(named_struct('a',map(1,1)))"), 245_521_047);
    assert_eq!(int("select hash(cast(null as map<int,int>))"), 42);
    assert_eq!(int("select hash(map(1,1), map(1,1))"), 902_231_825);
    let long = |sql: &str| one(&s, sql).unwrap().as_primitive::<Int64Type>().value(0);
    assert_eq!(long("select xxhash64(map(1,1))"), 9_083_826_852_238_114_423);
    assert_eq!(
        long("select xxhash64(1, map('a',1))"),
        -1_771_785_051_822_675_751
    );
    // Back off: refused again (the analysis is not served from a cache).
    one(&s, "set spark.sql.legacy.allowHashOnMapType=false").unwrap();
    let e = one(&s, "select hash(map(1,1))").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DatatypeMismatchHashMapType);
}

#[test]
fn a_map_free_argument_still_hashes() {
    let s = Session::new().unwrap();
    let a = one(&s, "select hash(array(1), named_struct('a', 1))").unwrap();
    assert!(!a.is_null(0));
}
