// SPDX-License-Identifier: Apache-2.0
//! `hash` and `xxhash64` of an argument holding a map (at the top, in an
//! array or in a struct, a NULL map too) are `DATATYPE_MISMATCH.HASH_MAP_TYPE`
//! unless `spark.sql.legacy.allowHashOnMapType` is set; one holding a
//! variant is `DATATYPE_MISMATCH.HASH_VARIANT_TYPE` whatever the switch, after
//! the map check. Expected values: Spark 4.2.0 runs (2026-12-09, Spark
//! Connect for the maps, `spark-sql` for the variants).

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
    let int = |sql: &str| {
        let a = one(&s, sql).unwrap();
        let a = a.as_primitive::<Int32Type>();
        assert!(a.is_valid(0), "{sql} is NULL");
        a.value(0)
    };
    assert_eq!(int("select hash(map(1,1))"), 245_521_047);
    assert_eq!(int("select hash(array(map(1,1)))"), 245_521_047);
    assert_eq!(int("select hash(named_struct('a',map(1,1)))"), 245_521_047);
    assert_eq!(int("select hash(cast(null as map<int,int>))"), 42);
    assert_eq!(int("select hash(map(1,1), map(1,1))"), 902_231_825);
    let long = |sql: &str| {
        let a = one(&s, sql).unwrap();
        let a = a.as_primitive::<Int64Type>();
        assert!(a.is_valid(0), "{sql} is NULL");
        a.value(0)
    };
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
    // The seed runs through both arguments, as through the key and value of `hash(map(1,1))`'s oracle.
    assert!(a.as_primitive::<Int32Type>().is_valid(0));
    assert_eq!(a.as_primitive::<Int32Type>().value(0), 245_521_047);
}

/// (call, Spark's SQL text of the call in the message): a variant at the top,
/// in an array, a struct or a map value, a NULL variant too.
const VARIANT_REFUSED: [(&str, &str); 6] = [
    ("hash(parse_json('1'))", "\"hash(parse_json(1))\""),
    ("xxhash64(parse_json('1'))", "\"xxhash64(parse_json(1))\""),
    (
        "hash(array(parse_json('1')))",
        "\"hash(array(parse_json(1)))\"",
    ),
    (
        "hash(named_struct('v', parse_json('1')))",
        "\"hash(named_struct(v, parse_json(1)))\"",
    ),
    (
        "hash(cast(null as variant))",
        "\"hash(CAST(NULL AS VARIANT))\"",
    ),
    (
        "hash(map(1, parse_json('1')))",
        "\"hash(map(1, parse_json(1)))\"",
    ),
];

/// A map and a variant in one argument, in two arguments, in one map.
const BOTH: [&str; 3] = [
    "hash(named_struct('a', map(1,1), 'v', parse_json('1')))",
    "hash(parse_json('1'), map(1,1))",
    "hash(map(1, parse_json('1')))",
];

fn assert_refused(s: &Session, call: &str, class: ErrorClass, sql: Option<&str>) {
    let r = one(s, &format!("select {call}"));
    assert!(r.is_err(), "{call}: not refused");
    let Err(e) = r else { return };
    assert_eq!(e.error_class(), class, "{call}: {e}");
    let m = e.to_string();
    if let Some(sql) = sql {
        assert!(m.contains(sql), "{call}: {m}");
    }
    let name = call.split('(').next().unwrap_or(call);
    assert!(m.contains(&format!("`{name}`")), "{call}: {m}");
}

#[test]
fn a_variant_argument_is_refused_whatever_the_switch() {
    let s = Session::new().unwrap();
    for on in ["false", "true"] {
        one(&s, &format!("set spark.sql.legacy.allowHashOnMapType={on}")).unwrap();
        for (call, sql) in VARIANT_REFUSED {
            // A variant in a map is a map first while the switch is off.
            let class = if on == "false" && call.contains("map(") {
                ErrorClass::DatatypeMismatchHashMapType
            } else {
                ErrorClass::DatatypeMismatchHashVariantType
            };
            assert_refused(&s, call, class, Some(sql));
        }
    }
}

#[test]
fn the_map_check_comes_before_the_variant_check() {
    let s = Session::new().unwrap();
    for call in BOTH {
        assert_refused(&s, call, ErrorClass::DatatypeMismatchHashMapType, None);
    }
    one(&s, "set spark.sql.legacy.allowHashOnMapType=true").unwrap();
    for call in BOTH {
        assert_refused(&s, call, ErrorClass::DatatypeMismatchHashVariantType, None);
    }
}
