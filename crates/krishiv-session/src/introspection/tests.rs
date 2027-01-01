// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the introspection helpers.

use super::*;

#[test]
fn tree_string_prints_nested_types_as_print_schema() {
    use krishiv_types::{ArrayType, MapType, StructField, StructType};
    let array = DataType::Array(Arc::new(ArrayType::new(DataType::Integer, true)));
    let inner = DataType::Struct(StructType::new([StructField::new(
        "x",
        DataType::Long,
        false,
    )]));
    let map = DataType::Map(Arc::new(MapType::new(DataType::String, inner, true)));
    let tree = tree_string(&[
        ("a", &array, false),
        ("m", &map, true),
        ("s", &DataType::String, true),
    ]);
    assert_eq!(
        tree,
        "root\n \
         |-- a: array (nullable = false)\n \
         |    |-- element: integer (containsNull = true)\n \
         |-- m: map (nullable = true)\n \
         |    |-- key: string\n \
         |    |-- value: struct (valueContainsNull = true)\n \
         |    |    |-- x: long (nullable = false)\n \
         |-- s: string (nullable = true)\n"
    );
    assert_eq!(
        simple_string(&[
            ("Table".to_owned(), "t".to_owned()),
            ("Bare".to_owned(), String::new())
        ]),
        "Table: t\nBare"
    );
}

#[test]
fn patterns_follow_spark() {
    assert!(matches("show_t*", "SHOW_T1"));
    assert!(matches("a|b*", "bcd"));
    assert!(!matches("a|b*", "cd"));
    assert!(matches("*", ""));
}

#[test]
fn creation_times_print_like_spark() {
    assert_eq!(created_time(0), "Thu Jan 01 00:00:00 UTC 1970");
    assert_eq!(
        created_time(1_793_330_012_000),
        "Fri Oct 30 03:13:32 UTC 2026"
    );
}
