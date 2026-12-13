// SPDX-License-Identifier: Apache-2.0
//! The `badRecord` of a `FAILFAST` `from_json` error is Spark's `InternalRow.toString` of the partial row;
//! the expected texts are a Spark 4.2.0 run's.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::Session;

#[test]
fn the_bad_record_is_the_partial_row_as_spark_prints_it() {
    let session = Session::new().unwrap();
    block_on(async {
        session
            .sql("set spark.sql.session.timeZone = UTC")
            .await?
            .collect()
            .await
    })
    .unwrap();
    for (value, schema, want) in [
        (r#""hé,y""#, "string", "[hé,y,null]"),
        ("true", "boolean", "[true,null]"),
        ("5", "tinyint", "[5,null]"),
        ("5", "bigint", "[5,null]"),
        ("1.5", "double", "[1.5,null]"),
        ("1e30", "double", "[1.0E30,null]"),
        ("0.00001", "float", "[1.0E-5,null]"),
        (r#""-Infinity""#, "double", "[-Infinity,null]"),
        ("1.5", "decimal(10,2)", "[1.50,null]"),
        ("0.000000000001", "decimal(38,18)", "[1.000000E-12,null]"),
        (r#""2024-02-03""#, "date", "[19756,null]"),
        (
            r#""2024-02-03T01:02:03.5Z""#,
            "timestamp",
            "[1706922123500000,null]",
        ),
        (
            r#""2024-02-03T01:02:03""#,
            "timestamp_ntz",
            "[1706922123000000,null]",
        ),
        (
            r#""INTERVAL \'1\' DAY""#,
            "interval day",
            "[86400000000,null]",
        ),
        (r#""INTERVAL \'1\' YEAR""#, "interval year", "[12,null]"),
        (r#""01:02:03""#, "time", "[3723000000000,null]"),
        (
            r#"{"x":1,"y":"q"}"#,
            "struct<x:int,y:string>",
            "[[1,q],null]",
        ),
        ("[1,null,3]", "array<int>", "[[1,null,3],null]"),
        (r#"["a","b"]"#, "array<string>", "[[a,b],null]"),
        (
            r#"{"k":1}"#,
            "map<string,int>",
            "[keys: [k], values: [1],null]",
        ),
        (r#"[{"x":1}]"#, "array<struct<x:int>>", "[[[1]],null]"),
    ] {
        let sql = format!(
            "select from_json('{{\"a\":{value},\"b\":\"zz\"}}', 'a {schema}, b int', map('mode', 'FAILFAST'))"
        );
        let error = block_on(async { session.sql(&sql).await?.collect().await }).unwrap_err();
        let bad = error
            .message_parameters()
            .iter()
            .find(|(k, _)| *k == "badRecord")
            .map(|(_, v)| v.clone());
        assert_eq!(bad.as_deref(), Some(want), "{schema}: {error}");
    }
}
