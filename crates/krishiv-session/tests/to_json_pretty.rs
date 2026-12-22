// SPDX-License-Identifier: Apache-2.0
//! `to_json` with `pretty` and `writeNonAsciiCharacterAsCodePoint`: the text
//! Spark 4.3.0 writes (a `spark-shell` run, `apache/spark:4.3.0`), which is
//! Jackson's `DefaultPrettyPrinter` (QA3-12).
#![cfg(test)]
#![forbid(unsafe_code)]

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The one string `sql` returns.
fn one(s: &Session, sql: &str) -> R<String> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let b = batches.iter().find(|b| b.num_rows() > 0).ok_or("no rows")?;
    let c = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8)?;
    Ok(c.as_string::<i32>().value(0).to_owned())
}

/// Each case: the statement and what Spark 4.3.0 answers.
#[test]
fn pretty_json_is_what_spark_writes() -> R {
    let s = Session::new()?;
    let cases: &[(&str, &str)] = &[
        (
            "select to_json(map('b',2,'a',1), map('pretty','true'))",
            "{\n  \"b\" : 2,\n  \"a\" : 1\n}",
        ),
        (
            "select to_json(named_struct('a',1,'b',array(1,2,3),'c',named_struct('d','x','e',array()),'f',map('k',1),'g',cast(null as int)), map('pretty','true'))",
            "{\n  \"a\" : 1,\n  \"b\" : [ 1, 2, 3 ],\n  \"c\" : {\n    \"d\" : \"x\",\n    \"e\" : [ ]\n  },\n  \"f\" : {\n    \"k\" : 1\n  }\n}",
        ),
        (
            "select to_json(array(1,2,3), map('pretty','true'))",
            "[ 1, 2, 3 ]",
        ),
        (
            "select to_json(array(named_struct('a',1),named_struct('a',2)), map('pretty','true'))",
            "[ {\n  \"a\" : 1\n}, {\n  \"a\" : 2\n} ]",
        ),
        (
            "select to_json(array(array(1,2),array(3)), map('pretty','true'))",
            "[ [ 1, 2 ], [ 3 ] ]",
        ),
        ("select to_json(array(), map('pretty','true'))", "[ ]"),
        (
            "select to_json(named_struct('a',named_struct()), map('pretty','true'))",
            "{\n  \"a\" : { }\n}",
        ),
        ("select to_json(map(), map('pretty','true'))", "{ }"),
        (
            "select to_json(named_struct('a','x\\ny','b',1.5d,'c',cast(1 as decimal(5,2)),'t',timestamp'2020-01-02 03:04:05'), map('pretty','true'))",
            "{\n  \"a\" : \"x\\ny\",\n  \"b\" : 1.5,\n  \"c\" : 1.00,\n  \"t\" : \"2020-01-02T03:04:05.000Z\"\n}",
        ),
        (
            "select to_json(named_struct('a',1,'b',cast(null as int)), map('pretty','true','ignoreNullFields','false'))",
            "{\n  \"a\" : 1,\n  \"b\" : null\n}",
        ),
        (
            "select to_json(named_struct('a',1), map('pretty','false'))",
            "{\"a\":1}",
        ),
        (
            "select to_json(named_struct('a',array(named_struct('x',1,'y',array(2,3)),named_struct('x',4,'y',array())),'b',2), map('pretty','true'))",
            "{\n  \"a\" : [ {\n    \"x\" : 1,\n    \"y\" : [ 2, 3 ]\n  }, {\n    \"x\" : 4,\n    \"y\" : [ ]\n  } ],\n  \"b\" : 2\n}",
        ),
        (
            "select to_json(array(map('k',named_struct('p',1))), map('pretty','true'))",
            "[ {\n  \"k\" : {\n    \"p\" : 1\n  }\n} ]",
        ),
        (
            "select to_json(named_struct('b',1,'a',named_struct('d',1,'c',2)), map('pretty','true','sortKeys','true'))",
            "{\n  \"a\" : {\n    \"c\" : 2,\n    \"d\" : 1\n  },\n  \"b\" : 1\n}",
        ),
        (
            "select to_json(map(named_struct('a',1,'b',2),1), map('pretty','true'))",
            "{\n  \"[1,2]\" : 1\n}",
        ),
        (
            "select to_json(named_struct('a',cast(null as int)), map('pretty','true'))",
            "{ }",
        ),
        (
            "select to_json(array(1,null), map('pretty','true'))",
            "[ 1, null ]",
        ),
        (
            "select to_json(map('a',null), map('pretty','true'))",
            "{\n  \"a\" : null\n}",
        ),
        (
            "select to_json(named_struct('a',parse_json('{\"x\":[1,2]}')), map('pretty','true'))",
            "{\n  \"a\" : {\"x\":[1,2]}\n}",
        ),
        // Option names are case-insensitive.
        (
            "select to_json(named_struct('a','x'), map('PRETTY','true'))",
            "{\n  \"a\" : \"x\"\n}",
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(&one(&s, sql)?, want, "{sql}");
    }
    Ok(())
}

#[test]
fn non_ascii_characters_are_written_as_code_point_escapes() -> R {
    let s = Session::new()?;
    let cases: &[(&str, &str)] = &[
        (
            "select to_json(named_struct('a','é€𝄞'), map('writeNonAsciiCharacterAsCodePoint','true'))",
            "{\"a\":\"\\u00E9\\u20AC\\uD834\\uDD1E\"}",
        ),
        (
            "select to_json(map('é€','é'), map('writeNonAsciiCharacterAsCodePoint','true'))",
            "{\"\\u00E9\\u20AC\":\"\\u00E9\"}",
        ),
        (
            "select to_json(named_struct('a','é€𝄞'), map('writeNonAsciiCharacterAsCodePoint','true','pretty','true'))",
            "{\n  \"a\" : \"\\u00E9\\u20AC\\uD834\\uDD1E\"\n}",
        ),
        (
            "select to_json(named_struct('a',1), map('writeNonAsciiCharacterAsCodePoint','true'))",
            "{\"a\":1}",
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(&one(&s, sql)?, want, "{sql}");
    }
    Ok(())
}

#[test]
fn a_value_that_is_not_a_boolean_is_refused() -> R {
    let s = Session::new()?;
    let e = block_on(async {
        s.sql("select to_json(named_struct('a',1), map('pretty','abc'))")
            .await?
            .collect()
            .await
    })
    .expect_err("Spark: IllegalArgumentException");
    assert_eq!(
        e.error_class(),
        krishiv_common::error::ErrorClass::KrishivInvalidFormatOptionValue
    );
    Ok(())
}
