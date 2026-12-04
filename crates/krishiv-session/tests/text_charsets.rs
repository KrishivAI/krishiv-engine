// SPDX-License-Identifier: Apache-2.0
//! Which charset names a CSV or JSON read takes, per Spark line and under
//! `spark.sql.legacy.javaCharsets`.
//!
//! Observed with Spark 3.5.9, 4.0.5, 4.1.4, 4.2.0 and 4.3.0: 3.5 takes any Java alias (`latin1`);
//! from 4.0 only Spark's own names, unless `spark.sql.legacy.javaCharsets` is set.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

/// An ISO-8859-1 CSV or JSON file of one value, in a directory of its own.
fn latin_file(format: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join(format!("f.{format}"));
    let content: &[u8] = if format == "csv" {
        b"x\xE9y\n"
    } else {
        b"{\"v\":\"x\xE9y\"}\n"
    };
    std::fs::write(&path, content).expect("write the file");
    (dir, path)
}

/// The `v` values of [`latin_file`] read with `encoding`.
fn values(s: &Session, format: &str, encoding: &str) -> Result<Vec<String>, KrishivError> {
    let (_dir, path) = latin_file(format);
    // JSON lines in these charsets need a `lineSep`, as in Spark.
    let line_sep = if format == "json" {
        ", lineSep '\\n'"
    } else {
        ""
    };
    let batches = block_on(async {
        s.sql(&format!(
            "CREATE OR REPLACE TEMPORARY VIEW t (v STRING) USING {format} \
             OPTIONS (path '{}', encoding '{encoding}'{line_sep})",
            path.display()
        ))
        .await?
        .collect()
        .await?;
        s.sql("SELECT v FROM t").await?.collect().await
    })?;
    Ok(batches
        .iter()
        .flat_map(|b| {
            let values = b.columns()[0].as_string_view();
            (0..b.num_rows()).map(|i| values.value(i).to_owned())
        })
        .collect())
}

#[test]
fn java_charset_names_follow_the_profile_and_the_legacy_switch() {
    for format in ["csv", "json"] {
        let old = Session::builder()
            .profile(SparkProfile::V3_5)
            .build()
            .expect("session");
        assert_eq!(
            values(&old, format, "latin1").expect("3.5 takes latin1"),
            ["x\u{e9}y"],
            "{format}"
        );
        let s = Session::builder().build().expect("session");
        assert_eq!(
            values(&s, format, "ISO-8859-1").expect("a Spark name"),
            ["x\u{e9}y"],
            "{format}"
        );
        let e = values(&s, format, "latin1").expect_err("not a Spark 4 name");
        assert_eq!(
            e.error_class(),
            ErrorClass::InvalidParameterValueCharset,
            "{e}"
        );
        block_on(async {
            s.sql("SET spark.sql.legacy.javaCharsets=true")
                .await?
                .collect()
                .await
        })
        .expect("set");
        assert_eq!(
            values(&s, format, "latin1").expect("the legacy switch"),
            ["x\u{e9}y"],
            "{format}"
        );
        // The Krishiv key, when set, decides for files: under 3.5, whose profile also turns
        // `spark.sql.legacy.javaCharsets` on (for `encode` and `decode`), `false` refuses `latin1`;
        // from 4.0 `false` wins over Spark's switch, `true` takes it without it.
        let set = |s: &Session, sql: &str| {
            block_on(async { s.sql(sql).await?.collect().await }).expect("set");
        };
        set(&old, "SET krishiv.io.text.javaCharsets=false");
        let e = values(&old, format, "latin1").expect_err("the Krishiv key is off");
        assert_eq!(
            e.error_class(),
            ErrorClass::InvalidParameterValueCharset,
            "{format}: {e}"
        );
        set(&s, "SET krishiv.io.text.javaCharsets=false");
        let e = values(&s, format, "latin1").expect_err("the Krishiv key is off");
        assert_eq!(
            e.error_class(),
            ErrorClass::InvalidParameterValueCharset,
            "{format}: {e}"
        );
        set(&s, "RESET spark.sql.legacy.javaCharsets");
        set(&s, "SET krishiv.io.text.javaCharsets=true");
        assert_eq!(
            values(&s, format, "latin1").expect("the Krishiv key is on"),
            ["x\u{e9}y"],
            "{format}"
        );
    }
}

/// A JSON string column under a profile: Jackson's text of a value up to 3.5 or with Spark's switch
/// off, an encoded surrogate up to 4.1 (Spark 3.5.7, 4.0.0, 4.1.0 and 4.2.1 runs).
#[test]
fn json_strings_follow_the_profile_and_sparks_switch() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("a.json");
    std::fs::write(
        &path,
        b"{\"v\":{ \"x\" : 1e2 }}\n{\"v\":\"\xed\xa0\x80\"}\n",
    )
    .expect("write");
    let read = |profile, switch: Option<&str>| {
        let s = Session::builder()
            .profile(profile)
            .build()
            .expect("session");
        let batches = block_on(async {
            if let Some(v) = switch {
                s.sql(&format!("SET spark.sql.json.enableExactStringParsing={v}"))
                    .await?
                    .collect()
                    .await?;
            }
            s.sql(&format!(
                "CREATE TABLE t (v STRING) USING json OPTIONS (path '{}')",
                path.display()
            ))
            .await?
            .collect()
            .await?;
            s.sql("SELECT v FROM t").await?.collect().await
        });
        let mut got: Vec<Option<String>> = batches
            .expect("read")
            .iter()
            .flat_map(|b| {
                let values = b.columns()[0].as_string_view();
                (0..b.num_rows()).map(|i| values.is_valid(i).then(|| values.value(i).to_owned()))
            })
            .collect();
        got.sort();
        got
    };
    let (exact, compact) = (r#"{ "x" : 1e2 }"#, r#"{"x":100.0}"#);
    for (profile, switch, want) in [
        (SparkProfile::V3_5, None, [Some("?"), Some(compact)]),
        (SparkProfile::V3_5, Some("true"), [Some("?"), Some(exact)]),
        (SparkProfile::V4_1, None, [Some("?"), Some(exact)]),
        (SparkProfile::V4_2, None, [None, Some(exact)]),
        (SparkProfile::V4_2, Some("false"), [None, Some(compact)]),
    ] {
        let want = want.map(|v| v.map(str::to_owned));
        assert_eq!(read(profile, switch), want, "{profile:?} {switch:?}");
    }
}
