// SPDX-License-Identifier: Apache-2.0
//! Refusals for the streaming constructs of Spark's SQL grammar (F-13).

use super::*;

#[test]
fn streaming_sql_is_refused_as_unsupported() {
    // Before Spark 4.1 the parser refuses `STREAM t`; from 4.1 it parses, and lowering refuses it outside a pipeline
    // (`tests/pipeline_stream.rs`).
    let options = ParserOptions {
        stream_relations: false,
        ..ParserOptions::default()
    };
    for (sql, feature) in [
        ("SELECT * FROM STREAM t", "the STREAM relation"),
        ("SELECT * FROM STREAM db.t AS s", "the STREAM relation"),
        ("SELECT * FROM STREAM t CHANGES", "the STREAM relation"),
        (
            "SELECT * FROM a JOIN STREAM b ON a.x = b.x",
            "the STREAM relation",
        ),
        (
            "SELECT * FROM t CHANGES FROM VERSION 1",
            "the CHANGES clause",
        ),
        (
            "SELECT * FROM t WATERMARK ts DELAY OF INTERVAL 1 MINUTE",
            "the WATERMARK clause",
        ),
        (
            "SELECT * FROM (SELECT * FROM t) WATERMARK ts DELAY OF INTERVAL 1 MINUTE AS s",
            "the WATERMARK clause",
        ),
    ] {
        let error = err(sql, &options).error;
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{sql}: {error}"
        );
        assert!(error.to_string().contains(feature), "{sql}: {error}");
    }
}

#[test]
fn the_streaming_words_stay_names_and_aliases() {
    for sql in [
        "SELECT * FROM stream",
        "SELECT * FROM stream WHERE x = 1",
        "SELECT * FROM stream AS s",
        "SELECT * FROM stream.t",
        "SELECT * FROM stream JOIN t ON stream.x = t.x",
        "SELECT * FROM t watermark",
        "SELECT * FROM t changes WHERE changes.x = 1",
        "CREATE STREAMING TABLE st AS SELECT * FROM STREAM t",
    ] {
        if let Err(e) = parse_query(sql, &ParserOptions::default())
            && e.error.error_class().name() == "KRISHIV_UNSUPPORTED_FEATURE"
        {
            panic!("{sql}: {}", e.error);
        }
    }
}
