// SPDX-License-Identifier: Apache-2.0
//! Refusals for the streaming constructs of Spark's SQL grammar (F-13).

use super::*;

#[test]
fn streaming_sql_is_refused_as_unsupported() {
    for (sql, feature) in [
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
        let error = err(sql, &ParserOptions::default()).error;
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{sql}: {error}"
        );
        assert!(error.to_string().contains(feature), "{sql}: {error}");
    }
}

/// The parser reads `STREAM t` from Spark 4.1 on; a query outside a pipeline is refused when it is lowered.
#[test]
fn a_stream_relation_outside_a_pipeline_is_refused_as_unsupported() {
    for sql in [
        "SELECT * FROM STREAM t",
        "SELECT * FROM STREAM db.t AS s",
        "SELECT * FROM STREAM t CHANGES",
        "SELECT * FROM a JOIN STREAM b ON a.x = b.x",
    ] {
        let query = parse_query(sql, &ParserOptions::default().for_release(41))
            .unwrap_or_else(|e| panic!("{sql}: {}", e.error));
        let Err(refused) = crate::lower(&query, krishiv_plan::SourceId(0)) else {
            panic!("{sql} was lowered");
        };
        let error = refused.error;
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{sql}: {error}"
        );
        assert!(error.to_string().contains("STREAM reads"), "{sql}: {error}");
    }
}

/// Before Spark 4.1 `STREAM t` reads the table `stream` under the alias `t`.
#[test]
fn an_older_release_reads_a_table_named_stream() {
    for code in [35, 40] {
        let query = parse_query(
            "SELECT t.x FROM STREAM t",
            &ParserOptions::default().for_release(code),
        )
        .unwrap_or_else(|e| panic!("{code}: {}", e.error));
        if let Err(e) = crate::lower(&query, krishiv_plan::SourceId(0)) {
            panic!("{code}: {}", e.error);
        }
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

/// A pipeline statement is not refused for the clause itself; it must still not run without it.
#[test]
fn changes_in_a_pipeline_definition_is_an_error() {
    let sql = "CREATE STREAMING TABLE st AS SELECT * FROM STREAM t CHANGES FROM VERSION 1";
    let error = match parse_statement(sql, &ParserOptions::default()) {
        Ok(statement) => panic!("{sql} parsed: {statement:?}"),
        Err(e) => e.error,
    };
    assert_eq!(
        error.error_class().name(),
        "PARSE_SYNTAX_ERROR",
        "{sql}: {error}"
    );
}
