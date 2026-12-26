// SPDX-License-Identifier: Apache-2.0
//! `Tools::over_sessions`: what the tools refuse whatever session the source opens.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::sync::Arc;

use krishiv_mcp::Tools;
use krishiv_mcp::tools::{Answer, SessionLimits};
use krishiv_session::Session;
use serde_json::json;

/// Tools over plain sessions, which by themselves write, read any file and substitute.
fn tools() -> Tools {
    let limits = SessionLimits {
        max_rows: 5,
        max_bytes: 1 << 20,
        max_seconds: 30.0,
        max_cost: None,
        running: 2,
    };
    Tools::over_sessions(Arc::new(Session::new), limits)
}

async fn run(tools: &Tools, sql: &str) -> Answer {
    let args = json!({"sql": sql});
    tools.call("run_query", args.as_object().unwrap()).await
}

#[tokio::test]
async fn only_one_read_runs() {
    let tools = tools();
    for sql in [
        "CREATE TABLE made USING parquet AS SELECT 1 AS id",
        "SET spark.sql.ansi.enabled=false",
        "EXPLAIN ANALYZE CREATE TABLE made USING parquet AS SELECT 1 AS id",
    ] {
        let answer = run(&tools, sql).await;
        assert!(answer.is_error, "{sql}: {}", answer.text);
        assert!(
            answer.text.contains("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
            "{sql}: {}",
            answer.text
        );
    }
}

/// Two statements are no statement: the parser refuses them, as on the `--data` path.
#[tokio::test]
async fn a_second_statement_does_not_parse() {
    let answer = run(&tools(), "SELECT 1; SELECT 2").await;
    assert!(answer.is_error, "{}", answer.text);
    assert!(
        answer.text.contains("PARSE_SYNTAX_ERROR"),
        "{}",
        answer.text
    );
}

#[tokio::test]
async fn variables_are_not_substituted() {
    let answer = run(&tools(), "SELECT '${env:PATH}' AS path").await;
    let structured = answer.structured.unwrap();
    assert_eq!(structured["rows"], json!([["${env:PATH}"]]));
}

#[tokio::test]
async fn the_row_limit_is_the_sources() {
    let answer = run(&tools(), "SELECT id FROM range(100)").await;
    assert_eq!(answer.structured.unwrap()["rows_shown"], 5);
}
