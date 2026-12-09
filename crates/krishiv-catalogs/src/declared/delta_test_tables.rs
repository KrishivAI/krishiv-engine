// SPDX-License-Identifier: Apache-2.0
//! Delta tables for the tests of the catalogs whose tables open through `file_scan.rs` (Unity
//! Catalog, the Hive metastore, AWS Glue): Parquet rows and a hand-written commit 0 over them.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::path::Path;

use futures::executor::block_on;
use krishiv_session::Session;

/// Two rows of Parquet under `dir`; the file's name.
pub(super) fn write_rows(dir: &Path) -> String {
    let s = Session::builder().build().unwrap();
    block_on(async {
        s.sql("SELECT * FROM VALUES (CAST(1 AS BIGINT), 'a'), (CAST(2 AS BIGINT), 'b') AS v(id, name)")
            .await?
            .write()
            .parquet(dir.to_str().unwrap())
            .await
    })
    .unwrap();
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .find(|n| n.ends_with(".parquet"))
        .unwrap()
}

/// Commit 0 over `file`, with `protocol` (a JSON object) and the table `configuration`.
pub(super) fn write_log(dir: &Path, file: &str, protocol: &str, configuration: &str) {
    let size = std::fs::metadata(dir.join(file)).unwrap().len();
    let field = |name: &str, ty: &str| {
        format!(r#"{{"name":"{name}","type":"{ty}","nullable":true,"metadata":{{}}}}"#)
    };
    let schema = format!(
        r#"{{"type":"struct","fields":[{},{}]}}"#,
        field("id", "long"),
        field("name", "string")
    );
    let commit = [
        // First, as in-commit timestamps require.
        r#"{"commitInfo":{"timestamp":1,"inCommitTimestamp":1,"operation":"WRITE"}}"#.to_owned(),
        format!(r#"{{"protocol":{protocol}}}"#),
        format!(
            r#"{{"metaData":{{"id":"m","format":{{"provider":"parquet","options":{{}}}},"schemaString":{},"partitionColumns":[],"configuration":{configuration}}}}}"#,
            serde_json::Value::String(schema)
        ),
        format!(
            r#"{{"add":{{"path":"{file}","partitionValues":{{}},"size":{size},"modificationTime":0,"dataChange":true}}}}"#
        ),
    ]
    .join("\n");
    std::fs::create_dir_all(dir.join("_delta_log")).unwrap();
    std::fs::write(dir.join("_delta_log/00000000000000000000.json"), commit).unwrap();
}

pub(super) const PLAIN: &str = r#"{"minReaderVersion":1,"minWriterVersion":2}"#;
