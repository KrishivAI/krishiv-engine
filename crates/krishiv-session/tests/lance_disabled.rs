// SPDX-License-Identifier: Apache-2.0
//! Without the `lance` feature, `lance` is not a data source: a read fails with Spark's
//! `DATA_SOURCE_NOT_FOUND` (42K02) naming it, as Delta does without `delta`.
#![cfg(all(test, not(feature = "lance")))]

use crate::literal_path;
use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::Session;
use literal_path::sql_path;

#[test]
fn lance_is_not_a_data_source_without_the_feature() {
    let dir = tempfile::tempdir().unwrap();
    let path = sql_path(dir.path());
    let s = Session::new().unwrap();
    let e = block_on(s.read().format("lance").load([&path]).collect()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DataSourceNotFound, "{e}");
    assert_eq!(e.sql_state(), Some("42K02"));
    let create = format!("CREATE TABLE t USING lance LOCATION '{path}'");
    let e = block_on(s.sql(&create)).err().unwrap();
    assert_eq!(e.error_class(), ErrorClass::DataSourceNotFound, "{e}");
    assert_eq!(e.sql_state(), Some("42K02"));
}

#[test]
fn index_statements_are_refused_by_name_without_the_feature() {
    let s = Session::new().unwrap();
    block_on(async {
        s.sql("CREATE TABLE p (id INT) USING parquet")
            .await?
            .collect()
            .await
    })
    .unwrap();
    for (text, operation) in [
        ("SHOW INDEXES FROM p", "SHOW INDEXES"),
        (
            "ALTER TABLE p CREATE INDEX i USING btree (id)",
            "CREATE INDEX",
        ),
        ("ALTER TABLE p DROP INDEX i", "DROP INDEX"),
        ("ALTER TABLE p OPTIMIZE INDEX i", "OPTIMIZE INDEX"),
    ] {
        let e = block_on(async { s.sql(text).await?.collect().await }).unwrap_err();
        let class = ErrorClass::UnsupportedFeatureTableOperation;
        assert_eq!(e.error_class(), class, "{text}: {e}");
        assert!(e.to_string().contains(operation), "{text}: {e}");
    }
}
