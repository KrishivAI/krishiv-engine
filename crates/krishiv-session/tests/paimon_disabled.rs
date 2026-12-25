// SPDX-License-Identifier: Apache-2.0
//! Without the `paimon` feature, `paimon` is not a data source: a read fails with Spark's
//! `DATA_SOURCE_NOT_FOUND` (42K02) naming it, as Delta does without `delta`.
#![cfg(all(test, not(feature = "paimon")))]

use crate::literal_path;
use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::Session;
use literal_path::sql_path;

#[test]
fn paimon_is_not_a_data_source_without_the_feature() {
    let dir = tempfile::tempdir().unwrap();
    let path = sql_path(dir.path());
    let s = Session::new().unwrap();
    let e = block_on(s.read().format("paimon").load([&path]).collect()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DataSourceNotFound, "{e}");
    assert_eq!(e.sql_state(), Some("42K02"));
}
