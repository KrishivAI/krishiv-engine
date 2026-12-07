// SPDX-License-Identifier: Apache-2.0
//! A CSV directory write that the format refuses (CR-11 review) fails before the existing target is replaced.

use futures::executor::block_on;
use krishiv_session::Session;

#[test]
fn a_refused_csv_schema_leaves_an_existing_target_file() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let target = dir.path().join("out");
    std::fs::write(&target, "keep me")?;
    let s = Session::new()?;
    // Duplicate names are allowed for CSV, an array column is not: the write fails, and the
    // file it would have replaced is still there.
    let sql = format!(
        "INSERT OVERWRITE DIRECTORY '{}' USING csv SELECT array(1) AS x, 2 AS x",
        target.display()
    );
    let got = block_on(async { s.sql(&sql).await?.collect().await });
    let err = got.expect_err("the write must be refused");
    assert_eq!(
        err.error_class(),
        krishiv_common::error::ErrorClass::UnsupportedDataTypeForDatasource,
        "{err}"
    );
    assert_eq!(err.sql_state(), Some("0A000"), "{err}");
    assert_eq!(std::fs::read_to_string(&target)?, "keep me");
    Ok(())
}

#[test]
fn a_refused_calendar_interval_column_leaves_an_existing_target_file()
-> Result<(), Box<dyn std::error::Error>> {
    // A calendar-interval column is refused by the JSON writer; the existing target survives.
    let dir = tempfile::tempdir()?;
    let target = dir.path().join("out");
    std::fs::write(&target, "keep me")?;
    let s = Session::new()?;
    let sql = format!(
        "INSERT OVERWRITE DIRECTORY '{}' USING json SELECT make_interval(1) AS v",
        target.display()
    );
    let got = block_on(async { s.sql(&sql).await?.collect().await });
    let err = got.expect_err("the write must be refused");
    assert_eq!(
        err.error_class(),
        krishiv_common::error::ErrorClass::UnsupportedDataTypeForDatasource,
        "{err}"
    );
    assert_eq!(err.sql_state(), Some("0A000"), "{err}");
    assert_eq!(std::fs::read_to_string(&target)?, "keep me");
    Ok(())
}
