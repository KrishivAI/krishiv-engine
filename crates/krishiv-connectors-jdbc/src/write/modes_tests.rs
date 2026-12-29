// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn every_mode_makes_a_missing_table() {
    for mode in [
        SaveMode::Append,
        SaveMode::Overwrite,
        SaveMode::ErrorIfExists,
        SaveMode::Ignore,
    ] {
        assert_eq!(plan(mode, false, true, Some(false)), Ok(Plan::Create));
    }
}

#[test]
fn an_existing_table() {
    let plan = |mode| plan(mode, true, false, Some(false));
    assert_eq!(plan(SaveMode::Append), Ok(Plan::Insert));
    assert_eq!(plan(SaveMode::Overwrite), Ok(Plan::Recreate));
    assert_eq!(plan(SaveMode::ErrorIfExists), Err(AlreadyExists));
    assert_eq!(plan(SaveMode::Ignore), Ok(Plan::Nothing));
}

#[test]
fn truncate_needs_a_dialect_known_not_to_cascade() {
    let plan = |cascades| plan(SaveMode::Overwrite, true, true, cascades);
    assert_eq!(plan(Some(false)), Ok(Plan::Truncate));
    assert_eq!(plan(Some(true)), Ok(Plan::Recreate));
    assert_eq!(plan(None), Ok(Plan::Recreate));
}
