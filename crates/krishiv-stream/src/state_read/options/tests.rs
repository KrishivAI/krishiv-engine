// SPDX-License-Identifier: Apache-2.0
//! The option checks: their errors, and which one comes first when several apply.

use super::*;

const PLACE: &str = "file:/c";

/// The options as read, or the error's text.
fn read(
    options: &[(&str, &str)],
    newest: Option<i64>,
) -> std::result::Result<StateReadOptions, String> {
    GivenOptions::parse(options.iter().copied())
        .and_then(|given| given.resolve(PLACE, newest))
        .map_err(|e| e.to_string())
}

fn refused(options: &[(&str, &str)]) -> String {
    read(options, Some(5)).expect_err("a refusal")
}

#[test]
fn the_defaults_read_the_first_operator_at_the_newest_batch() {
    let options = read(&[], Some(5)).expect("options");
    assert_eq!(
        options.to_string(),
        "StateSourceOptions(checkpointLocation=file:/c, batchId=5, operatorId=0, storeName=default, \
         joinSide=none, stateVarName=None, flattenCollectionTypes=true)"
    );
    assert!(!options.read_registered_timers);
}

#[test]
fn names_are_case_insensitive_and_values_are_trimmed_where_spark_does() {
    let given = [
        ("BATCHID", "2"),
        ("operatorid", "1"),
        ("StoreName", " left-keyToNumValues "),
        ("flattenCollectionTypes", "FALSE"),
    ];
    let options = read(&given, None).expect("options");
    assert_eq!((options.batch_id, options.operator_id), (2, 1));
    assert_eq!(options.store_name, "left-keyToNumValues");
    assert!(!options.flatten_collection_types);
}

/// Options of a read, and what the error for them names.
type BadCase<'a> = (&'a [(&'a str, &'a str)], &'a [&'a str]);

#[test]
fn each_bad_option_has_sparks_error() {
    let cases: &[BadCase<'_>] = &[
        (&[("operatorId", "-1")], &["IS_NEGATIVE", "operatorId"]),
        (
            &[("operatorId", "a")],
            &["WITH_MESSAGE", "For input string: \"a\""],
        ),
        (&[("storeName", "  ")], &["IS_EMPTY", "storeName"]),
        (&[("batchId", "-1")], &["IS_NEGATIVE", "batchId"]),
        (
            &[("joinSide", "both")],
            &["Valid values are left,right,none"],
        ),
        (
            &[("joinSide", "left"), ("storeName", "s")],
            &["STDS_CONFLICT_OPTIONS", "['joinSide', 'storeName']"],
        ),
        (
            &[("readRegisteredTimers", "true"), ("stateVarName", "v")],
            &["['readRegisteredTimers', 'stateVarName']"],
        ),
        (
            &[("readChangeFeed", "maybe")],
            &["readChangeFeed", "Boolean value is expected"],
        ),
        (
            &[("readChangeFeed", "true")],
            &["STDS_REQUIRED_OPTION_UNSPECIFIED", "changeStartBatchId"],
        ),
        (
            &[("readChangeFeed", "true"), ("batchId", "1")],
            &["['batchId', 'readChangeFeed']"],
        ),
        (
            &[("changeStartBatchId", "1")],
            &["Only specify this option when readChangeFeed is set to true."],
        ),
        (
            &[("readChangeFeed", "true"), ("changeStartBatchId", "6")],
            &["changeEndBatchId cannot be smaller", "is less than 5."],
        ),
        (
            &[("snapshotStartBatchId", "6"), ("snapshotPartitionId", "0")],
            &["value should be less than or equal to 5"],
        ),
        (
            &[("snapshotStartBatchId", "1")],
            &["UNSPECIFIED", "snapshotPartitionId"],
        ),
        (
            &[("snapshotPartitionId", "1")],
            &["UNSPECIFIED", "snapshotStartBatchId"],
        ),
    ];
    for (options, parts) in cases {
        let error = refused(options);
        for part in *parts {
            assert!(error.contains(part), "{options:?}: {error}");
        }
    }
}

#[test]
fn a_bad_option_is_named_before_a_missing_batch() {
    let error = read(&[("storeName", "")], None).expect_err("a refusal");
    assert!(error.contains("IS_EMPTY"), "{error}");
    let error = read(&[], None).expect_err("a refusal");
    assert!(
        error.contains("STDS_COMMITTED_BATCH_UNAVAILABLE"),
        "{error}"
    );
}

#[test]
fn the_modes_keep_their_numbers() {
    let feed = [
        ("readChangeFeed", "true"),
        ("changeStartBatchId", "1"),
        ("changeEndBatchId", "3"),
    ];
    let options = read(&feed, None).expect("options");
    assert_eq!(
        (options.batch_id, options.mode),
        (3, Mode::ChangeFeed { start: 1 })
    );
    let snapshot = [("snapshotStartBatchId", "1"), ("snapshotPartitionId", "2")];
    let options = read(&snapshot, Some(5)).expect("options");
    let mode = Mode::FromSnapshot {
        start: 1,
        partition: 2,
    };
    assert_eq!((options.batch_id, options.mode), (5, mode));
}
