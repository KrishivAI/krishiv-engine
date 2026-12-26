// SPDX-License-Identifier: Apache-2.0
//! `spark.read.changes(name)`: Spark 4.2's option checks in its order (`ChangelogContextUtils.fromOptions`), then the
//! refusal of a catalog without change data.
#![cfg(test)]

use krishiv_common::error::KrishivError;
use krishiv_session::Session;

const REFUSED: &str = "UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE";

fn changes(options: &[(&str, &str)], name: &str) -> KrishivError {
    let s = Session::new().unwrap();
    s.read()
        .options(options.iter().copied())
        .changes(name)
        .unwrap_err()
}

#[test]
fn valid_options_reach_the_catalogs_refusal() {
    for options in [
        &[][..],
        &[("startingVersion", "1")],
        // A version is text for the catalog: Spark does not parse it.
        &[("startingVersion", "x"), ("endingVersion", "y")],
        &[("STARTINGTIMESTAMP", "2026-01-01")],
        &[
            ("startingTimestamp", "2026-01-01 10:00:00"),
            ("endingTimestamp", "2026-01-02"),
        ],
        &[
            ("deduplicationMode", "NETCHANGES"),
            ("computeUpdates", "TRUE"),
            ("startingBoundInclusive", "false"),
        ],
    ] {
        let e = changes(options, "no_such_table");
        assert_eq!(e.error_class().name(), REFUSED, "{options:?}");
        assert!(e.to_string().contains("spark_catalog"), "{e}");
    }
}

#[test]
fn a_wrong_option_is_refused_by_name() {
    for (options, class) in [
        (
            &[("startingVersion", "1"), ("endingTimestamp", "2026-01-01")][..],
            "INVALID_CDC_OPTION.CONFLICTING_RANGE_TYPES",
        ),
        (
            &[("endingVersion", "1")],
            "INVALID_CDC_OPTION.MISSING_STARTING_VERSION",
        ),
        (
            &[("endingTimestamp", "nope")],
            "INVALID_CDC_OPTION.MISSING_STARTING_TIMESTAMP",
        ),
        (
            &[("startingTimestamp", "nope")],
            "INVALID_CDC_OPTION.INVALID_TIMESTAMP",
        ),
        (
            &[
                ("startingTimestamp", "2026-01-01"),
                ("endingTimestamp", "nope"),
            ],
            "INVALID_CDC_OPTION.INVALID_TIMESTAMP",
        ),
        (
            &[("deduplicationMode", "all")],
            "INVALID_CDC_OPTION.INVALID_DEDUPLICATION_MODE",
        ),
        (&[("computeUpdates", "1")], "_LEGACY_ERROR_TEMP_3206"),
    ] {
        assert_eq!(
            changes(options, "t").error_class().name(),
            class,
            "{options:?}"
        );
    }
}

#[test]
fn the_first_wrong_option_in_sparks_order_is_reported() {
    let mut options = vec![
        ("endingVersion", "1"),
        ("computeUpdates", "x"),
        ("deduplicationMode", "x"),
        ("endingBoundInclusive", "x"),
    ];
    for class in [
        "_LEGACY_ERROR_TEMP_3206",
        "INVALID_CDC_OPTION.INVALID_DEDUPLICATION_MODE",
        "_LEGACY_ERROR_TEMP_3206",
        "INVALID_CDC_OPTION.MISSING_STARTING_VERSION",
    ] {
        assert_eq!(
            changes(&options, "t").error_class().name(),
            class,
            "{options:?}"
        );
        options.pop();
    }
}

#[test]
fn a_schema_and_a_malformed_name_are_refused_before_the_options() {
    let s = Session::new().unwrap();
    let reader = s.read().option("computeUpdates", "x");
    let e = reader.clone().changes("a b").unwrap_err();
    assert_eq!(e.error_class().name(), "PARSE_SYNTAX_ERROR");
    let e = reader
        .schema_ddl("a INT")
        .unwrap()
        .changes("a b")
        .unwrap_err();
    assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_1189");
}

#[test]
fn the_catalog_is_the_names_or_the_current_one() {
    for (name, catalog) in [
        ("a.b", "spark_catalog"),
        ("SPARK_CATALOG.a.b", "spark_catalog"),
        ("system.a.b", "system"),
    ] {
        let e = changes(&[], name);
        assert_eq!(e.error_class().name(), REFUSED);
        assert!(e.to_string().contains(catalog), "{name}: {e}");
    }
}
