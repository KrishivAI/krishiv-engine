// SPDX-License-Identifier: Apache-2.0
//! Which options are read, what is refused, and that the password does not show.

use krishiv_common::error::ErrorClass;
use krishiv_connector_sdk::ConnectorError;

use super::*;
use crate::testing::engine_error;

const PIPELINE: &str = "01jfq4m8s0c2v9k7x3b5n6d8ea";
/// Not a password of anything.
const WORD: &str = "example-only-word";

/// The needed options of a slot, with `more` added or put in their place.
fn options(more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let needed = [
        (HOST, "db.example"),
        (USER, "reader"),
        (PASSWORD, WORD),
        (DATABASE, "shop"),
        (PIPELINE_ID, PIPELINE),
    ];
    let all = needed.iter().chain(more);
    all.map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

/// The option that the error is about.
fn refused(options: &BTreeMap<String, String>) -> String {
    let error = engine_error(&ConnectorError::from(
        SlotOptions::parse(options).unwrap_err(),
    ));
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivInvalidFormatOptionValue
    );
    assert_eq!(error.sql_state(), Some("22023"));
    assert!(!format!("{error} {error:?}").contains(WORD));
    let parameters = error.message_parameters();
    let mut parameters = parameters.iter();
    let option = parameters.find(|(name, _)| *name == "option").unwrap();
    option.1.trim_matches('"').to_owned()
}

#[test]
fn the_needed_options_are_enough() {
    let read = SlotOptions::parse(&options(&[])).unwrap();
    assert_eq!((read.host.as_str(), read.port), ("db.example", 5432));
    assert_eq!(read.publication, PublicationChoice::Managed);
    assert_eq!(read.slot_log_warning, None);
    let limits = read.limits(Duration::from_secs(10));
    assert_eq!(limits.spool_bytes, DEFAULT_SPOOL_BYTES);
    assert_eq!(limits.linger, Duration::from_secs(1));
    assert_eq!(limits.status_every, Duration::from_secs(10));

    let who = read.sign_in("krishiv");
    assert_eq!((who.user, who.database), ("reader", "shop"));
    assert_eq!(who.password, WORD.as_bytes());
}

#[test]
fn every_option_is_read_in_any_case() {
    let read = SlotOptions::parse(&options(&[
        ("PORT", "6432"),
        ("Publication", "theirs"),
        ("slotlogwarningbytes", "1000"),
        ("spoolbytes", "2000"),
        ("segmentlogbytes", "3000"),
        ("batchbytes", "4000"),
        ("segmentlingerms", "50"),
    ]))
    .unwrap();
    assert_eq!(read.port, 6432);
    assert_eq!(
        read.publication,
        PublicationChoice::Provided("theirs".to_owned())
    );
    assert_eq!(read.slot_log_warning, Some(1000));
    let expected = FeedLimits {
        spool_bytes: 2000,
        segment_log_bytes: 3000,
        batch_bytes: 4000,
        linger: Duration::from_millis(50),
        status_every: Duration::from_secs(5),
    };
    assert_eq!(read.limits(Duration::from_secs(5)), expected);
}

#[test]
fn a_needed_option_is_named_when_it_is_absent_or_empty() {
    for name in [HOST, USER, PASSWORD, DATABASE, PIPELINE_ID] {
        assert_eq!(refused(&options(&[(name, "")])), name);
        let mut without = options(&[]);
        without.remove(name);
        assert_eq!(refused(&without), name);
    }
    // An empty name must not turn into the engine's own publication.
    assert_eq!(refused(&options(&[(PUBLICATION, "")])), PUBLICATION);
}

#[test]
fn a_value_that_does_not_fit_is_refused() {
    let sizes = [
        SLOT_LOG_WARNING_BYTES,
        SPOOL_BYTES,
        SEGMENT_LOG_BYTES,
        BATCH_BYTES,
        SEGMENT_LINGER_MS,
        PORT,
    ];
    for name in sizes {
        for value in ["", "0", "-1", "1.5", "1g", "99999999999999999999999"] {
            assert_eq!(refused(&options(&[(name, value)])), name, "{value:?}");
        }
    }
    assert_eq!(refused(&options(&[(PORT, "65536")])), PORT);
    assert_eq!(refused(&options(&[(PIPELINE_ID, "a'; --")])), PIPELINE_ID);
}

#[test]
fn the_password_does_not_show() {
    let read = SlotOptions::parse(&options(&[])).unwrap();
    assert!(!format!("{read:?}").contains(WORD));
    assert!(!invalid(PASSWORD, WORD, "no").to_string().contains(WORD));
}

#[test]
fn a_table_is_in_public_unless_told() {
    let name = |more: &[(&str, &str)]| table(&options(more)).map(|t| t.to_string());
    assert_eq!(name(&[(TABLE, "orders")]).unwrap(), "public.orders");
    let other = [("TABLE", "Orders"), ("tableschema", "Sales")];
    assert_eq!(name(&other).unwrap(), "Sales.Orders");
    assert!(name(&[]).is_err());
    assert!(name(&[(TABLE, "orders"), (TABLE_SCHEMA, "")]).is_err());
}

#[test]
fn a_column_mapping_is_an_object_of_names() {
    assert!(columns(&options(&[])).unwrap().is_empty());
    let given = [("columnmapping", r#"{"old": "new", "gone": null}"#)];
    let expected = [("gone", None), ("old", Some("new"))]
        .map(|(old, new)| (old.to_owned(), new.map(str::to_owned)));
    assert_eq!(columns(&options(&given)).unwrap(), BTreeMap::from(expected));
    for value in ["", "old=new", "null", r#"["old"]"#, r#"{"old": 1}"#] {
        let error = columns(&options(&[(COLUMN_MAPPING, value)])).unwrap_err();
        assert!(
            error.to_string().contains(COLUMN_MAPPING),
            "{value:?}: {error}"
        );
    }
}
