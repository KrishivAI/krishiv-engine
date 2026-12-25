// SPDX-License-Identifier: Apache-2.0
//! The delivery-mode request and its check against the sink.

use std::collections::BTreeMap;

use krishiv_common::error::ErrorClass;

use super::*;

fn map(key: &str, value: Option<&str>) -> BTreeMap<String, String> {
    value
        .map(|v| BTreeMap::from([(key.to_owned(), v.to_owned())]))
        .unwrap_or_default()
}

#[test]
fn the_sink_option_wins_over_the_session_key_and_auto_is_none() {
    use DeliveryMode::{AtLeastOnce, ExactlyOnce};
    let cases = [
        (None, None, None),
        (Some("auto"), None, None),
        (Some("EXACTLY_ONCE"), None, Some(ExactlyOnce)),
        (Some("at_least_once"), None, Some(AtLeastOnce)),
        (
            Some("exactly_once"),
            Some("at_least_once"),
            Some(AtLeastOnce),
        ),
        (Some("at_least_once"), Some("Auto"), None),
        (None, Some("exactly_once"), Some(ExactlyOnce)),
    ];
    for (session, option, want) in cases {
        let got = requested_delivery(
            &map("krishiv.stream.delivery", session),
            &map(SINK_DELIVERY_OPTION, option),
        )
        .unwrap();
        assert_eq!(got, want, "{session:?} {option:?}");
    }
}

#[test]
fn an_unknown_value_names_the_key_it_came_from() {
    let err = requested_delivery(
        &BTreeMap::new(),
        &map(SINK_DELIVERY_OPTION, Some("idempotent")),
    )
    .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivInvalidConfigValue);
    assert!(err.to_string().contains("krishiv.delivery"), "{err}");
    let err = requested_delivery(
        &map("krishiv.stream.delivery", Some("once")),
        &BTreeMap::new(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("krishiv.stream.delivery"), "{err}");
}

#[test]
fn exactly_once_needs_a_two_phase_commit_sink() {
    use DeliveryMode::{AtLeastOnce, ExactlyOnce};
    let ok = [
        (None, Delivery::ExactlyOnce, ExactlyOnce),
        (None, Delivery::AtLeastOnceRow, AtLeastOnce),
        (None, Delivery::AtLeastOnceBatch, AtLeastOnce),
        (Some(ExactlyOnce), Delivery::ExactlyOnce, ExactlyOnce),
        (Some(AtLeastOnce), Delivery::ExactlyOnce, ExactlyOnce),
        (Some(AtLeastOnce), Delivery::AtLeastOnceRow, AtLeastOnce),
        (None, Delivery::Idempotent, AtLeastOnce),
        (Some(AtLeastOnce), Delivery::Idempotent, AtLeastOnce),
    ];
    for (requested, declared, want) in ok {
        assert_eq!(
            effective_delivery(requested, declared, "s", SINK_DELIVERY_OPTION).unwrap(),
            want,
            "{requested:?} {declared:?}"
        );
    }
    for declared in [
        Delivery::AtLeastOnceRow,
        Delivery::AtLeastOnceBatch,
        Delivery::Idempotent,
    ] {
        let err = effective_delivery(
            Some(ExactlyOnce),
            declared,
            "kafka_out",
            "krishiv.stream.delivery",
        )
        .unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::KrishivInvalidConfigValue);
        assert!(err.to_string().contains("kafka_out"), "{err}");
        assert!(err.to_string().contains("krishiv.stream.delivery"), "{err}");
    }
    assert_eq!(ExactlyOnce.as_str(), "exactly_once");
    assert_eq!(AtLeastOnce.as_str(), "at_least_once");
}
