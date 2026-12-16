// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;

use super::*;

fn mark(query: &str, sink: &str) -> SinkMark {
    SinkMark::new(query, sink).expect("valid mark")
}

#[test]
fn delta_app_id_round_trips() {
    let m = mark("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f", "mv_sales");
    assert_eq!(
        m.delta_app_id(),
        "8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f/mv_sales"
    );
    assert_eq!(SinkMark::from_delta_app_id(&m.delta_app_id()), Some(m));
}

#[test]
fn a_query_id_that_is_not_a_uuid_or_a_sink_id_outside_the_set_is_refused() {
    for (query, sink) in [
        ("q1", "s"),
        ("", "s"),
        ("8f2c1d6e/0b6a-4c1e-9d2f-5a7b3c4d5e6f", "s"),
        ("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6g", "s"),
        ("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f", ""),
        ("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f", "catalog/db/mv"),
        ("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f", "a.b"),
    ] {
        assert!(SinkMark::new(query, sink).is_err(), "{query} {sink}");
    }
    assert!(SinkMark::new("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f", "a".repeat(64)).is_ok());
    assert!(SinkMark::new("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f", "a".repeat(65)).is_err());
}

#[test]
fn other_app_ids_are_not_marks() {
    // The idempotency key's app id (krishiv-connectors-delta `idempotency_app_id`), a
    // delta-spark streaming query's id and malformed forms.
    for id in [
        "krishiv.idempotency:k1",
        "krishiv.idempotency:a/b",
        "8f2c1d6e",
        "/s",
        "8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f/",
        "",
    ] {
        assert_eq!(SinkMark::from_delta_app_id(id), None, "{id}");
    }
}

#[test]
fn iceberg_summary_round_trips_with_the_epoch() {
    let m = mark("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f", "mv_sales");
    let mut summary: BTreeMap<String, String> = m
        .iceberg_summary(7)
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
    summary.insert("operation-unrelated".into(), "x".into());
    assert_eq!(
        summary.get(ICEBERG_QUERY_ID).map(String::as_str),
        Some("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f")
    );
    assert_eq!(
        summary.get(ICEBERG_SINK_ID).map(String::as_str),
        Some("mv_sales")
    );
    assert_eq!(summary.get(ICEBERG_EPOCH).map(String::as_str), Some("7"));
    let got = SinkMark::from_iceberg_summary(|k| summary.get(k).map(String::as_str));
    assert_eq!(got, Some((m, 7)));
}

#[test]
fn an_iceberg_summary_missing_a_key_or_with_a_bad_epoch_is_not_a_mark() {
    let full = [
        (ICEBERG_QUERY_ID, "8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f"),
        (ICEBERG_SINK_ID, "s"),
        (ICEBERG_EPOCH, "3"),
    ];
    for drop in 0..full.len() {
        let partial: BTreeMap<&str, &str> = full
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != drop)
            .map(|(_, kv)| *kv)
            .collect();
        assert_eq!(
            SinkMark::from_iceberg_summary(|k| partial.get(k).copied()),
            None
        );
    }
    for epoch in ["-1", "x", ""] {
        let bad: BTreeMap<&str, &str> = [
            (ICEBERG_QUERY_ID, "8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f"),
            (ICEBERG_SINK_ID, "s"),
            (ICEBERG_EPOCH, epoch),
        ]
        .into();
        assert_eq!(
            SinkMark::from_iceberg_summary(|k| bad.get(k).copied()),
            None,
            "{epoch}"
        );
    }
    // A query id with '/' would not round-trip through Delta's app id: refused here too.
    let slash: BTreeMap<&str, &str> = [
        (ICEBERG_QUERY_ID, "q/0b6a-4c1e-9d2f-5a7b3c4d5e6f-00000"),
        (ICEBERG_SINK_ID, "s"),
        (ICEBERG_EPOCH, "1"),
    ]
    .into();
    assert_eq!(
        SinkMark::from_iceberg_summary(|k| slash.get(k).copied()),
        None
    );
}

#[test]
fn every_check_names_the_head_it_read() {
    let head = TableVersion::Delta { version: 9 };
    let at = TableVersion::Delta { version: 5 };
    let checks = [
        TableCheck::Clean { head: head.clone() },
        TableCheck::ModifiedExternally {
            head: head.clone(),
            version: at.clone(),
            writer: None,
        },
        TableCheck::MetadataChanged {
            head: head.clone(),
            version: at,
            change: MetadataChange::Schema,
            writer: Some(mark("00000000-0000-4000-8000-000000000000", "s")),
        },
        TableCheck::HistoryExpired { head: head.clone() },
    ];
    for c in &checks {
        assert_eq!(c.head(), &head);
    }
    assert!(checks[0].is_clean());
    assert!(checks[1..].iter().all(|c| !c.is_clean()));
    assert_eq!(
        checks[2].writer(),
        Some(&mark("00000000-0000-4000-8000-000000000000", "s"))
    );
    assert_eq!(checks[0].writer(), None);
}

/// Design `0.4-M3-lake-mvs.md` §3.1, the r4 F8 table: what a full refresh does per kind.
#[test]
fn full_refresh_action_follows_the_design_table() {
    use FullRefreshAction::{Absorb, Refuse, Revert};
    let cases = [
        (MetadataChange::Schema, Revert),
        (
            MetadataChange::Property {
                key: "delta.enableChangeDataFeed".into(),
            },
            Revert,
        ),
        (MetadataChange::ColumnMapping, Absorb),
        (MetadataChange::Partitioning, Absorb),
        (
            MetadataChange::ProtocolFeature {
                feature: "rowTracking".into(),
            },
            Absorb,
        ),
        (
            MetadataChange::Constraint(ConstraintChange::NotNull { column: "a".into() }),
            Refuse,
        ),
        (
            MetadataChange::Constraint(ConstraintChange::Check { name: "c1".into() }),
            Refuse,
        ),
        (MetadataChange::TableReplaced, Refuse),
        (
            MetadataChange::Unrecognized {
                what: "delta.someFutureAction".into(),
            },
            Refuse,
        ),
    ];
    for (change, want) in cases {
        assert_eq!(change.full_refresh_action(), want, "{change}");
    }
}

#[test]
fn a_metadata_change_names_itself() {
    let shown = [
        (MetadataChange::Schema, "schema change"),
        (
            MetadataChange::Property {
                key: "write.delete.mode".into(),
            },
            "property `write.delete.mode` changed",
        ),
        (
            MetadataChange::Constraint(ConstraintChange::Check { name: "c1".into() }),
            "CHECK constraint `c1` added",
        ),
        (
            MetadataChange::Constraint(ConstraintChange::NotNull { column: "a".into() }),
            "NOT NULL constraint on `a` added",
        ),
        (MetadataChange::TableReplaced, "table replaced"),
        (MetadataChange::ColumnMapping, "column mapping mode changed"),
        (MetadataChange::Partitioning, "partitioning changed"),
        (
            MetadataChange::ProtocolFeature {
                feature: "rowTracking".into(),
            },
            "protocol feature `rowTracking` enabled",
        ),
        (
            MetadataChange::Unrecognized { what: "x".into() },
            "unrecognised metadata change (x)",
        ),
    ];
    for (change, text) in shown {
        assert_eq!(change.to_string(), text);
    }
}
