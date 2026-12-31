// SPDX-License-Identifier: Apache-2.0
//! Tests of the marks a sink records in Delta and Iceberg commits.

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
        // The writer's app id beside the mark's.
        "8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f/s/writer",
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

#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing; never runs on a compute worker"
)]
mod sink {
    use std::sync::Arc;
    use std::sync::Mutex;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use futures::FutureExt;

    use super::*;

    const Q: &str = "8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f";

    fn v(n: u64) -> TableVersion {
        TableVersion::Delta { version: n }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]))
    }

    fn rows(n: i64) -> Vec<RecordBatch> {
        let values: Vec<i64> = (0..n).collect();
        vec![
            RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(values))])
                .expect("batch"),
        ]
    }

    fn commit(epoch: u64) -> MvCommit {
        MvCommit::new(mark(Q, "s0"), epoch, BTreeMap::new())
    }

    /// A table whose own commits and check answer are scripted; records the writes.
    struct Fake {
        own: Option<OwnCommit>,
        check: TableCheck,
        /// The fence text the table stores.
        stored: Option<String>,
        writes: Mutex<Vec<String>>,
    }

    impl Fake {
        fn new(own: Option<OwnCommit>, check: TableCheck) -> Self {
            Self {
                own,
                check,
                stored: None,
                writes: Mutex::new(Vec::new()),
            }
        }
        fn writes(&self) -> Vec<String> {
            self.writes.lock().expect("lock").clone()
        }
    }

    impl MvTable for Fake {
        fn check<'a>(
            &'a self,
            _since: TableVersion,
            _own: &'a SinkMark,
            _table_id: &'a str,
        ) -> BoxFuture<'a, Result<TableCheck>> {
            let check = self.check.clone();
            async move { Ok(check) }.boxed()
        }

        fn newest_own_commit<'a>(
            &'a self,
            _own: &'a SinkMark,
        ) -> BoxFuture<'a, Result<Option<OwnCommit>>> {
            let own = self.own.clone();
            async move { Ok(own) }.boxed()
        }
    }

    impl MvSink for Fake {
        fn admit_fence<'a>(
            &'a self,
            commit: &'a MvCommit,
            table_id: &'a str,
        ) -> BoxFuture<'a, Result<()>> {
            let admitted = commit.fence().map_or(Ok(()), |fence| {
                fence.admit_text(table_id, self.stored.as_deref())
            });
            async move { admitted }.boxed()
        }

        fn append<'a>(
            &'a self,
            commit: &'a MvCommit,
            _table_id: &'a str,
            head: TableVersion,
            rows: Vec<RecordBatch>,
        ) -> BoxFuture<'a, Result<TableVersion>> {
            let n: usize = rows.iter().map(RecordBatch::num_rows).sum();
            self.writes
                .lock()
                .expect("lock")
                .push(format!("append e{} {n} rows on {head:?}", commit.epoch()));
            async move { Ok(v(9)) }.boxed()
        }

        fn overwrite<'a>(
            &'a self,
            commit: &'a MvCommit,
            table_id: &'a str,
            _schema: SchemaRef,
            rows: Vec<RecordBatch>,
        ) -> BoxFuture<'a, Result<SinkCommit>> {
            let n: usize = rows.iter().map(RecordBatch::num_rows).sum();
            self.writes.lock().expect("lock").push(format!(
                "overwrite e{} {n} rows of {table_id}",
                commit.epoch()
            ));
            async move { Ok(SinkCommit::Committed { version: v(9) }) }.boxed()
        }
    }

    #[tokio::test]
    async fn a_clean_append_commits_on_the_checked_head() {
        let t = Fake::new(None, TableCheck::Clean { head: v(4) });
        let out = commit_append(&t, &commit(1), v(3), "t", rows(2))
            .await
            .expect("commit");
        assert_eq!(out, SinkCommit::Committed { version: v(9) });
        assert_eq!(t.writes(), [format!("append e1 2 rows on {:?}", v(4))]);
    }

    /// Another run's newest commit is refused before the epoch is compared, below, at and
    /// above it, unless it was found in another table or either side names no writer.
    #[tokio::test]
    async fn a_commit_of_another_run_is_refused_whatever_its_epoch() {
        let run = |incarnation| SinkWriter::new(Some("c"), incarnation, 1).expect("writer");
        let ours = |epoch| commit(epoch).with_writer(SinkLineage::new(run(1)));
        let own = |epoch, incarnation| {
            OwnCommit::new(v(7), epoch, Vec::new()).with_writer(Some(StoredWriter::DeltaStamp(
                run(incarnation).delta_stamp(),
            )))
        };
        for own_epoch in [4, 5, 6] {
            let t = Fake::new(Some(own(own_epoch, 2)), TableCheck::Clean { head: v(7) });
            let append = commit_append(&t, &ours(5), v(7), "t", rows(1)).await;
            let overwrite = commit_overwrite(&t, &ours(5), "t", schema(), rows(1)).await;
            for e in [
                append.expect_err("append"),
                overwrite.expect_err("overwrite"),
            ] {
                assert_eq!(e.error_class().name(), "KRISHIV_SINK_WRITER_CONFLICT");
            }
            assert!(t.writes().is_empty());
        }
        let no_op = SinkCommit::NoOp { version: v(7) };
        for (own, commit) in [
            (own(5, 1), ours(5)),
            (own(5, 2), commit(5)),
            (OwnCommit::new(v(7), 5, Vec::new()), ours(5)),
        ] {
            let t = Fake::new(Some(own), TableCheck::Clean { head: v(7) });
            let out = commit_append(&t, &commit, v(7), "t", rows(1)).await;
            assert_eq!(out.expect("append"), no_op);
        }
        let elsewhere = own(5, 2).with_table_id("other");
        let t = Fake::new(Some(elsewhere), TableCheck::Clean { head: v(7) });
        let out = commit_append(&t, &ours(5), v(7), "t", rows(1)).await;
        assert_eq!(
            out.expect("append"),
            SinkCommit::Committed { version: v(9) }
        );
    }

    /// The tag of the sink's newest commit refuses a writer below its token before the epoch is
    /// compared, unless that commit was found in another table.
    #[tokio::test]
    async fn a_commit_with_a_higher_token_is_refused_whatever_its_epoch() {
        let fence = |token| SinkFence::new(mark(Q, "s0"), Some("pipe"), token, 1).expect("fence");
        let ours = |token| commit(5).with_fence(fence(token));
        let own = |epoch, token| {
            let tags = vec![(SINK_FENCE.to_owned(), fence(token).to_tag())];
            OwnCommit::new(v(7), epoch, tags)
        };
        for own_epoch in [4, 5, 6] {
            let t = Fake::new(
                Some(own(own_epoch, Some(8))),
                TableCheck::Clean { head: v(7) },
            );
            for (token, class) in [
                (Some(7), "KRISHIV_SINK_WRITER_FENCED.LOWER_TOKEN"),
                (None, "KRISHIV_SINK_WRITER_FENCED.TOKEN_REQUIRED"),
            ] {
                let append = commit_append(&t, &ours(token), v(7), "t", rows(1)).await;
                let overwrite = commit_overwrite(&t, &ours(token), "t", schema(), rows(1)).await;
                for e in [
                    append.expect_err("append"),
                    overwrite.expect_err("overwrite"),
                ] {
                    assert_eq!(e.error_class().name(), class);
                }
            }
            assert!(t.writes().is_empty());
        }
        // An equal or lower token, or no tag at all, leaves the epoch to decide.
        for own in [
            own(5, Some(8)),
            own(5, Some(7)),
            own(5, None),
            OwnCommit::new(v(7), 5, Vec::new()),
        ] {
            let t = Fake::new(Some(own), TableCheck::Clean { head: v(7) });
            let out = commit_append(&t, &ours(Some(8)), v(7), "t", rows(1)).await;
            assert_eq!(out.expect("append"), SinkCommit::NoOp { version: v(7) });
        }
        // So does a higher token of another scope; a tag that cannot be read refuses.
        let scoped = SinkFence::new(mark(Q, "s0"), Some("other"), Some(9), 1).expect("fence");
        for (tag, class) in [
            (scoped.to_tag(), None),
            (
                "v9:x".to_owned(),
                Some("KRISHIV_SINK_WRITER_FENCED.UNREADABLE"),
            ),
        ] {
            let tagged = OwnCommit::new(v(7), 5, vec![(SINK_FENCE.to_owned(), tag)]);
            let t = Fake::new(Some(tagged), TableCheck::Clean { head: v(7) });
            let out = commit_append(&t, &ours(Some(8)), v(7), "t", rows(1)).await;
            assert_eq!(out.err().map(|e| e.error_class().name()), class);
            assert!(t.writes().is_empty());
        }
        let elsewhere = own(5, Some(8)).with_table_id("other");
        let t = Fake::new(Some(elsewhere), TableCheck::Clean { head: v(7) });
        let out = commit_append(&t, &ours(Some(7)), v(7), "t", rows(1)).await;
        assert_eq!(
            out.expect("append"),
            SinkCommit::Committed { version: v(9) }
        );
    }

    /// Another query of the scope wrote with a higher token after this query's newest commit,
    /// whose tag does not show it: neither answer without a commit is given.
    #[tokio::test]
    async fn a_higher_token_of_another_query_refuses_a_replay_and_an_empty_group() {
        const OTHER: &str = "8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e70";
        let fence = |query, token| {
            SinkFence::new(mark(query, "s0"), Some("pipe"), Some(token), 1).expect("fence")
        };
        let ours = commit(5).with_fence(fence(Q, 8));
        for (stored, class) in [
            (9, Some("KRISHIV_SINK_WRITER_FENCED.LOWER_TOKEN")),
            (8, None),
        ] {
            let tags = vec![(SINK_FENCE.to_owned(), fence(Q, 8).to_tag())];
            let landed = OwnCommit::new(v(7), 5, tags);
            for (own, n, answer) in [
                (Some(landed), 1, SinkCommit::NoOp { version: v(7) }),
                (None, 0, SinkCommit::SkippedEmpty),
            ] {
                let mut t = Fake::new(own, TableCheck::Clean { head: v(7) });
                t.stored = Some(fence(OTHER, stored).to_text());
                match commit_append(&t, &ours, v(7), "t", rows(n)).await {
                    Ok(done) => assert_eq!((class, done), (None, answer)),
                    Err(e) => assert_eq!(Some(e.error_class().name()), class),
                }
                assert!(t.writes().is_empty());
            }
        }
    }

    #[tokio::test]
    async fn a_mark_at_or_above_the_epoch_is_a_no_op_for_both_writes() {
        for own_epoch in [5, 6] {
            let own = OwnCommit::new(v(7), own_epoch, Vec::new());
            let t = Fake::new(Some(own), TableCheck::Clean { head: v(7) });
            let out = commit_append(&t, &commit(5), v(3), "t", rows(2))
                .await
                .expect("append");
            assert_eq!(out, SinkCommit::NoOp { version: v(7) });
            let out = commit_overwrite(&t, &commit(5), "t", schema(), rows(2))
                .await
                .expect("overwrite");
            assert_eq!(out, SinkCommit::NoOp { version: v(7) });
            assert!(t.writes().is_empty());
        }
        // An older mark of this root is not this epoch: the write goes ahead.
        let t = Fake::new(
            Some(OwnCommit::new(v(7), 4, Vec::new())),
            TableCheck::Clean { head: v(7) },
        );
        let out = commit_append(&t, &commit(5), v(7), "t", rows(1))
            .await
            .expect("append");
        assert_eq!(out, SinkCommit::Committed { version: v(9) });
    }

    #[tokio::test]
    async fn a_mark_found_in_another_table_is_no_replay() {
        // The sink opened table B, the catalog expects A: B's matching mark must not NoOp.
        let own = OwnCommit::new(v(7), 5, Vec::new()).with_table_id("table-b");
        let t = Fake::new(Some(own.clone()), TableCheck::Clean { head: v(7) });
        let out = commit_append(&t, &commit(5), v(3), "table-a", rows(1))
            .await
            .expect("append");
        assert_eq!(out, SinkCommit::Committed { version: v(9) });
        // The same table, in any case: the replay stands.
        let t = Fake::new(Some(own), TableCheck::Clean { head: v(7) });
        let out = commit_append(&t, &commit(5), v(3), "TABLE-B", rows(1))
            .await
            .expect("append");
        assert_eq!(out, SinkCommit::NoOp { version: v(7) });
    }

    #[tokio::test]
    async fn an_empty_incremental_group_is_skipped_but_an_empty_overwrite_commits() {
        let t = Fake::new(None, TableCheck::Clean { head: v(4) });
        let out = commit_append(&t, &commit(1), v(4), "t", rows(0))
            .await
            .expect("append");
        assert_eq!(out, SinkCommit::SkippedEmpty);
        let out = commit_append(&t, &commit(1), v(4), "t", Vec::new())
            .await
            .expect("append");
        assert_eq!(out, SinkCommit::SkippedEmpty);
        assert!(t.writes().is_empty());
        let out = commit_overwrite(&t, &commit(1), "t", schema(), rows(0))
            .await
            .expect("overwrite");
        assert_eq!(out, SinkCommit::Committed { version: v(9) });
        assert_eq!(t.writes(), ["overwrite e1 0 rows of t"]);
    }

    #[tokio::test]
    async fn a_table_not_clean_writes_nothing_but_an_overwrite_skips_the_data_check() {
        let dirty = TableCheck::ModifiedExternally {
            head: v(5),
            version: v(4),
            writer: None,
        };
        let t = Fake::new(None, dirty.clone());
        let out = commit_append(&t, &commit(1), v(3), "t", rows(2))
            .await
            .expect("append");
        assert_eq!(out, SinkCommit::NotClean(dirty));
        assert!(t.writes().is_empty());
        let out = commit_overwrite(&t, &commit(1), "t", schema(), rows(2))
            .await
            .expect("overwrite");
        assert_eq!(out, SinkCommit::Committed { version: v(9) });
    }

    #[test]
    fn source_versions_are_compact_json_with_sorted_keys() {
        let versions = BTreeMap::from([
            ("cat.db.orders".to_owned(), "12".to_owned()),
            ("cat.db.\"a\"".to_owned(), "3".to_owned()),
        ]);
        let c = MvCommit::new(mark(Q, "s0"), 2, versions);
        assert_eq!(
            c.source_versions_json(),
            r#"{"cat.db.\"a\"":"3","cat.db.orders":"12"}"#
        );
        assert_eq!(
            MvCommit::new(mark(Q, "s0"), 2, BTreeMap::new()).source_versions_json(),
            "{}"
        );
    }
}
