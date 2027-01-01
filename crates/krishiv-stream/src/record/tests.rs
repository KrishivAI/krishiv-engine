// SPDX-License-Identifier: Apache-2.0
//! Record and cut files: round trips, refusals, and S2 T18 against Spark 4.2.0's offset log.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::*;

fn writer() -> WriterId {
    WriterId([7; 16])
}

fn split(source: u32, name: &str) -> SourceSplit {
    SourceSplit {
        source: SourceId(source),
        split: SplitId::new(name),
    }
}

fn source(id: u32, name: Option<&str>) -> SourceEntry {
    SourceEntry {
        id: SourceId(id),
        name: name.map(str::to_owned),
    }
}

fn replay() -> RecordReplay {
    RecordReplay {
        id: RecordId(7),
        facts: ReplayFacts {
            fingerprint: "f1".into(),
            stages: vec![3, 8],
            sinks: BTreeMap::from([
                (
                    SinkId::parse("a").unwrap(),
                    SinkFacts {
                        parallelism: 8,
                        marks: Some(MarkTarget {
                            cluster: "c".into(),
                            topic: "krishiv-progress-q".into(),
                        }),
                    },
                ),
                (
                    SinkId::parse("b").unwrap(),
                    SinkFacts {
                        parallelism: 8,
                        marks: None,
                    },
                ),
            ]),
        },
        owners: BTreeMap::from([(
            split(0, "topic-0"),
            TaskId {
                fragment: 0,
                partition: 5,
            },
        )]),
    }
}

pub(crate) fn record(epoch: u64) -> EpochRecord {
    EpochRecord {
        profile: krishiv_types::stream::ProfileKind::EpochBatched,
        context: EpochContext {
            epoch: EpochId(epoch),
            batch_timestamp_us: 1_700_000_000_000_000,
            watermark: WatermarkView {
                for_late_events_us: 40_000_000,
                for_eviction_us: 60_000_000,
            },
        },
        sources: vec![source(1, None), source(0, None)],
        end_offsets: Some(BTreeMap::from([
            (split(0, "t-0"), SourceOffset::new(1, b"\x00\x09")),
            (split(1, "t-0"), SourceOffset::new(2, b"x")),
        ])),
        start_offsets: BTreeMap::from([(split(1, "t-0"), SourceOffset::new(2, b""))]),
        static_versions: BTreeMap::from([
            (SourceId(4), StaticVersion::TableVersion(12)),
            (
                SourceId(5),
                StaticVersion::Files(DurableRef::new("statics/5/3.json")),
            ),
        ]),
        checkpoint: true,
        conf: pinned_conf("4.2", |_| None),
        replay: Some(replay()),
    }
}

/// [`record`] of a query with the one source 0, not named.
pub(crate) fn one_source_record(epoch: u64) -> EpochRecord {
    let mut r = record(epoch);
    r.sources = vec![source(0, None)];
    if let Some(ends) = &mut r.end_offsets {
        ends.retain(|split, _| split.source == SourceId(0));
    }
    r.start_offsets
        .retain(|split, _| split.source == SourceId(0));
    r
}

fn header() -> RecordHeader {
    RecordHeader {
        start_slot: 5,
        record_id: "r".to_owned(),
        prev_epoch: None,
    }
}

#[test]
fn record_round_trips_in_both_profiles() {
    let batched = record(3);
    let file = decode_record(
        EpochId(3),
        &encode_record(&batched, &header(), writer()).unwrap(),
    )
    .unwrap();
    assert_eq!(file.body, batched);
    assert_eq!(file.format_version, RECORD_FORMAT_VERSION);

    let continuous = EpochRecord {
        profile: krishiv_types::stream::ProfileKind::Continuous,
        end_offsets: None,
        checkpoint: false,
        ..record(4)
    };
    let back = decode_record(
        EpochId(4),
        &encode_record(&continuous, &header(), writer()).unwrap(),
    )
    .unwrap();
    assert_eq!(back.body, continuous);

    let named = EpochRecord {
        sources: vec![source(1, Some("orders")), source(0, Some("users"))],
        ..record(4)
    };
    let back = decode_record(
        named.context.epoch,
        &encode_record(&named, &header(), writer()).unwrap(),
    )
    .unwrap();
    assert_eq!(back.body, named);
    assert_eq!(record_path(EpochId(4)), "epochs/4.json");
    assert_eq!(cut_path(EpochId(4)), "epochs/4.cut.json");
}

/// Design D9: a source list that contradicts itself or the offsets is refused.
#[test]
fn a_record_with_a_wrong_source_list_is_refused() {
    for (sources, want) in [
        (
            vec![source(0, None), source(0, None)],
            "id 0 is listed twice",
        ),
        (
            vec![source(0, Some("a")), source(1, Some("a"))],
            "name `a` is listed twice",
        ),
        (
            vec![source(0, Some("a")), source(1, None)],
            "some sources are named",
        ),
        (vec![source(0, None)], "source id 1, which `sources`"),
        (Vec::new(), "source id 0, which `sources`"),
    ] {
        let bad = EpochRecord {
            sources,
            ..record(3)
        };
        let e = decode_record(
            bad.context.epoch,
            &encode_record(&bad, &header(), writer()).unwrap(),
        )
        .unwrap_err();
        assert!(matches!(e, CheckpointFileError::Body { .. }), "{e}");
        assert!(e.to_string().contains(want), "{e}");
    }
    // A split's start alone is checked too.
    let bad = EpochRecord {
        sources: vec![source(0, None)],
        end_offsets: None,
        ..record(3)
    };
    let e = decode_record(
        bad.context.epoch,
        &encode_record(&bad, &header(), writer()).unwrap(),
    )
    .unwrap_err();
    assert!(e.to_string().contains("source id 1"), "{e}");
}

#[test]
fn cut_round_trips_and_is_not_a_record() {
    let cut = EpochCut {
        epoch: EpochId(9),
        positions: BTreeMap::from([(split(0, "p-1"), SourceOffset::new(1, b"\xff"))]),
        ended: BTreeSet::from([split(0, "p-1")]),
    };
    let bytes = cut.encode(5, writer()).unwrap();
    assert_eq!(EpochCut::decode(EpochId(9), &bytes).unwrap().body, cut);
    // A repeated ended split is refused.
    let text = String::from_utf8(bytes.clone()).unwrap();
    let (_, body) = text.split_once('\n').unwrap();
    let mut json: Value = serde_json::from_str(body).unwrap();
    let list = json["ended"].as_array_mut().unwrap();
    let first = list[0].clone();
    list.push(first);
    let doubled =
        checkpoint_file::encode("epoch_cut", CUT_FORMAT_VERSION, writer(), &json).unwrap();
    assert!(matches!(
        EpochCut::decode(EpochId(9), &doubled),
        Err(CheckpointFileError::Body { .. })
    ));
    assert!(matches!(
        decode_record(EpochId(9), &bytes),
        Err(CheckpointFileError::Kind { .. })
    ));
}

/// A body with a repeated key is refused, never read with one entry silently dropped.
#[test]
fn repeated_entries_are_refused() {
    let bytes = encode_record(&record(1), &header(), writer()).unwrap();
    let text = String::from_utf8(bytes).unwrap();
    let (_, body) = text.split_once('\n').unwrap();
    let mut json: Value = serde_json::from_str(body).unwrap();
    for field in ["start_offsets", "static_versions", "conf"] {
        let mut doubled = json.clone();
        let list = doubled[field].as_array_mut().unwrap();
        let first = list[0].clone();
        list.push(first);
        let bytes = checkpoint_file::encode(RECORD_KIND, RECORD_FORMAT_VERSION, writer(), &doubled)
            .unwrap();
        let err = decode_record(EpochId(1), &bytes).unwrap_err();
        assert!(err.to_string().contains("duplicate"), "{field}: {err}");
    }
    json["start_offsets"][0]["bytes"] = Value::from("0");
    let bytes =
        checkpoint_file::encode(RECORD_KIND, RECORD_FORMAT_VERSION, writer(), &json).unwrap();
    assert!(
        decode_record(EpochId(1), &bytes)
            .unwrap_err()
            .to_string()
            .contains("hex")
    );
}

/// A key a Spark line does not register stays out of the pinned map; a set value wins over the
/// default; a key outside the pinned list is never pinned.
#[test]
fn pinned_conf_follows_the_spark_line() {
    let new_in_42 = "spark.sql.streaming.stateStore.rowChecksum.enabled";
    let old = pinned_conf("3.5", |_| None);
    assert!(!old.contains_key(new_in_42));
    assert!(old.contains_key("spark.sql.streaming.multipleWatermarkPolicy"));
    let set = pinned_conf("4.3", |k| {
        matches!(
            k,
            "spark.sql.streaming.multipleWatermarkPolicy" | "spark.sql.ansi.enabled"
        )
        .then(|| "max".to_owned())
    });
    assert_eq!(set.len(), PINNED_SPARK_CONFS.len());
    assert_eq!(set["spark.sql.streaming.multipleWatermarkPolicy"], "max");
    assert!(!set.contains_key("spark.sql.ansi.enabled"));
}

/// The table rows of `heading` in the streaming support page, split into cells.
fn support_rows(heading: &str) -> Vec<Vec<&'static str>> {
    let page: &str = include_str!("../../../../docs/reference/streaming/support.md");
    let section = page.split(&format!("\n### {heading}\n")).nth(1).unwrap();
    section
        .split("\n##")
        .next()
        .unwrap()
        .lines()
        .filter(|l| l.starts_with("| "))
        .skip(1)
        .map(|l| l.trim_matches('|').split('|').map(str::trim).collect())
        .collect()
}

/// F-11: the page's pinned settings are the pinned list, each on the lines it is pinned on.
#[test]
fn support_page_lists_the_pinned_settings() {
    const LINES: [&str; 5] = ["3.5", "4.0", "4.1", "4.2", "4.3"];
    let rows = support_rows("Pinned settings");
    let keys: Vec<&str> = rows.iter().map(|r| r[0].trim_matches('`')).collect();
    let mut expected = PINNED_SPARK_CONFS.to_vec();
    expected.sort_unstable();
    assert_eq!(keys, expected);
    for (key, row) in keys.iter().zip(&rows) {
        let pinned: Vec<&str> = LINES
            .into_iter()
            .filter(|line| pinned_conf(line, |_| Some("x".to_owned())).contains_key(*key))
            .collect();
        let listed = match row[1].split_once('-') {
            Some((from, to)) => LINES
                .into_iter()
                .filter(|l| (from..=to).contains(l))
                .collect(),
            None => vec![row[1]],
        };
        assert_eq!(pinned, listed, "{key}");
    }
}

/// F-11: a documented change that Krishiv refuses names a test, and that test exists.
#[test]
fn support_page_restart_changes_name_their_tests() {
    let rows = support_rows("Changes to a query");
    for row in &rows {
        // Only a change that nothing looks at has no test.
        assert_eq!(row[2] != "not checked", !row[3].is_empty(), "{}", row[0]);
        if row[3].is_empty() {
            continue;
        }
        let (file, name) = row[3].trim_matches('`').split_once("::").unwrap();
        // A path of this crate's `src`, or one that starts with another crate's directory.
        let from = if file.starts_with("krishiv-") {
            "/../"
        } else {
            "/src/"
        };
        let path = env!("CARGO_MANIFEST_DIR");
        let source = std::fs::read_to_string(format!("{path}{from}{file}")).unwrap();
        assert!(source.contains(&format!("fn {name}()")), "{file}::{name}");
    }
}

/// S2 T18: every offset log entry of the Spark 4.2.0 run (`gen_stream_offset_log.py` in
/// krishiv-internal `research/p4/`) maps onto a record field: the metadata has exactly
/// `batchWatermarkMs`, `batchTimestampMs` and `conf`, the 15 pinned confs equal ours for the run's
/// session (`spark.sql.shuffle.partitions` = 2, the rest unset), one offset per source, batch ids
/// count up from 0 (batchId = epoch, R1), and the record built from the entry survives its file.
#[test]
fn t18_records_match_spark_offset_log() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/spark-4.2.0/stream-offset-log.json"
    );
    let fixture: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(fixture["spark"], "4.2.0");
    let ours = pinned_conf("4.2", |k| {
        (k == "spark.sql.shuffle.partitions").then(|| "2".to_owned())
    });
    let mut entries = 0;
    for (case, run) in fixture["cases"].as_object().unwrap() {
        let offsets = run["offsets"].as_object().unwrap();
        let mut batches: Vec<u64> = offsets.keys().map(|b| b.parse().unwrap()).collect();
        batches.sort_unstable();
        assert_eq!(
            batches,
            (0..batches.len() as u64).collect::<Vec<_>>(),
            "{case}"
        );
        let mut previous_eviction_us = 0;
        for batch in batches {
            let entry = offsets[&batch.to_string()].as_array().unwrap();
            assert_eq!(entry[0], "v1", "{case} {batch}");
            let meta: Value = serde_json::from_str(entry[1].as_str().unwrap()).unwrap();
            let fields: BTreeSet<&str> = meta
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(
                fields,
                BTreeSet::from(["batchTimestampMs", "batchWatermarkMs", "conf"]),
                "{case} {batch}: a new offset log field needs a record field"
            );
            let conf: BTreeMap<String, String> =
                serde_json::from_value(meta["conf"].clone()).unwrap();
            assert_eq!(conf, ours, "{case} {batch}");

            let ms = |f: &str| meta[f].as_i64().unwrap() * 1000;
            let end_offsets: BTreeMap<_, _> = entry[2..]
                .iter()
                .enumerate()
                .map(|(i, o)| {
                    let source = u32::try_from(i).unwrap();
                    (
                        split(source, "0"),
                        SourceOffset::new(1, o.as_str().unwrap().as_bytes()),
                    )
                })
                .collect();
            let rec = EpochRecord {
                profile: krishiv_types::stream::ProfileKind::EpochBatched,
                context: EpochContext {
                    epoch: EpochId(batch),
                    batch_timestamp_us: ms("batchTimestampMs"),
                    watermark: WatermarkView {
                        for_late_events_us: previous_eviction_us,
                        for_eviction_us: ms("batchWatermarkMs"),
                    },
                },
                sources: end_offsets
                    .keys()
                    .map(|s| source(s.source.0, None))
                    .collect(),
                end_offsets: Some(end_offsets),
                start_offsets: BTreeMap::new(),
                static_versions: BTreeMap::new(),
                checkpoint: true,
                conf,
                replay: None,
            };
            previous_eviction_us = rec.context.watermark.for_eviction_us;
            let back = decode_record(
                rec.context.epoch,
                &encode_record(&rec, &header(), writer()).unwrap(),
            )
            .unwrap()
            .body;
            assert_eq!(back, rec, "{case} {batch}");
            assert_eq!(
                back.context.watermark.for_eviction_us / 1000,
                meta["batchWatermarkMs"]
            );
            assert_eq!(
                back.end_offsets.map(|o| o.len()),
                Some(entry.len() - 2),
                "{case} {batch}"
            );
            entries += 1;
        }
    }
    assert_eq!(entries, 13);
}

/// A record of format version 1 has no `replay`: it reads as `None` (ADR 0026, N reads N-1).
#[test]
fn a_version_1_record_reads_without_replay_facts() {
    let old = EpochRecord {
        replay: None,
        ..record(3)
    };
    let body = wire::RecordJson::from_record(&old);
    assert!(
        !serde_json::to_string(&body).unwrap().contains("replay"),
        "the version 1 form"
    );
    let bytes = checkpoint_file::encode(RECORD_KIND, 1, writer(), &body).unwrap();
    let file = decode_record(EpochId(3), &bytes).unwrap();
    assert_eq!((file.format_version, file.body), (1, old));
}

/// A record or cut read under another epoch's name is refused, never replayed as that epoch.
#[test]
fn a_file_naming_another_epoch_than_its_path_is_refused() {
    let bytes = encode_record(&record(3), &header(), writer()).unwrap();
    let err = decode_record(EpochId(4), &bytes).unwrap_err();
    assert!(
        err.to_string()
            .contains("the record of epoch 4 names epoch 3"),
        "{err}"
    );
    let cut = EpochCut {
        epoch: EpochId(9),
        positions: BTreeMap::new(),
        ended: BTreeSet::new(),
    };
    let bytes = cut.encode(5, writer()).unwrap();
    let err = EpochCut::decode(EpochId(8), &bytes).unwrap_err();
    assert!(
        err.to_string().contains("the cut of epoch 8 names epoch 9"),
        "{err}"
    );
}

/// A start reads which records count, and their order, from the header alone: a damaged body does
/// not hide it, and a damaged header is never read.
#[test]
fn the_headers_read_without_the_bodies() {
    let header = RecordHeader::new(6, Some(EpochId(1)));
    assert_ne!(
        header.record_id,
        RecordHeader::new(6, Some(EpochId(1))).record_id
    );
    let mut bytes = encode_record(&record(3), &header, writer()).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    assert_eq!(RecordHeader::decode(EpochId(3), &bytes).unwrap(), header);
    assert!(decode_record(EpochId(3), &bytes).unwrap_err().is_corrupt());
    // The epoch it follows is below its own.
    let err = RecordHeader::decode(EpochId(1), &bytes).unwrap_err();
    assert!(err.to_string().contains("follows epoch 1"), "{err}");
    assert!(!err.is_corrupt());
    let at = bytes.windows(10).position(|w| w == b"start_slot").unwrap();
    bytes[at + 12] ^= 1;
    assert!(matches!(
        RecordHeader::decode(EpochId(3), &bytes),
        Err(CheckpointFileError::Header(_))
    ));

    let cut = EpochCut {
        epoch: EpochId(9),
        positions: BTreeMap::new(),
        ended: BTreeSet::new(),
    };
    let mut bytes = cut.encode(6, writer()).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    assert_eq!(EpochCut::decode_start_slot(&bytes).unwrap(), 6);
    assert!(
        EpochCut::decode(EpochId(9), &bytes)
            .unwrap_err()
            .is_corrupt()
    );
    assert!(matches!(
        RecordHeader::decode(EpochId(9), &bytes),
        Err(CheckpointFileError::Kind { .. })
    ));
}
