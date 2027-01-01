// SPDX-License-Identifier: Apache-2.0
//! Manifest round trips and refusals.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_exec::exchange::stream::InputState;
use krishiv_state::{StateNamespace, StateOperatorId, StateSlot, StateSnapshot, ValueSchemaId};
use krishiv_types::stream::{
    EpochId, QueryId, SinkId, SourceId, SourceIdentity, SourceOffset, SourceSplit, SplitId,
    WatermarkId,
};

use super::*;
use crate::checkpoint_file::{CheckpointFileError, WriterId};

const W: WriterId = WriterId([1; 16]);
use crate::plan_check::{OperatorDescriptor, OperatorKind, StateSchemas, StoredOperator};
use crate::sink::{PreparedTxn, TxnPayload};
use crate::state_layout::StatePlace;
use crate::ttl::{StateTtl, TtlClock};

/// A state's place at `slot`, with the first value schema.
pub(crate) fn place(slot: u16) -> StatePlace {
    StatePlace {
        slot: StateSlot(slot),
        value_schema: ValueSchemaId(0),
    }
}

fn split(source: u32, name: &str) -> SourceSplit {
    SourceSplit {
        source: SourceId(source),
        split: SplitId::new(name),
    }
}

fn txn(sink: &SinkId, epoch: u64, payload: TxnPayload) -> PreparedTxn {
    PreparedTxn {
        sink_id: sink.clone(),
        epoch: EpochId(epoch),
        generation: 3,
        format_version: 1,
        has_file_actions: true,
        payload,
    }
}

pub(crate) fn sample() -> Manifest {
    let query = QueryId(0x0123_4567_89ab_cdef_0011_2233_4455_6677);
    let sink = SinkId::parse("lake_1").unwrap();
    let ns = StateNamespace {
        query,
        operator: StateOperatorId(4),
    };
    Manifest {
        query_id: query,
        generation: 3,
        epoch: EpochId(12),
        source_offsets: BTreeMap::from([
            (split(0, "topic-0"), SourceOffset::new(1, &[0, 1, 0xff])),
            (split(1, "log"), SourceOffset::new(2, &[])),
        ]),
        state: BTreeMap::from([(
            StateOperatorId(4),
            vec![
                StateSnapshot::new(ns.clone(), 0..2048, EpochId(12), "memory", 1, b"h0"),
                StateSnapshot::new(ns, 2048..4096, EpochId(9), "memory", 1, b"h1"),
            ],
        )]),
        watermarks: BTreeMap::from([(WatermarkId(0), -5_000_000)]),
        split_watermarks: BTreeMap::from([
            (split(0, "topic-0"), (7, InputState::Active)),
            (split(1, "log"), (i64::MIN, InputState::Idle)),
        ]),
        ended_splits: BTreeMap::from([(SourceId(1), vec![SplitId::new("old")])]),
        key_group_hash: 1,
        key_groups: 4096,
        key_group_ranges: 2,
        cleaned_through: BTreeMap::from([(SourceId(1), EpochId(10))]),
        staged_cleanup_floor: Some((2, EpochId(9))),
        sinks: BTreeMap::from([
            (
                sink.clone(),
                SinkManifest {
                    committed_through: Some(EpochId(8)),
                    groups: vec![SinkGroup {
                        c: EpochId(10),
                        txns: vec![txn(
                            &sink,
                            10,
                            TxnPayload::Inline(Arc::from(&b"\x01\x02"[..])),
                        )],
                    }],
                    open: vec![txn(
                        &sink,
                        12,
                        TxnPayload::Staged(Arc::from("sinks/lake_1/txns/g3/e12/0-0")),
                    )],
                    removed: false,
                },
            ),
            (
                SinkId::default_single(),
                SinkManifest {
                    removed: true,
                    ..SinkManifest::default()
                },
            ),
        ]),
        operators: sample_operators(),
        next_operator_id: 6,
        next_state_slot: 9,
        engine_version: "0.4.0-test".to_owned(),
        late_rows: BTreeMap::from([(1, 7)]),
        future_rows: BTreeMap::from([(WatermarkId(0), 2)]),
        bad_records: 3,
        source_loss: BTreeMap::from([(
            SourceSplit {
                source: SourceId(1),
                split: SplitId::new("old"),
            },
            crate::SourceLoss {
                gaps: 3,
                missing: 40,
                unknown_gaps: 1,
                last_from: SourceOffset::new(1, b"17"),
            },
        )]),
        data_time_us: Some(1_700_000_000_000_000),
        plan_features: ["limit_offset".to_owned(), "window".to_owned()].into(),
        source_identities: BTreeMap::from([(SourceId(0), SourceIdentity::new(1, &[7, 0xfe]))]),
        high_water: BTreeMap::from([(split(0, "topic-0"), SourceOffset::new(1, &[2, 0]))]),
        kept_from: Some(EpochId(0)),
    }
}

/// `sample()` as the checkpoint of `epoch`: none of its snapshots is newer.
pub(crate) fn sample_at(epoch: EpochId) -> Manifest {
    let mut m = sample();
    m.epoch = epoch;
    for s in m.state.values_mut().flatten() {
        let (ns, at) = (s.namespace.clone(), s.epoch.min(epoch));
        *s = StateSnapshot::new(ns, s.groups.clone(), at, "memory", 1, &s.handle);
    }
    m
}

/// A dedupe (id 5, ordinal 1) under an aggregate (id 4, ordinal 0) with a nested key and two
/// states, so the schema JSON round trip sees structs, arrays, maps and nullability.
pub(crate) fn sample_operators() -> BTreeMap<StateOperatorId, StoredOperator> {
    use krishiv_types::{ArrayType, DataType, MapType, StructField, StructType};
    let nested = DataType::Struct(StructType::new([
        StructField::new(
            "a",
            DataType::Array(ArrayType::new(DataType::Integer, false).into()),
            true,
        ),
        StructField::new(
            "m",
            DataType::Map(
                MapType::new(
                    DataType::String,
                    DataType::Decimal(krishiv_types::DecimalType::USER_DEFAULT),
                    true,
                )
                .into(),
            ),
            false,
        ),
    ]));
    let mut agg = OperatorDescriptor::new(
        OperatorKind::StateStoreSave,
        vec![StructField::new("_groupingexpression", nested, true)],
        vec![StructField::new("count", DataType::Long, false)],
    )
    .with_lineage(u64::MAX - 1);
    let other = agg.states["default"].clone();
    agg.states.insert(
        "right".to_owned(),
        StateSchemas {
            value_encoding_version: 2,
            ..other
        },
    );
    let dedupe = OperatorDescriptor::new(
        OperatorKind::Dedupe,
        vec![StructField::new("k", DataType::String, true)],
        vec![],
    );
    BTreeMap::from([
        (
            StateOperatorId(4),
            StoredOperator {
                ordinal: 0,
                lineage_version: 1,
                descriptor: agg,
                places: BTreeMap::from([
                    ("default".to_owned(), place(0)),
                    ("right".to_owned(), place(7)),
                ]),
                ttl: None,
            },
        ),
        (
            StateOperatorId(5),
            StoredOperator {
                ordinal: 1,
                lineage_version: 1,
                descriptor: dedupe,
                places: BTreeMap::from([("default".to_owned(), place(8))]),
                ttl: None,
            },
        ),
    ])
}

#[test]
fn round_trip() {
    let m = sample();
    let bytes = m.encode(W).unwrap();
    assert_eq!(Manifest::decode(&bytes).unwrap(), m);
    let text = String::from_utf8(bytes).unwrap();
    assert!(text.starts_with("{\"kind\":\"manifest\",\"format_version\":2,"));
    assert!(text.contains("\"query_id\":\"01234567-89ab-cdef-0011-223344556677\""));
    assert!(text.contains("\"epoch_record_ref\":\"epochs/12.json\""));
    // Schemas are Spark's JSON form of the struct; lineage is hex.
    assert!(text.contains(
        r#""key_schema":"{\"type\":\"struct\",\"fields\":[{\"name\":\"k\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}""#
    ));
    assert!(text.contains("\"lineage\":\"fffffffffffffffe\""));
    // E22: the writing build and the plan's features, sorted.
    assert!(text.contains(
        "\"engine_version\":\"0.4.0-test\",\"plan_features\":[\"limit_offset\",\"window\"]"
    ));
}

/// A manifest whose sources have neither an identity nor a high water offset names neither.
#[test]
fn absent_source_facts_write_no_key() {
    let mut m = sample();
    m.source_identities.clear();
    m.high_water.clear();
    let text = String::from_utf8(m.encode(W).unwrap()).unwrap();
    assert!(!text.contains("source_identities") && !text.contains("high_water"));
    assert_eq!(Manifest::decode(text.as_bytes()).unwrap(), m);
}

/// The late-row, future-row and lost-record totals and the data time are optional: a manifest
/// without them is what an older build wrote, and it reads as nothing counted and no data time.
#[test]
fn a_manifest_without_late_rows_and_data_time_reads() {
    let full = String::from_utf8(sample().encode(W).unwrap()).unwrap();
    assert!(full.contains("\"future_rows\"") && full.contains("\"source_loss\""));
    assert!(full.contains("\"bad_records\":3"));
    assert!(full.contains("\"late_rows\"") && full.contains("\"data_time_us\""));
    let mut old = sample();
    old.late_rows.clear();
    old.future_rows.clear();
    old.source_loss.clear();
    old.bad_records = 0;
    old.data_time_us = None;
    let bytes = old.encode(W).unwrap();
    let text = String::from_utf8(bytes.clone()).unwrap();
    assert!(!text.contains("future_rows") && !text.contains("source_loss"));
    assert!(!text.contains("bad_records"));
    assert!(!text.contains("late_rows") && !text.contains("data_time_us"));
    assert_eq!(Manifest::decode(&bytes).unwrap(), old);
}

/// The release limit is new in format 2: a manifest of format 1 has none, and reads.
#[test]
fn a_manifest_of_the_format_before_has_no_release_limit() {
    let mut m = sample();
    m.kept_from = Some(EpochId(7));
    let text = String::from_utf8(m.encode(W).unwrap()).unwrap();
    assert!(text.contains("\"kept_from\":7"), "{text}");
    assert_eq!(Manifest::decode(text.as_bytes()).unwrap(), m);

    m.kept_from = None;
    let body = serde_json::to_value(wire::ManifestJson::from_manifest(&m).unwrap()).unwrap();
    assert!(body.get("kept_from").is_none());
    let old = crate::checkpoint_file::encode(KIND, 1, W, &body).unwrap();
    assert_eq!(Manifest::decode(&old).unwrap(), m);
}

/// `sample()` with a one hour event time TTL on operator 5, and the plan feature of it.
pub(crate) fn sample_with_ttl() -> Manifest {
    let mut m = sample();
    m.operators.get_mut(&StateOperatorId(5)).unwrap().ttl = Some(StateTtl {
        duration_us: 3_600_000_000,
        clock: TtlClock::Event,
    });
    m.plan_features.insert(STATE_TTL_FEATURE.to_owned());
    m
}

#[test]
fn an_operators_ttl_round_trips_and_is_absent_without_one() {
    let text = String::from_utf8(sample().encode(W).unwrap()).unwrap();
    assert!(!text.contains("ttl"), "{text}");
    let m = sample_with_ttl();
    let bytes = m.encode(W).unwrap();
    assert_eq!(Manifest::decode(&bytes).unwrap(), m);
    let text = String::from_utf8(bytes).unwrap();
    assert!(text.contains(r#""ttl":{"duration_us":3600000000,"clock":"event"}"#));
}

#[test]
fn a_bad_ttl_is_refused() {
    type Edit = fn(&mut serde_json::Value);
    let edits: [(&str, Edit); 4] = [
        ("unknown TTL clock", |b| {
            b["operators"][1]["ttl"]["clock"] = "wall".into();
        }),
        ("has a TTL of 0 us", |b| {
            b["operators"][1]["ttl"]["duration_us"] = 0.into();
        }),
        ("unknown field", |b| {
            b["operators"][1]["ttl"]["mode"] = "x".into();
        }),
        ("without the plan feature state-ttl", |b| {
            b["plan_features"] = serde_json::json!(["limit_offset", "window"]);
        }),
    ];
    for (want, edit) in edits {
        let mut body =
            serde_json::to_value(wire::ManifestJson::from_manifest(&sample_with_ttl()).unwrap())
                .unwrap();
        edit(&mut body);
        let bytes = crate::checkpoint_file::encode(KIND, 1, W, &body).unwrap();
        let error = Manifest::decode(&bytes).unwrap_err();
        assert!(
            matches!(error, CheckpointFileError::Body { .. }),
            "{want}: {error:?}"
        );
        assert!(error.to_string().contains(want), "{want}: {error}");
    }
}

#[test]
fn a_ttl_without_its_plan_feature_is_not_written() {
    let mut m = sample_with_ttl();
    m.plan_features.remove(STATE_TTL_FEATURE);
    let error = m.encode(W).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("without the plan feature state-ttl"),
        "{error}"
    );
}

/// T4: this build reads a `state-ttl` checkpoint; a build that knows only the plan codec's
/// features (every build before S14) names it as missing.
#[test]
fn only_a_build_with_state_ttl_has_its_feature() {
    let all = krishiv_plan_codec::ReaderFeatures::all();
    assert!(sample_with_ttl().missing_plan_features(&all).is_empty());
    assert_eq!(all.missing([STATE_TTL_FEATURE]), [STATE_TTL_FEATURE]);
}

#[test]
fn at_least_once_txn_is_refused() {
    let mut m = sample();
    let sink = SinkId::parse("lake_1").unwrap();
    if let Some(s) = m.sinks.get_mut(&sink) {
        s.open.push(txn(&sink, 12, TxnPayload::None));
    }
    assert!(matches!(m.encode(W), Err(CheckpointFileError::Body { .. })));
}

#[test]
fn corrupt_and_inconsistent_bodies_are_refused() {
    let bytes = sample().encode(W).unwrap();
    let text = String::from_utf8(bytes).unwrap();
    // A changed body fails the checksum.
    let tampered = text.replace("epochs/12.json", "epochs/13.json");
    assert_eq!(
        Manifest::decode(tampered.as_bytes()),
        Err(CheckpointFileError::Checksum("manifest"))
    );
    // A body that checks out but whose fields disagree is refused too.
    let m = sample();
    let mut json = wire::ManifestJson::from_manifest(&m).unwrap();
    json.set_epoch_record_ref("epochs/1.json");
    let bad =
        crate::checkpoint_file::encode("manifest", MANIFEST_FORMAT_VERSION, W, &json).unwrap();
    assert!(matches!(
        Manifest::decode(&bad),
        Err(CheckpointFileError::Body { .. })
    ));
    // A newer format version is not read.
    let newer =
        crate::checkpoint_file::encode("manifest", MANIFEST_FORMAT_VERSION + 1, W, &json).unwrap();
    assert!(matches!(
        Manifest::decode(&newer),
        Err(CheckpointFileError::Version { .. })
    ));
}

#[test]
fn bad_fields_are_refused() {
    let m = sample();
    let good = String::from_utf8(m.encode(W).unwrap()).unwrap();
    let body = good.split_once('\n').unwrap().1;
    for (from, to) in [
        ("\"lake_1\"", "\"bad sink\""),
        ("01234567-89ab", "0123456z-89ab"),
        ("\"groups_end\":4096", "\"groups_end\":4097"),
        ("\"bytes\":\"0001ff\"", "\"bytes\":\"0001f\""),
        ("\"bytes\":\"0001ff\"", "\"bytes\":\"0001fg\""),
        ("\"kind\":\"dedupe\"", "\"kind\":\"dedup\""),
        ("\"lineage\":\"fffffffffffffffe\"", "\"lineage\":\"x\""),
        // Not a struct; not a type.
        (
            r#""schema":"{\"type\":\"struct\",\"fields\":[]}""#,
            r#""schema":"\"long\"""#,
        ),
        (
            r#""schema":"{\"type\":\"struct\",\"fields\":[]}""#,
            r#""schema":"{""#,
        ),
        ("\"next_operator_id\":6", "\"next_operator_id\":5"),
        // State slots: used once, below the next one, and there; the next one at most one past the last.
        ("\"slot\":7,", "\"slot\":8,"),
        ("\"slot\":7,", "\"slot\":9,"),
        ("\"slot\":7,", ""),
        ("\"slot\":7,", "\"slot\":65536,"),
        ("\"next_state_slot\":9", "\"next_state_slot\":8"),
        ("\"next_state_slot\":9", "\"next_state_slot\":65537"),
        ("\"next_state_slot\":9,", ""),
        // The schema new values have is one the state lists.
        ("\"value_schema_id\":0", "\"value_schema_id\":1"),
        // Two snapshots of an operator share key groups.
        ("\"groups_start\":2048", "\"groups_start\":2047"),
        ("\"name\":\"right\"", "\"name\":\"default\""),
        ("\"id\":5", "\"id\":4"),
        ("\"ordinal\":1", "\"ordinal\":2"),
        ("\"ordinal\":1", "\"ordinal\":0"),
        (
            "\"engine_version\":\"0.4.0-test\"",
            "\"engine_version\":\"\"",
        ),
        // Plan features are sorted, unique and named (ADR 0040).
        (
            "[\"limit_offset\",\"window\"]",
            "[\"window\",\"limit_offset\"]",
        ),
        ("[\"limit_offset\",\"window\"]", "[\"window\",\"window\"]"),
        ("[\"limit_offset\",\"window\"]", "[\"\",\"window\"]"),
    ] {
        assert!(body.contains(from), "{from}");
        let changed = body.replacen(from, to, 1);
        let bytes = reframe(&changed);
        assert!(
            matches!(
                Manifest::decode(&bytes),
                Err(CheckpointFileError::Body { .. })
            ),
            "{from} -> {to}"
        );
    }
}

#[test]
fn missing_plan_features_names_unknown_and_unimplemented_ids() {
    let mut m = sample();
    assert!(m.missing_plan_features(&ReaderFeatures::all()).is_empty());
    m.plan_features.insert("zz_from_a_newer_build".to_owned());
    assert_eq!(
        m.missing_plan_features(&ReaderFeatures::all()),
        ["zz_from_a_newer_build"]
    );
    // A reader without `window` (an older or partial build) misses it too, in sorted order.
    let older = ReaderFeatures::only([krishiv_plan_codec::Feature::LimitOffset]);
    assert_eq!(
        m.missing_plan_features(&older),
        ["window", "zz_from_a_newer_build"]
    );
    // An unknown id survives a round trip, so the refusal can name it.
    let back = Manifest::decode(&m.encode(W).unwrap()).unwrap();
    assert_eq!(back.plan_features, m.plan_features);
}

/// E22, Fable r1 P1: a body the strict decode refuses still names its writer when the two
/// fields read, so start can refuse a missing feature by name.
#[test]
fn a_body_error_names_the_writer_when_it_reads() {
    let mut m = sample();
    m.engine_version = "0.9.0".to_owned();
    m.plan_features.insert("zz_from_a_newer_build".to_owned());
    let text = String::from_utf8(m.encode(W).unwrap()).unwrap();
    let mut value: serde_json::Value =
        serde_json::from_str(text.split_once('\n').unwrap().1).unwrap();
    value["added_by_a_newer_build"] = 1.into();
    match Manifest::decode(&reframe(&value.to_string())) {
        Err(CheckpointFileError::Body {
            written_by: Some(by),
            ..
        }) => {
            assert_eq!(by.engine_version, "0.9.0");
            assert!(
                by.plan_features
                    .contains(&"zz_from_a_newer_build".to_owned())
            );
        }
        other => panic!("{other:?}"),
    }
    value["plan_features"] = "not a list".into();
    assert!(matches!(
        Manifest::decode(&reframe(&value.to_string())),
        Err(CheckpointFileError::Body {
            written_by: None,
            ..
        })
    ));
}

/// `body` with a fresh header (valid length and checksum).
fn reframe(body: &str) -> Vec<u8> {
    let value: serde_json::Value = serde_json::from_str(body).unwrap();
    crate::checkpoint_file::encode("manifest", MANIFEST_FORMAT_VERSION, W, &value).unwrap()
}

/// `sample`'s body as JSON, changed by `f`, refused as a body error naming `why`.
fn assert_refused(f: impl FnOnce(&mut serde_json::Value), why: &str) {
    let good = String::from_utf8(sample().encode(W).unwrap()).unwrap();
    let mut value: serde_json::Value =
        serde_json::from_str(good.split_once('\n').unwrap().1).unwrap();
    f(&mut value);
    let bytes = reframe(&value.to_string());
    match Manifest::decode(&bytes) {
        Err(e @ CheckpointFileError::Body { .. }) => {
            assert!(e.to_string().contains(why), "{why}: {e}");
        }
        other => panic!("{why}: {other:?}"),
    }
}

#[test]
fn a_repeated_entry_in_any_list_is_refused() {
    for list in [
        "source_offsets",
        "source_identities",
        "high_water",
        "state",
        "sinks",
        "watermarks",
        "split_watermarks",
        "ended_splits",
        "cleaned_through",
    ] {
        assert_refused(
            |v| {
                let entries = v[list].as_array_mut().unwrap();
                let first = entries[0].clone();
                entries.push(first);
            },
            &format!("{list}: duplicate entry"),
        );
    }
    assert_refused(
        |v| {
            let splits = v["ended_splits"][0]["splits"].as_array_mut().unwrap();
            let first = splits[0].clone();
            splits.push(first);
        },
        "duplicate split",
    );
}

/// A snapshot of an idle range is older than its checkpoint, as one of `sample`'s is; none is newer.
#[test]
fn a_snapshot_newer_than_its_checkpoint_is_refused() {
    let decoded = Manifest::decode(&sample().encode(W).unwrap()).unwrap();
    let epochs: Vec<_> = (decoded.state[&StateOperatorId(4)].iter())
        .map(|s| s.epoch.0)
        .collect();
    assert_eq!(epochs, [12, 9]);
    assert_refused(
        |v| v["state"][0]["snapshots"][1]["epoch"] = 13.into(),
        "has epoch 13, after the checkpoint's epoch 12",
    );
}

#[test]
fn sink_commit_groups_must_increase() {
    for c in [10, 9] {
        assert_refused(
            |v| {
                let sinks = v["sinks"].as_array_mut().unwrap();
                let sink = sinks
                    .iter_mut()
                    .find(|s| !s["groups"].as_array().unwrap().is_empty())
                    .unwrap();
                let groups = sink["groups"].as_array_mut().unwrap();
                let mut next = groups[0].clone();
                next["c"] = c.into();
                groups.push(next);
            },
            "groups must increase",
        );
    }
}

/// Fable r1 nit 3: a state entry whose operator is not in `operators` does not decode, so the
/// plan check sees every operator that has state.
#[test]
fn state_of_an_operator_not_in_operators_is_refused() {
    let mut m = sample();
    let snaps = m.state.remove(&StateOperatorId(4)).unwrap();
    m.state.insert(StateOperatorId(2), snaps);
    let err = Manifest::decode(&m.encode(W).unwrap()).unwrap_err();
    assert!(
        err.to_string()
            .contains("state of operator id 2 names no operator in `operators`"),
        "{err}"
    );
}

/// F3, F21a: `detail` is hex like `lineage`, and a name is written only when there is one.
#[test]
fn an_operators_detail_and_name_round_trip() {
    let text = String::from_utf8(sample().encode(W).unwrap()).unwrap();
    assert!(text.contains(r#""detail":"0000000000000000""#), "{text}");
    let mut m = sample();
    let op = m.operators.get_mut(&StateOperatorId(4)).unwrap();
    op.descriptor = op
        .descriptor
        .clone()
        .with_detail(u64::MAX - 2)
        .with_name("totals \u{e9}");
    let bytes = m.encode(W).unwrap();
    assert_eq!(Manifest::decode(&bytes).unwrap(), m);
    let text = String::from_utf8(bytes).unwrap();
    assert!(text.contains(r#""detail":"fffffffffffffffd""#), "{text}");
    let body: serde_json::Value = serde_json::from_str(text.split_once('\n').unwrap().1).unwrap();
    assert_eq!(body["operators"][0]["name"], "totals \u{e9}");
    assert!(body["operators"][1].get("name").is_none(), "{text}");
}

/// A checkpoint written before `detail` was in the format is refused with the reason.
#[test]
fn an_operator_without_detail_or_with_a_bad_name_is_refused() {
    assert_refused(
        |v| {
            v["operators"][0].as_object_mut().unwrap().remove("detail");
        },
        "missing field `detail`",
    );
    assert_refused(|v| v["operators"][0]["detail"] = "xyz".into(), "bad detail");
    assert_refused(|v| v["operators"][0]["name"] = "".into(), "0 characters");
    assert_refused(
        |v| v["operators"][0]["name"] = "a".repeat(129).into(),
        "129 characters",
    );
    assert_refused(
        |v| {
            for op in v["operators"].as_array_mut().unwrap() {
                op["name"] = "a".into();
            }
        },
        "two stateful operators have the name \"a\"",
    );
}

#[test]
fn a_bad_operator_name_is_not_written() {
    let mut m = sample();
    for op in m.operators.values_mut() {
        op.descriptor = op.descriptor.clone().with_name("a");
    }
    let error = m.encode(W).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("two stateful operators have the name"),
        "{error}"
    );
}
