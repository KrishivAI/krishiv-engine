// SPDX-License-Identifier: Apache-2.0
//! The messages between coordinator and worker: their golden bytes, and what
//! a reader and a writer refuse.
//!
//! `KRISHIV_BLESS_GOLDEN=1` writes only a golden file that is missing.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test code"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use krishiv_common::error::{
    DivideByZero, ErrorContextType, ErrorQueryContext, KrishivConnectorUnavailable, KrishivError,
};
use krishiv_exec::ExecConfig;
use krishiv_exec::physical::{
    ExchangeId, ExchangeInput, MarksId, ScanId, ScanSplits, SplitFileRef, TaskSpec,
};
use krishiv_exec::values::BuildMarks;
use krishiv_io::split::{FilePartition, FileSplit};
use krishiv_io::{ByteRange, DisabledReason, FilterId, FilterSnapshot, StoreId, VersionToken};
use krishiv_plan_codec::task::control::{
    AttemptKey, CancelScope, CancelTasks, FetchUdf, Hello, HelloReply, NodeRole, ReleaseQuery,
    ReleaseReason, UdfChunk,
};
use krishiv_plan_codec::task::error::RemoteError;
use krishiv_plan_codec::task::parts::{OutputMember, WorkerPlace};
use krishiv_plan_codec::task::report::{
    Done, MAX_CONNECTOR_COMMIT, MapStats, Marks, ObservedMetrics, Output, OutputAt,
    OutputPartition, ReportAck, TaskEnd, TaskKey, TaskReport, TaskUsage, Verdict,
};
use krishiv_plan_codec::task::stage::{
    Artifact, ArtifactKind, EnvironmentRef, Location, LocationAt, PlanBytes, RemoteFilter,
    RunStage, StageInputs, UdfEntry, UdfManifest,
};
use krishiv_plan_codec::task::tasks::{
    CacheFill, ConnectorFilter, ConnectorScan, Cut, Extent, InputDetail, MapRange, Repeatability,
    RunTasks, Slice, TaskOrder, require_marks,
};
use krishiv_plan_codec::task::version::{InUse, Member, check_join, finalise};
use krishiv_plan_codec::task::{
    Build, FEATURES, Header, LOG_SUPPORTED, Message, OpaqueBytes, PROTOCOL, Record, SUPPORTED,
    Supported, THIS_BUILD, TaskError, Token, decode_message, decode_record, encode_message,
    encode_record, encode_reports, kind, proto,
};
use krishiv_types::stream::QueryId;
use object_store::path::Path as ObjectPath;
use prost::Message as _;

const QUERY: QueryId = QueryId(0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10);
/// The token of every message here; no `Debug` text and no error may show it.
const SECRET: &[u8; 16] = b"MARKER-MARKER-12";

fn header() -> Header {
    Header {
        protocol: PROTOCOL,
        term: 7,
        traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_owned(),
    }
}

fn token() -> Token {
    Token::new(*SECRET)
}

fn opaque() -> OpaqueBytes {
    OpaqueBytes(SECRET.to_vec())
}

fn members() -> Vec<OutputMember> {
    vec![
        OutputMember {
            map: 0,
            stage_attempt: 0,
            attempt: 0,
        },
        OutputMember {
            map: 4,
            stage_attempt: 1,
            attempt: 2,
        },
    ]
}

fn place() -> WorkerPlace {
    WorkerPlace {
        node_id: 3,
        incarnation: 99,
        address: "10.0.0.3:7070".to_owned(),
    }
}

fn failure() -> RemoteError {
    let error: KrishivError = DivideByZero {
        config: "\"spark.sql.ansi.enabled\"".to_owned(),
    }
    .into();
    let error = error
        .with_query_context(ErrorQueryContext {
            context_type: ErrorContextType::Sql,
            fragment: "1/0".to_owned(),
            start: 7,
            stop: 9,
            object_type: "VIEW".to_owned(),
            object_name: "v".to_owned(),
            call_site: String::new(),
            summary: "== SQL ==".to_owned(),
        })
        .with_cause(
            KrishivConnectorUnavailable {
                connector: "kafka".to_owned(),
                reason: "gone.".to_owned(),
            }
            .into(),
        );
    RemoteError {
        error,
        retryable: true,
        node: "worker-3".to_owned(),
        query: Some(QUERY),
        stage: Some(2),
        partition: Some(0),
        attempt: Some(1),
    }
}

fn hello() -> Hello {
    Hello {
        node_id: 3,
        node_name: "worker-3".to_owned(),
        role: NodeRole::Worker,
        reads: SUPPORTED,
        plan_epoch: 1,
        plan_features: vec!["ivm_v1".to_owned(), "stream_exchange".to_owned()],
    }
}

fn run_stage() -> RunStage {
    RunStage {
        query: QUERY,
        tenant: "acme".to_owned(),
        stage: 2,
        plan_revision: 1,
        plan: PlanBytes(vec![1, 2, 3]),
        settings: off_default(),
        udfs: Some(UdfManifest {
            udfs: vec![
                UdfEntry {
                    name: "f".to_owned(),
                    version: 1,
                    digest: [1; 32],
                    size: 10,
                },
                UdfEntry {
                    name: "f".to_owned(),
                    version: 2,
                    digest: [2; 32],
                    size: 11,
                },
            ],
            environment: Some(EnvironmentRef {
                digest: [3; 32],
                artifacts: [
                    ArtifactKind::PythonFile,
                    ArtifactKind::Archive,
                    ArtifactKind::File,
                ]
                .into_iter()
                .map(|kind| Artifact {
                    kind,
                    name: format!("{kind:?}"),
                    digest: [4; 32],
                    size: 12,
                })
                .collect(),
            }),
            runner_conf: [("spark.sql.execution.arrow.maxRecordsPerBatch", "100")]
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .into(),
            process_tz: "Europe/Berlin".to_owned(),
        }),
        fetch_token: token(),
        filters: vec![RemoteFilter {
            id: FilterId(5),
            build_stage: 1,
            content: 8,
        }],
        inline_budget: Some(0),
    }
}

/// Every setting off its default.
fn off_default() -> ExecConfig {
    let d = ExecConfig::default();
    ExecConfig {
        batch_size: d.batch_size + 1,
        morsel_rows: d.morsel_rows + 1,
        result_buffer_per_slot: d.result_buffer_per_slot + 1,
        stall_threshold: d.stall_threshold + Duration::from_nanos(1),
        fail_on_stall: !d.fail_on_stall,
        seed: Some(0),
        agg_row_layout: !d.agg_row_layout,
        agg_direct_keys: !d.agg_direct_keys,
        detailed_metrics: !d.detailed_metrics,
        join_row_layout: !d.join_row_layout,
        join_direct_index: !d.join_direct_index,
        join_radix_bits: d.join_radix_bits + 1,
        sort_hash_buckets: !d.sort_hash_buckets,
        join_merge_buffer_bytes: d.join_merge_buffer_bytes + 1,
        shared_broadcast_bytes: Some(77),
        join_idle_spill_after: d.join_idle_spill_after + Duration::from_nanos(1),
        deterministic_order: !d.deterministic_order,
        union_output_partitioning: !d.union_output_partitioning,
        coalesce_input: !d.coalesce_input,
        dataflow_scheduling: !d.dataflow_scheduling,
        max_cores: Some(3),
    }
}

fn file(version: VersionToken, modified_micros: Option<i64>) -> SplitFileRef {
    SplitFileRef {
        store: StoreId::new("s3://bucket"),
        path: ObjectPath::from("a/b c.parquet"),
        size: 100,
        version,
        modified_micros,
    }
}

fn scan(files: Vec<SplitFileRef>) -> ScanSplits {
    ScanSplits::Files {
        files: files.into(),
        partitions: vec![FilePartition {
            index: 6,
            splits: vec![FileSplit {
                file: 0,
                range: ByteRange { start: 4, end: 90 },
            }],
        }],
    }
}

fn marks() -> BuildMarks {
    BuildMarks::new(70, vec![5, 1]).unwrap()
}

fn spec(partition: u32) -> TaskSpec {
    TaskSpec {
        stage: 2,
        stage_attempt: 1,
        partition,
        partitions: 2,
        attempt: 3,
        scans: BTreeMap::new(),
        exchanges: BTreeMap::new(),
        output: None,
        filters: BTreeMap::new(),
        marks: BTreeMap::new(),
    }
}

fn order() -> TaskOrder {
    let mut order = TaskOrder::new(spec(1));
    order.spec.output = Some(8);
    order.spec.scans = BTreeMap::from([
        (
            ScanId(1),
            scan(vec![file(VersionToken::ETag("\"e\"".into()), None)]),
        ),
        (ScanId(2), scan(vec![file(VersionToken::Immutable, None)])),
        (
            ScanId(3),
            scan(vec![file(VersionToken::Modified(-5), Some(9))]),
        ),
    ]);
    order.repeatable = BTreeMap::from([
        (ScanId(1), Repeatability::IfUnchanged),
        (ScanId(2), Repeatability::Pinned),
        (ScanId(3), Repeatability::NotRepeatable),
    ]);
    let input = |reduce| ExchangeInput {
        stage_attempt: 1,
        maps: 5,
        reduce,
    };
    order.spec.exchanges = BTreeMap::from([
        (ExchangeId(1), input(vec![0])),
        (ExchangeId(2), input(vec![0, 1])),
    ]);
    order.inputs = BTreeMap::from([
        (
            ExchangeId(1),
            InputDetail {
                revision: 2,
                extents: vec![Extent {
                    location: 1,
                    offset: 0,
                    length: 50,
                    rows: 3,
                }],
                slice: Some(Slice {
                    from: Cut {
                        map: 0,
                        sequence: 4,
                    },
                    to: Some(Cut {
                        map: 1,
                        sequence: 0,
                    }),
                }),
                map_ranges: vec![],
            },
        ),
        (
            ExchangeId(2),
            InputDetail {
                map_ranges: vec![MapRange {
                    map: 4,
                    start: 0,
                    end: 2,
                }],
                ..InputDetail::default()
            },
        ),
    ]);
    order.disabled_filters = BTreeSet::from([FilterId(6)]);
    order.spec.marks = BTreeMap::from([(MarksId(9), marks().encode())]);
    order.marks_content = BTreeMap::from([(MarksId(9), 0)]);
    order.connector_splits = BTreeMap::from([
        (ScanId(20), vec![opaque(), OpaqueBytes(vec![])]),
        (ScanId(21), vec![]),
    ]);
    order
}

fn run_tasks() -> RunTasks {
    let connector = |scan, filter| ConnectorScan {
        scan: ScanId(scan),
        filter,
        state: opaque(),
        shared: opaque(),
        limit_ok: true,
    };
    let filter = ConnectorFilter {
        pushed: vec![true, false],
        hash: vec![1],
    };
    RunTasks {
        query: QUERY,
        stage: 2,
        plan_revision: 1,
        tasks: vec![order()],
        cache_fills: vec![CacheFill {
            cache_id: vec![1],
            fill_id: vec![2],
            token: token(),
        }],
        connector_scans: vec![connector(20, Some(filter))],
        python_scans: vec![connector(21, None)],
        connector_write: Some(opaque()),
    }
}

fn key() -> TaskKey {
    TaskKey {
        query: QUERY,
        stage: 2,
        stage_attempt: 1,
        partition: 1,
        attempt: 3,
    }
}

fn output(at: OutputAt) -> Output {
    Output {
        exchange: ExchangeId(8),
        footer_checksum: (!matches!(at, OutputAt::Inline(_))).then_some(0xDEAD_BEEF),
        at,
        members: members(),
        partitions: vec![
            OutputPartition {
                offset: 0,
                length: 10,
                rows: 1,
            },
            OutputPartition {
                offset: 10,
                length: 6,
                rows: 0,
            },
        ],
        bounds_revision: Some(1),
    }
}

fn done() -> Done {
    Done {
        bytes_read: 1000,
        filters: BTreeMap::from([(
            FilterId(5),
            FilterSnapshot::Disabled(DisabledReason::ProducerFailed),
        )]),
        marks: BTreeMap::from([(
            MarksId(9),
            Marks {
                bits: marks(),
                content: 4,
            },
        )]),
        output: Some(output(OutputAt::Worker(place()))),
        map_stats: Some(MapStats {
            rows: vec![1, 0],
            bytes: vec![30, 0],
            sketch: vec![7],
        }),
        observed_metrics: vec![ObservedMetrics {
            name: "m".to_owned(),
            partial: opaque(),
        }],
        connector_commit: Some(opaque()),
    }
}

fn report(end: TaskEnd) -> TaskReport {
    TaskReport {
        task: key(),
        end,
        usage: Some(TaskUsage::default()),
        operator_profile: Some(opaque()),
    }
}

fn done_report(done: Done) -> Message {
    Message::TaskReports(vec![report(TaskEnd::Done(Box::new(done)))])
}

fn reports() -> Vec<TaskReport> {
    let inline = Done {
        output: Some(output(OutputAt::Inline(opaque()))),
        ..Done::default()
    };
    vec![
        report(TaskEnd::Done(Box::new(done()))),
        report(TaskEnd::Done(Box::new(inline))),
        report(TaskEnd::Failed(Box::new(failure()))),
    ]
}

fn stage_inputs() -> StageInputs {
    StageInputs {
        query: QUERY,
        stage: 2,
        exchange: ExchangeId(1),
        revision: 3,
        base: 2,
        locations: vec![
            Location {
                id: 1,
                at: LocationAt::Worker(place()),
                members: members(),
                copy: Some(0),
            },
            Location {
                id: 2,
                at: LocationAt::Object("x/y".to_owned()),
                members: members(),
                copy: None,
            },
        ],
        removed: vec![0],
        content: Some(8),
    }
}

/// One of each kind, with every field in use.
fn messages() -> Vec<(&'static str, Message)> {
    vec![
        ("001-hello", Message::Hello(hello())),
        (
            "002-hello-reply",
            Message::HelloReply(HelloReply::Accepted { active_protocol: 2 }),
        ),
        ("003-run-stage", Message::RunStage(Box::new(run_stage()))),
        ("004-run-tasks", Message::RunTasks(run_tasks())),
        ("005-task-reports", Message::TaskReports(reports())),
        (
            "006-cancel-tasks",
            Message::CancelTasks(CancelTasks {
                query: QUERY,
                scope: CancelScope::Attempts {
                    stage: 2,
                    attempts: vec![AttemptKey {
                        stage_attempt: 1,
                        partition: 1,
                        attempt: 3,
                    }],
                },
            }),
        ),
        (
            "007-release-query",
            Message::ReleaseQuery(ReleaseQuery {
                query: QUERY,
                reason: ReleaseReason::Idle,
            }),
        ),
        (
            "009-fetch-udf",
            Message::FetchUdf(FetchUdf {
                query: QUERY,
                digest: [1; 32],
                offset: 5,
                fetch_token: token(),
            }),
        ),
        (
            "010-udf-chunk",
            Message::UdfChunk(UdfChunk {
                total: 40,
                offset: 5,
                data: opaque(),
            }),
        ),
        ("011-error", Message::Error(Box::new(failure()))),
        ("200-stage-inputs", Message::StageInputs(stage_inputs())),
        (
            "201-reports-ack",
            Message::ReportsAck(vec![
                ReportAck {
                    task: key(),
                    verdict: Verdict::Kept,
                },
                ReportAck {
                    task: key(),
                    verdict: Verdict::Dropped,
                },
            ]),
        ),
    ]
}

fn encode(message: &Message) -> Vec<u8> {
    encode_message(message, &header(), THIS_BUILD).unwrap()
}

fn encode_error(message: &Message) -> String {
    match encode_message(message, &header(), THIS_BUILD).unwrap_err() {
        TaskError::Invalid(problem) => problem,
        e => panic!("not an invalid field: {e:?}"),
    }
}

/// The bytes of `message` after a change of its envelope.
fn changed(message: &Message, change: impl FnOnce(&mut proto::Envelope)) -> Vec<u8> {
    let mut envelope = raw::<proto::Envelope>(&encode(message));
    change(&mut envelope);
    envelope.encode_to_vec()
}

/// The bytes of `message` after a change of its body.
fn changed_body<M: prost::Message + Default>(
    message: &Message,
    change: impl FnOnce(&mut M),
) -> Vec<u8> {
    changed(message, |envelope| {
        let mut body = raw::<M>(&envelope.body);
        change(&mut body);
        envelope.body = body.encode_to_vec();
    })
}

#[expect(clippy::disallowed_methods, reason = "the test's own bytes")]
fn raw<M: prost::Message + Default>(bytes: &[u8]) -> M {
    M::decode(bytes).unwrap()
}

fn decode_error(bytes: &[u8]) -> TaskError {
    decode_message(bytes, THIS_BUILD).unwrap_err()
}

fn corrupt(bytes: &[u8]) -> String {
    match decode_error(bytes) {
        TaskError::Corrupt(problem) => problem,
        e => panic!("not corrupt: {e:?}"),
    }
}

/// Bless only what is missing: a golden never changes.
fn golden(name: &str, bytes: &[u8]) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden-task")
        .join(format!("{name}.bin"));
    if !path.exists() && std::env::var_os("KRISHIV_BLESS_GOLDEN").is_some() {
        std::fs::write(&path, bytes).unwrap();
    }
    std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

#[test]
fn every_kind_has_its_golden_bytes_both_ways() {
    for (name, message) in messages() {
        let bytes = encode(&message);
        assert_eq!(bytes, golden(name, &bytes), "{name}");
        let received = decode_message(&bytes, THIS_BUILD).unwrap();
        let frozen = kind::is_frozen(message.kind());
        assert_eq!(
            received.header.protocol,
            if frozen { 1 } else { PROTOCOL },
            "{name}"
        );
        assert_eq!(received.header.term, 7);
        assert_eq!(received.header.traceparent, header().traceparent);
        assert_eq!(
            encode(&received.message),
            bytes,
            "{name}: read and written again"
        );
        assert_eq!(
            format!("{:?}", received.message),
            format!("{message:?}"),
            "{name}"
        );
    }
}

#[test]
fn every_kind_is_in_the_goldens() {
    let here: BTreeSet<u32> = messages().iter().map(|(_, m)| m.kind()).collect();
    let all: BTreeSet<u32> = kind::KINDS
        .iter()
        .copied()
        .filter(|kind| kind::is_message(*kind))
        .collect();
    assert_eq!(here, all);
    for (name, message) in messages() {
        assert!(
            name.starts_with(&format!("{:03}-", message.kind())),
            "{name}"
        );
    }
}

#[test]
fn a_version_out_of_range_is_refused_by_name_for_every_kind() {
    for (name, message) in messages() {
        let frozen = kind::is_frozen(message.kind());
        let zero = changed(&message, |e| e.protocol = 0);
        assert!(corrupt(&zero).contains("protocol"), "{name}");
        let (wrong, min, max) = if frozen {
            (vec![2, 3], 1, 1)
        } else {
            (vec![1, 3], 2, 2)
        };
        for found in wrong {
            let bytes = changed(&message, |e| e.protocol = found);
            assert_eq!(
                decode_error(&bytes),
                TaskError::Protocol {
                    found,
                    supported: Supported { min, max }
                },
                "{name}"
            );
        }
    }
    let error = TaskError::Protocol {
        found: 3,
        supported: SUPPORTED,
    }
    .krishiv_error("w1");
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_PROTOCOL_VERSION_UNSUPPORTED"
    );
    assert!(error.message().contains("w1"), "{}", error.message());
}

#[test]
fn a_later_build_reads_the_frozen_kinds_and_this_builds_messages() {
    let build = Build {
        supported: Supported { min: 2, max: 3 },
        features: FEATURES,
    };
    for (name, message) in messages() {
        decode_message(&encode(&message), build).unwrap_or_else(|e| panic!("{name}: {e}"));
    }
    let build = Build {
        supported: Supported { min: 3, max: 4 },
        features: FEATURES,
    };
    for (name, message) in messages() {
        let read = decode_message(&encode(&message), build);
        assert_eq!(read.is_ok(), kind::is_frozen(message.kind()), "{name}");
    }
}

#[test]
fn kinds_do_not_cross_between_the_log_and_a_connection() {
    let record = encode_record(&Record::ClusterVersion { protocol: 1 }, 1, 1).unwrap();
    assert!(corrupt(&record).contains("stored record"));
    for (name, message) in messages() {
        let bytes = encode(&message);
        assert!(decode_record(&bytes, SUPPORTED).is_err(), "{name}");
        assert!(decode_record(&bytes, LOG_SUPPORTED).is_err(), "{name}");
    }
    let hello = Message::Hello(hello());
    assert!(corrupt(&changed(&hello, |e| e.kind = 0)).contains("kind"));
    for unknown in [8, 12, 202] {
        let bytes = changed(&Message::RunTasks(run_tasks()), |e| e.kind = unknown);
        assert_eq!(decode_error(&bytes), TaskError::Kind(unknown));
    }
    let error = TaskError::Kind(202).krishiv_error("w1");
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_PROTOCOL_FEATURE_UNSUPPORTED"
    );
    let damaged = decode_error(&changed(&hello, |e| e.kind = 0)).krishiv_error("w1");
    assert_eq!(damaged.error_class().name(), "KRISHIV_PROTOCOL_CORRUPT");
    assert!(damaged.to_string().contains("w1"), "{damaged}");
}

#[test]
fn a_cluster_version_out_of_range_is_refused() {
    for protocol in [0, SUPPORTED.max + 1] {
        let bytes = encode_record(&Record::ClusterVersion { protocol: 1 }, 1, 1).unwrap();
        let mut envelope = raw::<proto::Envelope>(&bytes);
        envelope.body = proto::ClusterVersion { protocol }.encode_to_vec();
        assert!(
            decode_record(&envelope.encode_to_vec(), SUPPORTED).is_err(),
            "{protocol}"
        );
    }
}

#[test]
fn features_are_named_and_checked() {
    let message = Message::RunTasks(run_tasks());
    let bytes = encode(&message);
    let envelope = raw::<proto::Envelope>(&bytes);
    assert_eq!(
        envelope.required_features,
        [
            "cache_blocks",
            "connector_scan",
            "connector_write",
            "map_reduce_ranges",
            "partition_slices",
            "python_source"
        ]
    );
    let unknown = changed(&message, |e| e.required_features.push("zzz".to_owned()));
    assert_eq!(
        decode_error(&unknown),
        TaskError::Features(vec!["zzz".to_owned()])
    );
    // A feature that is in the body and not in the list would be read by an
    // older build as if it were not there.
    let silent = changed(&message, |e| {
        e.required_features.retain(|f| f != "partition_slices");
    });
    assert!(corrupt(&silent).contains("partition_slices"));
    // Neither side gets a feature that it does not have.
    let old = Build {
        supported: SUPPORTED,
        features: &[],
    };
    assert!(matches!(
        encode_message(&message, &header(), old),
        Err(TaskError::Features(_))
    ));
    assert!(matches!(
        decode_message(&bytes, old),
        Err(TaskError::Features(_))
    ));
    // An unknown field that no feature announces may be skipped.
    let extra = changed(&message, |e| e.body.extend([0xF8, 0x3F, 1]));
    decode_message(&extra, THIS_BUILD).unwrap();
}

#[test]
fn a_cut_or_random_message_is_an_error_and_no_panic() {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut random = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for (name, message) in messages() {
        let bytes = encode(&message);
        for end in 0..bytes.len() {
            // The body is the last field, so every cut breaks the envelope.
            assert!(
                decode_message(&bytes[..end], THIS_BUILD).is_err(),
                "{name} cut at {end}"
            );
        }
        let body = raw::<proto::Envelope>(&bytes).body;
        for end in 0..body.len() {
            let cut = changed(&message, |e| e.body.truncate(end));
            let _ = decode_message(&cut, THIS_BUILD);
        }
        for _ in 0..300 {
            let mut bytes = bytes.clone();
            let at = usize::try_from(random() % bytes.len() as u64).unwrap();
            bytes[at] = random().to_le_bytes()[0];
            let _ = decode_message(&bytes, THIS_BUILD);
        }
        let noise: Vec<u8> = (0..200).map(|_| random().to_le_bytes()[0]).collect();
        let _ = decode_message(&changed(&message, |e| e.body = noise), THIS_BUILD);
        assert!(
            corrupt(&changed(&message, |e| e.body.clear())).contains("empty"),
            "{name}"
        );
    }
}

#[test]
fn too_many_tasks_are_refused_before_they_are_read() {
    let bytes = changed(&Message::RunTasks(run_tasks()), |e| {
        // Empty tasks: two bytes each on the wire, many more in memory.
        e.body = [0x22, 0x00].repeat(200_000);
    });
    let field = proto::RunTasks {
        tasks: vec![proto::Task::default()],
        ..Default::default()
    };
    assert_eq!(
        field.encode_to_vec()[0],
        0x22,
        "the field number of the tasks"
    );
    assert!(corrupt(&bytes).contains("100000"), "{}", corrupt(&bytes));
}

#[test]
fn every_setting_has_to_be_there() {
    let message = Message::RunStage(Box::new(run_stage()));
    let settings = raw::<proto::RunStage>(&raw::<proto::Envelope>(&encode(&message)).body)
        .settings
        .unwrap()
        .encode_to_vec();
    // Each field of the settings is one record: leave out one at a time.
    let mut fields = Vec::new();
    let mut rest = settings.as_slice();
    while !rest.is_empty() {
        let before = rest;
        let (_, wire) = prost::encoding::decode_key(&mut rest).unwrap();
        match wire {
            prost::encoding::WireType::Varint => {
                prost::encoding::decode_varint(&mut rest).unwrap();
            }
            prost::encoding::WireType::LengthDelimited => {
                let length = prost::encoding::decode_varint(&mut rest).unwrap();
                rest = &rest[usize::try_from(length).unwrap()..];
            }
            wire => panic!("a setting of wire type {wire:?}"),
        }
        fields.push(&before[..before.len() - rest.len()]);
    }
    assert_eq!(fields.len(), 21);
    let mut named = BTreeSet::new();
    for leave_out in 0..fields.len() {
        let mut left = fields.clone();
        left.remove(leave_out);
        let partial = raw::<proto::ExecSettings>(&left.concat());
        let bytes = changed_body::<proto::RunStage>(&message, |m| m.settings = Some(partial));
        named.insert(corrupt(&bytes));
    }
    assert_eq!(
        named.len(),
        21,
        "each error names its own setting: {named:?}"
    );
}

#[test]
fn settings_travel_with_and_without_a_value() {
    for (seed, broadcast, cores) in [
        (None, None, None),
        (Some(0), Some(0), Some(1)),
        (Some(u64::MAX), None, Some(8)),
    ] {
        let mut run = run_stage();
        run.settings.seed = seed;
        run.settings.shared_broadcast_bytes = broadcast;
        run.settings.max_cores = cores;
        let bytes = encode(&Message::RunStage(Box::new(run.clone())));
        let Message::RunStage(read) = decode_message(&bytes, THIS_BUILD).unwrap().message else {
            panic!("another kind");
        };
        assert_eq!(
            format!("{:?}", read.settings),
            format!("{:?}", run.settings)
        );
    }
}

fn error_there_and_back(bytes: &[u8]) -> RemoteError {
    match decode_message(bytes, THIS_BUILD).unwrap().message {
        Message::Error(error) => *error,
        m => panic!("another kind: {m:?}"),
    }
}

#[test]
fn an_error_keeps_its_class_and_context() {
    let sent = failure();
    let read = error_there_and_back(&encode(&Message::Error(Box::new(sent.clone()))));
    assert_eq!(read.error.error_class().name(), "DIVIDE_BY_ZERO");
    assert_eq!(read.error.sql_state(), sent.error.sql_state());
    assert_eq!(read.error.message(), sent.error.message());
    assert_eq!(
        read.error.message_parameters(),
        sent.error.message_parameters()
    );
    assert_eq!(read.error.query_contexts(), sent.error.query_contexts());
    let cause: Vec<_> = read
        .error
        .causes()
        .map(|c| c.message().to_owned())
        .collect();
    assert_eq!(cause.len(), 1);
    assert!(cause[0].contains("kafka"), "{cause:?}");
    assert!(read.retryable);
    assert_eq!((read.node.as_str(), read.query), ("worker-3", Some(QUERY)));
}

#[test]
fn an_unknown_error_class_keeps_its_name_and_text() {
    let message = Message::Error(Box::new(failure()));
    let bytes = changed_body::<proto::Error>(&message, |e| {
        e.class = "KRISHIV_OF_LATER".to_owned();
        e.message = "something new".to_owned();
    });
    let read = error_there_and_back(&bytes);
    assert_eq!(read.error.error_class().name(), "KRISHIV_REMOTE_ERROR");
    assert!(read.error.message().contains("KRISHIV_OF_LATER"));
    assert!(read.error.message().contains("something new"));
}

fn member(name: &str, max: u32, reachable: bool) -> Member {
    Member {
        name: name.to_owned(),
        reads: Supported {
            min: 1.max(max - 1),
            max,
        },
        reachable,
    }
}

#[test]
fn finalise_names_every_node_that_is_behind() {
    for reachable in [true, false] {
        let members = [
            member("leader", 3, true),
            member("standby", 2, reachable),
            member("w1", 3, true),
        ];
        let error = finalise(2, 3, &members).unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_FINALIZE_REFUSED");
        assert!(error.message().contains("standby"), "{}", error.message());
        assert!(!error.message().contains("w1"), "{}", error.message());
    }
    let members = [member("leader", 3, true), member("w1", 3, false)];
    assert_eq!(
        finalise(2, 3, &members).unwrap(),
        Some(Record::ClusterVersion { protocol: 3 })
    );
    // Asked again: nothing to record.
    assert_eq!(finalise(3, 3, &members).unwrap(), None);
    for target in [1, 2, 5] {
        let error = finalise(3, target, &members).unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_PROTOCOL_VERSION_UNSUPPORTED"
        );
    }
}

#[test]
fn who_may_join() {
    let refusal = |reads: (u32, u32), active, in_use| {
        let reads = Supported {
            min: reads.0,
            max: reads.1,
        };
        check_join("w9", reads, active, in_use)
            .err()
            .map(|e| e.message().to_owned())
    };
    let nothing = InUse::default();
    assert_eq!(refusal((1, 2), 2, nothing), None);
    assert_eq!(refusal((2, 3), 2, nothing), None);
    // After finalise to 3 an old node cannot come back.
    assert!(refusal((1, 2), 3, nothing).unwrap().contains("w9"));
    // A log of 0.4 has no other nodes until it is finalised.
    assert!(
        refusal((1, 2), 1, nothing)
            .unwrap()
            .contains("run finalise first")
    );
    assert!(
        refusal((3, 4), 2, nothing)
            .unwrap()
            .contains("run finalise first")
    );
    let query = InUse {
        query: Some((QUERY, 2)),
        record: None,
    };
    assert!(
        refusal((3, 4), 3, query)
            .unwrap()
            .contains(&QUERY.to_string())
    );
    assert_eq!(refusal((2, 3), 3, query), None);
    let record = InUse {
        query: None,
        record: Some(2),
    };
    assert!(
        refusal((3, 4), 3, record)
            .unwrap()
            .contains("run a snapshot")
    );
}

#[test]
fn repeatable_scans_have_something_to_check() {
    let run = |version, modified, repeatable| {
        let mut order = TaskOrder::new(spec(0));
        order.spec.scans = BTreeMap::from([(ScanId(1), scan(vec![file(version, modified)]))]);
        order.repeatable = BTreeMap::from([(ScanId(1), repeatable)]);
        let mut run = run_tasks();
        run.connector_scans.clear();
        run.python_scans.clear();
        run.tasks = vec![order];
        Message::RunTasks(run)
    };
    let weak = run(
        VersionToken::ETag("".into()),
        None,
        Repeatability::IfUnchanged,
    );
    assert!(encode_error(&weak).contains("b c.parquet"));
    encode(&run(
        VersionToken::ETag("".into()),
        Some(1),
        Repeatability::IfUnchanged,
    ));
    encode(&run(
        VersionToken::ETag("".into()),
        None,
        Repeatability::NotRepeatable,
    ));
    let fixed = encode(&run(
        VersionToken::Immutable,
        None,
        Repeatability::IfUnchanged,
    ));
    let Message::RunTasks(read) = decode_message(&fixed, THIS_BUILD).unwrap().message else {
        panic!("another kind");
    };
    assert_eq!(read.tasks[0].repeatable[&ScanId(1)], Repeatability::Pinned);
    let absent = changed_body::<proto::RunTasks>(&Message::RunTasks(run_tasks()), |m| {
        m.tasks[0].scans[0].repeatable = 0;
    });
    assert!(corrupt(&absent).contains("repeatable"));
}

#[test]
fn a_scan_without_a_choice_is_not_repeatable() {
    let mut run = run_tasks();
    run.tasks[0].repeatable.clear();
    let bytes = encode(&Message::RunTasks(run));
    let Message::RunTasks(read) = decode_message(&bytes, THIS_BUILD).unwrap().message else {
        panic!("another kind");
    };
    let all = &read.tasks[0].repeatable;
    assert_eq!(all.len(), 3);
    assert!(all.values().all(|r| *r == Repeatability::NotRepeatable));
}

#[test]
fn build_bitmaps_are_never_left_out() {
    let Message::RunTasks(read) =
        decode_message(&encode(&Message::RunTasks(run_tasks())), THIS_BUILD)
            .unwrap()
            .message
    else {
        panic!("another kind");
    };
    let task = &read.tasks[0];
    require_marks([MarksId(9)], &task.spec.marks).unwrap();
    let error = require_marks([MarksId(9), MarksId(31)], &task.spec.marks).unwrap_err();
    assert!(error.to_string().contains("31"), "{error}");
    let error = require_marks([MarksId(31)], &done().marks).unwrap_err();
    assert!(error.to_string().contains("31"), "{error}");

    let cut = changed_body::<proto::RunTasks>(&Message::RunTasks(run_tasks()), |m| {
        m.tasks[0].marks[0].bits.pop();
    });
    assert!(corrupt(&cut).contains("the build bitmap 9"));
    let mut run = run_tasks();
    run.tasks[0].marks_content.clear();
    assert!(encode_error(&Message::RunTasks(run)).contains("content number"));

    let a = Marks {
        bits: marks(),
        content: 4,
    };
    let b = Marks {
        bits: BuildMarks::new(70, vec![2, 0]).unwrap(),
        content: 4,
    };
    assert_eq!(a.or(&b).unwrap().bits.words(), [7, 1]);
    assert!(a.or(&Marks { content: 5, ..b }).is_err());
}

#[test]
fn large_reports_do_not_share_a_message() {
    let large = || {
        let words = vec![1; 6 * 1024 * 1024 / 8];
        let bits = BuildMarks::new(64 * words.len() as u64, words).unwrap();
        let marks = BTreeMap::from([(MarksId(9), Marks { bits, content: 4 })]);
        report(TaskEnd::Done(Box::new(Done {
            marks,
            ..Done::default()
        })))
    };
    let count = |reports: &[TaskReport]| -> Vec<usize> {
        encode_reports(reports, &header(), THIS_BUILD)
            .unwrap()
            .iter()
            .map(
                |bytes| match decode_message(bytes, THIS_BUILD).unwrap().message {
                    Message::TaskReports(reports) => reports.len(),
                    m => panic!("another kind: {m:?}"),
                },
            )
            .collect()
    };
    assert_eq!(count(&[large(), large()]), [1, 1]);
    assert_eq!(count(&reports()), [3]);
    assert!(count(&[]).is_empty());
    assert!(encode_error(&Message::TaskReports(vec![])).contains("no report"));
}

/// Each change breaks one rule; the writer refuses it, by that rule.
#[test]
fn the_writer_refuses_a_broken_batch() {
    type Change = fn(&mut RunTasks);
    let cases: &[(&str, Change)] = &[
        ("no task", |r| r.tasks.clear()),
        ("twice", |r| r.tasks.push(r.tasks[0].clone())),
        ("partition 2 of 2", |r| r.tasks[0].spec.partition = 2),
        ("batch of stage 5", |r| r.stage = 5),
        ("has no input 77", |r| {
            r.tasks[0]
                .inputs
                .insert(ExchangeId(77), InputDetail::default());
        }),
        ("no revision", |r| {
            r.tasks[0].inputs.get_mut(&ExchangeId(1)).unwrap().revision = 0;
        }),
        ("ends before", |r| {
            let input = r.tasks[0].inputs.get_mut(&ExchangeId(1)).unwrap();
            let slice = input.slice.as_mut().unwrap();
            slice.to = Some(slice.from);
        }),
        ("more than one partition", |r| {
            r.tasks[0]
                .spec
                .exchanges
                .get_mut(&ExchangeId(1))
                .unwrap()
                .reduce = vec![0, 1];
        }),
        ("unknown map task", |r| {
            r.tasks[0]
                .inputs
                .get_mut(&ExchangeId(2))
                .unwrap()
                .map_ranges[0]
                .map = 5;
        }),
        ("no splits of the connector scan 21", |r| {
            r.tasks[0].connector_splits.remove(&ScanId(21));
        }),
        ("which its batch does not have", |r| r.python_scans.clear()),
        ("connector scan 20 is there twice", |r| {
            r.python_scans[0].scan = ScanId(20);
        }),
        ("the filter 3", |r| {
            r.tasks[0].spec.filters.insert(FilterId(3), vec![255]);
        }),
        ("the filter 6 is there twice", |r| {
            r.tasks[0].spec.filters.insert(FilterId(6), vec![]);
        }),
        ("no hash", |r| {
            r.connector_scans[0].filter.as_mut().unwrap().hash.clear();
        }),
        ("split of file", |r| {
            let mut splits = scan(vec![file(VersionToken::Immutable, None)]);
            if let ScanSplits::Files { partitions, .. } = &mut splits {
                partitions[0].splits[0].file = 1;
            }
            r.tasks[0].spec.scans.insert(ScanId(2), splits);
        }),
    ];
    for (problem, change) in cases {
        let mut run = run_tasks();
        change(&mut run);
        let error = encode_error(&Message::RunTasks(run));
        assert!(error.contains(problem), "{problem}: {error}");
    }
}

#[test]
fn the_writer_refuses_a_broken_stage() {
    type Change = fn(&mut RunStage);
    fn udfs(run: &mut RunStage) -> &mut UdfManifest {
        run.udfs.as_mut().unwrap()
    }
    let cases: &[(&str, Change)] = &[
        ("no plan", |r| r.plan.0.clear()),
        ("filter 5 is there twice", |r| r.filters.push(r.filters[0])),
        ("not sorted", |r| udfs(r).udfs.reverse()),
        ("version 1 of the function f is there twice", |r| {
            udfs(r).udfs[1].version = 1;
        }),
        ("time zone", |r| udfs(r).process_tz.clear()),
        ("spark.my.password", |r| {
            udfs(r)
                .runner_conf
                .insert("spark.my.password".to_owned(), "MARKER-1".to_owned());
        }),
    ];
    for (problem, change) in cases {
        let mut run = run_stage();
        change(&mut run);
        let error = encode_error(&Message::RunStage(Box::new(run)));
        assert!(error.contains(problem), "{problem}: {error}");
        assert!(!error.contains("MARKER"), "{error}");
    }
    // A session with files and no function.
    let mut run = run_stage();
    udfs(&mut run).udfs.clear();
    encode(&Message::RunStage(Box::new(run)));
}

#[test]
fn the_writer_refuses_broken_inputs_and_reports() {
    type Change = fn(&mut StageInputs);
    let cases: &[(&str, Change)] = &[
        ("revision of the inputs is 0", |i| i.revision = 0),
        ("later revision", |i| i.base = 3),
        ("full list", |i| i.base = 0),
        ("location 1 is there twice", |i| i.removed.push(1)),
        ("no map task", |i| i.locations[0].members.clear()),
        ("map task 0 is there twice", |i| {
            i.locations[0].members[1].map = 0;
        }),
        ("no name", |i| {
            i.locations[1].at = LocationAt::Object(String::new());
        }),
    ];
    for (problem, change) in cases {
        let mut inputs = stage_inputs();
        change(&mut inputs);
        let error = encode_error(&Message::StageInputs(inputs));
        assert!(error.contains(problem), "{problem}: {error}");
    }
    type ChangeDone = fn(&mut Done);
    let cases: &[(&str, ChangeDone)] = &[
        ("one per partition", |d| {
            d.map_stats.as_mut().unwrap().rows.push(1);
        }),
        ("one per partition", |d| d.output = None),
        ("past its end", |d| {
            d.output.as_mut().unwrap().partitions[0].offset = u64::MAX;
        }),
        ("past its end", |d| {
            let mut output = output(OutputAt::Inline(opaque()));
            output.partitions[1].length += 1;
            d.output = Some(output);
        }),
        ("checksum", |d| {
            d.output.as_mut().unwrap().at = OutputAt::Inline(opaque());
        }),
        ("1 MiB", |d| {
            d.connector_commit = Some(OpaqueBytes(vec![0; MAX_CONNECTOR_COMMIT + 1]));
        }),
    ];
    for (problem, change) in cases {
        let mut done = done();
        change(&mut done);
        let error = encode_error(&done_report(done));
        assert!(error.contains(problem), "{problem}: {error}");
    }
}

#[test]
fn the_greeting_is_checked() {
    type Change = fn(&mut Hello);
    let cases: &[(&str, Change)] = &[
        ("node id", |h| h.node_id = 0),
        ("no name", |h| h.node_name.clear()),
        ("no protocol", |h| h.reads.min = 0),
        ("no protocol", |h| h.reads.min = 3),
        ("not sorted", |h| h.plan_features.reverse()),
    ];
    for (problem, change) in cases {
        let mut hello = hello();
        change(&mut hello);
        let error = encode_error(&Message::Hello(hello));
        assert!(error.contains(problem), "{problem}: {error}");
    }
    let refused = Message::HelloReply(HelloReply::Refused(Box::new(failure())));
    let read = decode_message(&encode(&refused), THIS_BUILD).unwrap();
    assert!(matches!(read.message, Message::HelloReply(HelloReply::Refused(e)) if e.retryable));
    let silent = changed_body::<proto::HelloReply>(&refused, |r| r.answer = None);
    assert!(decode_message(&silent, THIS_BUILD).is_err());
}

#[test]
fn no_secret_is_in_a_debug_text_or_an_error() {
    let marker = std::str::from_utf8(&SECRET[..6]).unwrap();
    let as_numbers = format!("{:?}", &SECRET[..6]);
    let as_numbers = as_numbers.trim_matches(['[', ']']);
    for (name, message) in messages() {
        let text = format!("{message:?} {message:#?}");
        assert!(
            !text.contains(marker) && !text.contains(as_numbers),
            "{name}: {text}"
        );
        let body = raw::<proto::Envelope>(&encode(&message));
        let text = format!("{body:?}");
        assert!(
            !text.contains(marker) && !text.contains(as_numbers),
            "{name}: {text}"
        );
    }
    let message = Message::RunStage(Box::new(run_stage()));
    let raw_stage = raw::<proto::RunStage>(&raw::<proto::Envelope>(&encode(&message)).body);
    let text = format!("{raw_stage:?}");
    assert!(
        !text.contains(marker) && !text.contains(as_numbers),
        "{text}"
    );
    let short = changed_body::<proto::RunStage>(&message, |m| {
        m.fetch_token.pop();
    });
    let error = corrupt(&short);
    assert!(
        error.contains("token") && !error.contains(marker),
        "{error}"
    );
}
