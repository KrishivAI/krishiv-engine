// SPDX-License-Identifier: Apache-2.0
//! The round-trip inventory (every `PhysNode` variant and every kind of
//! value a plan holds), the secrets rule (ADR 0038) and the decoder's
//! defences against corrupt bytes.
#![expect(clippy::unwrap_used, reason = "test code")]

#[path = "common/inventory.rs"]
mod inventory;

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::secret::OptionValue;
use krishiv_exec::aggregate::AggregateOutput;
use krishiv_exec::physical::{AggregatePlan, PhysNode, PhysicalPlan, ProjectItemPlan};
use krishiv_plan::{AttrId, Canonical, Expr, Literal, ReadSource, TableVersionSpec, TimeTravel};
use krishiv_plan_codec::proto as pb;
use krishiv_plan_codec::{
    CodecError, FORMAT_VERSION, Feature, FeatureKind, Limits, MIN_READER_VERSION,
    POST_MIGRATION_READER_VERSION, ReaderFeatures, decode, decode_with, encode, plan_features,
    to_message,
};
use prost::Message as _;

use inventory::{cases, plan_of};

/// A test-local name for each `PhysNode` variant. `variant_of` matches
/// without a wildcard, so a new `PhysNode` variant does not compile here
/// until it is listed; `variants!` makes the list `ALL`, and the inventory
/// test fails until a case of the new variant exists.
macro_rules! variants {
    ($($v:ident),* $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        enum Variant { $($v),* }
        const ALL: &[Variant] = &[$(Variant::$v),*];
    };
}

variants!(
    Scan,
    OneRow,
    Range,
    Filter,
    Project,
    Limit,
    Tail,
    ReplicateRows,
    Generate,
    PythonEval,
    AiEval,
    CollectMetrics,
    PythonMap,
    PythonGroupMap,
    PythonCoGroupMap,
    PythonUdtf,
    PythonAggregate,
    Expand,
    Sort,
    TopN,
    Window,
    WindowGroupLimit,
    Aggregate,
    HashJoin,
    SortMergeJoin,
    NestedLoopJoin,
    Union,
    WriteFiles,
    Exchange,
    ExchangeSource,
    StreamExchange,
    StreamExchangeSource,
    SharedRead,
    LateFetch,
    UnionLoop,
    LoopRef,
    Sample,
    TableWrite,
    StreamDeltaScan,
    StreamDeltaJoin,
    StreamMatchJoin,
    StreamSymmetricJoin,
    StreamDedup,
    StreamLimit,
    StreamWatermark,
    StreamTopN,
    StreamWindow,
    StreamIncAggregate,
    StreamDistinct,
    StreamRecomputeGroups,
    StreamLookupJoin,
    StreamSource,
    UnmatchedBuild,
);

fn variant_of(node: &PhysNode) -> Variant {
    match node {
        PhysNode::Scan(_) => Variant::Scan,
        PhysNode::UnmatchedBuild(_) => Variant::UnmatchedBuild,
        PhysNode::OneRow => Variant::OneRow,
        PhysNode::Range(_) => Variant::Range,
        PhysNode::Filter { .. } => Variant::Filter,
        PhysNode::Project { .. } => Variant::Project,
        PhysNode::Limit { .. } => Variant::Limit,
        PhysNode::Tail { .. } => Variant::Tail,
        PhysNode::ReplicateRows { .. } => Variant::ReplicateRows,
        PhysNode::Generate { .. } => Variant::Generate,
        PhysNode::PythonEval { .. } => Variant::PythonEval,
        PhysNode::AiEval { .. } => Variant::AiEval,
        PhysNode::CollectMetrics { .. } => Variant::CollectMetrics,
        PhysNode::PythonMap { .. } => Variant::PythonMap,
        PhysNode::PythonUdtf { .. } => Variant::PythonUdtf,
        PhysNode::PythonGroupMap { .. } => Variant::PythonGroupMap,
        PhysNode::PythonCoGroupMap { .. } => Variant::PythonCoGroupMap,
        PhysNode::PythonAggregate { .. } => Variant::PythonAggregate,
        PhysNode::UnionLoop { .. } => Variant::UnionLoop,
        PhysNode::LoopRef { .. } => Variant::LoopRef,
        PhysNode::Expand { .. } => Variant::Expand,
        PhysNode::Sort { .. } => Variant::Sort,
        PhysNode::TopN { .. } => Variant::TopN,
        PhysNode::Window { .. } => Variant::Window,
        PhysNode::WindowGroupLimit { .. } => Variant::WindowGroupLimit,
        PhysNode::Aggregate { .. } => Variant::Aggregate,
        PhysNode::HashJoin(_) => Variant::HashJoin,
        PhysNode::SortMergeJoin(_) => Variant::SortMergeJoin,
        PhysNode::NestedLoopJoin(_) => Variant::NestedLoopJoin,
        PhysNode::Union { .. } => Variant::Union,
        PhysNode::WriteFiles { .. } => Variant::WriteFiles,
        PhysNode::Exchange(_) => Variant::Exchange,
        PhysNode::ExchangeSource { .. } => Variant::ExchangeSource,
        PhysNode::StreamExchange(_) => Variant::StreamExchange,
        PhysNode::StreamExchangeSource { .. } => Variant::StreamExchangeSource,
        PhysNode::SharedRead { .. } => Variant::SharedRead,
        PhysNode::LateFetch { .. } => Variant::LateFetch,
        PhysNode::Sample { .. } => Variant::Sample,
        PhysNode::TableWrite { .. } => Variant::TableWrite,
        PhysNode::StreamDeltaScan(_) => Variant::StreamDeltaScan,
        PhysNode::StreamDeltaJoin(_) => Variant::StreamDeltaJoin,
        PhysNode::StreamMatchJoin(_) => Variant::StreamMatchJoin,
        PhysNode::StreamSymmetricJoin(_) => Variant::StreamSymmetricJoin,
        PhysNode::StreamDedup(_) => Variant::StreamDedup,
        PhysNode::StreamLimit(_) => Variant::StreamLimit,
        PhysNode::StreamWatermark(_) => Variant::StreamWatermark,
        PhysNode::StreamTopN(_) => Variant::StreamTopN,
        PhysNode::StreamWindow(_) => Variant::StreamWindow,
        PhysNode::StreamIncAggregate(_) => Variant::StreamIncAggregate,
        PhysNode::StreamDistinct(_) => Variant::StreamDistinct,
        PhysNode::StreamRecomputeGroups(_) => Variant::StreamRecomputeGroups,
        PhysNode::StreamLookupJoin(_) => Variant::StreamLookupJoin,
        PhysNode::StreamSource(_) => Variant::StreamSource,
    }
}

/// Every variant that occurs in `node`'s tree, subquery plans included.
fn variants_in(node: &PhysNode, out: &mut Vec<Variant>) {
    out.push(variant_of(node));
    for child in node.children() {
        variants_in(child, out);
    }
}

fn round_trip(plan: &PhysicalPlan) -> PhysicalPlan {
    decode(&encode(plan).unwrap()).unwrap()
}

#[test]
fn every_variant_has_a_case_and_round_trips() {
    let mut seen: Vec<Variant> = Vec::new();
    for (name, plan) in cases() {
        variants_in(plan.root(), &mut seen);
        let bytes = encode(&plan).unwrap();
        assert_eq!(decode(&bytes).unwrap(), plan, "{name}");
        assert_eq!(
            encode(&plan).unwrap(),
            bytes,
            "{name}: encoding is deterministic"
        );
        // Encoding the decoded plan gives the same bytes.
        assert_eq!(encode(&decode(&bytes).unwrap()).unwrap(), bytes, "{name}");
    }
    seen.sort();
    seen.dedup();
    let missing: Vec<_> = ALL.iter().filter(|v| !seen.contains(v)).collect();
    assert!(missing.is_empty(), "no round-trip case for {missing:?}");
}

/// A scan's wait for a runtime filter survives the wire. The field is
/// ignorable, so the goldens only ever hold it unset.
#[test]
fn a_filters_scan_wait_round_trips() {
    let mut join = cases()
        .into_iter()
        .find_map(|(_, plan)| match plan.root() {
            PhysNode::HashJoin(j) if !j.runtime_filters.is_empty() => Some(j.clone()),
            _ => None,
        })
        .unwrap();
    join.runtime_filters[0].options.scan_waits = true;
    let plan = plan_of(PhysNode::HashJoin(join));
    assert_eq!(round_trip(&plan), plan);
}

/// A top-N's bound survives the wire and needs no feature: a plan without it
/// is the same plan with scans that prune less. The field is ignorable, so
/// the goldens only ever hold it unset.
#[test]
fn a_top_n_bound_round_trips_and_is_ignorable() {
    let (_, plain) = cases().into_iter().find(|(n, _)| n == "top_n").unwrap();
    let PhysNode::TopN {
        input,
        keys,
        limit,
        bound: None,
    } = plain.root().clone()
    else {
        panic!("not a top-N without a bound");
    };
    let bound = plan_of(PhysNode::TopN {
        input,
        keys,
        limit,
        bound: Some(krishiv_io::FilterId(3)),
    });
    assert_eq!(round_trip(&bound), bound);
    assert_eq!(plan_features(&bound), plan_features(&plain));
    assert_ne!(encode(&bound).unwrap(), encode(&plain).unwrap());
}

/// A sorted-runs key (design `P3-sortagg-morsel-runs.md` §6) survives the
/// wire and needs no feature: a reader that skips it runs the hash aggregate
/// with the same result. The field is ignorable, so the goldens only ever
/// hold it unset. A key that is not the plan's one grouping key is corrupt.
#[test]
fn a_sorted_runs_key_round_trips_and_is_ignorable() {
    let one_key = |sorted_key| {
        plan_of(PhysNode::Aggregate {
            input: Box::new(inventory::scan()),
            aggregate: AggregatePlan {
                group_by: vec![0],
                distinct: vec![false; inventory::aggregate_exprs().len()],
                aggregates: inventory::aggregate_exprs(),
                output: AggregateOutput::Partial,
                unique_keys: false,
                sorted_key,
                unsorted_map_keys_from: None,
            },
        })
    };
    let plain = one_key(None);
    let sorted = one_key(Some(0));
    assert_eq!(round_trip(&sorted), sorted);
    assert_eq!(plan_features(&sorted), plan_features(&plain));
    assert_ne!(encode(&sorted).unwrap(), encode(&plain).unwrap());
    // An older reader: the same message without the field it does not know.
    let mut m = to_message(&sorted).unwrap();
    let last = m.nodes.len() - 1;
    let pb::node::Kind::Aggregate(a) = node_mut(&mut m, last) else {
        panic!("not an aggregate")
    };
    assert_eq!(a.sorted_key, Some(0));
    a.sorted_key = None;
    assert_eq!(decode(&m.encode_to_vec()).unwrap(), plain);
    // Not the one key: another column, or a plan with two keys.
    let pb::node::Kind::Aggregate(a) = node_mut(&mut m, last) else {
        panic!("not an aggregate")
    };
    a.sorted_key = Some(1);
    corrupt(&m, "sorted-runs key");
    let mut m = message("aggregate");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::Aggregate(a) = node_mut(&mut m, last) else {
        panic!("not an aggregate")
    };
    a.sorted_key = Some(0);
    corrupt(&m, "sorted-runs key");
}

/// An exchange's planned input columns survive the wire and need no feature
/// of their own (an older reader skips them and instantiates instead), but
/// a type in them is classified like any other. The field is ignorable, so
/// the goldens only ever hold it unset.
#[test]
fn an_exchanges_planned_schema_round_trips_and_is_ignorable() {
    use arrow_schema::{Field, Schema};

    let (_, plain) = cases()
        .into_iter()
        .find(|(n, _)| n == "exchange_round_robin")
        .unwrap();
    let PhysNode::Exchange(e) = plain.root().clone() else {
        panic!("not an exchange");
    };
    assert_eq!(e.schema, None);
    let with = |schema| {
        let mut e = e.clone();
        e.schema = Some(schema);
        plan_of(PhysNode::Exchange(e))
    };
    let planned = with(inventory::schema());
    assert_eq!(round_trip(&planned), planned);
    assert_eq!(plan_features(&planned), plan_features(&plain));
    assert_ne!(encode(&planned).unwrap(), encode(&plain).unwrap());
    let variant = with(Arc::new(Schema::new(vec![Field::new(
        "v",
        krishiv_types::DataType::Variant.to_arrow(),
        true,
    )])));
    assert_eq!(round_trip(&variant), variant);
    assert!(plan_features(&variant).contains(&krishiv_plan_codec::Feature::VariantType));
    // A partial aggregate's list-typed state columns name the nested type;
    // the encoder must agree with the header (percentile_cont, nightly).
    let list = with(Arc::new(Schema::new(vec![Field::new(
        "values",
        arrow_schema::DataType::List(Arc::new(Field::new(
            "item",
            arrow_schema::DataType::Float64,
            true,
        ))),
        true,
    )])));
    assert_eq!(round_trip(&list), list);
    assert!(plan_features(&list).contains(&krishiv_plan_codec::Feature::NestedTypes));
}

/// An exchange's and an exchange source's schema with a nested column puts `nested_types` in the
/// header (the encoder's flag follows the feature walk; nightly serialize-through, percentile).
#[test]
fn a_nested_schema_on_an_exchange_or_its_source_lists_nested_types() {
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_exec::SortKey;
    use krishiv_exec::physical::{ExchangeId, Partitioning};

    let nested = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "p",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        ),
    ]));
    let (_, plain) = cases()
        .into_iter()
        .find(|(n, _)| n == "exchange_round_robin")
        .unwrap();
    let PhysNode::Exchange(mut e) = plain.root().clone() else {
        panic!("not an exchange");
    };
    e.schema = Some(Arc::clone(&nested));
    let exchange = plan_of(PhysNode::Exchange(e));
    let source = plan_of(PhysNode::Sort {
        input: Box::new(PhysNode::ExchangeSource {
            id: ExchangeId(19),
            partitioning: Partitioning::Single,
            schema: nested,
        }),
        keys: vec![SortKey::asc(0)],
    });
    for plan in [exchange, source] {
        assert!(plan_features(&plan).contains(&krishiv_plan_codec::Feature::NestedTypes));
        assert_eq!(round_trip(&plan), plan);
    }
}

#[test]
fn a_subquerys_sql_span_round_trips_and_is_ignorable() {
    let plan = |site| {
        plan_of(PhysNode::Filter {
            input: Box::new(PhysNode::OneRow),
            layout: Vec::new(),
            predicate: inventory::predicate(),
            subqueries: vec![krishiv_exec::physical::SubqueryPlan {
                site,
                ..inventory::subquery()
            }],
        })
    };
    let spanned = plan(Some(krishiv_common::error::ErrorSite {
        source: 0,
        start: 7,
        end: 30,
    }));
    assert_eq!(round_trip(&spanned), spanned);
    assert_eq!(plan_features(&spanned), plan_features(&plan(None)));
}

#[test]
fn a_shared_subexpression_is_stored_once() {
    // `a > 10 AND a IS NOT NULL`: the column, the literal and three calls.
    let predicate = inventory::predicate();
    let plan = plan_of(PhysNode::Filter {
        input: Box::new(PhysNode::OneRow),
        layout: Vec::new(),
        predicate: Arc::clone(&predicate),
        subqueries: Vec::new(),
    });
    assert_eq!(to_message(&plan).unwrap().exprs.len(), 5);
    assert_eq!(round_trip(&plan), plan);
}

#[test]
fn a_deep_expression_is_not_encoded_recursively() {
    let mut e = inventory::col(1, "a", krishiv_types::DataType::Boolean);
    for _ in 0..900 {
        e = inventory::call(
            krishiv_plan::Builtin::Not,
            vec![e],
            krishiv_types::DataType::Boolean,
        );
    }
    let plan = plan_of(PhysNode::Filter {
        input: Box::new(PhysNode::OneRow),
        layout: Vec::new(),
        predicate: e,
        subqueries: Vec::new(),
    });
    assert_eq!(round_trip(&plan), plan);
}

fn scan_with(options: BTreeMap<String, OptionValue>) -> PhysicalPlan {
    let mut scan = inventory::table_scan();
    scan.scan.source = ReadSource::Table {
        time_travel: None,
        name: vec!["t".to_owned()],
        options,
    };
    plan_of(PhysNode::Scan(scan))
}

fn write_with(options: BTreeMap<String, OptionValue>) -> PhysicalPlan {
    let mut write = inventory::write_plan();
    write.options = options;
    plan_of(PhysNode::WriteFiles {
        input: Box::new(inventory::scan()),
        write: Some(write),
    })
}

#[test]
fn an_options_map_with_a_secret_is_refused_without_naming_it() {
    let map = |key: &str, value: &str| {
        plan_of(PhysNode::Project {
            input: Box::new(inventory::scan()),
            layout: vec![AttrId(1), AttrId(2)],
            items: vec![ProjectItemPlan::Expr {
                name: "options".to_owned(),
                expr: inventory::lit(Literal::Map(vec![
                    ("mode".to_owned(), "PERMISSIVE".to_owned()),
                    (key.to_owned(), value.to_owned()),
                ])),
            }],
            nullable: None,
            subqueries: Vec::new(),
        })
    };
    let plain = map("dateFormat", "yyyy-MM-dd");
    assert_eq!(decode(&encode(&plain).unwrap()).unwrap(), plain);
    for (key, value) in [
        ("password", "canary-map-1c7e-hunter2"),
        ("path", "s3://user:canary-map-1c7e-hunter2@bucket/x"),
    ] {
        let err = encode(&map(key, value)).unwrap_err().to_string();
        assert!(err.contains(&format!("`{key}`")), "{err}");
        assert!(!err.contains("canary-map-1c7e-hunter2"), "{err}");
    }
}

#[test]
fn a_write_plan_with_a_secret_reference_round_trips_without_the_secret() {
    let canary = "canary-write-4d2a-secret";
    let plan = write_with(BTreeMap::from([
        (
            "compression".to_owned(),
            OptionValue::Plain("zstd".to_owned()),
        ),
        (
            "token".to_owned(),
            OptionValue::reference("prod-scope", "warehouse-key"),
        ),
    ]));
    let bytes = encode(&plan).unwrap();
    for needle in [&b"prod-scope"[..], b"warehouse-key"] {
        assert!(bytes.windows(needle.len()).any(|w| w == needle));
    }
    assert!(!bytes.windows(canary.len()).any(|w| w == canary.as_bytes()));
    assert_eq!(decode(&bytes).unwrap(), plan);
}

#[test]
fn a_write_plan_with_an_inline_secret_is_refused_without_naming_it() {
    let canary = "canary-write-9f3a-hunter2";
    let plan = write_with(BTreeMap::from([(
        "password".to_owned(),
        OptionValue::from_user("password", canary),
    )]));
    let err = encode(&plan).unwrap_err();
    assert!(matches!(err, CodecError::Unsupported(_)), "{err:?}");
    let text = format!("{err} {err:?}");
    assert!(text.contains("`password` is an inline secret"), "{text}");
    assert!(!text.contains(canary), "{text}");
}

#[test]
fn a_write_plan_with_a_url_with_credentials_is_refused_without_naming_it() {
    let canary = "canary-write-7c21-sig";
    let url = format!("s3://bucket/data?X-Amz-Signature={canary}");
    let option = OptionValue::from_user("path", url);
    assert!(matches!(option, OptionValue::Url(_)), "not a URL option");
    let plan = write_with(BTreeMap::from([("path".to_owned(), option)]));
    let err = encode(&plan).unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(text.contains("`path` is a URL with credentials"), "{text}");
    assert!(!text.contains(canary), "{text}");
}

#[test]
fn a_reader_without_write_plan_refuses_the_plan_by_name() {
    let (_, plan) = cases()
        .into_iter()
        .find(|(n, _)| n == "write_files_with_plan")
        .unwrap();
    assert!(plan_features(&plan).contains(&Feature::WritePlan));
    let bytes = encode(&plan).unwrap();
    let reader = ReaderFeatures::only([Feature::LimitOffset]);
    let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
    assert_eq!(
        err,
        CodecError::UnsupportedFeatures {
            missing: vec!["write_plan".to_owned()]
        }
    );
    assert_eq!(decode(&bytes).unwrap(), plan);
}

#[test]
fn a_session_zone_name_that_is_not_its_offset_is_corrupt() {
    for (zone, name) in [(Some(19_800), "GMT"), (Some(0), "+05:30"), (Some(0), "PST")] {
        let mut m = message("session_zone_name");
        let env = m.env.as_mut().unwrap();
        env.zone = zone;
        env.zone_name = Some(name.to_owned());
        corrupt(&m, "a session zone name that is not its offset");
    }
}

#[test]
fn a_write_plan_without_a_format_job_id_or_store_is_corrupt() {
    let m = message("write_files_with_plan");
    let edit = |f: &dyn Fn(&mut pb::WritePlan)| {
        let mut m = m.clone();
        for node in &mut m.nodes {
            if let Some(pb::node::Kind::WriteFiles(w)) = &mut node.kind
                && let Some(write) = w.write.as_mut()
            {
                f(write);
            }
        }
        m
    };
    corrupt(
        &edit(&|w| w.format.clear()),
        "a write plan without a format",
    );
    corrupt(
        &edit(&|w| w.job_uuid.clear()),
        "a write plan without a job id",
    );
    corrupt(&edit(&|w| w.store.clear()), "a write plan without a store");
    // An absent `write` is a plan written before the `write_plan`
    // feature, not corruption: it decodes to the legacy plan.
    let mut missing = message("write_files_with_plan");
    for node in &mut missing.nodes {
        if let Some(pb::node::Kind::WriteFiles(w)) = &mut node.kind {
            w.write = None;
        }
    }
    missing.features.retain(|f| f != "write_plan");
    missing.min_reader_version = MIN_READER_VERSION;
    let (_, legacy) = cases()
        .into_iter()
        .find(|(n, _)| n == "write_files")
        .unwrap();
    assert_eq!(decode(&missing.encode_to_vec()).unwrap(), legacy);
}

#[test]
fn a_write_without_a_write_plan_is_the_baseline() {
    let (_, plan) = cases()
        .into_iter()
        .find(|(n, _)| n == "write_files")
        .unwrap();
    assert!(plan_features(&plan).is_empty());
    let m = to_message(&plan).unwrap();
    assert!(m.features.is_empty());
    assert_eq!(m.min_reader_version, MIN_READER_VERSION);
    for node in &m.nodes {
        if let Some(pb::node::Kind::WriteFiles(w)) = &node.kind {
            assert!(w.write.is_none());
        }
    }
    assert_eq!(round_trip(&plan), plan);
}

#[test]
fn a_scan_with_a_time_travel_clause_does_not_encode() {
    // Review 909a1de2c finding 4: no codec feature carries the clause yet, so a worker must never get the
    // scan without it (it would read the current version).
    let travel = || TimeTravel::Spec(TableVersionSpec::Version("1".to_owned()));
    let table = {
        let mut scan = inventory::table_scan();
        scan.scan.source = scan.scan.source.clone().with_time_travel(travel());
        plan_of(PhysNode::Scan(scan))
    };
    let files = {
        let mut scan = inventory::table_scan();
        scan.scan.source = ReadSource::files(
            "parquet",
            vec![OptionValue::from_user("path", "/data/t")],
            BTreeMap::new(),
        )
        .with_time_travel(travel());
        plan_of(PhysNode::Scan(scan))
    };
    for plan in [table, files] {
        let err = encode(&plan).unwrap_err();
        assert!(
            matches!(&err, CodecError::Unsupported(m) if m.contains("time travel")),
            "{err:?}"
        );
    }
    // Without the clause both encode.
    assert!(encode(&scan_with(BTreeMap::new())).is_ok());
}

#[test]
fn a_resolved_time_travel_clause_travels_as_its_pin() {
    // Analysis replaced the clause by the version it means: the worker gets the version and never the name.
    let mut scan = inventory::table_scan();
    scan.scan.version = Some(inventory::pinned_schema());
    let without = plan_of(PhysNode::Scan(scan.clone()));
    scan.scan.source = scan
        .scan
        .source
        .with_time_travel(TimeTravel::Resolved(Canonical::Branch("dev".to_owned())));
    let with = plan_of(PhysNode::Scan(scan));
    assert_eq!(encode(&with).unwrap(), encode(&without).unwrap());
    assert_eq!(round_trip(&with), without);
}

#[test]
fn a_pinned_schema_without_a_version_is_corrupt() {
    let mut m = message("pinned_schema");
    for node in &mut m.nodes {
        if let Some(pb::node::Kind::Scan(s)) = &mut node.kind {
            assert_eq!((s.version, s.schema_id), (Some(42), Some(3)));
            s.version = None;
        }
    }
    let err = decode(&m.encode_to_vec()).unwrap_err();
    assert!(
        matches!(&err, CodecError::Corrupt(m) if m.contains("pinned schema")),
        "{err:?}"
    );
}

#[test]
fn an_inline_secret_is_refused_without_naming_it() {
    let canary = "canary-9f3a-hunter2";
    let plan = scan_with(BTreeMap::from([(
        "password".to_owned(),
        OptionValue::from_user("password", canary),
    )]));
    let err = encode(&plan).unwrap_err();
    assert!(matches!(err, CodecError::Unsupported(_)), "{err:?}");
    let text = format!("{err} {err:?}");
    assert!(text.contains("`password` is an inline secret"), "{text}");
    assert!(!text.contains(canary), "{text}");
}

#[test]
fn a_url_with_credentials_is_refused_without_naming_it() {
    let canary = "canary-7c21-sig";
    let url = format!("s3://bucket/data?X-Amz-Signature={canary}");
    let option = OptionValue::from_user("path", url);
    // The message must not format the option: it holds the credential.
    assert!(matches!(option, OptionValue::Url(_)), "not a URL option");
    let plan = scan_with(BTreeMap::from([("path".to_owned(), option)]));
    let err = encode(&plan).unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(text.contains("`path` is a URL with credentials"), "{text}");
    assert!(!text.contains(canary), "{text}");
}

#[test]
fn a_secret_reference_travels_as_a_reference() {
    let plan = scan_with(BTreeMap::from([(
        "password".to_owned(),
        OptionValue::reference("prod-scope", "db-password-key"),
    )]));
    let bytes = encode(&plan).unwrap();
    for needle in [&b"prod-scope"[..], b"db-password-key"] {
        assert!(bytes.windows(needle.len()).any(|w| w == needle));
    }
    assert_eq!(decode(&bytes).unwrap(), plan);
}

#[test]
fn unresolved_expressions_are_refused() {
    let unresolved = [
        Expr::column(["a"]),
        Expr::function("upper", vec![Expr::column(["a"])]),
        Expr::column(["a"]).alias("b"),
    ];
    for e in unresolved {
        let plan = plan_of(PhysNode::Filter {
            input: Box::new(PhysNode::OneRow),
            layout: Vec::new(),
            predicate: Arc::new(e),
            subqueries: Vec::new(),
        });
        let err = encode(&plan).unwrap_err();
        assert!(
            matches!(&err, CodecError::Unsupported(m) if m.contains("unresolved")),
            "{err:?}"
        );
    }
}

/// The message of the `name` case.
fn message(name: &str) -> pb::PhysicalPlan {
    let (_, plan) = cases().into_iter().find(|(n, _)| n == name).unwrap();
    to_message(&plan).unwrap()
}

fn corrupt(m: &pb::PhysicalPlan, fragment: &str) {
    let err = decode(&m.encode_to_vec()).unwrap_err();
    assert!(
        matches!(&err, CodecError::Corrupt(msg) if msg.contains(fragment)),
        "expected corrupt `{fragment}`, got {err:?}"
    );
}

/// The decimal literal of `m`'s expression table.
fn decimal_literal(m: &mut pb::PhysicalPlan) -> &mut pb::DecimalLiteral {
    m.exprs
        .iter_mut()
        .find_map(|e| match e.kind.as_mut() {
            Some(pb::expr::Kind::Literal(pb::Literal {
                kind: Some(pb::literal::Kind::Decimal(d)),
            })) => Some(d),
            _ => None,
        })
        .unwrap()
}

fn node_mut(m: &mut pb::PhysicalPlan, at: usize) -> &mut pb::node::Kind {
    m.nodes[at].kind.as_mut().unwrap()
}

#[test]
fn bytes_that_are_not_a_plan_are_corrupt() {
    let err = decode(&[]).unwrap_err();
    assert_eq!(err, CodecError::Corrupt("no format version".to_owned()));
    let err = decode(&[0xff, 0xff, 0xff, 0xff]).unwrap_err();
    assert_eq!(err, CodecError::Corrupt("malformed protobuf".to_owned()));
    let bytes = encode(&cases().remove(0).1).unwrap();
    for cut in [1, bytes.len() / 2, bytes.len() - 1] {
        let err = decode(&bytes[..cut]).unwrap_err();
        assert!(matches!(err, CodecError::Corrupt(_)), "cut {cut}: {err:?}");
    }
}

/// `m` as a writer that predates the feature header wrote it.
fn legacy(mut m: pb::PhysicalPlan) -> pb::PhysicalPlan {
    m.epoch = 0;
    m.features.clear();
    m
}

#[test]
fn a_legacy_plan_that_needs_a_newer_reader_is_refused() {
    let mut m = legacy(message("scan"));
    m.min_reader_version = FORMAT_VERSION + 1;
    let err = decode(&m.encode_to_vec()).unwrap_err();
    assert_eq!(
        err,
        CodecError::TooNew {
            required: FORMAT_VERSION + 1,
            supported: FORMAT_VERSION
        }
    );
}

#[test]
fn readers_that_predate_features_still_refuse_what_they_cannot_read() {
    // The frozen format version and the legacy `min_reader_version` gate:
    // an offset `Limit` needs a v3 reader (an older one would ignore the
    // skipped rows), a `Window` a v4 reader, a plan without features v2.
    assert_eq!(FORMAT_VERSION, 5);
    for (name, plan) in cases() {
        let m = to_message(&plan).unwrap();
        assert_eq!(m.format_version, FORMAT_VERSION, "{name}");
        let expected = match name.as_str() {
            "limit_offset" => 3,
            "window_ranking" | "window_aggregates" => 4,
            n if n.starts_with("expand") => 5,
            // A feature added after the freeze: above every frozen version.
            "window_group_limit"
            | "late_fetch"
            | "sort_merge_join"
            | "as_of_join"
            | "as_of_join_sort_operands"
            | "as_of_join_local_descent"
            | "as_of_join_local_check"
            | "as_of_join_every_pair"
            | "partial_aggregate"
            | "shared_subplan"
            | "exchange_source"
            | "rust_udf"
            | "python_udf"
            | "ai_functions"
            | "ai_tasks"
            | "ai_embed"
            | "sample"
            | "python_map"
            | "python_group_map"
            | "python_cogroup_map"
            | "python_aggregate"
            | "python_window"
            | "python_udtf_generate"
            | "python_udtf"
            | "python_eval_types"
            | "table_write"
            | "table_write_by_filter"
            | "table_write_row_level"
            | "table_write_conflict"
            | "table_write_base_iceberg"
            | "table_delete_where"
            | "table_write_ingest_mark"
            | "table_write_base_delta"
            | "rust_udaf"
            | "nested_types"
            | "struct_field"
            | "lambda_functions"
            | "map_key_dedup_policy"
            | "legacy_charset_switches"
            | "legacy_time_parser"
            | "legacy_time_parser_files"
            | "binary_output_style"
            | "second_offsets"
            | "exception_time_parser"
            | "spark_version"
            | "session_zone_name"
            | "aggregate_filter"
            | "range"
            | "observe"
            | "tail"
            | "ivm_delta_scan"
            | "ivm_delta_scan_whole_table"
            | "ivm_delta_join"
            | "ivm_inc_aggregate"
            | "ivm_recompute_groups"
            | "ivm_match_join"
            | "ivm_distinct"
            | "lookup_join_ordered_cached"
            | "lookup_join_left_unordered"
            | "lookup_join_uncached"
            | "stream_source_format"
            | "stream_source_table"
            | "aggregate_collects"
            | "aggregate_vectors"
            | "aggregate_mode_regr_bit_listagg"
            | "aggregate_listagg"
            | "aggregate_mode_built"
            | "aggregate_moments"
            | "aggregate_any_value"
            | "aggregate_max_min_by"
            | "aggregate_moments_legacy_statistical"
            | "write_files_partitioned"
            | "write_files_column_types"
            | "aggregate_percentiles"
            | "aggregate_histogram_numeric"
            | "aggregate_bitmaps"
            | "aggregate_hll_sketches"
            | "aggregate_theta_sketches"
            | "aggregate_kll_sketches"
            | "aggregate_approx_top_k"
            | "aggregate_tuple_sketches"
            | "aggregate_count_min_sketch"
            | "options_map_literal"
            | "nested_literals"
            | "file_source_schema"
            | "local_relation_source"
            | "timestamp_nanos" => 6,
            // Before the `variant_` prefix: added after the migration.
            "variant_scan_request"
            | "pinned_schema"
            | "pinned_schema_write"
            | "table_write_branch"
            | "aggregate_product"
            | "python_udf_named_args" => POST_MIGRATION_READER_VERSION,
            // Features added after the version was frozen: above every
            // sequential format version.
            n if n.starts_with("time_")
                || n.starts_with("geo_")
                || n.starts_with("interval_")
                || n.starts_with("collated_")
                || n.starts_with("variant_")
                || n.starts_with("udt_")
                || n.starts_with("calendar_")
                || n.starts_with("vector_carrier")
                || n.starts_with("stream_exchange")
                || n.starts_with("stream_join")
                || n.starts_with("stream_dedup")
                || n.starts_with("stream_limit")
                || n.starts_with("stream_watermark")
                || n.starts_with("stream_topn")
                || n.starts_with("stream_window") =>
            {
                6
            }
            n if n.starts_with("hash_join_right") => POST_MIGRATION_READER_VERSION,
            "hash_join_existence"
            | "distinct_map_order"
            | "fused_probe"
            | "join_filter_bound"
            | "spark_dpp_filter"
            | "hash_join_full_outer"
            | "hash_join_single_match"
            | "nested_loop_existence"
            | "exchange_hash_key_group"
            | "exchange_hash_key_group_v2"
            | "exchange_filters"
            | "nested_loop_split"
            | "unmatched_build"
            | "window_frames"
            | "window_offset_values"
            | "window_counter_diff"
            | "window_range_values"
            | "window_range_months"
            | "window_range_day_time"
            | "captured_eval_mode"
            | "finalize_state"
            | "write_files_bucketed"
            | "write_files_with_plan"
            | "wasm_udf" => POST_MIGRATION_READER_VERSION,
            n if n.starts_with("generate_") || n.starts_with("union_loop") => 6,
            _ => MIN_READER_VERSION,
        };
        assert_eq!(m.min_reader_version, expected, "{name}");
    }
}

#[test]
fn a_legacy_plan_decodes_by_its_content() {
    // Written before the header: no epoch and no feature list.
    for name in ["scan", "limit_offset", "window_ranking"] {
        let (_, plan) = cases().into_iter().find(|(n, _)| n == name).unwrap();
        let bytes = legacy(to_message(&plan).unwrap()).encode_to_vec();
        assert_eq!(decode(&bytes).unwrap(), plan, "{name}");
    }
    // A legacy plan whose content is newer than its reader version.
    let mut m = legacy(message("window_ranking"));
    m.min_reader_version = 3;
    corrupt(&m, "a construct newer than the plan's reader version");
    // A feature list needs an epoch.
    let mut m = message("window_ranking");
    m.epoch = 0;
    corrupt(&m, "a feature list without an epoch");
}

#[test]
fn a_window_plan_survives_the_wire_with_every_field() {
    for name in [
        "window_ranking",
        "window_aggregates",
        "window_frames",
        "window_offset_values",
        "window_counter_diff",
        "window_range_values",
        "window_range_months",
        "window_range_day_time",
    ] {
        let (_, plan) = cases().into_iter().find(|(n, _)| n == name).unwrap();
        assert_eq!(round_trip(&plan), plan, "{name}");
    }
}

#[test]
fn a_corrupt_window_is_refused() {
    use pb::node::Kind;
    let edit = |f: &dyn Fn(&mut pb::WindowNode)| {
        let mut m = message("window_ranking");
        for node in &mut m.nodes {
            if let Some(Kind::Window(w)) = &mut node.kind {
                f(w);
            }
        }
        m
    };
    corrupt(
        &edit(&|w| w.functions[0].function = None),
        "a window function is missing",
    );
    corrupt(
        &edit(&|w| w.functions[0].frame = None),
        "a window frame is missing",
    );
    corrupt(
        &edit(&|w| w.functions[0].frame.as_mut().unwrap().units = 0),
        "unknown window frame unit",
    );
    corrupt(
        &edit(&|w| w.functions[0].frame.as_mut().unwrap().lower = 9),
        "unknown window frame bound",
    );
    corrupt(
        &edit(&|w| {
            w.functions[5].function = Some(pb::window_function_plan::Function::Ntile(0));
        }),
        "ntile with a bucket count below one",
    );
}

#[test]
fn a_corrupt_shared_plan_is_refused() {
    use pb::node::Kind;
    let plan = message("shared_subplan");
    let read_ids = |m: &mut pb::PhysicalPlan, id: u64| {
        for node in &mut m.nodes {
            if let Some(Kind::SharedRead(r)) = &mut node.kind {
                r.id = id;
            }
        }
    };
    let mut m = plan.clone();
    read_ids(&mut m, 9);
    corrupt(&m, "a shared plan read before it is listed");
    let mut m = plan.clone();
    m.shared.reverse();
    corrupt(&m, "a shared plan read before it is listed");
    let mut m = plan.clone();
    m.shared[1].id = m.shared[0].id;
    corrupt(&m, "a shared plan read before it is listed");
    // A node the root also uses, and a shared root out of range.
    let mut m = plan.clone();
    m.shared[0].root = m.root;
    corrupt(&m, "a node used by two parents");
    let mut m = plan.clone();
    m.shared[0].root = u32::MAX;
    corrupt(&m, "a reference to a later or missing entry");
    // A shared plan's printable tree.
    let mut m = plan.clone();
    m.shared[0].explain_root = u32::MAX;
    assert!(matches!(
        decode(&m.encode_to_vec()).unwrap_err(),
        CodecError::Corrupt(_)
    ));
    let mut m = plan.clone();
    m.shared[0].explain.clear();
    assert!(matches!(
        decode(&m.encode_to_vec()).unwrap_err(),
        CodecError::Corrupt(_)
    ));
    // Its tree counts against the limit on explain nodes.
    let few = Limits {
        max_nodes: plan.nodes.len().max(plan.explain.len()),
        ..Limits::default()
    };
    let bytes = plan.encode_to_vec();
    assert!(matches!(
        decode_with(&bytes, &few, &ReaderFeatures::all()).unwrap_err(),
        CodecError::Limit(e) if e.contains("explain nodes")
    ));
    // Listed plans gone, their nodes left behind.
    let mut m = plan;
    m.shared.clear();
    corrupt(&m, "a node no other node or the root uses");
    // A root reading a plan no message lists.
    let unlisted = plan_of(PhysNode::SharedRead {
        id: krishiv_exec::physical::SharedId(9),
        layout: Vec::new(),
    });
    let err = decode(&encode(&unlisted).unwrap()).unwrap_err();
    assert!(
        matches!(&err, CodecError::Corrupt(e) if e.contains("a shared plan read before it is listed")),
        "{err:?}"
    );
}

#[test]
fn a_sample_survives_the_wire_and_corrupt_bounds_are_refused() {
    use pb::node::Kind;
    let (_, plan) = cases().into_iter().find(|(n, _)| n == "sample").unwrap();
    assert_eq!(round_trip(&plan), plan);
    let edit = |f: &dyn Fn(&mut pb::SampleNode)| {
        let mut m = message("sample");
        for node in &mut m.nodes {
            if let Some(Kind::Sample(s)) = &mut node.kind {
                f(s);
            }
        }
        m
    };
    corrupt(&edit(&|s| s.lower = 0.5), "not a range of draws");
    corrupt(&edit(&|s| s.lower = -0.1), "not a range of draws");
    corrupt(&edit(&|s| s.upper = f64::NAN), "not a range of draws");
    // `TABLESAMPLE (-0.00001 PERCENT)`: Spark keeps the negative fraction as
    // the upper bound over a lower bound of zero, an empty range of draws.
    let empty = edit(&|s| {
        s.lower = 0.0;
        s.upper = -1e-7;
    });
    let plan = decode(&empty.encode_to_vec()).unwrap();
    assert_eq!(round_trip(&plan), plan);
}

#[test]
fn a_corrupt_window_group_limit_is_refused() {
    use pb::node::Kind;
    let edit = |f: &dyn Fn(&mut pb::WindowGroupLimitNode)| {
        let mut m = message("window_group_limit");
        for node in &mut m.nodes {
            if let Some(Kind::WindowGroupLimit(g)) = &mut node.kind {
                f(g);
            }
        }
        m
    };
    corrupt(&edit(&|g| g.limit = 0), "window group limit of 0 rows");
    corrupt(&edit(&|g| g.function = 0), "unknown rank-like function");
    corrupt(&edit(&|g| g.function = 9), "unknown rank-like function");
}

#[test]
fn an_expand_plan_survives_the_wire_with_every_field() {
    for name in ["expand_rollup", "expand_single", "expand_subquery"] {
        let (_, plan) = cases().into_iter().find(|(n, _)| n == name).unwrap();
        assert_eq!(round_trip(&plan), plan, "{name}");
    }
}

#[test]
fn a_loose_null_of_item_still_needs_the_expand_feature() {
    let plan = plan_of(PhysNode::Project {
        input: Box::new(PhysNode::OneRow),
        layout: Vec::new(),
        items: vec![krishiv_exec::physical::ProjectItemPlan::NullOf {
            index: 0,
            name: "x".to_owned(),
        }],
        nullable: None,
        subqueries: Vec::new(),
    });
    let m = to_message(&plan).unwrap();
    assert_eq!(m.min_reader_version, 5);
    assert_eq!(m.features, ["expand"]);
    assert_eq!(round_trip(&plan), plan);
}

#[test]
fn a_corrupt_listagg_is_refused() {
    use pb::node::Kind;
    let edit = |f: &dyn Fn(&mut pb::AggregateExpr)| {
        let mut m = message("aggregate_listagg");
        for node in &mut m.nodes {
            if let Some(Kind::Aggregate(a)) = &mut node.kind {
                a.aggregates.iter_mut().for_each(f);
            }
        }
        m
    };
    // More orders than ordering-key arguments would index past the keys.
    corrupt(
        &edit(&|a| {
            a.listagg_desc.push(false);
            a.listagg_nulls_first.push(false);
        }),
        "another argument count than its orders",
    );
    corrupt(
        &edit(&|a| a.listagg_nulls_first.clear()),
        "another shape than its orders",
    );
    corrupt(
        &edit(&|a| a.args.clear()),
        "another argument count than its orders",
    );
}

#[test]
fn a_corrupt_built_mode_is_refused() {
    use pb::ModeValueKind as Value;
    use pb::node::Kind;
    let edit = |f: &dyn Fn(&mut pb::AggregateExpr)| {
        let mut m = message("aggregate_mode_built");
        for node in &mut m.nodes {
            if let Some(Kind::Aggregate(a)) = &mut node.kind {
                a.aggregates.iter_mut().for_each(f);
            }
        }
        m
    };
    let entry = |kind: Value, parts: u32| pb::ModeValue {
        kind: kind as i32,
        parts,
    };
    let of = |nodes: Vec<pb::ModeValue>| edit(&move |a| a.mode_value.clone_from(&nodes));
    corrupt(&of(Vec::new()), "without its value");
    corrupt(&of(vec![entry(Value::Read, 0)]), "a value that is read");
    corrupt(&of(vec![entry(Value::Unspecified, 0)]), "an unknown kind");
    let unknown = pb::ModeValue { kind: 99, parts: 0 };
    corrupt(&of(vec![unknown]), "an unknown kind");
    // Only a value made of parts has them.
    corrupt(&of(vec![entry(Value::Literal, 1)]), "with parts");
    corrupt(&of(vec![entry(Value::Parts, u32::MAX)]), "ends early");
    corrupt(&of(vec![entry(Value::Literal, 0); 2]), "left over");
    corrupt(
        &edit(&|a| a.function = pb::AggregateFunction::Mode as i32),
        "a built mode value on another function",
    );
    // Its parts are those of its type, and nest to a limit.
    let nested = |levels: usize| {
        let mut nodes = vec![entry(Value::Parts, 1); levels];
        nodes.push(entry(Value::Read, 0));
        of(nodes)
    };
    corrupt(&nested(1), "its type cannot have");
    corrupt(&nested(32), "its type cannot have");
    corrupt(&nested(33), "nests too deeply");
    corrupt(&nested(100_000), "nests too deeply");
}

#[test]
fn a_udaf_call_whose_argument_types_and_columns_differ_is_refused() {
    use pb::node::Kind;
    let mut m = message("rust_udaf");
    for node in &mut m.nodes {
        if let Some(Kind::Aggregate(a)) = &mut node.kind {
            for agg in &mut a.aggregates {
                if let Some(u) = agg.udaf.as_mut() {
                    u.arg_types.clear();
                }
            }
        }
    }
    corrupt(&m, "argument types and columns differ");
}

#[test]
fn a_corrupt_expand_is_refused() {
    use pb::node::Kind;
    let edit = |f: &dyn Fn(&mut pb::ExpandNode)| {
        let mut m = message("expand_rollup");
        for node in &mut m.nodes {
            if let Some(Kind::Expand(e)) = &mut node.kind {
                f(e);
            }
        }
        m
    };
    corrupt(
        &edit(&|e| e.projections.clear()),
        "an expand without a projection",
    );
    corrupt(
        &edit(&|e| {
            e.nullable.pop();
        }),
        "do not match the nullability",
    );
    corrupt(
        &edit(&|e| e.projections[0].items[0].kind = None),
        "a project item kind",
    );
}

#[test]
fn joins_that_build_their_preserved_side_are_a_feature() {
    // The three join types are the `join_build_preserved` feature, which
    // the planner can avoid (it builds the other side instead). A reader
    // that predates features refuses the plan as too new rather than as an
    // unknown join type.
    assert_eq!(
        Feature::JoinBuildPreserved.kind(),
        FeatureKind::Optimization
    );
    for name in ["hash_join", "hash_join_anti", "nested_loop_join"] {
        let m = message(name);
        assert!(m.features.is_empty(), "{name}");
        assert_eq!(m.min_reader_version, MIN_READER_VERSION, "{name}");
    }
    for name in [
        "hash_join_right_semi",
        "hash_join_right_anti",
        "hash_join_right_outer",
    ] {
        let m = message(name);
        assert_eq!(m.features, ["join_build_preserved"], "{name}");
        assert_eq!(
            m.min_reader_version, POST_MIGRATION_READER_VERSION,
            "{name}"
        );
    }
}

#[test]
fn the_full_outer_hash_join_is_a_semantic_feature() {
    assert_eq!(Feature::JoinFullOuter.kind(), FeatureKind::Semantic);
    let m = message("hash_join_full_outer");
    assert_eq!(m.features, ["join_full_outer"]);
    assert_eq!(m.min_reader_version, POST_MIGRATION_READER_VERSION);
}

/// The existence join type and the single-match flag are two semantic
/// features (no equivalent plan exists without either), each refused by
/// name by a reader without it; `distinct_build` needs none.
#[test]
fn existence_joins_and_single_match_are_features() {
    for (name, feature) in [
        ("hash_join_existence", Feature::ExistenceJoin),
        ("nested_loop_existence", Feature::ExistenceJoin),
        ("hash_join_single_match", Feature::JoinSingleMatch),
    ] {
        assert_eq!(feature.kind(), FeatureKind::Semantic);
        let m = message(name);
        assert_eq!(m.features, [feature.id()], "{name}");
        assert_eq!(
            m.min_reader_version, POST_MIGRATION_READER_VERSION,
            "{name}"
        );
        // A reader without the feature refuses the plan, naming it.
        let (_, plan) = cases().into_iter().find(|(n, _)| n == name).unwrap();
        let bytes = encode(&plan).unwrap();
        let reader = ReaderFeatures::only([Feature::LimitOffset]);
        let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
        assert_eq!(
            err,
            CodecError::UnsupportedFeatures {
                missing: vec![feature.id().to_owned()]
            },
            "{name}"
        );
        // A reader with every feature reads it back exactly.
        assert_eq!(round_trip(&plan), plan, "{name}");
    }
    assert_eq!(Feature::ExistenceJoin.to_string(), "existence_join");
    assert_eq!(Feature::JoinSingleMatch.to_string(), "join_single_match");
}

/// A residual's bound column is one-sided; a two-sided range over it is
/// corrupt (the planner never writes one).
#[test]
fn a_bound_column_on_a_two_sided_range_is_corrupt() {
    use pb::node::Kind;
    let mut m = message("join_filter_bound");
    let mut found = false;
    for i in 0..m.nodes.len() {
        if let Kind::HashJoin(j) = node_mut(&mut m, i) {
            for f in &mut j.runtime_filters {
                if f.bound_column.is_some() {
                    f.options.as_mut().unwrap().side = pb::RangeSide::Both as i32;
                    found = true;
                }
            }
        }
    }
    assert!(found, "the case has no bound column");
    corrupt(&m, "a bound column on a two-sided range");
}

/// `distinct_build` is only legal where the build's rows are never output
/// nor read beyond their keys; anywhere else the plan is corrupt.
#[test]
fn a_misplaced_distinct_build_flag_is_corrupt() {
    use pb::node::Kind;
    // `hash_join` is an inner join with a residual condition.
    let mut m = message("hash_join");
    let last = m.nodes.len() - 1;
    let Kind::HashJoin(j) = node_mut(&mut m, last) else {
        panic!("not a join")
    };
    j.distinct_build = true;
    corrupt(
        &m,
        "a distinct build on a join that outputs or reads build rows",
    );
    // An existence join with a residual condition reads build columns.
    let mut m = message("hash_join");
    let Kind::HashJoin(j) = node_mut(&mut m, last) else {
        panic!("not a join")
    };
    j.join_type = pb::JoinType::Existence as i32;
    j.distinct_build = true;
    m.features = vec!["existence_join".to_owned()];
    corrupt(
        &m,
        "a distinct build on a join that outputs or reads build rows",
    );
}

/// A single match on a join that is not left outer is corrupt.
#[test]
fn a_misplaced_single_match_flag_is_corrupt() {
    use pb::node::Kind;
    let mut m = message("hash_join");
    let last = m.nodes.len() - 1;
    let Kind::HashJoin(j) = node_mut(&mut m, last) else {
        panic!("not a join")
    };
    j.single_match = true;
    corrupt(&m, "single match");
}

#[test]
fn an_unspecified_join_type_is_corrupt() {
    let mut m = message("hash_join");
    for node in &mut m.nodes {
        if let Some(pb::node::Kind::HashJoin(j)) = &mut node.kind {
            j.join_type = pb::JoinType::Unspecified as i32;
        }
    }
    corrupt(&m, "join type");
}

#[test]
fn a_newer_writer_that_stays_compatible_is_read() {
    // A writer that only added ignorable fields: unknown fields (here
    // number 999, a varint) are skipped.
    let (_, plan) = cases().remove(0);
    let m = to_message(&plan).unwrap();
    let mut bytes = m.encode_to_vec();
    bytes.extend_from_slice(&[0xB8, 0x3E, 0x07]);
    assert_eq!(decode(&bytes).unwrap(), plan);
}

#[test]
fn references_must_point_to_earlier_entries() {
    let mut m = message("filter");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::Filter(f) = node_mut(&mut m, last) else {
        panic!("not a filter")
    };
    f.input = u32::try_from(last).unwrap();
    corrupt(&m, "later or missing entry");

    let mut m = message("filter");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::Filter(f) = node_mut(&mut m, last) else {
        panic!("not a filter")
    };
    f.predicate = u32::MAX;
    corrupt(&m, "later or missing entry");

    let mut m = message("filter");
    m.root = 999;
    corrupt(&m, "later or missing entry");
}

#[test]
fn a_node_with_two_parents_or_none_is_corrupt() {
    let mut m = message("union");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::Union(u) = node_mut(&mut m, last) else {
        panic!("not a union")
    };
    u.inputs[1] = u.inputs[0];
    corrupt(&m, "used by two parents");

    let mut m = message("one_row");
    m.nodes.push(pb::Node {
        kind: Some(pb::node::Kind::OneRow(pb::Empty {})),
    });
    m.root = 0;
    corrupt(&m, "no other node or the root uses");
}

#[test]
fn counts_and_enums_are_validated() {
    let mut m = message("hash_join");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::HashJoin(j) = node_mut(&mut m, last) else {
        panic!("not a join")
    };
    j.null_safe.pop();
    corrupt(&m, "key lists differ in length");

    let mut m = message("hash_join");
    let pb::node::Kind::HashJoin(j) = node_mut(&mut m, last) else {
        panic!("not a join")
    };
    j.join_type = 0;
    corrupt(&m, "unknown join type");
    let mut m = message("hash_join");
    let pb::node::Kind::HashJoin(j) = node_mut(&mut m, last) else {
        panic!("not a join")
    };
    j.join_type = 99;
    corrupt(&m, "unknown join type");

    let mut m = message("aggregate");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::Aggregate(a) = node_mut(&mut m, last) else {
        panic!("not an aggregate")
    };
    a.distinct.pop();
    corrupt(&m, "distinct flags");

    // `ignore_nulls` belongs to `first`, `last` and `any_value` only.
    let mut m = message("aggregate_max_min_by");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::Aggregate(a) = node_mut(&mut m, last) else {
        panic!("not an aggregate")
    };
    a.aggregates[0].ignore_nulls = true;
    corrupt(&m, "`ignore_nulls` on a function without it");
}

#[test]
fn values_are_validated() {
    let mut m = message("expressions");
    let decimal = m
        .exprs
        .iter_mut()
        .find_map(|e| match e.kind.as_mut() {
            Some(pb::expr::Kind::Literal(pb::Literal {
                kind: Some(pb::literal::Kind::Decimal(d)),
            })) => Some(d),
            _ => None,
        })
        .unwrap();
    decimal.unscaled.pop();
    corrupt(&m, "not 16 bytes");

    let mut m = message("expressions");
    let decimal = m
        .exprs
        .iter_mut()
        .find_map(|e| match e.kind.as_mut() {
            Some(pb::expr::Kind::Literal(pb::Literal {
                kind: Some(pb::literal::Kind::Decimal(d)),
            })) => Some(d),
            _ => None,
        })
        .unwrap();
    decimal.data_type.as_mut().unwrap().precision = 39;
    corrupt(&m, "invalid decimal type");

    // The unscaled value must fit the precision: 10^5 is one too many for
    // DECIMAL(5,2), 10^5 - 1 is the largest.
    for (unscaled, fits) in [(100_000_i128, false), (99_999, true), (-99_999, true)] {
        let mut m = message("expressions");
        let decimal = decimal_literal(&mut m);
        decimal.unscaled = unscaled.to_le_bytes().to_vec();
        let ty = decimal.data_type.as_mut().unwrap();
        (ty.precision, ty.scale) = (5, 2);
        if fits {
            // The decoded literal keeps its value and type: read it back
            // from the re-encoded message.
            let decoded = decode(&m.encode_to_vec()).unwrap();
            let mut again = to_message(&decoded).unwrap();
            let back = decimal_literal(&mut again);
            let bytes: [u8; 16] = back.unscaled.as_slice().try_into().unwrap();
            assert_eq!(i128::from_le_bytes(bytes), unscaled);
            let ty = back.data_type.as_ref().unwrap();
            assert_eq!((ty.precision, ty.scale), (5, 2));
        } else {
            corrupt(&m, "beyond its precision");
        }
    }

    let mut m = message("expressions");
    let byte = m
        .exprs
        .iter_mut()
        .find_map(|e| match e.kind.as_mut() {
            Some(pb::expr::Kind::Literal(pb::Literal {
                kind: Some(pb::literal::Kind::Byte(v)),
            })) => Some(v),
            _ => None,
        })
        .unwrap();
    *byte = 300;
    corrupt(&m, "out of range for its type");

    let mut m = message("scan");
    m.schema = vec![1, 2, 3];
    corrupt(&m, "invalid Arrow schema");

    let mut m = message("scan");
    m.env = None;
    corrupt(&m, "no expression environment");

    let mut m = message("scan");
    m.explain_root = 77;
    corrupt(&m, "later or missing entry");
}

#[test]
fn limits_bound_size_and_depth() {
    let (_, plan) = cases().remove(0);
    let bytes = encode(&plan).unwrap();
    let small = Limits {
        max_bytes: bytes.len() - 1,
        ..Limits::default()
    };
    assert!(matches!(
        decode_with(&bytes, &small, &ReaderFeatures::all()).unwrap_err(),
        CodecError::Limit(m) if m.contains("bytes")
    ));
    let few = Limits {
        max_exprs: 0,
        ..Limits::default()
    };
    assert!(matches!(
        decode_with(&bytes, &few, &ReaderFeatures::all()).unwrap_err(),
        CodecError::Limit(m) if m.contains("expressions")
    ));

    let mut node = PhysNode::OneRow;
    for _ in 0..1030 {
        node = PhysNode::Limit {
            input: Box::new(node),
            offset: 0,
            limit: 1,
        };
    }
    // The plan itself is deeper than the default bound; its explain tree
    // is shallow.
    let deep = plan_of(node);
    let bytes = encode(&deep).unwrap();
    let err = decode(&bytes).unwrap_err();
    assert!(
        matches!(&err, CodecError::Limit(m) if m.contains("deeper than 1024")),
        "{err:?}"
    );
    let roomy = Limits {
        max_depth: 2000,
        ..Limits::default()
    };
    let read = decode_with(&bytes, &roomy, &ReaderFeatures::all()).unwrap();
    // Compared as bytes: the derived `==` of a plan this deep does not fit
    // the test thread's stack in a debug build.
    assert!(encode(&read).unwrap() == bytes);
}

#[test]
fn limits_bound_expression_depth() {
    let mut e = inventory::col(1, "a", krishiv_types::DataType::Boolean);
    for _ in 0..50 {
        e = inventory::call(
            krishiv_plan::Builtin::Not,
            vec![e],
            krishiv_types::DataType::Boolean,
        );
    }
    let plan = plan_of(PhysNode::Filter {
        input: Box::new(PhysNode::OneRow),
        layout: Vec::new(),
        predicate: e,
        subqueries: Vec::new(),
    });
    let bytes = encode(&plan).unwrap();
    // 50 calls over a column: 51 deep.
    let exact = Limits {
        max_depth: 51,
        ..Limits::default()
    };
    assert_eq!(
        decode_with(&bytes, &exact, &ReaderFeatures::all()).unwrap(),
        plan
    );
    let tight = Limits {
        max_depth: 50,
        ..Limits::default()
    };
    let err = decode_with(&bytes, &tight, &ReaderFeatures::all()).unwrap_err();
    assert!(
        matches!(&err, CodecError::Limit(m) if m.contains("expression deeper than 50")),
        "{err:?}"
    );
}

#[test]
fn v1_hash_join_without_a_distribution_decodes_as_broadcast() {
    // v1 bytes carry no `distribution` (field 9): the partitioned join did
    // not exist yet, and every hash join broadcast its build.
    let mut m = message("hash_join");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::HashJoin(j) = node_mut(&mut m, last) else {
        panic!("not a join")
    };
    j.distribution = pb::JoinDistribution::Unspecified as i32;
    let plan = decode(&m.encode_to_vec()).unwrap();
    let PhysNode::HashJoin(join) = plan.root() else {
        panic!("not a join")
    };
    assert_eq!(
        join.distribution,
        krishiv_exec::physical::JoinDistribution::Broadcast
    );
}

#[test]
fn an_unknown_join_distribution_is_corrupt() {
    let mut m = message("hash_join");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::HashJoin(j) = node_mut(&mut m, last) else {
        panic!("not a join")
    };
    j.distribution = 99;
    corrupt(&m, "unknown join distribution");
}

#[test]
fn an_exchange_without_a_partitioning_is_corrupt() {
    let mut m = message("exchange_hash");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::Exchange(e) = node_mut(&mut m, last) else {
        panic!("not an exchange")
    };
    e.partitioning = None;
    corrupt(&m, "partitioning is missing");
}

#[test]
fn an_exchange_without_a_partitioning_kind_is_corrupt() {
    let mut m = message("exchange_hash");
    let last = m.nodes.len() - 1;
    let pb::node::Kind::Exchange(e) = node_mut(&mut m, last) else {
        panic!("not an exchange")
    };
    e.partitioning = Some(pb::Partitioning { kind: None });
    corrupt(&m, "partitioning kind is missing");
}

/// `any_value`, `max_by` and `min_by` round-trip as themselves (not as
/// another function) and list their feature, in an aggregate node and as
/// a window function.
#[test]
fn any_value_max_by_and_min_by_round_trip_in_aggregates_and_windows() {
    use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput};
    use krishiv_exec::physical::AggregatePlan;
    use krishiv_exec::window::{WindowFrame, WindowFunction, WindowFunctionPlan, WindowPlan};
    let exprs = [
        AggregateExpr::new(
            AggregateFunction::AnyValue { ignore_nulls: true },
            0,
            arrow_schema::DataType::Int32,
            "a",
        ),
        AggregateExpr::by(
            AggregateFunction::MaxBy,
            (0, 1),
            (
                arrow_schema::DataType::Utf8View,
                arrow_schema::DataType::Int64,
            ),
            "b",
        ),
        AggregateExpr::by(
            AggregateFunction::MinBy,
            (0, 1),
            (
                arrow_schema::DataType::Int32,
                arrow_schema::DataType::Float64,
            ),
            "c",
        ),
    ];
    for e in exprs {
        let round_trips = |plan: &PhysicalPlan| {
            assert_eq!(round_trip(plan), *plan);
            assert!(plan_features(plan).contains(&Feature::AnyValueByAggregates));
        };
        round_trips(&plan_of(PhysNode::Aggregate {
            input: Box::new(inventory::scan()),
            aggregate: AggregatePlan {
                unsorted_map_keys_from: None,
                group_by: vec![0],
                aggregates: vec![e.clone()],
                distinct: vec![false],
                output: AggregateOutput::Final,
                unique_keys: false,
                sorted_key: None,
            },
        }));
        round_trips(&plan_of(PhysNode::Window {
            input: Box::new(inventory::scan()),
            window: WindowPlan {
                partition_by: Vec::new(),
                order_by: Vec::new(),
                functions: vec![WindowFunctionPlan {
                    function: WindowFunction::Aggregate(e),
                    frame: WindowFrame::whole(krishiv_exec::window::FrameUnits::Rows),
                    filter: None,
                    name: "w".to_owned(),
                }],
            },
        }));
    }
}

#[test]
fn a_reader_without_union_loop_refuses_a_recursive_plan_naming_it() {
    for name in ["union_loop", "union_loop_unbounded"] {
        let (_, plan) = cases().into_iter().find(|(n, _)| n == name).unwrap();
        let bytes = encode(&plan).unwrap();
        let reader = ReaderFeatures::only([Feature::LimitOffset]);
        let err = decode_with(&bytes, &Limits::default(), &reader).unwrap_err();
        assert_eq!(
            err,
            CodecError::UnsupportedFeatures {
                missing: vec!["union_loop".to_owned()]
            },
            "{name}"
        );
        assert_eq!(round_trip(&plan), plan, "{name}");
    }
}

#[test]
fn a_loop_without_limits_is_corrupt() {
    use pb::node::Kind;
    let mut m = message("union_loop");
    for node in &mut m.nodes {
        if let Some(Kind::UnionLoop(u)) = &mut node.kind {
            u.limits = None;
        }
    }
    corrupt(&m, "a recursive loop without limits");
}

/// The encoder refuses the probe selections the decoder cannot read back:
/// an empty column list (it decodes as no list) and one that selects
/// nothing (corrupt to the decoder).
#[test]
fn a_probe_selection_that_cannot_round_trip_is_refused() {
    let (_, fused) = cases()
        .into_iter()
        .find(|(n, _)| n == "fused_probe")
        .unwrap();
    let PhysNode::HashJoin(join) = fused.root().clone() else {
        panic!("fused_probe is a hash join");
    };
    let select = join.select.clone().unwrap();
    let empty = krishiv_exec::physical::ProbeSelect {
        columns: Some(Vec::new()),
        ..select.clone()
    };
    let nothing = krishiv_exec::physical::ProbeSelect {
        filter: None,
        row_stage: None,
        ..select
    };
    for s in [empty, nothing] {
        let plan = plan_of(PhysNode::HashJoin(krishiv_exec::physical::HashJoinPlan {
            select: Some(s.clone()),
            ..join.clone()
        }));
        let err = encode(&plan).unwrap_err();
        assert!(matches!(err, CodecError::Unsupported(_)), "{s:?}: {err:?}");
    }
}

#[test]
fn a_corrupt_table_write_is_refused() {
    use pb::node::Kind;
    use pb::table_write_node::Request;
    let edit = |name: &str, f: &dyn Fn(&mut pb::TableWriteNode)| {
        let mut m = message(name);
        for node in &mut m.nodes {
            if let Some(Kind::TableWrite(t)) = &mut node.kind {
                f(t);
            }
        }
        m
    };
    corrupt(
        &edit("table_write_branch", &|t| {
            t.table.as_mut().unwrap().branch = Some(String::new());
        }),
        "a write branch without its name",
    );
    corrupt(&edit("table_write", &|t| t.table = None), "a written table");
    corrupt(
        &edit("table_write", &|t| t.request = None),
        "a write request",
    );
    corrupt(
        &edit("table_write", &|t| on_write(t, |w| w.mode = 0)),
        "an unknown write mode",
    );
    // A filter belongs to an overwrite by filter only, and that mode needs one.
    corrupt(
        &edit("table_write_by_filter", &|t| {
            on_write(t, |w| {
                w.mode = pb::TableWriteMode::Append.into();
            });
        }),
        "a write filter on a mode that takes none",
    );
    corrupt(
        &edit("table_write_by_filter", &|t| {
            on_write(t, |w| w.filter = None);
        }),
        "an overwrite by filter without its filter",
    );
    corrupt(
        &edit("table_write_row_level", &|t| {
            if let Some(Request::RowLevel(r)) = &mut t.request {
                r.op = 0;
            }
        }),
        "an unknown row-level operation",
    );
    let on_row_level = |f: &dyn Fn(&mut pb::RowLevelWriteRequest)| {
        edit("table_write_base_iceberg", &|t| {
            if let Some(Request::RowLevel(r)) = &mut t.request {
                f(r);
            }
        })
    };
    corrupt(
        &on_row_level(&|r| {
            if let Some(b) = &mut r.base {
                b.isolation = 9;
            }
        }),
        "an unknown isolation level",
    );
    corrupt(
        &on_row_level(&|r| {
            if let Some(b) = &mut r.base {
                b.format_version = Some(256);
            }
        }),
        "a format version out of range",
    );
    corrupt(
        &on_row_level(&|r| {
            if let Some(read) = &mut r.read {
                read.files_known = false;
            }
        }),
        "read files listed but marked unknown",
    );
    let on_conflict = |f: &dyn Fn(&mut pb::RowLevelWriteRequest)| {
        edit("table_write_conflict", &|t| {
            if let Some(Request::RowLevel(r)) = &mut t.request {
                f(r);
            }
        })
    };
    corrupt(
        &on_conflict(&|r| r.conflict_columns.clear()),
        "a conflict filter without its columns",
    );
    corrupt(
        &on_conflict(&|r| r.conflict_filter = None),
        "conflict columns without their filter",
    );
}

fn on_write(t: &mut pb::TableWriteNode, f: impl Fn(&mut pb::TableWriteRequest)) {
    if let Some(pb::table_write_node::Request::Write(w)) = &mut t.request {
        f(w);
    }
}

/// Every write mode and row-level operation a `TableWrite` carries comes back as it went.
#[test]
fn every_table_write_mode_and_operation_round_trips() {
    use krishiv_exec::physical::TableWriteRequest;
    use krishiv_exec::planner::{RowLevelOperation, WriteMode};
    let mut plans = Vec::new();
    for (name, plan) in cases() {
        let PhysNode::TableWrite {
            input,
            table,
            request,
        } = plan.root().clone()
        else {
            continue;
        };
        let with = |request: TableWriteRequest| {
            plan_of(PhysNode::TableWrite {
                input: input.clone(),
                table: table.clone(),
                request,
            })
        };
        match (name.as_str(), request) {
            ("table_write", TableWriteRequest::Write(w)) => {
                for mode in [WriteMode::Truncate, WriteMode::OverwriteDynamic] {
                    let mut w = w.clone();
                    w.mode = mode;
                    plans.push(with(TableWriteRequest::Write(w)));
                }
            }
            ("table_write_row_level", TableWriteRequest::RowLevel(r)) => {
                for op in [RowLevelOperation::Update, RowLevelOperation::Merge] {
                    let mut r = r.clone();
                    r.op = op;
                    plans.push(with(TableWriteRequest::RowLevel(r)));
                }
            }
            _ => {}
        }
    }
    assert_eq!(plans.len(), 4);
    for plan in plans {
        assert_eq!(format!("{:?}", round_trip(&plan)), format!("{plan:?}"));
    }
}

/// The inventory's model calls, with the first call's identity changed by `edit`.
fn model_call_with(edit: impl FnOnce(&mut krishiv_plan::AiCall)) -> PhysicalPlan {
    use krishiv_plan::{ExprNode, FunctionId, ResolvedExpr};
    let mut node = inventory::ai_eval();
    let PhysNode::AiEval { calls, .. } = &mut node else {
        unreachable!("the inventory's node")
    };
    let mut call = Expr::clone(&calls[0].call);
    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &mut call.node else {
        unreachable!("a function call")
    };
    let FunctionId::Ai(ai) = &mut f.id else {
        unreachable!("a model call")
    };
    edit(ai);
    calls[0].call = Arc::new(call);
    plan_of(node)
}

/// A credential in any text of a model call is refused without naming it, and only a count passes as `max_tokens`.
#[test]
fn a_secret_in_a_model_call_is_refused_without_naming_it() {
    let canary = "canary-51d0-hunter2";
    let url = format!("https://user:{canary}@host/v1");
    for (key, value) in [
        ("api_key", canary),
        ("max_tokens", canary),
        ("system", url.as_str()),
    ] {
        let plan = model_call_with(|c| {
            c.options.insert(key.to_owned(), value.to_owned());
        });
        let err = encode(&plan).unwrap_err();
        let text = format!("{err} {err:?}");
        assert!(text.contains(&format!("`{key}`")), "{text}");
        assert!(!text.contains(canary), "{text}");
    }
    for plan in [
        model_call_with(|c| c.model.clone_from(&url)),
        model_call_with(|c| c.response_format = Some(url.clone())),
    ] {
        let err = encode(&plan).unwrap_err();
        assert!(!format!("{err} {err:?}").contains(canary));
    }
    // The planner accepts spaces around the count.
    for count in ["64", " 64 "] {
        let plan = model_call_with(|c| {
            c.options.insert("max_tokens".to_owned(), count.to_owned());
        });
        assert!(encode(&plan).is_ok(), "{count:?}");
    }
    assert!(encode(&model_call_with(|_| ())).is_ok());
}

/// The case `table_write_branch` with the target `canonical` in place of its
/// branch.
fn write_to(canonical: Canonical) -> PhysicalPlan {
    let mut root = cases()
        .into_iter()
        .find(|(name, _)| *name == "table_write_branch")
        .unwrap()
        .1
        .root()
        .clone();
    if let PhysNode::TableWrite { table, .. } = &mut root {
        table.source = table
            .source
            .clone()
            .with_time_travel(TimeTravel::Resolved(canonical));
    }
    plan_of(root)
}

#[test]
fn a_write_at_a_fixed_version_is_refused_and_never_sent_to_main() {
    assert_eq!(
        encode(&write_to(Canonical::Snapshot(7))).unwrap_err(),
        CodecError::Unsupported("a write to a table at a fixed version".to_owned())
    );
}

#[test]
fn a_write_branch_without_a_name_is_not_encoded() {
    assert_eq!(
        encode(&write_to(Canonical::Branch(String::new()))).unwrap_err(),
        CodecError::Unsupported("a write to a branch without a name".to_owned())
    );
}
