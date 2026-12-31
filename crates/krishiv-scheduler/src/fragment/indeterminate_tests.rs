// SPDX-License-Identifier: Apache-2.0
//! Tests of the stages a second run may change.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_exec::aggregate::AggregateOutput;
use krishiv_exec::physical::{
    AggregatePlan, ExchangeId, ExchangePlan, HashScheme, Partitioning, PhysNode, PhysicalPlan,
    RangeNode, ScanId, ScanNode,
};
use krishiv_exec::planner::ExplainNode;
use krishiv_plan::{AttrId, BoundColumn, ReadSource, Scan, TableVersion};
use krishiv_types::{DataType, parse_data_type};

use super::Reason;
use crate::tests::env;
use crate::{Stage, fragment};

fn scan(source: ReadSource, version: Option<i64>, types: &[DataType]) -> PhysNode {
    let columns = types.iter().enumerate();
    PhysNode::Scan(ScanNode {
        decided: None,
        id: ScanId(1),
        scan: Scan {
            variant_requests: Vec::new(),
            source,
            output: columns
                .map(|(i, t)| BoundColumn {
                    id: AttrId(i as u64),
                    name: format!("c{i}"),
                    data_type: t.clone(),
                    nullable: true,
                })
                .collect(),
            version: version.map(TableVersion),
        },
        projection: (0..types.len())
            .map(|i| krishiv_io::ColumnPath::new(format!("c{i}")))
            .collect(),
        filter: None,
        runtime_filters: Vec::new(),
        row_stage: krishiv_exec::RowStageSettings::default(),
        row_id: false,
    })
}

fn table() -> ReadSource {
    ReadSource::table(vec!["t".to_owned()], BTreeMap::new())
}

fn pinned(types: &[DataType]) -> PhysNode {
    scan(table(), Some(1), types)
}

fn schema(types: &[DataType]) -> SchemaRef {
    let fields = types.iter().enumerate();
    Arc::new(Schema::new(
        fields
            .map(|(i, t)| t.to_arrow_field(format!("c{i}"), true))
            .collect::<Vec<Field>>(),
    ))
}

/// The stages of a plan that writes `input` to one exchange and reads it.
fn stages(input: PhysNode, types: &[DataType], partitioning: Partitioning) -> Vec<Stage> {
    let columns = schema(types);
    let root = PhysNode::Exchange(ExchangePlan {
        schema: Some(Arc::clone(&columns)),
        id: ExchangeId(1),
        input: Box::new(input),
        partitioning,
        filters: Vec::new(),
    });
    let plan = PhysicalPlan::new(
        root,
        Arc::clone(&columns),
        ExplainNode::leaf("Root", ""),
        env(),
    );
    fragment(&plan, &BTreeMap::from([(ExchangeId(1), columns)])).unwrap()
}

/// Why the stage that writes the exchange is marked.
fn writer(input: PhysNode, types: &[DataType], partitioning: Partitioning) -> Option<Reason> {
    let stages = stages(input, types, partitioning);
    assert_eq!(stages.len(), 2);
    // The stage that only reads the exchange repeats.
    assert_eq!(stages[1].indeterminate, None);
    stages[0].indeterminate
}

fn hash() -> Partitioning {
    Partitioning::Hash {
        keys: vec![0],
        scheme: HashScheme::KeyGroupV1,
    }
}

fn grouped(key: DataType) -> Option<Reason> {
    let types = [key];
    let aggregate = PhysNode::Aggregate {
        input: Box::new(pinned(&types)),
        aggregate: AggregatePlan {
            group_by: vec![0],
            aggregates: Vec::new(),
            distinct: Vec::new(),
            output: AggregateOutput::Partial,
            unsorted_map_keys_from: None,
            unique_keys: false,
            sorted_key: None,
        },
    };
    writer(aggregate, &types, hash())
}

/// Equal keys of a collated string are different bytes, and the first row's are kept.
#[test]
fn a_group_by_a_collated_string_is_marked() {
    let lcase = parse_data_type("STRING COLLATE UTF8_LCASE").unwrap();
    assert_eq!(grouped(lcase), Some(Reason::Operator("Aggregate")));
    assert_eq!(grouped(DataType::String), None);
    assert_eq!(grouped(DataType::Long), None);
}

/// A round-robin exchange places a row by the hash of the columns the routing hash covers.
#[test]
fn a_round_robin_of_rows_without_a_hashed_column_is_marked() {
    let array = parse_data_type("ARRAY<INT>").unwrap();
    let marked = |types: &[DataType]| writer(pinned(types), types, Partitioning::RoundRobin);
    assert_eq!(
        marked(std::slice::from_ref(&array)),
        Some(Reason::RowPlaces)
    );
    assert_eq!(marked(&[array, DataType::Integer]), None);
}

#[test]
fn exchanges_that_place_a_row_by_its_values_or_its_task_are_not_marked() {
    let types = [DataType::Long];
    for p in [
        hash(),
        Partitioning::Single,
        Partitioning::Broadcast,
        Partitioning::Kept { ordered: false },
        Partitioning::Kept { ordered: true },
    ] {
        assert_eq!(writer(pinned(&types), &types, p.clone()), None, "{p:?}");
    }
}

#[test]
fn a_scan_is_marked_unless_its_rows_repeat() {
    let types = [DataType::Long];
    let marked = |source, version| writer(scan(source, version, &types), &types, hash());
    let files = |f: &str| ReadSource::files(f, Vec::new(), BTreeMap::new());
    assert_eq!(marked(table(), Some(1)), None);
    assert_eq!(marked(table(), None), Some(Reason::UnpinnedScan));
    assert_eq!(marked(files("parquet"), None), None);
    let connector = || ReadSource::connector("jdbc", BTreeMap::new());
    assert_eq!(marked(connector(), None), Some(Reason::ConnectorScan));
    assert_eq!(marked(connector(), Some(1)), Some(Reason::ConnectorScan));
    assert_eq!(marked(files("jdbc"), None), Some(Reason::ConnectorScan));
    assert_eq!(
        Reason::ConnectorScan.to_string(),
        "connector scan, decided when the query runs"
    );
}

#[test]
fn a_range_repeats() {
    let range = PhysNode::Range(RangeNode {
        start: 0,
        end: 10,
        step: 1,
        num_slices: None,
        output: AttrId(1),
    });
    assert_eq!(writer(range, &[DataType::Long], hash()), None);
}
