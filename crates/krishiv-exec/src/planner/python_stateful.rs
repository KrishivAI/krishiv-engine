// SPDX-License-Identifier: Apache-2.0
//! `transformWithState` and `applyInPandasWithState` planned (design 0.4-T033).
//!
//! A batch query runs `transformWithState` as a grouped map; its initial state and its input are cogrouped,
//! the initial state's rows first (`TransformWithStateInPySparkExec.scala` at v4.2.0 zips the two sorted
//! inputs per key). A streaming query gets no exchange and no sort: one task owns every key group of a
//! stateful operator, and the operator groups the rows of a batch.

use std::sync::Arc;

use krishiv_common::error::LegacyErrorTemp3176;
use krishiv_plan::event_time::EventTimes;
use krishiv_plan::{BoundColumn, Expr, LogicalPlan, PythonUdfKind, StatefulKind, StatefulMap};
use krishiv_types::DataType;

use super::build::{Planned, Planner, unsupported};
use super::explain::ExplainNode;
use super::properties::Placement;
use super::python_relation::{
    CoGrouped, check_kind, columns_of, key_names, key_types, output_schema, outputs, relation,
    side_of,
};
use crate::error::Result;
use crate::physical::{
    PhysNode, PythonFrameSide, PythonInitialState, PythonRelationPlan, PythonStatefulPlan,
};

impl Planner<'_> {
    /// The physical node of `map`.
    pub(super) fn stateful_map(&mut self, map: &StatefulMap) -> Result<Planned> {
        check_kind(&map.udf, PythonUdfKind::StatefulMap, "StatefulMap")?;
        if let Some(initial) = &map.initial_state
            && key_types(&map.keys)? != key_types(&initial.keys)?
        {
            return Err(unsupported(
                "an initial state grouped by keys of other types than its input",
            ));
        }
        if map.input.is_streaming() {
            self.streaming_stateful_map(map)
        } else {
            self.batch_stateful_map(map)
        }
    }

    fn batch_stateful_map(&mut self, map: &StatefulMap) -> Result<Planned> {
        if matches!(map.kind, StatefulKind::GroupState { .. }) {
            return Err(LegacyErrorTemp3176 {}.into());
        }
        let (input, keys, initial_state, sides, names) = if let Some(initial) = &map.initial_state {
            let CoGrouped {
                input,
                keys,
                side,
                sides,
            } = self.cogrouped(&initial.input, &map.input, &initial.keys, &map.keys)?;
            let names = format!("{side} keys");
            let merged = PythonInitialState::Merged { side };
            (input, keys, Some(merged), sides, names)
        } else {
            let (input, key_columns, side) = self.keyed_input(&map.input, &map.keys)?;
            let (input, compared) = self.compared(input, &map.keys, &key_columns)?;
            let input = self.clustered_and_sorted(input, &compared, &[])?;
            let names = format!("[{}]", key_names(&input, &key_columns));
            (input, compared, None, vec![side], names)
        };
        let explain = detail(map, &names);
        Ok(relation(
            input,
            |input| node(map, input, keys, initial_state, sides, None),
            &map.output,
            (NAME, explain),
        ))
    }

    fn streaming_stateful_map(&mut self, map: &StatefulMap) -> Result<Planned> {
        let (input, keys, side) = self.keyed_input(&map.input, &map.keys)?;
        let event_time = event_time(&map.input, &input)?;
        let explain = detail(map, &format!("[{}]", key_names(&input, &keys)));
        let mut sides = vec![side];
        let mut explained = vec![input.explain];
        let mut apart = None;
        if let Some(initial) = &map.initial_state {
            let (state, keys, side) = self.keyed_input(&initial.input, &initial.keys)?;
            sides.insert(0, side);
            explained.push(state.explain);
            apart = Some(PythonInitialState::Apart {
                input: Box::new(state.node),
                keys,
                schema: state.schema,
            });
        }
        Ok(Planned {
            node: node(map, Box::new(input.node), keys, apart, sides, event_time),
            schema: output_schema(&map.output),
            layout: map.output.iter().map(|c| c.id).collect(),
            explain: ExplainNode::new(NAME, explain, explained),
            sites: Vec::new(),
            placement: Placement::Unknown,
            ordering: Vec::new(),
        })
    }

    /// `input` planned with a column per key, those columns, and its frames.
    fn keyed_input(
        &mut self,
        input: &Arc<LogicalPlan>,
        keys: &[Arc<Expr>],
    ) -> Result<(Planned, Vec<usize>, PythonFrameSide)> {
        let cols: Vec<BoundColumn> = columns_of(input)?;
        let planned = self.plan(input)?;
        let (planned, computed) = self.extract_python(planned, keys)?;
        let (planned, key_columns) = self.with_columns(planned, &computed)?;
        let columns = cols
            .iter()
            .map(|c| planned.column(c.id))
            .collect::<Result<Vec<_>>>()?;
        let side = side_of(keys, &key_columns, &columns, &cols)?;
        Ok((planned, key_columns, side))
    }
}

const NAME: &str = "PythonStateful";

fn node(
    map: &StatefulMap,
    input: Box<PhysNode>,
    keys: Vec<usize>,
    initial_state: Option<PythonInitialState>,
    sides: Vec<PythonFrameSide>,
    event_time: Option<usize>,
) -> PhysNode {
    PhysNode::PythonStateful(Box::new(PythonStatefulPlan {
        input,
        keys,
        initial_state,
        udf: PythonRelationPlan {
            udf: map.udf.clone(),
            sides,
            output: outputs(&map.output),
        },
        output_mode: map.output_mode,
        kind: map.kind.clone(),
        event_time,
    }))
}

/// The column of `planned`, the plan of `input`, that carries the watermark of a stream.
fn event_time(input: &LogicalPlan, planned: &Planned) -> Result<Option<usize>> {
    let times = EventTimes::of(input);
    let Some(column) = columns_of(input)?
        .into_iter()
        .find(|c| times.delay_ms(input, c.id).is_some())
    else {
        return Ok(None);
    };
    match column.data_type {
        DataType::Timestamp | DataType::TimestampNtz => planned.column(column.id).map(Some),
        _ => Err(unsupported(
            "stateful Python over an event time that is a window",
        )),
    }
}

/// `keys`, then the call, as `EXPLAIN` shows them.
fn detail(map: &StatefulMap, keys: &str) -> String {
    format!(
        "{keys}, {} {}, {}#{}",
        map.kind.name(),
        map.kind.time_name(),
        map.udf.name,
        map.udf.version
    )
}
