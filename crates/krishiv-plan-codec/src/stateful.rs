// SPDX-License-Identifier: Apache-2.0
//! The wire form of a stateful Python node (`PhysNode::PythonStateful`), both ways.

use krishiv_exec::physical::{PythonInitialState, PythonStatefulPlan};
use krishiv_plan::analyzer::OutputMode;
use krishiv_plan::{GroupStateTimeout, StatefulKind, TimeMode};

use crate::arrow::schema_from;
use crate::decode::{self, Decoder, enum_map, required, usize_of, usizes};
use crate::decode_python::python_relation;
use crate::encode::{Encoder, flagged_schema_bytes, indexes, spark_type};
use crate::error::{CodecError, Result, corrupt};
use crate::proto as pb;
use crate::proto::python_initial_state::Place;
use crate::proto::python_stateful_node::Api;

impl Encoder {
    pub(crate) fn python_stateful(&self, p: &PythonStatefulPlan) -> Result<pb::PythonStatefulNode> {
        let initial_state = p
            .initial_state
            .as_ref()
            .map(|initial| {
                let place = match initial {
                    PythonInitialState::Merged { side } => {
                        Place::Side(u64::try_from(*side).map_err(|_| {
                            CodecError::Unsupported("a side column out of range".to_owned())
                        })?)
                    }
                    PythonInitialState::Apart {
                        input,
                        keys,
                        schema,
                    } => Place::Apart(pb::PythonInitialStateInput {
                        input: self.node_index(input)?,
                        keys: indexes(keys),
                        schema: flagged_schema_bytes(schema, &self.nested),
                    }),
                };
                Ok::<_, CodecError>(pb::PythonInitialState { place: Some(place) })
            })
            .transpose()?;
        let output_mode = match p.output_mode {
            OutputMode::Append => pb::StatefulOutputMode::Append,
            OutputMode::Update => pb::StatefulOutputMode::Update,
            OutputMode::Complete => pb::StatefulOutputMode::Complete,
        };
        let api = match &p.kind {
            StatefulKind::TransformWithState(mode) => {
                let clock = match mode {
                    TimeMode::None => pb::StatefulClock::None,
                    TimeMode::ProcessingTime => pb::StatefulClock::ProcessingTime,
                    TimeMode::EventTime => pb::StatefulClock::EventTime,
                };
                Api::Timers(clock.into())
            }
            StatefulKind::GroupState { state, timeout } => {
                let clock = match timeout {
                    GroupStateTimeout::None => pb::StatefulClock::None,
                    GroupStateTimeout::ProcessingTime => pb::StatefulClock::ProcessingTime,
                    GroupStateTimeout::EventTime => pb::StatefulClock::EventTime,
                };
                Api::GroupState(pb::PythonGroupState {
                    state: Some(spark_type(state, &self.nested)?),
                    timeout: clock.into(),
                })
            }
        };
        Ok(pb::PythonStatefulNode {
            input: self.node_index(&p.input)?,
            keys: indexes(&p.keys),
            initial_state,
            udf: Some(self.python_relation(&p.udf)?),
            output_mode: output_mode.into(),
            api: Some(api),
            event_time: p
                .event_time
                .map(|c| {
                    u64::try_from(c).map_err(|_| {
                        CodecError::Unsupported("an event-time column out of range".to_owned())
                    })
                })
                .transpose()?,
        })
    }
}

impl Decoder {
    pub(crate) fn python_stateful(
        &mut self,
        p: &pb::PythonStatefulNode,
    ) -> Result<PythonStatefulPlan> {
        let input = self.boxed(p.input)?;
        let initial_state = match &p.initial_state {
            None => None,
            Some(initial) => Some(
                match required(&initial.place, "the place of an initial state")? {
                    Place::Side(side) => PythonInitialState::Merged {
                        side: usize_of(*side)?,
                    },
                    Place::Apart(a) => PythonInitialState::Apart {
                        input: self.boxed(a.input)?,
                        keys: usizes(&a.keys)?,
                        schema: schema_from(&a.schema)?,
                    },
                },
            ),
        };
        let udf = python_relation(required(&p.udf, "a Python relation UDF")?)?;
        if udf.sides.len() != 1 + usize::from(initial_state.is_some()) {
            return Err(corrupt(
                "a stateful Python node whose frame sides are not its inputs",
            ));
        }
        let output_mode = enum_map!(pb::StatefulOutputMode, p.output_mode, "output mode", {
            Append => OutputMode::Append,
            Update => OutputMode::Update,
            Complete => OutputMode::Complete,
        })?;
        let kind = match required(&p.api, "the API of a stateful Python node")? {
            Api::Timers(clock) => StatefulKind::TransformWithState(enum_map!(
                pb::StatefulClock, *clock, "time mode", {
                    None => TimeMode::None,
                    ProcessingTime => TimeMode::ProcessingTime,
                    EventTime => TimeMode::EventTime,
                }
            )?),
            Api::GroupState(g) => StatefulKind::GroupState {
                state: decode::spark_type(required(&g.state, "a group state type")?)?,
                timeout: enum_map!(pb::StatefulClock, g.timeout, "group state timeout", {
                    None => GroupStateTimeout::None,
                    ProcessingTime => GroupStateTimeout::ProcessingTime,
                    EventTime => GroupStateTimeout::EventTime,
                })?,
            },
        };
        Ok(PythonStatefulPlan {
            input,
            keys: usizes(&p.keys)?,
            initial_state,
            udf,
            output_mode,
            kind,
            event_time: p.event_time.map(usize_of).transpose()?,
        })
    }
}
