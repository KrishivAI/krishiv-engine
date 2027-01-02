// SPDX-License-Identifier: Apache-2.0
//! The embedded Python relation kinds on a frame (design P3-T085 §3.4): `mapInPandas` / `mapInArrow`,
//! `groupBy(..).applyInPandas` / `applyInArrow`, `cogroup(..).applyInPandas` / `applyInArrow` and the stateful
//! `transformWithState` / `transformWithStateInPandas` / `applyInPandasWithState`. Each builds
//! the plan node the Connect translator builds for the same call (`krishiv-connect`'s `relation_udf`), over a
//! UDF registered as an unregistered one (a top-bit version, [`crate::ANONYMOUS_VERSION_BIT`]).

use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, KrishivInvalidPythonRelation, KrishivUnsupportedFeature,
};
use krishiv_plan::analyzer::OutputMode;
use krishiv_plan::{
    AttrId, BoundColumn, GroupStateTimeout, InitialState, PlanNode, PythonEvalType, PythonUdfRef,
    StatefulKind, StatefulMap, TimeMode,
};
use krishiv_types::DataType;

use super::{DataFrame, GroupedData, Sets};
use crate::column::Column;
use crate::python_udfs::PythonUdfDef;

/// The reference a plan names `def` (at `version`) by, and the result columns it declares.
fn relation_udf(
    def: &PythonUdfDef,
    version: u32,
    accept: &[PythonEvalType],
) -> Result<(PythonUdfRef, Vec<BoundColumn>), KrishivError> {
    if !accept.contains(&def.eval_type) {
        return Err(KrishivInvalidPythonRelation {
            reason: format!(
                "a Python UDF of eval type {:?} cannot run as this relation",
                def.eval_type
            ),
        }
        .into());
    }
    let DataType::Struct(fields) = &def.return_type else {
        return Err(KrishivInvalidPythonRelation {
            reason: format!(
                "the return type of a Python relation UDF must be a struct, got {}",
                def.return_type.sql()
            ),
        }
        .into());
    };
    let output = fields
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| BoundColumn {
            // Kept once per analysis, then made fresh.
            id: AttrId(i as u64),
            name: f.name().to_owned(),
            data_type: f.data_type().clone(),
            nullable: f.nullable(),
        })
        .collect();
    let udf = PythonUdfRef {
        name: def.name.to_ascii_lowercase(),
        version,
        eval_type: def.eval_type,
        thread_safe: def.thread_safe,
        deterministic: def.deterministic,
    };
    Ok((udf, output))
}

impl DataFrame {
    /// `mapInPandas` / `mapInArrow`: each partition goes to the Python UDF `def` as an iterator of batches
    /// and its rows are what it yields, typed as `def`'s struct return type.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_PYTHON_RELATION` for a UDF that is not a map kind (205, 207) or whose return type is not a
    /// struct.
    pub fn map_in_python(
        &self,
        def: &PythonUdfDef,
        version: u32,
        barrier: bool,
    ) -> Result<Self, KrishivError> {
        let (udf, output) = relation_udf(
            def,
            version,
            &[PythonEvalType::MapPandasIter, PythonEvalType::MapArrowIter],
        )?;
        Ok(self.derive(PlanNode::MapPartitions {
            input: Arc::clone(&self.plan),
            udf,
            output,
            barrier,
        }))
    }

    /// `df.groupBy(left_keys).cogroup(other.groupBy(right_keys)).applyInPandas` / `applyInArrow`: per key,
    /// the UDF sees the left rows then the right rows (an empty side for a key on one side only).
    ///
    /// # Errors
    /// `KRISHIV_INVALID_PYTHON_RELATION` for a UDF that is not a cogrouped-map kind (206, 210) or whose return type is
    /// not a struct, or for different key counts.
    pub fn cogroup_apply_in_python(
        &self,
        other: &Self,
        left_keys: impl IntoIterator<Item = Column>,
        right_keys: impl IntoIterator<Item = Column>,
        def: &PythonUdfDef,
        version: u32,
    ) -> Result<Self, KrishivError> {
        let left_keys: Vec<_> = left_keys.into_iter().map(|c| Arc::new(c.expr)).collect();
        let right_keys: Vec<_> = right_keys.into_iter().map(|c| Arc::new(c.expr)).collect();
        if left_keys.len() != right_keys.len() {
            return Err(KrishivInvalidPythonRelation {
                reason: "a cogroup's sides need the same number of grouping keys".to_owned(),
            }
            .into());
        }
        let (udf, output) = relation_udf(
            def,
            version,
            &[
                PythonEvalType::CogroupedMapPandas,
                PythonEvalType::CogroupedMapArrow,
            ],
        )?;
        // `pair` also carries the right side's deferred build error and its hidden tables and lazy checkpoints.
        Ok(self.pair(
            other,
            PlanNode::CoGroupMap {
                left: Arc::clone(&self.plan),
                right: Arc::clone(&other.plan),
                left_keys,
                right_keys,
                udf,
                output,
            },
        ))
    }
}

impl GroupedData {
    /// `applyInPandas` / `applyInArrow`: the rows of each group go to the Python UDF `def`, which yields any
    /// rows, typed as its struct return type.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for `rollup` and `cube`; `KRISHIV_INVALID_PYTHON_RELATION` for a UDF that is not a
    /// grouped-map kind (201, 209, 215, 216) or whose return type is not a struct.
    pub fn apply_in_python(
        &self,
        def: &PythonUdfDef,
        version: u32,
    ) -> Result<DataFrame, KrishivError> {
        self.check_plain("applyInPandas")?;
        let (udf, output) = relation_udf(
            def,
            version,
            &[
                PythonEvalType::GroupedMapPandas,
                PythonEvalType::GroupedMapArrow,
                PythonEvalType::GroupedMapPandasIter,
                PythonEvalType::GroupedMapArrowIter,
            ],
        )?;
        Ok(self.df.derive(PlanNode::GroupMap {
            input: Arc::clone(&self.df.plan),
            keys: self.keys.iter().cloned().map(Arc::new).collect(),
            udf,
            output,
        }))
    }

    /// `transformWithState` / `transformWithStateInPandas`: the rows of each group go to the stateful
    /// processor `def`, with the state kept for the group's key between the batches of a streaming query. In a
    /// batch query every key starts from `initial_state` or from nothing, and its state ends with the query.
    ///
    /// `output_mode` and `time_mode` are the names the Python call takes, in any case.
    ///
    /// # Errors
    /// `STREAMING_OUTPUT_MODE.INVALID` and `STATEFUL_PROCESSOR_UNKNOWN_TIME_MODE` for an unknown mode,
    /// `KRISHIV_UNSUPPORTED_FEATURE` for `rollup` and `cube`, and `KRISHIV_INVALID_PYTHON_RELATION` for a UDF of
    /// another kind (211 and 213 without an initial state, 212 and 214 with one), a return type that is not a
    /// struct, or an initial state with another number of keys.
    pub fn transform_with_state_in_python(
        &self,
        def: &PythonUdfDef,
        version: u32,
        output_mode: &str,
        time_mode: &str,
        initial_state: Option<&Self>,
    ) -> Result<DataFrame, KrishivError> {
        self.check_plain("transformWithState")?;
        let output_mode = OutputMode::parse(output_mode)?;
        let time_mode = TimeMode::parse(time_mode)?;
        let accept = if initial_state.is_some() {
            [
                PythonEvalType::TransformWithStatePandasInitState,
                PythonEvalType::TransformWithStateRowInitState,
            ]
        } else {
            [
                PythonEvalType::TransformWithStatePandas,
                PythonEvalType::TransformWithStateRow,
            ]
        };
        let (udf, output) = relation_udf(def, version, &accept)?;
        let mut map = self.stateful(
            udf,
            output,
            output_mode,
            StatefulKind::TransformWithState(time_mode),
        );
        let Some(initial) = initial_state else {
            return Ok(self.df.derive(PlanNode::StatefulMap(Box::new(map))));
        };
        initial.check_plain("an initial state")?;
        if initial.keys.len() != self.keys.len() {
            return Err(KrishivInvalidPythonRelation {
                reason: "an initial state needs the grouping keys of the rows".to_owned(),
            }
            .into());
        }
        map.initial_state = Some(InitialState {
            input: Arc::clone(&initial.df.plan),
            keys: initial.keys.iter().cloned().map(Arc::new).collect(),
        });
        Ok(self
            .df
            .pair(&initial.df, PlanNode::StatefulMap(Box::new(map))))
    }

    /// `applyInPandasWithState`: the rows of each group go to `def` with the key's one state row, a struct of type
    /// `state`, and a timeout. `timeout` is spelled as `GroupStateTimeout` spells it.
    ///
    /// # Errors
    /// `STREAMING_OUTPUT_MODE.INVALID` for an unknown output mode, `KRISHIV_UNSUPPORTED_FEATURE` for `rollup` and
    /// `cube`, and `KRISHIV_INVALID_PYTHON_RELATION` for complete mode, an unknown timeout, a UDF of another kind than
    /// 208, or a return or state type that is not a struct.
    pub fn apply_in_pandas_with_state(
        &self,
        def: &PythonUdfDef,
        version: u32,
        state: &DataType,
        output_mode: &str,
        timeout: &str,
    ) -> Result<DataFrame, KrishivError> {
        self.check_plain("applyInPandasWithState")?;
        let output_mode = OutputMode::parse(output_mode)?;
        if output_mode == OutputMode::Complete {
            return Err(KrishivInvalidPythonRelation {
                reason: "The output mode of function should be append or update".to_owned(),
            }
            .into());
        }
        let Some(timeout) = GroupStateTimeout::from_name(timeout) else {
            return Err(KrishivInvalidPythonRelation {
                reason: format!("invalid string for GroupStateTimeout: {timeout}"),
            }
            .into());
        };
        if !matches!(state, DataType::Struct(_)) {
            return Err(KrishivInvalidPythonRelation {
                reason: format!("the state type must be a struct, got {}", state.sql()),
            }
            .into());
        }
        let (udf, output) =
            relation_udf(def, version, &[PythonEvalType::GroupedMapPandasWithState])?;
        let kind = StatefulKind::GroupState {
            state: state.clone(),
            timeout,
        };
        let map = self.stateful(udf, output, output_mode, kind);
        Ok(self.df.derive(PlanNode::StatefulMap(Box::new(map))))
    }

    /// Refuses `what` over the grouping sets of `rollup` and `cube`.
    fn check_plain(&self, what: &str) -> Result<(), KrishivError> {
        if matches!(self.sets, Sets::GroupBy) {
            return Ok(());
        }
        Err(KrishivUnsupportedFeature {
            feature: format!("{what} over rollup or cube"),
        }
        .into())
    }

    /// The stateful map over these groups, with no initial state.
    fn stateful(
        &self,
        udf: PythonUdfRef,
        output: Vec<BoundColumn>,
        output_mode: OutputMode,
        kind: StatefulKind,
    ) -> StatefulMap {
        StatefulMap {
            input: Arc::clone(&self.df.plan),
            keys: self.keys.iter().cloned().map(Arc::new).collect(),
            initial_state: None,
            udf,
            output,
            output_mode,
            kind,
        }
    }
}
