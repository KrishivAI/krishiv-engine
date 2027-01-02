// SPDX-License-Identifier: Apache-2.0
//! The Python UDF relations over Connect (P3-T014, PR-26d part 2; design `P3-T014-connect-udfs-sandbox.md`
//! §2, §3.2 and `P3-T085-embedded-python-udf-kinds.md` §3.1), after Spark's `SparkConnectPlanner` at
//! v4.3.0 (`transformMapPartitions`, `transformGroupMap`, `transformCoGroupMap`):
//!
//! - `MapPartitions` (28): `mapInPandas` (eval type 205) and `mapInArrow` (207) into
//!   [`PlanNode::MapPartitions`]. `is_barrier = true` and `profile_id` (stage-level scheduling) are
//!   refused with `KRISHIV_UNSUPPORTED_FEATURE`.
//! - `GroupMap` (31): `applyInPandas` (201, iterator form 216) and `applyInArrow` (209, 215) into
//!   [`PlanNode::GroupMap`] over the grouping expressions, and `transformWithStateInPandas` (211, with an initial
//!   state 212) and `transformWithState` (213, 214) into [`PlanNode::StatefulMap`]; the eval type decides, as in
//!   Spark. A field of another form is refused with `KRISHIV_UNSUPPORTED_FEATURE`: the fields of the Scala API
//!   (`sorting_expressions`, `is_map_groups_with_state`, `timeout_conf`, `state_schema`) in both, the stateful ones
//!   in a grouped map, and an `event_time_column_name` in `transformWithState`. Spark ignores the Scala-only ones
//!   for a Python UDF; a stock PySpark client never sets them.
//! - `ApplyInPandasWithState` (34): `applyInPandasWithState` (208) into [`PlanNode::StatefulMap`]. Its two schemas
//!   are texts, DDL or JSON.
//! - `CoGroupMap` (32): `cogroup().applyInPandas` (206) and `applyInArrow` (210) into
//!   [`PlanNode::CoGroupMap`]; `input_sorting_expressions` / `other_sorting_expressions` (Scala) are refused,
//!   and so are sides with different key counts.
//!
//! Any other eval type is Spark's `CONNECT_INVALID_PLAN.FUNCTION_EVAL_TYPE_NOT_SUPPORTED`
//! (`InvalidInputErrors.functionEvalTypeNotSupported`); a Scala or Java function is
//! `INVALID_ONE_OF_FIELD_NOT_SUPPORTED` (Krishiv runs no JVM code), an unset one `INVALID_ONE_OF_FIELD_NOT_SET`.
//! The UDF's `output_type` must be a struct: its fields are the node's columns (Spark's `toAttributes`).
//!
//! The function itself is never run or stored here: it is read into a [`PythonUdf`], and the translator asks
//! the [`UdfHost`](super::UdfHost) the caller passes (the one inline calls use) for the [`PythonUdfRef`] the
//! plan names it by (the server registers the payload with the session's
//! workers under that name and version); without a host the relation is refused. The UDF's `arguments`
//! (the DataFrame's columns, as PySpark sends them) are translated and dropped: the node passes every column
//! of its input (`group_ops.py` L305), and Spark's cogroup ignores them too.
//!
//! The analyzer resolves these nodes (inputs, keys, output ids) and refuses a nondeterministic grouped or
//! cogrouped map there, as Spark's `CheckAnalysis` does.

use std::sync::Arc;

use krishiv_common::error::ConnectInvalidPlanFunctionEvalTypeNotSupported;
use krishiv_plan::analyzer::OutputMode;
use krishiv_plan::{
    AttrId, BoundColumn, GroupStateTimeout, InitialState, LogicalPlan, PlanNode, PythonEvalType,
    PythonUdfRef, StatefulKind, StatefulMap, TimeMode,
};
use krishiv_types::DataType;

use super::errors::{assertion, not_set, unsupported, unsupported_field, unsupported_variant};
use super::schema::parse_table_schema;
use super::types::data_type;
use super::udtf::transform_data_type;
use super::{PythonUdf, Result, Translator};
use crate::proto::v4_3 as pb;
use crate::proto::v4_3::common_inline_user_defined_function::Function;

/// The `transformWithState` eval types (`SQL_TRANSFORM_WITH_STATE_*`) of a `GroupMap`: without an initial state, and
/// with one.
const TRANSFORM_WITH_STATE: [[i32; 2]; 2] = [[211, 213], [212, 214]];

/// What a relation's UDF translates to: the plan's reference and the declared columns.
struct Translated {
    udf: PythonUdfRef,
    output: Vec<BoundColumn>,
}

impl Translator<'_> {
    /// `MapPartitions`.
    pub(super) fn map_partitions(&mut self, m: &pb::MapPartitions) -> Result<PlanNode> {
        let input = self.udf_input("MapPartitions", m.input.as_deref())?;
        if m.is_barrier == Some(true) {
            return Err(unsupported_field(
                "MapPartitions",
                "is_barrier",
                "barrier execution mode of mapInPandas and mapInArrow",
            ));
        }
        if m.profile_id.is_some() {
            return Err(unsupported_field(
                "MapPartitions",
                "profile_id",
                "stage-level scheduling resource profiles",
            ));
        }
        let fun = required_udf("MapPartitions", m.func.as_ref())?;
        let t = self.relation_udf(fun, true, None, |code| {
            matches!(code, 205 | 207)
                .then(|| PythonEvalType::from_code(code))
                .flatten()
        })?;
        Ok(PlanNode::MapPartitions {
            input,
            udf: t.udf,
            output: t.output,
            barrier: false,
        })
    }

    /// `GroupMap` with a Python function.
    pub(super) fn group_map(&mut self, g: &pb::GroupMap) -> Result<PlanNode> {
        if let Some(Function::PythonUdf(udf)) = g.func.as_ref().and_then(|f| f.function.as_ref())
            && TRANSFORM_WITH_STATE.as_flattened().contains(&udf.eval_type)
        {
            return self.transform_with_state(g);
        }
        for (set, field, what) in [
            (
                !g.sorting_expressions.is_empty(),
                "sorting_expressions",
                "sorted grouped maps (the Scala API)",
            ),
            (
                g.initial_input.is_some(),
                "initial_input",
                "initial state of a stateful grouped map",
            ),
            (
                !g.initial_grouping_expressions.is_empty(),
                "initial_grouping_expressions",
                "initial state of a stateful grouped map",
            ),
            (
                g.is_map_groups_with_state.is_some(),
                "is_map_groups_with_state",
                "stateful grouped maps",
            ),
            (
                g.output_mode.is_some(),
                "output_mode",
                "stateful grouped maps",
            ),
            (
                g.timeout_conf.is_some(),
                "timeout_conf",
                "stateful grouped maps",
            ),
            (
                g.state_schema.is_some(),
                "state_schema",
                "stateful grouped maps",
            ),
            (
                g.transform_with_state_info.is_some(),
                "transform_with_state_info",
                "transformWithState",
            ),
        ] {
            if set {
                return Err(unsupported_field("GroupMap", field, what));
            }
        }
        let fun = required_udf("GroupMap", g.func.as_ref())?;
        let input = self.udf_input("GroupMap", g.input.as_deref())?;
        let keys = self.udf_keys(&g.grouping_expressions)?;
        let t = self.relation_udf(fun, true, None, |code| {
            matches!(code, 201 | 209 | 215 | 216)
                .then(|| PythonEvalType::from_code(code))
                .flatten()
        })?;
        Ok(PlanNode::GroupMap {
            input,
            keys,
            udf: t.udf,
            output: t.output,
        })
    }

    /// `GroupMap` with the function of a stateful processor.
    fn transform_with_state(&mut self, g: &pb::GroupMap) -> Result<PlanNode> {
        for (set, field) in [
            (!g.sorting_expressions.is_empty(), "sorting_expressions"),
            (
                g.is_map_groups_with_state.is_some(),
                "is_map_groups_with_state",
            ),
            (g.timeout_conf.is_some(), "timeout_conf"),
            (g.state_schema.is_some(), "state_schema"),
        ] {
            if set {
                return Err(unsupported_field(
                    "GroupMap",
                    field,
                    "fields of the Scala API in transformWithState",
                ));
            }
        }
        let fun = required_udf("GroupMap", g.func.as_ref())?;
        let info = g
            .transform_with_state_info
            .as_ref()
            .ok_or_else(|| assertion("transformWithState needs transform_with_state_info"))?;
        // PySpark sends the default, an empty name.
        if !info.event_time_column_name().is_empty() {
            return Err(unsupported_field(
                "TransformWithStateInfo",
                "event_time_column_name",
                "event-time columns of a transformWithState result",
            ));
        }
        let output_mode = OutputMode::parse(g.output_mode())?;
        let time_mode = TimeMode::parse(&info.time_mode)?;
        let declared = match &info.output_schema {
            Some(t) => Some(transform_data_type(t, &self.conf.parser)?),
            None => None,
        };
        let input = self.udf_input("GroupMap", g.input.as_deref())?;
        let keys = self.udf_keys(&g.grouping_expressions)?;
        let initial_state = match g.initial_input.as_deref() {
            Some(rel) => Some(InitialState {
                input: self.relation(rel)?,
                keys: self.udf_keys(&g.initial_grouping_expressions)?,
            }),
            None => None,
        };
        let initial_keys = initial_state.as_ref().map_or(0, |s| s.keys.len());
        if initial_state.is_some() && initial_keys != keys.len() {
            return Err(unsupported(
                "an initial state whose number of grouping keys is not that of the rows \
                 (spark.connect.GroupMap.initial_grouping_expressions)",
            ));
        }
        let [alone, with_initial] = TRANSFORM_WITH_STATE;
        let accepted = if initial_state.is_some() {
            with_initial
        } else {
            alone
        };
        let t = self.relation_udf(fun, true, declared, |code| {
            accepted
                .contains(&code)
                .then(|| PythonEvalType::from_code(code))
                .flatten()
        })?;
        Ok(PlanNode::StatefulMap(Box::new(StatefulMap {
            input,
            keys,
            initial_state,
            udf: t.udf,
            output: t.output,
            output_mode,
            kind: StatefulKind::TransformWithState(time_mode),
        })))
    }

    /// `ApplyInPandasWithState`.
    pub(super) fn apply_in_pandas_with_state(
        &mut self,
        a: &pb::ApplyInPandasWithState,
    ) -> Result<PlanNode> {
        const MESSAGE: &str = "ApplyInPandasWithState";
        let fun = required_udf(MESSAGE, a.func.as_ref())?;
        let output = parse_table_schema(&a.output_schema, &self.conf.parser)?;
        let state = parse_table_schema(&a.state_schema, &self.conf.parser)?;
        let output_mode = OutputMode::parse(&a.output_mode)?;
        // Spark's `IllegalArgumentException`, without a class.
        if output_mode == OutputMode::Complete {
            return Err(assertion(
                "The output mode of function should be append or update",
            ));
        }
        // Spark's `GroupStateTimeout` fails with an `IllegalStateException` of this text; PySpark checks first.
        let timeout = GroupStateTimeout::from_name(&a.timeout_conf).ok_or_else(|| {
            assertion(format!(
                "Invalid string for GroupStateTimeout: {}",
                a.timeout_conf
            ))
        })?;
        let input = self.udf_input(MESSAGE, a.input.as_deref())?;
        let keys = self.udf_keys(&a.grouping_expressions)?;
        let t = self.relation_udf(fun, true, Some(DataType::Struct(output)), |code| {
            (code == 208)
                .then(|| PythonEvalType::from_code(code))
                .flatten()
        })?;
        Ok(PlanNode::StatefulMap(Box::new(StatefulMap {
            input,
            keys,
            initial_state: None,
            udf: t.udf,
            output: t.output,
            output_mode,
            kind: StatefulKind::GroupState {
                state: DataType::Struct(state),
                timeout,
            },
        })))
    }

    /// `CoGroupMap` with a Python function.
    pub(super) fn cogroup_map(&mut self, g: &pb::CoGroupMap) -> Result<PlanNode> {
        for (set, field) in [
            (
                !g.input_sorting_expressions.is_empty(),
                "input_sorting_expressions",
            ),
            (
                !g.other_sorting_expressions.is_empty(),
                "other_sorting_expressions",
            ),
        ] {
            if set {
                return Err(unsupported_field(
                    "CoGroupMap",
                    field,
                    "sorted cogrouped maps (the Scala API)",
                ));
            }
        }
        let fun = required_udf("CoGroupMap", g.func.as_ref())?;
        let left_keys = self.udf_keys(&g.input_grouping_expressions)?;
        let right_keys = self.udf_keys(&g.other_grouping_expressions)?;
        if left_keys.len() != right_keys.len() {
            return Err(unsupported(
                "cogrouped maps whose sides have different key counts \
                 (spark.connect.CoGroupMap.other_grouping_expressions)",
            ));
        }
        let left = self.udf_input("CoGroupMap", g.input.as_deref())?;
        let right = self.udf_input("CoGroupMap", g.other.as_deref())?;
        // Spark builds the cogroup's UDF over both sides' columns, not its `arguments`.
        let t = self.relation_udf(fun, false, None, |code| {
            matches!(code, 206 | 210)
                .then(|| PythonEvalType::from_code(code))
                .flatten()
        })?;
        Ok(PlanNode::CoGroupMap {
            left,
            right,
            left_keys,
            right_keys,
            udf: t.udf,
            output: t.output,
        })
    }

    fn udf_input(
        &mut self,
        message: &str,
        input: Option<&pb::Relation>,
    ) -> Result<Arc<LogicalPlan>> {
        match input {
            Some(rel) => self.relation(rel),
            None => Err(assertion(format!("{message} needs an input relation"))),
        }
    }

    fn udf_keys(&mut self, list: &[pb::Expression]) -> Result<Vec<Arc<krishiv_plan::Expr>>> {
        list.iter().map(|e| self.expression(e)).collect()
    }

    /// The Python UDF `fun` holds, with an eval type `accept` maps to the plan's, sent to the host; its
    /// `arguments` are translated (and dropped) when `read_args`; `declared` is the result type of a message that
    /// carries one beside the function's.
    fn relation_udf(
        &mut self,
        fun: &pb::CommonInlineUserDefinedFunction,
        read_args: bool,
        declared: Option<DataType>,
        accept: impl Fn(i32) -> Option<PythonEvalType>,
    ) -> Result<Translated> {
        let udf = relation_udf(fun, declared, accept)?;
        if read_args {
            for a in &fun.arguments {
                self.expression(a)?;
            }
        }
        let DataType::Struct(st) = &udf.return_type else {
            return Err(assertion(format!(
                "The returnType of the udf must be a struct, got {}",
                udf.return_type.sql()
            )));
        };
        let output = st
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| BoundColumn {
                // Ids of the translator's choosing: the analyzer keeps them once per plan.
                id: AttrId(i as u64),
                name: f.name().to_owned(),
                data_type: f.data_type().clone(),
                nullable: f.nullable(),
            })
            .collect();
        let reference = self.relation_python_udf(&udf)?;
        Ok(Translated {
            udf: reference,
            output,
        })
    }
}

/// The function of a relation, which the protocol requires.
fn required_udf<'a>(
    message: &str,
    func: Option<&'a pb::CommonInlineUserDefinedFunction>,
) -> Result<&'a pb::CommonInlineUserDefinedFunction> {
    func.ok_or_else(|| assertion(format!("{message} needs a function")))
}

/// The Python UDF of a relation, read from `fun`.
///
/// # Errors
/// `INVALID_ONE_OF_FIELD_NOT_SUPPORTED` for a Scala or Java function, `INVALID_ONE_OF_FIELD_NOT_SET` for none,
/// `KRISHIV_UNSUPPORTED_FEATURE` for `additional_includes`,
/// `CONNECT_INVALID_PLAN.FUNCTION_EVAL_TYPE_NOT_SUPPORTED` for an eval type `accept` refuses, and the errors of
/// the return type's translation.
fn relation_udf(
    fun: &pb::CommonInlineUserDefinedFunction,
    declared: Option<DataType>,
    accept: impl Fn(i32) -> Option<PythonEvalType>,
) -> Result<PythonUdf> {
    const PARENT: &str = "spark.connect.CommonInlineUserDefinedFunction";
    let udf = match &fun.function {
        Some(Function::PythonUdf(udf)) => udf,
        Some(other @ (Function::ScalarScalaUdf(_) | Function::JavaUdf(_))) => {
            return Err(unsupported_variant(PARENT, other.variant()));
        }
        None => return Err(not_set(PARENT, "FUNCTION_NOT_SET")),
    };
    if !udf.additional_includes.is_empty() {
        return Err(unsupported_field(
            "PythonUDF",
            "additional_includes",
            "additional Python includes",
        ));
    }
    let code = udf.eval_type;
    let Some(plan_eval_type) = accept(code) else {
        return Err(ConnectInvalidPlanFunctionEvalTypeNotSupported {
            eval_type: code.to_string(),
        }
        .into());
    };
    let return_type = match declared {
        Some(t) => t,
        None => data_type(udf.output_type.as_ref().unwrap_or(&pb::DataType::default()))?,
    };
    Ok(PythonUdf {
        name: fun.function_name.clone(),
        deterministic: fun.deterministic,
        eval_type: code,
        plan_eval_type,
        return_type,
        command: udf.command.clone(),
        python_ver: udf.python_ver.clone(),
    })
}

#[cfg(test)]
mod tests;
