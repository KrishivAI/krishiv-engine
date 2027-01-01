// SPDX-License-Identifier: Apache-2.0
//! The compiled conditions of a stream-stream join: the streaming runtime builds the operator, but expressions are
//! compiled here.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};

use super::{WorkerContext, compile};
use crate::physical::{
    ExprEnv, Residual, StreamAsOfJoinPlan, StreamDeltaJoinPlan, StreamMatchJoinPlan,
    StreamSymmetricJoinPlan,
};
use crate::planner::eval::EvalEnv;
use crate::{Predicate, Result};

/// The conditions of a [`StreamSymmetricJoinPlan`] besides its keys and time bounds.
#[derive(Debug, Clone, Default)]
pub struct StreamJoinPredicates {
    /// The conjuncts over the left input alone, evaluated on its batches.
    pub left: Option<Arc<dyn Predicate>>,
    /// The conjuncts over the right input alone, evaluated on its batches.
    pub right: Option<Arc<dyn Predicate>>,
    /// The conjuncts over both, evaluated on pairs: the left columns, then the right columns.
    pub residual: Option<Arc<dyn Predicate>>,
}

/// Compiles the conditions of `plan`, whose inputs have the schemas `left` and `right`. `env` is the environment of the
/// physical plan `plan` is a node of, and `worker` supplies the session's UDFs.
///
/// # Errors
/// When an expression does not compile over its columns.
pub fn stream_join_predicates(
    plan: &StreamSymmetricJoinPlan,
    left: &SchemaRef,
    right: &SchemaRef,
    env: &ExprEnv,
    worker: &WorkerContext,
) -> Result<StreamJoinPredicates> {
    let mut env = EvalEnv::from_plan(env);
    env.udfs.clone_from(&worker.udfs);
    let none = Arc::new(Schema::empty());
    Ok(StreamJoinPredicates {
        left: compile::residual(left, &none, plan.left.predicate.as_ref(), &env)?,
        right: compile::residual(right, &none, plan.right.predicate.as_ref(), &env)?,
        residual: compile::residual(left, right, plan.residual.as_ref(), &env)?,
    })
}

/// Compiles the residual of `plan` over its joined output `joined`: every input's projection, in input order.
///
/// # Errors
/// When an expression does not compile over its columns.
pub fn delta_join_residual(
    plan: &StreamDeltaJoinPlan,
    joined: &SchemaRef,
    env: &ExprEnv,
    worker: &WorkerContext,
) -> Result<Option<Arc<dyn Predicate>>> {
    joined_residual(plan.residual.as_ref(), joined, env, worker)
}

/// Compiles the residual of `plan` over `joined`: the left projection, then the right one, whatever the join emits.
///
/// # Errors
/// When an expression does not compile over its columns.
pub fn match_join_residual(
    plan: &StreamMatchJoinPlan,
    joined: &SchemaRef,
    env: &ExprEnv,
    worker: &WorkerContext,
) -> Result<Option<Arc<dyn Predicate>>> {
    joined_residual(plan.residual.as_ref(), joined, env, worker)
}

/// Compiles the residual of `plan` over `joined`: the left projection, then the right one.
///
/// # Errors
/// When an expression does not compile over its columns.
pub fn as_of_join_residual(
    plan: &StreamAsOfJoinPlan,
    joined: &SchemaRef,
    env: &ExprEnv,
    worker: &WorkerContext,
) -> Result<Option<Arc<dyn Predicate>>> {
    joined_residual(plan.residual.as_ref(), joined, env, worker)
}

fn joined_residual(
    residual: Option<&Residual>,
    joined: &SchemaRef,
    env: &ExprEnv,
    worker: &WorkerContext,
) -> Result<Option<Arc<dyn Predicate>>> {
    let mut env = EvalEnv::from_plan(env);
    env.udfs.clone_from(&worker.udfs);
    compile::residual(joined, &Arc::new(Schema::empty()), residual, &env)
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch};
    use arrow_schema::{DataType as ArrowType, Field};
    use krishiv_plan::{
        AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, ResolvedExpr,
        ResolvedFunction,
    };
    use krishiv_types::DataType;

    use super::*;
    use crate::physical::{
        OperatorId, PhysNode, RangeNode, Residual, StreamJoinBound, StreamJoinRange,
        StreamJoinSide, StreamJoinType,
    };

    fn column(id: u64) -> Arc<Expr> {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
            BoundColumn {
                id: AttrId(id),
                name: format!("c{id}"),
                data_type: DataType::Long,
                nullable: true,
            },
        ))))
    }

    /// `c<a> < c<b>` over the columns `layout`.
    fn less(a: u64, b: u64, layout: &[u64]) -> Residual {
        let call = ResolvedFunction {
            id: FunctionId::Builtin(Builtin::Lt),
            kind: FunctionKind::Scalar,
            args: vec![column(a), column(b)],
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: DataType::Boolean,
            nullable: true,
            deterministic: true,
        };
        Residual {
            layout: layout.iter().map(|id| AttrId(*id)).collect(),
            conjuncts: vec![Arc::new(Expr::new(ExprNode::Resolved(
                ResolvedExpr::Function(call),
            )))],
        }
    }

    fn side(predicate: Option<Residual>) -> StreamJoinSide {
        StreamJoinSide {
            input: Box::new(PhysNode::Range(RangeNode {
                start: 0,
                end: 1,
                step: 1,
                num_slices: None,
                output: AttrId(0),
            })),
            time: None,
            predicate,
        }
    }

    fn plan(left: Option<Residual>, right: Option<Residual>) -> StreamSymmetricJoinPlan {
        let unbounded = StreamJoinRange {
            lower: None,
            upper: None,
        };
        StreamSymmetricJoinPlan {
            operator_id: OperatorId(0),
            join_type: StreamJoinType::Inner,
            left: side(left),
            right: side(right),
            keys: Vec::new(),
            bound: StreamJoinBound::Time {
                left: unbounded,
                right: unbounded,
            },
            residual: None,
        }
    }

    fn env() -> ExprEnv {
        ExprEnv {
            ansi: true,
            legacy_statistical_aggregate: false,
            zone: Some(0),
            zone_name: None,
            query_start_micros: 0,
            user: Arc::from("u"),
            map_key_dedup_last_win: false,
            legacy_java_charsets: false,
            legacy_coding_error_action: false,
            legacy_time_parser: false,
            exception_time_parser: false,
            no_second_offsets: false,
            binary_output_style: None,
            spark_version: None,
        }
    }

    fn compile(plan: &StreamSymmetricJoinPlan) -> Result<StreamJoinPredicates> {
        let two = || {
            Arc::new(Schema::new(vec![
                Field::new("a", ArrowType::Int64, true),
                Field::new("b", ArrowType::Int64, true),
            ]))
        };
        let worker = WorkerContext::new(Arc::new(crate::planner::MemoryTables::new()));
        stream_join_predicates(plan, &two(), &two(), &env(), &worker)
    }

    /// One predicate over columns with these values, one row each.
    fn holds(predicate: Option<&Arc<dyn Predicate>>, row: &[Option<i64>]) -> BooleanArray {
        let columns = row.iter().enumerate().map(|(i, v)| {
            let values: ArrayRef = Arc::new(Int64Array::from(vec![*v]));
            (format!("c{i}"), values, true)
        });
        let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
        predicate.unwrap().evaluate(&batch).unwrap()
    }

    #[test]
    fn each_condition_reads_the_columns_of_its_side_or_of_the_pair() {
        let mut join = plan(Some(less(1, 2, &[1, 2])), Some(less(4, 3, &[3, 4])));
        join.residual = Some(less(2, 3, &[1, 2, 3, 4]));
        let compiled = compile(&join).unwrap();
        let yes = BooleanArray::from(vec![true]);
        let no = BooleanArray::from(vec![false]);

        assert_eq!(holds(compiled.left.as_ref(), &[Some(1), Some(2)]), yes);
        assert_eq!(holds(compiled.left.as_ref(), &[Some(2), Some(1)]), no);
        assert_eq!(holds(compiled.right.as_ref(), &[Some(2), Some(1)]), yes);
        assert_eq!(holds(compiled.right.as_ref(), &[Some(1), Some(2)]), no);
        let pair = [Some(9), Some(1), Some(2), Some(0)];
        assert_eq!(holds(compiled.residual.as_ref(), &pair), yes);
        let pair = [Some(0), Some(2), Some(1), Some(9)];
        assert_eq!(holds(compiled.residual.as_ref(), &pair), no);
    }

    #[test]
    fn a_join_without_conditions_has_no_predicates() {
        let compiled = compile(&plan(None, None)).unwrap();
        assert!(compiled.left.is_none() && compiled.right.is_none());
        assert!(compiled.residual.is_none());
    }

    #[test]
    fn a_one_sided_condition_over_the_other_side_is_refused() {
        assert!(compile(&plan(Some(less(1, 3, &[1, 2])), None)).is_err());
    }
}
