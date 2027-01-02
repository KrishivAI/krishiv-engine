// SPDX-License-Identifier: Apache-2.0
//! The compiled conditions of a stream-stream join: the streaming runtime builds the operator, but expressions are
//! compiled here.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};

use super::{WorkerContext, compile};
use crate::error::internal;
use crate::physical::{
    ExprEnv, Residual, StreamDeltaJoinPlan, StreamMatchJoinPlan, StreamSymmetricJoinPlan,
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

/// The conditions of a [`StreamSymmetricJoinPlan`], compiled again for every epoch: `current_timestamp()` in them is the
/// epoch's time, which a replay of the epoch reads back from the checkpoint.
#[derive(Debug, Clone)]
pub struct StreamJoinConditions {
    inputs: [SchemaRef; 2],
    left: Option<Residual>,
    right: Option<Residual>,
    residual: Option<Residual>,
    env: EvalEnv,
}

impl StreamJoinConditions {
    /// The conditions of `plan`, whose inputs have the schemas `left` and `right`. `env` is the environment of the
    /// physical plan `plan` is a node of, and `worker` supplies the session's UDFs.
    ///
    /// # Errors
    /// When an expression does not compile over its columns.
    pub fn new(
        plan: &StreamSymmetricJoinPlan,
        left: &SchemaRef,
        right: &SchemaRef,
        env: &ExprEnv,
        worker: &WorkerContext,
    ) -> Result<Self> {
        let mut env = EvalEnv::from_plan(env);
        env.udfs.clone_from(&worker.udfs);
        let conditions = Self {
            inputs: [Arc::clone(left), Arc::clone(right)],
            left: plan.left.predicate.clone(),
            right: plan.right.predicate.clone(),
            residual: plan.residual.clone(),
            env,
        };
        conditions.at(0)?;
        Ok(conditions)
    }

    /// The conditions for the epoch whose time is `micros`, microseconds since 1970.
    ///
    /// # Errors
    /// When an expression does not compile, which [`Self::new`] has checked, or no thread can be started for it.
    pub fn at(&self, micros: i64) -> Result<StreamJoinPredicates> {
        if self.left.is_none() && self.right.is_none() && self.residual.is_none() {
            return Ok(StreamJoinPredicates::default());
        }
        let run = || -> Result<StreamJoinPredicates> {
            let mut env = self.env.clone();
            env.set_query_start_micros(micros);
            let [left, right] = &self.inputs;
            let none = Arc::new(Schema::empty());
            Ok(StreamJoinPredicates {
                left: compile::residual(left, &none, self.left.as_ref(), &env)?,
                right: compile::residual(right, &none, self.right.as_ref(), &env)?,
                residual: compile::residual(left, right, self.residual.as_ref(), &env)?,
            })
        };
        // Compiling recurses once per expression level, as planning does.
        krishiv_common::stack::on_big_stack(run)
            .ok_or_else(|| internal("cannot start an instantiation thread".to_owned()))?
    }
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
        AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal,
        ResolvedExpr, ResolvedFunction,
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
        let less = FunctionId::Builtin(Builtin::Lt);
        Residual {
            layout: layout.iter().map(|id| AttrId(*id)).collect(),
            conjuncts: vec![call(less, vec![column(a), column(b)], DataType::Boolean)],
        }
    }

    fn call(id: FunctionId, args: Vec<Arc<Expr>>, data_type: DataType) -> Arc<Expr> {
        let call = ResolvedFunction {
            id,
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable: true,
            deterministic: true,
        };
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(call))))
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
        conditions(plan)?.at(0)
    }

    fn conditions(plan: &StreamSymmetricJoinPlan) -> Result<StreamJoinConditions> {
        let two = || {
            Arc::new(Schema::new(vec![
                Field::new("a", ArrowType::Int64, true),
                Field::new("b", ArrowType::Int64, true),
            ]))
        };
        let worker = WorkerContext::new(Arc::new(crate::planner::MemoryTables::new()));
        StreamJoinConditions::new(plan, &two(), &two(), &env(), &worker)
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
    fn the_current_time_in_a_condition_is_the_epochs() {
        let now = FunctionId::Registry {
            name: "current_timestamp".to_owned(),
            id: 0,
        };
        let now = call(now, Vec::new(), DataType::Timestamp);
        let time = Arc::new(Expr::new(ExprNode::Literal(Literal::Timestamp(100))));
        let less = FunctionId::Builtin(Builtin::Lt);
        let passed = |layout: &[u64]| Residual {
            layout: layout.iter().map(|id| AttrId(*id)).collect(),
            conjuncts: vec![call(
                less.clone(),
                vec![Arc::clone(&time), Arc::clone(&now)],
                DataType::Boolean,
            )],
        };
        let mut join = plan(Some(passed(&[1, 2])), Some(passed(&[3, 4])));
        join.residual = Some(passed(&[1, 2, 3, 4]));
        let conditions = conditions(&join).unwrap();
        for (micros, expected) in [(99, false), (101, true), (99, false)] {
            let at = conditions.at(micros).unwrap();
            let expected = BooleanArray::from(vec![expected]);
            let row = [Some(1); 4];
            assert_eq!(holds(at.left.as_ref(), &row[..2]), expected);
            assert_eq!(holds(at.right.as_ref(), &row[..2]), expected);
            assert_eq!(holds(at.residual.as_ref(), &row), expected);
        }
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
