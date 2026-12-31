// SPDX-License-Identifier: Apache-2.0
//! Property tests of the canonical encoding and the structural hash (owner
//! decision 4): equal for equal plans, different after any single-field
//! mutation, unaffected by origins and consistent `plan_id` renumbering.
//!
//! Random plans are built from a byte string ([`Gen`]), so the same bytes
//! build the same plan twice, and with `remap` the same plan with every
//! origin changed and every `plan_id` renumbered.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::secret::{OptionValue, SecretString, SecretValue};
use krishiv_types::{DataType, DecimalType};
use proptest::prelude::*;
use proptest::sample::Index;

use crate::{
    AttrId, BoundColumn, Builtin, CastMode, ColumnRef, Cte, CteRef, DayTimeField, Expr, ExprNode,
    FieldOp, FrameBound, FrameUnits, FunctionCall, FunctionId, FunctionKind, Grouping,
    JoinCondition, JoinKind, JoinStrategy, Literal, LogicalPlan, NullOrdering, Origin, PivotValue,
    Plan, PlanId, PlanNode, ReadSource, ResolvedExpr, ResolvedFunction, Scan, SetOperation,
    SortDirection, SortOrder, SourceId, Span, SqlArgs, Star, StreamScan, SubqueryKind,
    TableVersion, UnpivotColumnSet, WindowExpr, WindowFrame, WindowSpec, WindowSpecRef,
    YearMonthField,
};

// ---- generator ------------------------------------------------------------

/// Builds plans from bytes; past the end every choice is 0.
struct Gen<'a> {
    bytes: &'a [u8],
    pos: usize,
    remap: bool,
}

/// The bijection applied to `plan_id`s under `remap`.
fn renumber(id: PlanId) -> PlanId {
    PlanId(100 - id.0)
}

fn remap(o: Origin) -> Origin {
    let mut out = match o.sql {
        Some((source, s)) => Origin::sql(
            SourceId(source.0 + 7),
            Span::new(s.start + 1000, s.end + 2000),
        ),
        None => Origin::sql(SourceId(9), Span::new(1, 2)),
    };
    out.plan_id = o.plan_id.map(renumber);
    out
}

impl Gen<'_> {
    fn pick(&mut self, n: u8) -> u8 {
        let b = self.bytes.get(self.pos).copied().unwrap_or(0);
        self.pos += 1;
        b % n
    }

    fn flag(&mut self) -> bool {
        self.pick(2) == 1
    }

    fn many<T>(&mut self, min: u8, max: u8, mut f: impl FnMut(&mut Self) -> T) -> Vec<T> {
        let n = min + self.pick(max - min + 1);
        (0..n).map(|_| f(self)).collect()
    }

    fn origin(&mut self) -> Origin {
        let mut o = Origin::UNKNOWN;
        if self.flag() {
            o.plan_id = Some(PlanId(i64::from(self.pick(6))));
        }
        if self.flag() {
            let start = u32::from(self.pick(50));
            o.sql = Some((
                SourceId(u32::from(self.pick(3))),
                Span::new(start, start + u32::from(self.pick(50))),
            ));
        }
        if self.remap { remap(o) } else { o }
    }

    fn plan_ref(&mut self) -> Option<PlanId> {
        let id = self.flag().then(|| PlanId(i64::from(self.pick(8))));
        if self.remap { id.map(renumber) } else { id }
    }

    fn name(&mut self) -> String {
        ["a", "b", "c"][usize::from(self.pick(3))].to_owned()
    }

    fn data_type(&mut self) -> DataType {
        match self.pick(6) {
            0 => DataType::Integer,
            1 => DataType::Long,
            2 => DataType::String,
            3 => DataType::Date,
            4 => DataType::TimestampNtz,
            _ => {
                let p = u32::from(1 + self.pick(38));
                DataType::Decimal(DecimalType::try_new(p, p / 2).unwrap())
            }
        }
    }

    fn literal(&mut self) -> Literal {
        let v = self.pick(255);
        let ym = [YearMonthField::Year, YearMonthField::Month];
        let dt = [
            DayTimeField::Day,
            DayTimeField::Hour,
            DayTimeField::Minute,
            DayTimeField::Second,
        ];
        match self.pick(19) {
            0 => Literal::Null(self.flag().then(|| self.data_type())),
            1 => Literal::Boolean(v.is_multiple_of(2)),
            2 => Literal::Byte(i8::from_le_bytes([v])),
            3 => Literal::Short(i16::from(v) - 100),
            4 => Literal::Integer(i32::from(v) - 100),
            5 => Literal::Long(i64::from(v) << 40),
            6 => Literal::Float([f32::NAN, 0.0, -0.0, 1.5][usize::from(v % 4)]),
            7 => Literal::Double([f64::NAN, 0.0, -0.0, 1.5][usize::from(v % 4)]),
            8 => Literal::Decimal {
                unscaled: i128::from(v) - 100,
                data_type: DecimalType::try_new(10, u32::from(v % 3)).unwrap(),
            },
            9 => Literal::String("ab".chars().cycle().take(usize::from(v % 4)).collect()),
            10 => Literal::Binary(vec![v; usize::from(v % 3)]),
            11 => Literal::Date(i32::from(v)),
            12 => Literal::Timestamp(i64::from(v)),
            13 => Literal::TimestampNtz(i64::from(v)),
            14 => {
                let start = ym[usize::from(self.pick(2))];
                Literal::YearMonthInterval {
                    months: i32::from(v),
                    start,
                    end: start.max(ym[usize::from(self.pick(2))]),
                }
            }
            16 => {
                let contains_null = self.flag();
                Literal::array(
                    krishiv_types::ArrayType::new(DataType::Integer, contains_null),
                    vec![Literal::Integer(i32::from(v)); usize::from(v % 3)],
                )
                .unwrap()
            }
            17 => {
                let value_null = self.flag();
                Literal::key_value_map(
                    krishiv_types::MapType::new(DataType::String, DataType::Integer, value_null),
                    vec![(
                        Literal::String("k".to_owned()),
                        Literal::Integer(i32::from(v)),
                    )],
                )
                .unwrap()
            }
            18 => {
                let nullable = self.flag();
                let name = self.name();
                Literal::struct_value(
                    krishiv_types::StructType::new([krishiv_types::StructField::new(
                        name,
                        DataType::Integer,
                        nullable,
                    )]),
                    vec![Literal::Integer(i32::from(v))],
                )
                .unwrap()
            }
            _ => {
                let start = dt[usize::from(self.pick(4))];
                Literal::DayTimeInterval {
                    micros: i64::from(v),
                    start,
                    end: start.max(dt[usize::from(self.pick(4))]),
                }
            }
        }
    }

    fn metric_column(&mut self) -> crate::MetricColumn {
        crate::MetricColumn {
            name: self.name(),
            expr: Arc::new(self.expr(1)),
            data_type: self.data_type(),
            nullable: self.flag(),
        }
    }

    fn bound(&mut self) -> BoundColumn {
        BoundColumn {
            id: AttrId(u64::from(self.pick(4))),
            name: self.name(),
            data_type: self.data_type(),
            nullable: self.flag(),
        }
    }

    fn args(&mut self, depth: u8) -> (Vec<Arc<Expr>>, bool, Option<Arc<Expr>>) {
        (
            self.many(0, 2, |g| Arc::new(g.expr(depth))),
            self.flag(),
            self.flag().then(|| Arc::new(self.expr(depth))),
        )
    }

    fn expr(&mut self, depth: u8) -> Expr {
        let origin = self.origin();
        let kinds = if depth == 0 { 5 } else { 22 };
        let d = depth.saturating_sub(1);
        let node = match self.pick(kinds) {
            0 => ExprNode::Column(ColumnRef {
                name: self.many(1, 2, Gen::name),
                plan_id: self.plan_ref(),
                by_identifier: self.flag(),
            }),
            1 => ExprNode::Literal(self.literal()),
            2 => ExprNode::Star(Star {
                regex: None,
                replace: Vec::new(),
                position: None,
                qualifier: self.many(0, 1, Gen::name),
                except: Vec::new(),
                plan_id: self.plan_ref(),
            }),
            3 => ExprNode::Resolved(ResolvedExpr::Column(self.bound())),
            4 => ExprNode::Resolved(ResolvedExpr::OuterColumn(self.bound())),
            5 => {
                let name = ["+", "sum", "and", "in"][usize::from(self.pick(4))].to_owned();
                let (args, distinct, filter) = self.args(d);
                ExprNode::Function(FunctionCall {
                    sql_operator: None,
                    within_group: Vec::new(),
                    name,
                    qualifier: Vec::new(),
                    args,
                    arg_names: Vec::new(),
                    distinct,
                    filter,
                })
            }
            6 => ExprNode::Cast {
                expr: Arc::new(self.expr(d)),
                to: self.data_type(),
                mode: [
                    CastMode::Default,
                    CastMode::Legacy,
                    CastMode::Ansi,
                    CastMode::Try,
                ][usize::from(self.pick(4))],
            },
            7 => ExprNode::Alias {
                expr: Arc::new(self.expr(d)),
                name: self.name(),
            },
            8 => {
                let id = if self.flag() {
                    FunctionId::Builtin(
                        Builtin::ALL[usize::from(
                            self.pick(u8::try_from(Builtin::ALL.len()).unwrap_or(u8::MAX)),
                        )],
                    )
                } else {
                    FunctionId::Registry {
                        name: self.name(),
                        id: u32::from(self.pick(9)),
                    }
                };
                let kind = [
                    FunctionKind::Scalar,
                    FunctionKind::Aggregate,
                    FunctionKind::Window,
                    FunctionKind::Generator,
                ][usize::from(self.pick(4))];
                let (args, distinct, filter) = self.args(d);
                ExprNode::Resolved(ResolvedExpr::Function(ResolvedFunction {
                    id,
                    kind,
                    args,
                    distinct,
                    filter,
                    within_group: Vec::new(),
                    data_type: self.data_type(),
                    nullable: self.flag(),
                    deterministic: self.flag(),
                }))
            }
            9 => ExprNode::Resolved(ResolvedExpr::Alias {
                expr: Arc::new(self.expr(d)),
                output: self.bound(),
            }),
            10 => ExprNode::Lambda {
                params: vec![self.bound()],
                body: Arc::new(self.expr(d)),
            },
            13 => ExprNode::Field {
                base: Arc::new(self.expr(d)),
                name: self.name(),
            },
            14 => ExprNode::Resolved(ResolvedExpr::Field {
                base: Arc::new(self.expr(d)),
                ordinal: usize::from(self.pick(9)),
                name: self.name(),
                data_type: self.data_type(),
                nullable: self.flag(),
            }),
            15 => ExprNode::UpdateFields {
                base: Arc::new(self.expr(d)),
                ops: self.many(0, 2, |g| {
                    if g.flag() {
                        FieldOp::With {
                            name: g.name(),
                            value: Arc::new(g.expr(d)),
                        }
                    } else {
                        FieldOp::Drop { name: g.name() }
                    }
                }),
            },
            11 => ExprNode::Window(WindowExpr {
                function: Arc::new(self.expr(d)),
                window: if self.flag() {
                    WindowSpecRef::Named(self.name())
                } else {
                    WindowSpecRef::Spec(WindowSpec {
                        partition_by: self.many(0, 2, |g| Arc::new(g.expr(d))),
                        order_by: self.orders(d),
                        frame: self.flag().then(|| WindowFrame {
                            units: if self.flag() {
                                FrameUnits::Rows
                            } else {
                                FrameUnits::Range
                            },
                            lower: self.frame_bound(d),
                            upper: self.frame_bound(d),
                        }),
                    })
                },
            }),
            12 => ExprNode::Resolved(ResolvedExpr::LambdaVar(self.bound())),
            17 => ExprNode::Resolved(ResolvedExpr::StateInput {
                columns: self.exprs(),
                raw_type: self.data_type(),
            }),
            18 => ExprNode::Collate {
                expr: Arc::new(self.expr(d)),
                collation: krishiv_types::Collation::parse(
                    ["UTF8_LCASE", "UNICODE_CI"][usize::from(self.pick(2))],
                )
                .unwrap(),
                name: self.name(),
            },
            20 => ExprNode::Resolved(ResolvedExpr::EvalMode {
                ansi: self.flag(),
                expr: Arc::new(self.expr(d)),
                data_type: self.data_type(),
                nullable: self.flag(),
            }),
            21 => ExprNode::Resolved(ResolvedExpr::FinalizeState {
                function: Box::new(ResolvedFunction {
                    id: FunctionId::Registry {
                        name: self.name(),
                        id: u32::from(self.pick(9)),
                    },
                    kind: FunctionKind::Aggregate,
                    args: Vec::new(),
                    distinct: self.flag(),
                    filter: None,
                    within_group: Vec::new(),
                    data_type: self.data_type(),
                    nullable: self.flag(),
                    deterministic: true,
                }),
                columns: self.exprs(),
                raw_type: self.data_type(),
            }),
            19 => ExprNode::StoredField {
                expr: Arc::new(self.expr(d)),
                comment: self.flag().then(|| self.name()),
            },
            _ => ExprNode::Subquery {
                kind: match self.pick(3) {
                    0 => SubqueryKind::Scalar,
                    1 => SubqueryKind::Exists,
                    _ => SubqueryKind::In(self.many(1, 2, |g| Arc::new(g.expr(d)))),
                },
                plan: Arc::new(self.plan(1)),
            },
        };
        Expr { node, origin }
    }

    fn orders(&mut self, depth: u8) -> Vec<SortOrder> {
        self.many(0, 2, |g| SortOrder {
            expr: Arc::new(g.expr(depth)),
            direction: if g.flag() {
                SortDirection::Ascending
            } else {
                SortDirection::Descending
            },
            nulls: if g.flag() {
                NullOrdering::NullsFirst
            } else {
                NullOrdering::NullsLast
            },
        })
    }

    fn frame_bound(&mut self, depth: u8) -> FrameBound {
        match self.pick(4) {
            0 => FrameBound::UnboundedPreceding,
            1 => FrameBound::CurrentRow,
            2 => FrameBound::UnboundedFollowing,
            _ => FrameBound::Offset(Arc::new(self.expr(depth))),
        }
    }

    fn exprs(&mut self) -> Vec<Arc<Expr>> {
        self.many(0, 2, |g| Arc::new(g.expr(2)))
    }

    fn source(&mut self) -> ReadSource {
        let options = self
            .many(0, 1, |g| (g.name(), g.option()))
            .into_iter()
            .collect();
        if self.flag() {
            ReadSource::Table {
                time_travel: None,
                name: self.many(1, 2, Gen::name),
                options,
            }
        } else {
            ReadSource::Files {
                time_travel: None,
                format: self.name(),
                paths: self.many(1, 2, Gen::option),
                options,
                schema: self.flag().then(|| {
                    krishiv_types::StructType::new([krishiv_types::StructField::new(
                        "c",
                        DataType::Integer,
                        self.flag(),
                    )])
                }),
            }
        }
    }

    fn option(&mut self) -> OptionValue {
        let v = self.name();
        match self.pick(4) {
            0 => OptionValue::Plain(v),
            1 => OptionValue::Secret(SecretValue::Inline(SecretString::new(v))),
            2 => OptionValue::reference(self.name(), v),
            _ => OptionValue::from_user("url", format!("https://u:{v}@h/?sig={}", self.name())),
        }
    }

    fn input(&mut self, depth: u8) -> Arc<LogicalPlan> {
        Arc::new(self.plan(depth))
    }

    fn stateful_map(&mut self, d: u8) -> crate::StatefulMap {
        crate::StatefulMap {
            input: self.input(d),
            keys: self.exprs(),
            initial_state: self.flag().then(|| crate::InitialState {
                input: self.input(d),
                keys: self.exprs(),
            }),
            udf: crate::PythonUdfRef {
                name: self.name(),
                version: u32::from(self.pick(5)),
                eval_type: crate::PythonEvalType::TransformWithStateRow,
                thread_safe: self.flag(),
                deterministic: self.flag(),
            },
            output: self.many(1, 2, Gen::bound),
            output_mode: if self.flag() {
                crate::analyzer::OutputMode::Append
            } else {
                crate::analyzer::OutputMode::Update
            },
            kind: if self.flag() {
                crate::StatefulKind::TransformWithState(crate::TimeMode::EventTime)
            } else {
                crate::StatefulKind::GroupState {
                    state: DataType::Struct(krishiv_types::StructType::new([
                        krishiv_types::StructField::new(self.name(), DataType::Long, self.flag()),
                    ])),
                    timeout: crate::GroupStateTimeout::ProcessingTime,
                }
            },
        }
    }

    fn plan(&mut self, depth: u8) -> LogicalPlan {
        let origin = self.origin();
        let kinds = if depth == 0 { 4 } else { 41 };
        let d = depth.saturating_sub(1);
        let node = match self.pick(kinds) {
            0 => PlanNode::Read(self.source()),
            28 => PlanNode::Generate {
                input: self.input(d),
                kind: [
                    crate::GeneratorKind::Explode,
                    crate::GeneratorKind::PosExplode,
                    crate::GeneratorKind::Inline,
                ][usize::from(self.pick(3))],
                outer: self.flag(),
                arg: Arc::new(self.expr(1)),
                output: self.many(0, 2, Gen::bound),
                names: self.many(0, 2, Gen::name),
                qualifier: self.flag().then(|| self.name()),
            },
            27 => PlanNode::PartialAggregate {
                input: self.input(d),
                keys: self.exprs(),
                aggregates: self.exprs(),
                states: self.many(0, 2, Gen::bound),
                merged: self.flag(),
            },
            1 => PlanNode::Sql {
                query: self.name(),
                args: match self.pick(3) {
                    0 => SqlArgs::None,
                    1 => SqlArgs::Positional(self.many(1, 2, |g| Arc::new(g.expr(0)))),
                    _ => SqlArgs::Named(
                        self.many(1, 2, |g| (g.name(), Arc::new(g.expr(0))))
                            .into_iter()
                            .collect(),
                    ),
                },
            },
            2 if self.flag() => PlanNode::StreamScan(StreamScan {
                source: self.source(),
                output: self.many(0, 2, Gen::bound),
            }),
            2 => PlanNode::Scan(Scan {
                variant_requests: Vec::new(),
                source: self.source(),
                output: self.many(0, 2, Gen::bound),
                version: self.flag().then(|| TableVersion(i64::from(self.pick(9)))),
            }),
            3 => PlanNode::CteRef(CteRef {
                name: self.name(),
                source: self.many(0, 2, |g| AttrId(u64::from(g.pick(9)))),
                output: self.many(0, 2, Gen::bound),
            }),
            14 => PlanNode::OneRowRelation,
            12 => PlanNode::Shift {
                input: self.input(d),
                offset: u64::from(self.pick(9)),
            },
            13 => PlanNode::Project {
                input: self.input(d),
                exprs: self.exprs(),
            },
            4 => PlanNode::WithColumns {
                input: self.input(d),
                columns: self.many(0, 2, |g| (g.name(), Arc::new(g.expr(2)))),
            },
            5 => PlanNode::Filter {
                input: self.input(d),
                predicate: Arc::new(self.expr(2)),
            },
            6 => PlanNode::Aggregate {
                input: self.input(d),
                grouping: match self.pick(4) {
                    0 => Grouping::GroupBy(self.exprs()),
                    1 => Grouping::Rollup(self.exprs()),
                    2 => Grouping::Cube(self.exprs()),
                    _ => Grouping::GroupingSets {
                        exprs: self.exprs(),
                        sets: self.many(0, 2, Gen::exprs),
                    },
                },
                aggregates: self.exprs(),
                unsorted_map_keys_from: None,
            },
            7 => PlanNode::Join {
                left: self.input(d),
                right: self.input(d),
                kind: [
                    JoinKind::Inner,
                    JoinKind::LeftOuter,
                    JoinKind::RightOuter,
                    JoinKind::FullOuter,
                    JoinKind::LeftSemi,
                    JoinKind::LeftAnti,
                    JoinKind::Cross,
                ][usize::from(self.pick(7))],
                condition: match self.pick(3) {
                    0 => JoinCondition::None,
                    1 => JoinCondition::On(Arc::new(self.expr(2))),
                    _ => JoinCondition::Using(self.many(1, 2, Gen::name)),
                },
            },
            36 => PlanNode::AsOfJoin {
                left: self.input(d),
                right: self.input(d),
                kind: [JoinKind::Inner, JoinKind::LeftOuter][usize::from(self.pick(2))],
                condition: match self.pick(3) {
                    0 => JoinCondition::None,
                    1 => JoinCondition::On(Arc::new(self.expr(2))),
                    _ => JoinCondition::Using(self.many(1, 2, Gen::name)),
                },
                as_of: Arc::new(crate::AsOfMatch {
                    left: Arc::new(self.expr(1)),
                    right: Arc::new(self.expr(1)),
                    direction: [
                        crate::AsOfDirection::Backward,
                        crate::AsOfDirection::Forward,
                        crate::AsOfDirection::Nearest,
                    ][usize::from(self.pick(3))],
                    allow_exact: self.flag(),
                    tolerance: self.flag().then(|| Arc::new(self.expr(1))),
                    distance: self.flag().then(|| Arc::new(self.expr(1))),
                    distance_on_every_pair: self.flag(),
                    as_written: self.flag(),
                    sort: self
                        .flag()
                        .then(|| (Arc::new(self.expr(1)), Arc::new(self.expr(1)))),
                }),
            },
            8 => PlanNode::Sort {
                input: self.input(d),
                order: self.orders(2),
                global: self.flag(),
            },
            9 => PlanNode::Limit {
                input: self.input(d),
                limit: Arc::new(self.expr(1)),
            },
            10 => PlanNode::SubqueryAlias {
                input: self.input(d),
                alias: self.name(),
                columns: self.many(0, 1, Gen::name),
            },
            29 => PlanNode::PipeOperator {
                input: self.input(d),
            },
            38 => PlanNode::Zip {
                left: self.input(d),
                right: self.input(d),
            },
            34 => PlanNode::Tail {
                input: self.input(d),
                limit: Arc::new(self.expr(1)),
            },
            32 => PlanNode::CollectMetrics {
                input: self.input(d),
                name: self.name(),
                metrics: self.exprs(),
            },
            40 => PlanNode::StreamDeduplicate {
                input: self.input(d),
                keys: self.exprs(),
                within_watermark: self.flag(),
            },
            39 => PlanNode::EventTimeWatermark {
                input: self.input(d),
                column: Arc::new(self.expr(1)),
                delay_ms: i64::from(self.pick(9)),
            },
            35 => PlanNode::MetricViewRead {
                input: self.input(d),
                name: self.many(1, 3, Gen::name),
                dimensions: self.many(0, 2, Gen::metric_column),
                measures: self.many(0, 2, Gen::metric_column),
                output: self.many(0, 2, Gen::bound),
                ansi: self.flag().then(|| self.flag()),
            },
            30 => PlanNode::Repartition {
                input: self.input(d),
                exprs: self.exprs(),
            },
            31 => PlanNode::Sample {
                input: self.input(d),
                bounds: crate::SampleBounds {
                    lower: f64::from(self.pick(3)) / 10.0,
                    upper: f64::from(self.pick(11)) / 10.0,
                },
                seed: self.flag().then(|| i64::from(self.pick(100))),
            },
            15 => PlanNode::Hint {
                input: self.input(d),
                name: self.name(),
                params: self.exprs(),
            },
            37 => PlanNode::SecurityBarrier {
                input: self.input(d),
                policy: crate::PolicyRef::new(
                    crate::analyzer::Securable::System(self.name()),
                    krishiv_common::PrincipalKey::of(&crate::analyzer::Principal::new(
                        self.name(),
                        crate::analyzer::PrincipalKind::User,
                    )),
                    u64::from(self.pick(9)),
                ),
            },
            16 => PlanNode::JoinHint {
                input: self.input(d),
                strategy: [
                    JoinStrategy::Broadcast,
                    JoinStrategy::ShuffleMerge,
                    JoinStrategy::ShuffleHash,
                    JoinStrategy::ShuffleReplicateNl,
                ][usize::from(self.pick(4))],
            },
            17 => PlanNode::Union {
                inputs: self.many(1, 3, |g| g.input(d)),
                by_name: self.flag(),
                allow_missing_columns: self.flag(),
            },
            18 => PlanNode::Distinct {
                input: self.input(d),
            },
            19 => PlanNode::SetOp {
                left: self.input(d),
                right: self.input(d),
                op: if self.flag() {
                    SetOperation::Intersect
                } else {
                    SetOperation::Except
                },
                all: self.flag(),
            },
            20 => PlanNode::ReplicateRows {
                input: self.input(d),
                count: Arc::new(self.expr(1)),
            },
            21 => PlanNode::Offset {
                input: self.input(d),
                offset: Arc::new(self.expr(1)),
            },
            22 => PlanNode::Window {
                input: self.input(d),
                exprs: self.exprs(),
                partition_by: self.exprs(),
                order_by: self.orders(2),
            },
            23 => PlanNode::Expand {
                input: self.input(d),
                projections: self.many(1, 2, Gen::exprs),
                output: self.many(0, 2, Gen::bound),
            },
            24 => PlanNode::InlineTable {
                rows: self.many(1, 2, |g| g.many(1, 2, |h| Arc::new(h.expr(2)))),
                columns: self.many(0, 2, Gen::name),
            },
            25 => PlanNode::Pivot {
                input: self.input(d),
                pivot_columns: self.exprs(),
                values: self.many(0, 2, |g| PivotValue {
                    exprs: g.exprs(),
                    alias: g.flag().then(|| g.name()),
                }),
                aggregates: self.exprs(),
            },
            26 => PlanNode::Unpivot {
                input: self.input(d),
                value_columns: self.many(0, 2, Gen::name),
                name_column: self.name(),
                column_sets: self.many(0, 2, |g| UnpivotColumnSet {
                    columns: g.exprs(),
                    alias: g.flag().then(|| g.name()),
                }),
                include_nulls: self.flag(),
            },
            33 => PlanNode::ColumnNames {
                input: self.input(d),
                op: match self.pick(6) {
                    3 => crate::ColumnNamesOp::DeduplicateAll,
                    4 => crate::ColumnNamesOp::Deduplicate {
                        subset: self.many(0, 2, Gen::name),
                    },
                    5 => crate::ColumnNamesOp::DeduplicateWithinWatermark {
                        subset: self.flag().then(|| self.many(0, 2, Gen::name)),
                    },
                    0 => crate::ColumnNamesOp::ToDf(self.many(0, 2, Gen::name)),
                    1 => crate::ColumnNamesOp::Rename(self.many(0, 2, |g| (g.name(), g.name()))),
                    _ => crate::ColumnNamesOp::Drop {
                        names: self.many(0, 2, Gen::name),
                        columns: self.many(0, 2, Gen::name),
                    },
                },
            },
            39 => PlanNode::StatefulMap(Box::new(self.stateful_map(d))),
            _ => PlanNode::WithCte {
                input: self.input(d),
                ctes: self.many(1, 2, |g| Cte {
                    name: g.name(),
                    plan: g.input(d),
                }),
            },
        };
        LogicalPlan { node, origin }
    }
}

pub(super) fn build(bytes: &[u8], remap: bool) -> Plan {
    let root = Gen {
        bytes,
        pos: 0,
        remap,
    }
    .plan(3);
    Plan::try_new(root).unwrap()
}

// ---- single-field mutation ------------------------------------------------

/// Counts mutation sites down to the one to mutate (`k == 0`).
struct Walk {
    k: usize,
}

impl Walk {
    fn hit(&mut self) -> bool {
        if self.k == 0 {
            return true;
        }
        self.k -= 1;
        false
    }
}

/// One mutation site: when it is the chosen one, apply `$m` and return true.
macro_rules! site {
    ($w:ident, $m:expr) => {
        if $w.hit() {
            $m;
            return true;
        }
    };
}

fn other_type(t: &DataType) -> DataType {
    if *t == DataType::Integer {
        DataType::Long
    } else {
        DataType::Integer
    }
}

fn flip<T: PartialEq>(v: &mut T, a: T, b: T) {
    *v = if *v == a { b } else { a };
}

fn m_string(s: &mut String, w: &mut Walk) -> bool {
    site!(w, s.push('x'));
    false
}

/// Names the last of `nargs` arguments, the rest positional. Skipped when
/// there are no arguments: `arg_names` is empty then, and any entry would
/// break the empty-or-as-long-as-`args` invariant.
fn m_arg_names(v: &mut Vec<Option<String>>, nargs: usize, w: &mut Walk) -> bool {
    if nargs == 0 {
        return false;
    }
    site!(w, {
        *v = vec![None; nargs];
        v[nargs - 1] = Some("x".to_owned());
    });
    false
}

/// Rewrites one element, or pushes one.
fn m_strings(v: &mut Vec<String>, w: &mut Walk) -> bool {
    site!(w, v.push("x".to_owned()));
    v.iter_mut().any(|s| m_string(s, w))
}

/// The same kind of option value with different contents.
fn other_value(v: &OptionValue) -> OptionValue {
    match v {
        OptionValue::Plain(s) => OptionValue::Plain(format!("{s}x")),
        OptionValue::Secret(SecretValue::Inline(s)) => OptionValue::Secret(SecretValue::Inline(
            SecretString::new(format!("{}x", s.expose_secret())),
        )),
        OptionValue::Secret(SecretValue::Reference { scope, key }) => {
            OptionValue::reference(scope.clone(), format!("{key}x"))
        }
        OptionValue::Url(u) => {
            OptionValue::from_user("url", format!("{}x", u.expose_secret().expose_secret()))
        }
    }
}

/// The value as another kind: plain becomes secret, anything else plain.
fn other_kind(v: &OptionValue) -> OptionValue {
    match v {
        OptionValue::Plain(s) => {
            OptionValue::Secret(SecretValue::Inline(SecretString::new(s.clone())))
        }
        OptionValue::Secret(SecretValue::Inline(s)) => {
            OptionValue::Plain(s.expose_secret().to_owned())
        }
        OptionValue::Secret(SecretValue::Reference { key, .. }) => OptionValue::Plain(key.clone()),
        OptionValue::Url(u) => OptionValue::Plain(u.expose_secret().expose_secret().to_owned()),
    }
}

/// Rewrites one value (contents or kind), or pushes one.
fn m_values(v: &mut Vec<OptionValue>, w: &mut Walk) -> bool {
    site!(w, v.push(OptionValue::Plain("x".to_owned())));
    for value in v.iter_mut() {
        site!(w, *value = other_value(value));
        site!(w, *value = other_kind(value));
    }
    false
}

fn m_options(m: &mut BTreeMap<String, OptionValue>, w: &mut Walk) -> bool {
    site!(
        w,
        m.insert("new".to_owned(), OptionValue::Plain("x".to_owned()))
    );
    let keys: Vec<String> = m.keys().cloned().collect();
    for k in keys {
        if let Some(v) = m.get_mut(&k) {
            site!(w, *v = other_value(v));
            site!(w, *v = other_kind(v));
        }
        site!(w, {
            let v = m.remove(&k).unwrap_or(OptionValue::Plain(String::new()));
            m.insert(format!("{k}x"), v);
        });
    }
    false
}

fn m_type(t: &mut DataType, w: &mut Walk) -> bool {
    site!(w, *t = other_type(t));
    false
}

fn m_bound(c: &mut BoundColumn, w: &mut Walk) -> bool {
    site!(w, c.id.0 += 1);
    site!(w, c.name.push('x'));
    site!(w, c.nullable = !c.nullable);
    m_type(&mut c.data_type, w)
}

fn m_literal(v: &mut Literal, w: &mut Walk) -> bool {
    site!(w, flip(v, Literal::Integer(7), Literal::Integer(8)));
    match v {
        Literal::Null(t) => site!(
            w,
            *t = if t.is_some() {
                None
            } else {
                Some(DataType::Long)
            }
        ),
        Literal::Boolean(b) => site!(w, *b = !*b),
        Literal::Byte(x) => site!(w, *x = x.wrapping_add(1)),
        Literal::Short(x) => site!(w, *x = x.wrapping_add(1)),
        Literal::Integer(x) | Literal::Date(x) => site!(w, *x = x.wrapping_add(1)),
        Literal::Long(x) | Literal::Timestamp(x) | Literal::TimestampNtz(x) => {
            site!(w, *x = x.wrapping_add(1));
        }
        Literal::Float(x) => site!(w, *x = f32::from_bits(x.to_bits() ^ 1)),
        Literal::Double(x) => site!(w, *x = f64::from_bits(x.to_bits() ^ 1)),
        Literal::Decimal {
            unscaled,
            data_type,
        } => {
            site!(w, *unscaled += 1);
            site!(w, *data_type = DecimalType::try_new(12, 3).unwrap());
        }
        Literal::String(s) => site!(w, s.push('x')),
        Literal::Binary(b) => site!(w, b.push(0)),
        Literal::Map(pairs) => site!(w, pairs.push(("k".to_owned(), "v".to_owned()))),
        Literal::YearMonthInterval { months, start, end } => {
            site!(w, *months += 1);
            site!(w, flip(start, YearMonthField::Year, YearMonthField::Month));
            site!(w, flip(end, YearMonthField::Year, YearMonthField::Month));
        }
        Literal::DayTimeInterval { micros, start, end } => {
            site!(w, *micros += 1);
            site!(w, flip(start, DayTimeField::Day, DayTimeField::Hour));
            site!(w, flip(end, DayTimeField::Second, DayTimeField::Minute));
        }
        Literal::CalendarInterval {
            months,
            days,
            micros,
        } => {
            site!(w, *months += 1);
            site!(w, *days += 1);
            site!(w, *micros += 1);
        }
        Literal::Array { elements, .. } => {
            site!(w, elements.push(Literal::Integer(1)));
            for e in elements.iter_mut() {
                if m_literal(e, w) {
                    return true;
                }
            }
        }
        Literal::KeyValueMap { entries, .. } => {
            site!(w, entries.push((Literal::Integer(1), Literal::Integer(2))));
            for (k, v) in entries.iter_mut() {
                if m_literal(k, w) || m_literal(v, w) {
                    return true;
                }
            }
        }
        Literal::Struct { fields, .. } => {
            site!(w, fields.push(Literal::Integer(1)));
            for f in fields.iter_mut() {
                if m_literal(f, w) {
                    return true;
                }
            }
        }
    }
    false
}

fn m_exprs(v: &mut Vec<Arc<Expr>>, w: &mut Walk) -> bool {
    site!(w, v.push(Arc::new(Literal::Integer(0).into())));
    v.iter_mut().any(|e| m_expr(e, w))
}

fn m_filter(filter: &mut Option<Arc<Expr>>, w: &mut Walk) -> bool {
    let toggled = match filter {
        Some(_) => None,
        None => Some(Arc::new(Literal::Boolean(true).into())),
    };
    site!(w, *filter = toggled);
    filter.as_mut().is_some_and(|e| m_expr(e, w))
}

fn m_expr(e: &mut Arc<Expr>, w: &mut Walk) -> bool {
    let e = Arc::make_mut(e);
    match &mut e.node {
        ExprNode::Column(ColumnRef { name, .. }) => m_strings(name, w),
        ExprNode::Literal(v) => m_literal(v, w),
        ExprNode::TypedLiteral { value, .. } => m_string(value, w),
        ExprNode::Star(Star {
            qualifier, except, ..
        }) => m_strings(qualifier, w) || except.iter_mut().any(|path| m_strings(path, w)),
        ExprNode::Function(FunctionCall {
            within_group,
            name,
            qualifier,
            args,
            arg_names,
            distinct,
            filter,
            sql_operator,
        }) => {
            site!(w, name.push('x'));
            site!(w, *distinct = !*distinct);
            site!(
                w,
                *sql_operator = match sql_operator {
                    Some(_) => None,
                    None => Some("greaterthan".to_owned()),
                }
            );
            m_strings(qualifier, w)
                || m_arg_names(arg_names, args.len(), w)
                || m_exprs(args, w)
                || m_filter(filter, w)
                || within_group.iter_mut().any(|o| m_expr(&mut o.expr, w))
        }
        ExprNode::Cast { expr, to, mode } => {
            site!(w, flip(mode, CastMode::Try, CastMode::Ansi));
            m_type(to, w) || m_expr(expr, w)
        }
        ExprNode::Collate {
            expr,
            name,
            collation,
        } => {
            let (a, b) = (
                krishiv_types::Collation::parse("UTF8_LCASE").unwrap(),
                krishiv_types::Collation::parse("UNICODE_CI").unwrap(),
            );
            site!(w, flip(collation, a, b));
            m_string(name, w) || m_expr(expr, w)
        }
        ExprNode::Alias { expr, name } => m_string(name, w) || m_expr(expr, w),
        ExprNode::StoredField { expr, comment } => {
            site!(
                w,
                *comment = if comment.is_some() {
                    None
                } else {
                    Some("c".to_owned())
                }
            );
            m_expr(expr, w)
        }
        ExprNode::MultiAlias { expr, names } => {
            names.iter_mut().any(|n| m_string(n, w)) || m_expr(expr, w)
        }
        ExprNode::Pipe { expr, clause } => {
            site!(
                w,
                *clause = match clause {
                    crate::PipeClause::Aggregate => crate::PipeClause::Extend,
                    crate::PipeClause::Extend | crate::PipeClause::Set => {
                        crate::PipeClause::Aggregate
                    }
                }
            );
            m_expr(expr, w)
        }
        ExprNode::Lambda { params, body } => {
            site!(
                w,
                params.push(BoundColumn {
                    id: AttrId(99),
                    name: "x".to_owned(),
                    data_type: DataType::Integer,
                    nullable: false,
                })
            );
            params.iter_mut().any(|p| m_bound(p, w)) || m_expr(body, w)
        }
        ExprNode::Field { base, name } => m_string(name, w) || m_expr(base, w),
        ExprNode::UpdateFields { base, ops } => {
            site!(
                w,
                ops.push(FieldOp::Drop {
                    name: "x".to_owned()
                })
            );
            m_expr(base, w)
                || ops.iter_mut().any(|op| match op {
                    FieldOp::With { name, value } => m_string(name, w) || m_expr(value, w),
                    FieldOp::Drop { name } => m_string(name, w),
                })
        }
        ExprNode::Subquery { kind, plan } => {
            let other = match kind {
                SubqueryKind::Scalar => SubqueryKind::Exists,
                SubqueryKind::Exists | SubqueryKind::In(_) | SubqueryKind::Table(_) => {
                    SubqueryKind::Scalar
                }
            };
            site!(w, *kind = other);
            let values = match kind {
                SubqueryKind::In(v) => m_exprs(v, w),
                SubqueryKind::Table(t) => m_exprs(&mut t.partition_by, w),
                SubqueryKind::Scalar | SubqueryKind::Exists => false,
            };
            values || m_plan(plan, w)
        }
        ExprNode::Window(WindowExpr { function, window }) => {
            let other = match window {
                WindowSpecRef::Named(_) => WindowSpecRef::Spec(WindowSpec {
                    partition_by: Vec::new(),
                    order_by: Vec::new(),
                    frame: None,
                }),
                WindowSpecRef::Spec(_) => WindowSpecRef::Named("x".to_owned()),
            };
            site!(w, *window = other);
            let inside = match window {
                WindowSpecRef::Named(name) => m_string(name, w),
                WindowSpecRef::Spec(spec) => m_window_spec(spec, w),
            };
            inside || m_expr(function, w)
        }
        ExprNode::Resolved(r) => match r {
            ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c) | ResolvedExpr::LambdaVar(c) => {
                m_bound(c, w)
            }
            ResolvedExpr::Function(ResolvedFunction {
                id,
                kind,
                args,
                distinct,
                filter,
                within_group: _,
                data_type,
                nullable,
                deterministic: _,
            }) => {
                let other = match id {
                    FunctionId::Builtin(Builtin::Eq) => FunctionId::Builtin(Builtin::Lt),
                    FunctionId::Builtin(_) => FunctionId::Builtin(Builtin::Eq),
                    FunctionId::Registry { name, id } => FunctionId::Registry {
                        name: format!("{name}x"),
                        id: *id,
                    },
                    // A UDF at another version resolves differently.
                    FunctionId::Udf { name, version } => FunctionId::Udf {
                        name: name.clone(),
                        version: version.wrapping_add(1),
                    },
                    FunctionId::PythonUdf {
                        name,
                        version,
                        eval_type,
                        thread_safe,
                        arg_names,
                    } => FunctionId::PythonUdf {
                        name: name.clone(),
                        version: version.wrapping_add(1),
                        eval_type: *eval_type,
                        thread_safe: *thread_safe,
                        arg_names: arg_names.clone(),
                    },
                    FunctionId::WasmUdf {
                        name,
                        version,
                        digest,
                    } => FunctionId::WasmUdf {
                        name: name.clone(),
                        version: version.wrapping_add(1),
                        digest: *digest,
                    },
                };
                site!(w, *id = other);
                // The same arguments under another name are another call.
                if let FunctionId::PythonUdf { arg_names, .. } = id {
                    site!(w, arg_names.push(Some("x".into())));
                }
                site!(w, flip(kind, FunctionKind::Scalar, FunctionKind::Window));
                site!(w, *distinct = !*distinct);
                site!(w, *nullable = !*nullable);
                m_type(data_type, w) || m_exprs(args, w) || m_filter(filter, w)
            }
            ResolvedExpr::Alias { expr, output } => m_bound(output, w) || m_expr(expr, w),
            ResolvedExpr::EvalMode {
                ansi,
                expr,
                data_type,
                nullable,
            } => {
                site!(w, *ansi = !*ansi);
                site!(w, *nullable = !*nullable);
                m_type(data_type, w) || m_expr(expr, w)
            }
            ResolvedExpr::StateInput { columns, raw_type } => {
                m_exprs(columns, w) || m_type(raw_type, w)
            }
            ResolvedExpr::FinalizeState {
                function,
                columns,
                raw_type,
            } => {
                if let FunctionId::Registry { name, .. } = &mut function.id {
                    site!(w, name.push('x'));
                }
                site!(w, function.distinct = !function.distinct);
                site!(w, function.nullable = !function.nullable);
                m_type(&mut function.data_type, w) || m_exprs(columns, w) || m_type(raw_type, w)
            }
            ResolvedExpr::Field {
                base,
                ordinal,
                name,
                data_type,
                nullable,
            } => {
                site!(w, *ordinal = ordinal.wrapping_add(1));
                site!(w, *nullable = !*nullable);
                m_string(name, w) || m_type(data_type, w) || m_expr(base, w)
            }
        },
    }
}

fn m_orders(order: &mut Vec<SortOrder>, w: &mut Walk) -> bool {
    site!(
        w,
        order.push(SortOrder::asc(Expr::from(Literal::Integer(0))))
    );
    order.iter_mut().any(|o| {
        use NullOrdering::{NullsFirst, NullsLast};
        use SortDirection::{Ascending, Descending};
        site!(w, flip(&mut o.direction, Ascending, Descending));
        site!(w, flip(&mut o.nulls, NullsFirst, NullsLast));
        m_expr(&mut o.expr, w)
    })
}

fn m_bound_kind(b: &mut FrameBound, w: &mut Walk) -> bool {
    let other = match b {
        FrameBound::CurrentRow => FrameBound::UnboundedPreceding,
        _ => FrameBound::CurrentRow,
    };
    site!(w, *b = other);
    match b {
        FrameBound::Offset(e) => m_expr(e, w),
        _ => false,
    }
}

fn m_window_spec(spec: &mut WindowSpec, w: &mut Walk) -> bool {
    let frame = match spec.frame {
        Some(_) => None,
        None => Some(WindowFrame::running(FrameUnits::Rows)),
    };
    site!(w, spec.frame = frame);
    let in_frame = spec.frame.as_mut().is_some_and(|f| {
        site!(w, flip(&mut f.units, FrameUnits::Rows, FrameUnits::Range));
        m_bound_kind(&mut f.lower, w) || m_bound_kind(&mut f.upper, w)
    });
    in_frame || m_exprs(&mut spec.partition_by, w) || m_orders(&mut spec.order_by, w)
}

fn m_source(s: &mut ReadSource, w: &mut Walk) -> bool {
    let other = match s {
        ReadSource::Table {
            time_travel: _,
            name,
            options,
        } => ReadSource::Files {
            time_travel: None,
            format: "parquet".to_owned(),
            paths: name.iter().cloned().map(OptionValue::Plain).collect(),
            options: options.clone(),
            schema: None,
        },
        ReadSource::Files { paths, options, .. } => ReadSource::Table {
            time_travel: None,
            name: paths.iter().map(ToString::to_string).collect(),
            options: options.clone(),
        },
        ReadSource::Local(l) => ReadSource::Local(crate::LocalRelation::from_decoded(
            std::sync::Arc::clone(l.schema()),
            [7; 32],
            l.batches(),
            l.rows() + 1,
            l.bytes(),
        )),
        ReadSource::Connector {
            options,
            user_schema,
            ..
        } => ReadSource::Connector {
            name: "other".to_owned(),
            options: options.clone(),
            user_schema: user_schema.clone(),
        },
    };
    site!(w, *s = other);
    match s {
        ReadSource::Table {
            time_travel: _,
            name,
            options,
        } => m_strings(name, w) || m_options(options, w),
        ReadSource::Files {
            time_travel: _,
            format,
            paths,
            options,
            schema,
        } => {
            let flipped = schema.as_ref().map_or_else(
                || {
                    Some(krishiv_types::StructType::new([
                        krishiv_types::StructField::new("c", DataType::Integer, true),
                    ]))
                },
                |_| None,
            );
            site!(w, *schema = flipped);
            m_string(format, w) || m_values(paths, w) || m_options(options, w)
        }
        ReadSource::Connector {
            name,
            options,
            user_schema,
        } => {
            let flipped = user_schema.as_ref().map_or_else(
                || {
                    Some(krishiv_types::StructType::new([
                        krishiv_types::StructField::new("c", DataType::Integer, true),
                    ]))
                },
                |_| None,
            );
            site!(w, *user_schema = flipped);
            m_string(name, w) || m_options(options, w)
        }
        // Nothing inside to mutate: the hash and counts are the whole value.
        ReadSource::Local(_) => false,
    }
}

fn m_columns(v: &mut Vec<(String, Arc<Expr>)>, w: &mut Walk) -> bool {
    site!(
        w,
        v.push(("x".to_owned(), Arc::new(Literal::Integer(0).into())))
    );
    v.iter_mut().any(|(n, e)| m_string(n, w) || m_expr(e, w))
}

fn m_grouping(g: &mut Grouping, w: &mut Walk) -> bool {
    let other = match g {
        Grouping::GroupBy(v) => Grouping::Rollup(v.clone()),
        Grouping::Rollup(v) | Grouping::Cube(v) => Grouping::GroupBy(v.clone()),
        Grouping::GroupingSets { .. } => Grouping::GroupBy(Vec::new()),
    };
    site!(w, *g = other);
    match g {
        Grouping::GroupBy(v) | Grouping::Rollup(v) | Grouping::Cube(v) => m_exprs(v, w),
        Grouping::GroupingSets { exprs, sets } => {
            site!(w, sets.push(Vec::new()));
            m_exprs(exprs, w) || sets.iter_mut().any(|s| m_exprs(s, w))
        }
    }
}

/// Applies the `w.k`-th single-field mutation of `p`; false if `p` has
/// fewer sites. Origins and `plan_id` values are not sites.
fn m_plan(p: &mut Arc<LogicalPlan>, w: &mut Walk) -> bool {
    let p = Arc::make_mut(p);
    match &mut p.node {
        PlanNode::OneRowRelation | PlanNode::TableFunction { .. } | PlanNode::Range { .. } => false,
        PlanNode::UnionLoopRef { id, .. } => {
            site!(w, *id += 1);
            false
        }
        PlanNode::MapPartitions {
            input,
            udf,
            output,
            barrier,
        } => {
            site!(w, udf.version += 1);
            site!(w, *barrier = !*barrier);
            m_plan(input, w) || output.iter_mut().any(|c| m_bound(c, w))
        }
        PlanNode::GroupMap {
            input,
            keys,
            udf,
            output,
        } => {
            site!(w, udf.version += 1);
            m_plan(input, w) || m_exprs(keys, w) || output.iter_mut().any(|c| m_bound(c, w))
        }
        PlanNode::StatefulMap(m) => {
            site!(w, m.udf.version += 1);
            site!(
                w,
                m.output_mode = match m.output_mode {
                    crate::analyzer::OutputMode::Append => crate::analyzer::OutputMode::Update,
                    _ => crate::analyzer::OutputMode::Append,
                }
            );
            site!(
                w,
                m.kind = match m.kind {
                    crate::StatefulKind::TransformWithState(crate::TimeMode::None) =>
                        crate::StatefulKind::TransformWithState(crate::TimeMode::EventTime),
                    _ => crate::StatefulKind::TransformWithState(crate::TimeMode::None),
                }
            );
            if m.initial_state
                .as_mut()
                .is_some_and(|i| m_plan(&mut i.input, w) || m_exprs(&mut i.keys, w))
            {
                return true;
            }
            m_plan(&mut m.input, w)
                || m_exprs(&mut m.keys, w)
                || m.output.iter_mut().any(|c| m_bound(c, w))
        }
        PlanNode::CoGroupMap {
            left,
            right,
            left_keys,
            right_keys,
            udf,
            output,
        } => {
            site!(w, udf.version += 1);
            m_plan(left, w)
                || m_plan(right, w)
                || m_exprs(left_keys, w)
                || m_exprs(right_keys, w)
                || output.iter_mut().any(|c| m_bound(c, w))
        }
        PlanNode::PythonTableFunction {
            args,
            table_arg,
            udf,
            output,
            lateral,
            analyzed,
        } => {
            site!(w, udf.version += 1);
            site!(w, *analyzed = Some(Arc::from(vec![7_u8])));
            if lateral.as_mut().is_some_and(|l| m_plan(l, w)) {
                return true;
            }
            site!(w, *table_arg = None);
            m_exprs(args, w)
                || output.iter_mut().any(|c| m_bound(c, w))
                || table_arg.as_mut().is_some_and(|t| {
                    site!(w, t.single_partition = !t.single_partition);
                    m_plan(&mut t.input, w) || m_exprs(&mut t.partition_by, w)
                })
        }
        PlanNode::UnionLoop {
            id,
            anchor,
            recursive,
            max_level,
            limit,
            ..
        } => {
            site!(w, *id += 1);
            site!(w, *max_level = max_level.map_or(Some(1), |n| Some(n + 1)));
            site!(w, *limit = limit.map_or(Some(1), |n| Some(n + 1)));
            m_plan(anchor, w) || m_plan(recursive, w)
        }
        PlanNode::Read(s) => m_source(s, w),
        PlanNode::PartialAggregate {
            input,
            keys,
            aggregates,
            states,
            merged,
        } => {
            site!(w, *merged = !*merged);
            m_plan(input, w)
                || m_exprs(keys, w)
                || m_exprs(aggregates, w)
                || states.iter_mut().any(|c| m_bound(c, w))
        }
        PlanNode::Sql { query, args } => {
            site!(w, query.push('x'));
            let other = match args {
                SqlArgs::None => SqlArgs::Positional(Vec::new()),
                SqlArgs::Positional(_) | SqlArgs::Named(_) => SqlArgs::None,
            };
            site!(w, *args = other);
            match args {
                SqlArgs::None => false,
                SqlArgs::Positional(v) => m_exprs(v, w),
                SqlArgs::Named(m) => {
                    let keys: Vec<String> = m.keys().cloned().collect();
                    for k in keys {
                        site!(w, {
                            let v = m.remove(&k).unwrap();
                            m.insert(format!("{k}x"), v);
                        });
                    }
                    m.values_mut().any(|e| m_expr(e, w))
                }
            }
        }
        PlanNode::Scan(Scan {
            source,
            output,
            version,
            variant_requests,
        }) => {
            site!(
                w,
                *version = Some(TableVersion(version.map_or(0, |v| v.0 + 1)))
            );
            site!(
                w,
                variant_requests.push(krishiv_io::VariantRequest {
                    column: krishiv_io::ColumnPath(vec!["v".to_owned()]),
                    // A field with every part set off its default, so an encoding that
                    // drops the path, type, error mode or zone is caught by the hash.
                    fields: vec![krishiv_io::VariantField {
                        kind: krishiv_io::VariantFieldKind::Value,
                        path: "$.a".to_owned(),
                        data_type: DataType::Long,
                        fail_on_error: true,
                        time_zone: "UTC".to_owned(),
                    }],
                })
            );
            site!(
                w,
                output.push(output.first().cloned().unwrap_or(BoundColumn {
                    id: AttrId(0),
                    name: "x".to_owned(),
                    data_type: DataType::Integer,
                    nullable: false,
                }))
            );
            m_source(source, w) || output.iter_mut().any(|c| m_bound(c, w))
        }
        PlanNode::StreamScan(StreamScan { source, output }) => {
            site!(
                w,
                output.push(output.first().cloned().unwrap_or(BoundColumn {
                    id: AttrId(0),
                    name: "x".to_owned(),
                    data_type: DataType::Integer,
                    nullable: false,
                }))
            );
            m_source(source, w) || output.iter_mut().any(|c| m_bound(c, w))
        }
        PlanNode::CteRef(CteRef {
            name,
            source,
            output,
        }) => {
            site!(w, source.push(AttrId(99)));
            site!(
                w,
                output.push(output.first().cloned().unwrap_or(BoundColumn {
                    id: AttrId(0),
                    name: "x".to_owned(),
                    data_type: DataType::Integer,
                    nullable: false,
                }))
            );
            m_string(name, w) || output.iter_mut().any(|c| m_bound(c, w))
        }
        PlanNode::Shift { input, offset } => {
            site!(w, *offset += 1);
            m_plan(input, w)
        }
        PlanNode::Project { input, exprs } | PlanNode::Repartition { input, exprs } => {
            m_exprs(exprs, w) || m_plan(input, w)
        }
        PlanNode::CollectMetrics {
            input,
            name,
            metrics,
        } => m_string(name, w) || m_exprs(metrics, w) || m_plan(input, w),
        PlanNode::EventTimeWatermark {
            input,
            column,
            delay_ms,
        } => {
            site!(w, *delay_ms += 1);
            m_expr(column, w) || m_plan(input, w)
        }
        PlanNode::StreamDeduplicate {
            input,
            keys,
            within_watermark,
        } => {
            site!(w, *within_watermark = !*within_watermark);
            m_exprs(keys, w) || m_plan(input, w)
        }
        PlanNode::MetricViewRead {
            input,
            name,
            dimensions,
            measures,
            output,
            ansi,
        } => {
            site!(w, *ansi = Some(!ansi.unwrap_or(false)));
            m_strings(name, w)
                || dimensions.iter_mut().chain(measures.iter_mut()).any(|c| {
                    m_string(&mut c.name, w) || m_expr(&mut c.expr, w) || {
                        site!(w, c.nullable = !c.nullable);
                        false
                    }
                })
                || output.iter_mut().any(|c| m_bound(c, w))
                || m_plan(input, w)
        }
        PlanNode::WithColumns { input, columns } => m_columns(columns, w) || m_plan(input, w),
        PlanNode::Filter {
            input,
            predicate: e,
        }
        | PlanNode::Limit { input, limit: e }
        | PlanNode::Offset { input, offset: e }
        | PlanNode::Tail { input, limit: e }
        | PlanNode::ReplicateRows { input, count: e } => m_expr(e, w) || m_plan(input, w),
        PlanNode::Sample {
            input,
            bounds,
            seed,
        } => {
            site!(w, bounds.lower += 0.5);
            site!(w, bounds.upper += 0.5);
            site!(w, *seed = seed.map_or(Some(0), |s| s.checked_add(1)));
            m_plan(input, w)
        }
        PlanNode::Generate {
            input,
            outer,
            arg,
            output,
            names,
            qualifier,
            ..
        } => {
            site!(w, *outer = !*outer);
            site!(w, names.push("n".to_owned()));
            site!(
                w,
                *qualifier = match qualifier.take() {
                    Some(_) => None,
                    None => Some("q".to_owned()),
                }
            );
            site!(
                w,
                output.push(output.first().cloned().unwrap_or(BoundColumn {
                    id: AttrId(0),
                    name: "x".to_owned(),
                    data_type: DataType::Integer,
                    nullable: false,
                }))
            );
            m_expr(arg, w) || output.iter_mut().any(|c| m_bound(c, w)) || m_plan(input, w)
        }
        PlanNode::Expand {
            input,
            projections,
            output,
        } => {
            site!(w, projections.push(Vec::new()));
            site!(
                w,
                output.push(output.first().cloned().unwrap_or(BoundColumn {
                    id: AttrId(0),
                    name: "x".to_owned(),
                    data_type: DataType::Integer,
                    nullable: false,
                }))
            );
            projections.iter_mut().any(|p| m_exprs(p, w))
                || output.iter_mut().any(|c| m_bound(c, w))
                || m_plan(input, w)
        }
        PlanNode::Pivot {
            input,
            pivot_columns,
            values,
            aggregates,
        } => {
            site!(w, pivot_columns.push(Arc::new(Expr::column(["x"]))));
            site!(
                w,
                values.push(PivotValue {
                    exprs: Vec::new(),
                    alias: None,
                })
            );
            site!(w, aggregates.push(Arc::new(Expr::column(["x"]))));
            m_exprs(pivot_columns, w)
                || values.iter_mut().any(|v| {
                    site!(w, v.alias = Some("x".to_owned()));
                    m_exprs(&mut v.exprs, w)
                })
                || m_exprs(aggregates, w)
                || m_plan(input, w)
        }
        PlanNode::Unpivot {
            input,
            value_columns,
            name_column,
            column_sets,
            include_nulls,
        } => {
            site!(w, value_columns.push("x".to_owned()));
            site!(w, name_column.push('x'));
            site!(
                w,
                column_sets.push(UnpivotColumnSet {
                    columns: Vec::new(),
                    alias: None,
                })
            );
            site!(w, *include_nulls = !*include_nulls);
            m_strings(value_columns, w)
                || column_sets.iter_mut().any(|s| {
                    site!(w, s.alias = Some("x".to_owned()));
                    m_exprs(&mut s.columns, w)
                })
                || m_plan(input, w)
        }
        PlanNode::InlineTable { rows, columns } => {
            site!(w, rows.push(Vec::new()));
            site!(w, columns.push("x".to_owned()));
            rows.iter_mut().any(|r| m_exprs(r, w)) || m_strings(columns, w)
        }
        PlanNode::Zip { left, right } => m_plan(left, w) || m_plan(right, w),
        PlanNode::SetOp {
            left,
            right,
            op,
            all,
        } => {
            site!(w, flip(op, SetOperation::Intersect, SetOperation::Except));
            site!(w, *all = !*all);
            m_plan(left, w) || m_plan(right, w)
        }
        PlanNode::Aggregate {
            input,
            grouping,
            aggregates,
            unsorted_map_keys_from,
        } => {
            site!(
                w,
                *unsorted_map_keys_from = match unsorted_map_keys_from {
                    None => Some(0),
                    Some(_) => None,
                }
            );
            m_grouping(grouping, w) || m_exprs(aggregates, w) || m_plan(input, w)
        }
        PlanNode::Join {
            left,
            right,
            kind,
            condition,
        } => {
            site!(w, flip(kind, JoinKind::Inner, JoinKind::Cross));
            let other = match condition {
                JoinCondition::None => JoinCondition::Using(vec!["x".to_owned()]),
                JoinCondition::On(_) | JoinCondition::Using(_) | JoinCondition::Natural => {
                    JoinCondition::None
                }
            };
            site!(w, *condition = other);
            let inside = match condition {
                JoinCondition::On(e) => m_expr(e, w),
                JoinCondition::Using(cols) => m_strings(cols, w),
                JoinCondition::None | JoinCondition::Natural => false,
            };
            inside || m_plan(left, w) || m_plan(right, w)
        }
        PlanNode::AsOfJoin {
            left,
            right,
            kind,
            condition,
            as_of,
        } => {
            site!(w, flip(kind, JoinKind::Inner, JoinKind::LeftOuter));
            let m = Arc::make_mut(as_of);
            site!(w, m.allow_exact = !m.allow_exact);
            site!(w, m.as_written = !m.as_written);
            site!(
                w,
                flip(
                    &mut m.direction,
                    crate::AsOfDirection::Backward,
                    crate::AsOfDirection::Forward
                )
            );
            site!(w, m.distance_on_every_pair = !m.distance_on_every_pair);
            let one = || Some(Arc::new(Expr::literal(crate::Literal::Integer(1))));
            site!(
                w,
                m.tolerance = if m.tolerance.is_some() { None } else { one() }
            );
            site!(
                w,
                m.distance = if m.distance.is_some() { None } else { one() }
            );
            let inside = match condition {
                JoinCondition::On(e) => m_expr(e, w),
                JoinCondition::Using(cols) => m_strings(cols, w),
                JoinCondition::None | JoinCondition::Natural => false,
            };
            inside
                || m_expr(&mut m.left, w)
                || m_expr(&mut m.right, w)
                || m.tolerance.as_mut().is_some_and(|e| m_expr(e, w))
                || m.distance.as_mut().is_some_and(|e| m_expr(e, w))
                || m_plan(left, w)
                || m_plan(right, w)
        }
        PlanNode::Sort {
            input,
            order,
            global,
        } => {
            site!(w, *global = !*global);
            m_orders(order, w) || m_plan(input, w)
        }
        PlanNode::Window {
            input,
            exprs,
            partition_by,
            order_by,
        } => {
            m_exprs(exprs, w)
                || m_exprs(partition_by, w)
                || m_orders(order_by, w)
                || m_plan(input, w)
        }
        PlanNode::SubqueryAlias {
            input,
            alias,
            columns,
        } => m_string(alias, w) || m_strings(columns, w) || m_plan(input, w),
        PlanNode::Hint {
            input,
            name,
            params,
        } => m_string(name, w) || m_exprs(params, w) || m_plan(input, w),
        PlanNode::SecurityBarrier { input, policy } => {
            site!(w, policy.version += 1);
            site!(w, policy.principal.name.push('x'));
            m_plan(input, w)
        }
        PlanNode::JoinHint { input, strategy } => {
            site!(
                w,
                flip(strategy, JoinStrategy::Broadcast, JoinStrategy::ShuffleHash)
            );
            m_plan(input, w)
        }
        PlanNode::Union {
            inputs,
            by_name,
            allow_missing_columns,
        } => {
            site!(w, *by_name = !*by_name);
            site!(w, *allow_missing_columns = !*allow_missing_columns);
            site!(w, inputs.push(Arc::new(LogicalPlan::table(["x"]))));
            inputs.iter_mut().any(|i| m_plan(i, w))
        }
        PlanNode::PipeOperator { input } | PlanNode::Distinct { input } => m_plan(input, w),
        PlanNode::ColumnNames { input, op } => {
            match op {
                crate::ColumnNamesOp::DeduplicateAll => {
                    site!(
                        w,
                        *op = crate::ColumnNamesOp::DeduplicateWithinWatermark { subset: None }
                    );
                }
                crate::ColumnNamesOp::Deduplicate { subset } => {
                    if m_strings(subset, w) {
                        return true;
                    }
                }
                crate::ColumnNamesOp::DeduplicateWithinWatermark { subset } => {
                    if let Some(names) = subset
                        && m_strings(names, w)
                    {
                        return true;
                    }
                    // No list and an empty list are two calls.
                    site!(
                        w,
                        *subset = match subset {
                            Some(_) => None,
                            None => Some(Vec::new()),
                        }
                    );
                }
                _ => {}
            }
            m_plan(input, w)
        }
        PlanNode::WithCte { input, ctes } => {
            site!(
                w,
                ctes.push(Cte {
                    name: "x".to_owned(),
                    plan: Arc::new(LogicalPlan::table(["x"])),
                })
            );
            let any = ctes
                .iter_mut()
                .any(|c| m_string(&mut c.name, w) || m_plan(&mut c.plan, w));
            any || m_plan(input, w)
        }
    }
}

/// The number of mutation sites in `p`.
fn sites(p: &Plan) -> usize {
    let mut w = Walk { k: usize::MAX };
    m_plan(&mut Arc::clone(p.root()), &mut w);
    usize::MAX - w.k
}

// ---- properties -----------------------------------------------------------

fn bytes() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..400)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    #[test]
    fn equal_plans_have_equal_keys(b in bytes()) {
        let (p, q) = (build(&b, false), build(&b, false));
        prop_assert!(p.structurally_eq(&q));
        prop_assert_eq!(p.structural_hash(), q.structural_hash());
        let hashes = |p: &Plan| p.subtree_hashes().into_iter().map(|(_, h)| h).collect::<Vec<_>>();
        prop_assert_eq!(hashes(&p), hashes(&q));
    }

    #[test]
    fn any_single_field_mutation_changes_the_key(b in bytes(), at in any::<Index>()) {
        let p = build(&b, false);
        // A lone `OneRowRelation` has no field to change.
        prop_assume!(sites(&p) > 0);
        let mut root = Arc::clone(p.root());
        let mut walk = Walk { k: at.index(sites(&p)) };
        prop_assert!(m_plan(&mut root, &mut walk));
        let mutated = Plan::try_new(root).unwrap();
        prop_assert!(!mutated.structurally_eq(&p));
        prop_assert_ne!(mutated.structural_hash(), p.structural_hash(), "{:?}", mutated);
    }

    #[test]
    fn origins_and_plan_ids_do_not_change_the_key(b in bytes()) {
        let (p, moved) = (build(&b, false), build(&b, true));
        prop_assert!(p.structurally_eq(&moved));
        prop_assert_eq!(p.structural_hash(), moved.structural_hash());
    }
}
