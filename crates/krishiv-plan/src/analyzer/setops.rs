// SPDX-License-Identifier: Apache-2.0
//! `UNION ALL`, `INTERSECT`, `EXCEPT`, `DISTINCT` and hints.
//!
//! - The inputs of a set operation meet at Spark's wider type per column
//!   (`WidenSetOperationTypes`): an input whose column has another type
//!   gets a projection casting it, under the same name. The output is the
//!   first input's attributes; a union's is nullable where any input's
//!   column is, an intersection's where both are.
//! - `unionByName` matches columns by name (Spark's `ResolveUnion`): each
//!   input is projected to the first input's column order; with
//!   `allowMissingColumns`, a column some input lacks reads NULL there
//!   and columns only later inputs have come last.
//! - `INTERSECT` / `EXCEPT` become what Spark's optimizer makes of them:
//!   the `DISTINCT` forms a semi or anti join on the null-safe equality
//!   of every column under a distinct, the `ALL` forms each side's count
//!   of every distinct row (a union tagged per side, then an aggregate)
//!   and [`PlanNode::ReplicateRows`] of `min(left, right)` (intersect) or
//!   `left - right` (except) copies.
//! - `DISTINCT` is an aggregate grouping every column
//!   (`ReplaceDistinctWithAggregate`).
//! - Over a stream, `INTERSECT`, `EXCEPT` and `DISTINCT` stay as written, for the checks of [`super::streaming`].
//! - A hint passes rows through; [`super::hints`] resolves it once the
//!   whole plan is resolved (a hint names relations of its subtree).

use super::SessionZone;

use std::collections::HashSet;
use std::sync::Arc;

use krishiv_common::error::{
    IncompatibleColumnType, InvalidInlineTableCannotEvaluateExpressionInInlineTable,
    InvalidInlineTableFailedSqlExpressionEvaluation,
    InvalidInlineTableIncompatibleTypesInInlineTable, KrishivInvalidPartitionNumber,
    LegacyErrorTemp1047, LegacyErrorTemp1048, NumColumnsMismatch, UnresolvedColumnAmongFieldNames,
    UnsupportedFeatureSetOperationOnMapType, UnsupportedFeatureSetOperationOnVariantType,
};
use krishiv_common::names::check_column_name_duplication;
use krishiv_functions::signature::Constant;
use krishiv_types::DataType;

use super::bind::{same, unsupported};
use super::catalog::quoted;
use super::coerce::{self, Arg, ordinal, quoted_type};
use super::exprs::{Bound, WindowUse, pretty};
use super::ops::{col_expr, column_bound, no_qual};
use super::resolve::{Attr, Env, Rel, Resolver, Widen};
use super::{AnalysisError, ArgType, FunctionLookup};
use crate::{
    Builtin, ColumnRef, Expr, ExprNode, FunctionCall, FunctionKind, Grouping, JoinCondition,
    JoinKind, Literal, LogicalPlan, Origin, PlanNode, ResolvedExpr, SetOperation,
};

/// Spark's partitioning hints: checked, then no-ops on one node.
pub(super) const PARTITIONING_HINTS: [&str; 4] = [
    "COALESCE",
    "REPARTITION",
    "REPARTITION_BY_RANGE",
    "REBALANCE",
];

impl Resolver<'_> {
    pub(super) fn union(
        &mut self,
        p: &LogicalPlan,
        inputs: &[Arc<LogicalPlan>],
        by_name: bool,
        allow_missing_columns: bool,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let o = p.origin;
        let mut kids = inputs
            .iter()
            .map(|i| self.child(i, env))
            .collect::<Result<Vec<_>, _>>()?;
        if kids.is_empty() {
            return Err(unsupported("a union without inputs", o));
        }
        for (k, input) in kids.iter_mut().zip(inputs) {
            mark_repeats(input, k);
        }
        if by_name {
            kids = self.by_name(&kids, allow_missing_columns, o)?;
        }
        let kids: Vec<Rel> = self
            .widen_inputs(&kids, "UNION", o)?
            .iter()
            .map(|k| self.distinct_output_ids(k))
            .collect();
        let mut out: Vec<Attr> = kids[0]
            .out
            .iter()
            .map(|a| Attr {
                col: a.col.clone(),
                // The first input's attributes, qualifier included (Spark).
                qual: Arc::clone(&a.qual),
                source: None,
                duplicate: a.duplicate,
            })
            .collect();
        for k in &kids[1..] {
            for (a, b) in out.iter_mut().zip(k.out.iter()) {
                a.col.nullable |= b.col.nullable;
            }
        }
        let node = PlanNode::Union {
            inputs: kids.iter().map(|k| Arc::clone(&k.plan)).collect(),
            by_name: false,
            allow_missing_columns: false,
        };
        let refs: Vec<&Rel> = kids.iter().collect();
        let mut union = self.make(o, node, out, &refs);
        // From Spark 4.0, plan-id column resolution treats `Union` as a leaf (`ColumnResolutionHelper`,
        // v4.0.0 l. 632; Connect runs of 4.1.0 and 4.2.0): `a.union(b).select(a["c"])` is
        // `CANNOT_RESOLVE_DATAFRAME_COLUMN` and only the union's own `plan_id` names its columns.
        // A star still descends (l. 712-724; 4.0.5 and 4.2.1 Connect runs: `a["*"]` expands to the
        // first input's columns, which the union outputs, `b["*"]` is refused). Spark 3.5 searches
        // below it for both (3.5.7 Connect run: the first input's reference resolves). The native
        // Rust and Python APIs share these ids, so the rule holds for them too.
        if self.ctx.profile >= super::SparkProfile::V4_0 {
            for (id, outs) in Arc::make_mut(&mut union.carriers).iter_mut() {
                if Some(*id) != o.plan_id {
                    for c in outs {
                        c.star_only = true;
                    }
                }
            }
        }
        Ok(union)
    }

    /// An inline table (`VALUES ...`, Spark's `ResolveInlineTables`):
    /// resolves every row's expressions with no input columns, then rewrites
    /// the node into one [`PlanNode::Project`] over
    /// [`PlanNode::OneRowRelation`] (each value cast to its column's
    /// type, aliased to the column's name) for a single row, or into one
    /// [`PlanNode::Expand`] over [`PlanNode::OneRowRelation`] with one
    /// projection per row otherwise.
    ///
    /// Each column's type is the wider type of its values: the wider type
    /// set operations use with ANSI on, without string promotion with ANSI
    /// off (as Spark's `ResolveInlineTables`); a column whose values share
    /// no type is `INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE`.
    /// A column is nullable where any row's value is. Row order is the
    /// projections' order: an inline table keeps its rows through a
    /// downstream `LIMIT` without a sort, which an n-ary
    /// [`PlanNode::Union`] (fanned into parallel pipelines) does not keep.
    pub(super) fn inline_table(
        &mut self,
        p: &LogicalPlan,
        rows: &[Vec<Arc<Expr>>],
        columns: &[String],
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let o = p.origin;
        if rows.is_empty() {
            return Err(unsupported("an inline table without rows", o));
        }
        let mut bound: Vec<Vec<Bound>> = Vec::with_capacity(rows.len());
        for row in rows {
            // The parser rejects rows of another width; a hand-built plan
            // with one fails rather than NULL-fills or truncates.
            if row.len() != columns.len() {
                return Err(unsupported("an inline table row of the wrong width", o));
            }
            let mut cells = Vec::with_capacity(row.len());
            for cell in row {
                self.check_inline_cell(cell)?;
                let scope: &[Attr] = &[];
                let rels: &[&Rel] = &[];
                let mut cx = Self::cx(scope, rels, env, "Project");
                // A select list's expressions: windows bind, so the check
                // below rejects them as Spark does.
                cx.windows = WindowUse::Allowed;
                // No enclosing query is visible: a column reference is not
                // resolvable here.
                cx.outer = false;
                // An unknown name is `UNRESOLVED_COLUMN`, as in Spark: only
                // an expression that resolves but cannot be folded is
                // `CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE`.
                let b = match self.bind(cell, &cx) {
                    Ok(b) => b,
                    Err(e) => {
                        // A name of an enclosing query resolves there, but the table's
                        // cells cannot read it: `CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE`.
                        if !env.outer.is_empty() {
                            cx.outer = true;
                            if let Ok(b) = self.bind(cell, &cx) {
                                let mut text = pretty(&b.shown(), self.ctx.conf.session_zone);
                                if let ExprNode::Resolved(ResolvedExpr::OuterColumn(c)) =
                                    &b.expr.node
                                    && let Some(a) = env
                                        .outer
                                        .iter()
                                        .flat_map(|l| l.scope.iter())
                                        .find(|a| a.col.id == c.id)
                                {
                                    let q = a.qual.join(".");
                                    let dot = if q.is_empty() { "" } else { "." };
                                    text = format!("outer({q}{dot}{})", c.name);
                                }
                                return Err(AnalysisError::new(
                                    InvalidInlineTableCannotEvaluateExpressionInInlineTable {
                                        expr: format!("\"{text}\""),
                                    },
                                    b.expr.origin,
                                ));
                            }
                        }
                        return Err(e);
                    }
                };
                self.check_inline_bound(&b)?;
                // Spark evaluates each cell while resolving the table: a
                // cell that raises is `FAILED_SQL_EXPRESSION_EVALUATION`.
                // Only an invalid cast input is taken as a failure of the
                // cell: the folder cannot yet evaluate every valid literal
                // (wide decimals, NaN), so any other fold error leaves the
                // table to the executor.
                if let Some(Constant::Error(why)) = self.fold(&b.expr, self.ctx.conf.ansi)
                    && why.error_class().name() == "CAST_INVALID_INPUT"
                {
                    return Err(AnalysisError::new(
                        InvalidInlineTableFailedSqlExpressionEvaluation {
                            sql_expr: format!(
                                "\"{}\"",
                                pretty(&b.shown(), self.ctx.conf.session_zone)
                            ),
                        },
                        o,
                    ));
                }
                cells.push(b);
            }
            bound.push(cells);
        }
        let width = columns.len();
        let mut types = Vec::with_capacity(width);
        for (c, name) in columns.iter().enumerate() {
            let mut acc: Option<DataType> = None;
            for row in &bound {
                let here = row.get(c).and_then(|b| b.ty.data_type.clone());
                let (x, y) = (arg(acc.as_ref()), arg(here.as_ref()));
                let case_sensitive = self.ctx.conf.case_sensitive;
                let wider = if self.ctx.conf.ansi {
                    let rules = coerce::Rules {
                        ansi: true,
                        case_sensitive,
                        concat_binary_as_string: false,
                    };
                    coerce::wider_type(&x, &y, rules)
                } else {
                    coerce::wider_type_without_string_promotion(&x, &y, case_sensitive)
                };
                match wider {
                    Some(t) => acc = t,
                    None => {
                        return Err(AnalysisError::new(
                            InvalidInlineTableIncompatibleTypesInInlineTable {
                                col_name: quoted(std::slice::from_ref(name)),
                            },
                            o,
                        ));
                    }
                }
            }
            types.push(acc.unwrap_or(DataType::Null));
        }
        if bound.len() == 1 {
            let Some(row) = bound.first() else {
                return Err(unsupported("an inline table", o));
            };
            let mut exprs = Vec::with_capacity(width);
            let mut out = Vec::with_capacity(width);
            for (c, name) in columns.iter().enumerate() {
                let Some(b) = row.get(c) else {
                    return Err(unsupported("an inline table row of the wrong width", o));
                };
                let ty = &types[c];
                let cast =
                    self.implicit_cast(b, coerce::cast_to(b.ty.data_type.as_ref(), Some(ty)));
                let output = self.attr(name, &cast.ty);
                let expr = Arc::new(
                    Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
                        expr: cast.expr,
                        output: output.clone(),
                    }))
                    .with_origin(b.expr.origin),
                );
                exprs.push(expr);
                out.push(Attr {
                    col: output,
                    qual: no_qual(),
                    source: None,
                    duplicate: false,
                });
            }
            let one = Arc::new(LogicalPlan::new(PlanNode::OneRowRelation).with_origin(o));
            let base = self.wrap(Arc::clone(&one), o.plan_id, Vec::new(), &[]);
            let node = PlanNode::Project { input: one, exprs };
            return Ok(self.make(o, node, out, &[&base]));
        }
        // One projection per row over a single row: the table keeps its
        // row order through a downstream `LIMIT` (each projection emits
        // in order in the one pipeline), where a union of row plans fans
        // into parallel pipelines and loses it.
        let one = Arc::new(LogicalPlan::new(PlanNode::OneRowRelation).with_origin(o));
        let base = self.wrap(Arc::clone(&one), o.plan_id, Vec::new(), &[]);
        let mut projections = Vec::with_capacity(bound.len());
        let mut nullable = vec![false; width];
        for row in &bound {
            let mut exprs = Vec::with_capacity(width);
            for (c, ty) in types.iter().enumerate() {
                let Some(b) = row.get(c) else {
                    return Err(unsupported("an inline table row of the wrong width", o));
                };
                let cast =
                    self.implicit_cast(b, coerce::cast_to(b.ty.data_type.as_ref(), Some(ty)));
                nullable[c] |= cast.ty.nullable;
                exprs.push(cast.expr);
            }
            projections.push(exprs);
        }
        let mut output = Vec::with_capacity(width);
        for (c, name) in columns.iter().enumerate() {
            output.push(self.attr(
                name,
                &ArgType {
                    data_type: Some(types[c].clone()),
                    nullable: nullable[c],
                },
            ));
        }
        let out: Vec<Attr> = output
            .iter()
            .map(|col| Attr {
                col: col.clone(),
                qual: no_qual(),
                source: None,
                duplicate: false,
            })
            .collect();
        let node = PlanNode::Expand {
            input: Arc::clone(&base.plan),
            projections,
            output,
        };
        Ok(self.make(o, node, out, &[&base]))
    }

    /// Whether a row expression of an inline table may stay: it holds no
    /// aggregate, window or generator call, no subquery and no call Spark
    /// analyzes as nondeterministic. Binding would reject some of those
    /// before this rule sees them (or accept the clock functions Spark
    /// evaluates once per query); unknown routines pass, and binding
    /// reports them as `UNRESOLVED_ROUTINE`.
    fn check_inline_cell(&self, cell: &Arc<Expr>) -> Result<(), AnalysisError> {
        let zone = self.ctx.conf.session_zone;
        // Expressions are DAGs, so a shared subexpression is visited once.
        let mut seen = HashSet::new();
        let mut stack = vec![Arc::clone(cell)];
        while let Some(e) = stack.pop() {
            if !seen.insert(Arc::as_ptr(&e) as usize) {
                continue;
            }
            // A window binds first, so its error shows the resolved frame
            // (`check_inline_bound` refuses it).
            if matches!(e.node, ExprNode::Window(_)) {
                continue;
            }
            let reject = match &e.node {
                ExprNode::Subquery { .. } => true,
                ExprNode::Function(f)
                    if f.unqualified()
                        .is_none_or(|n| Builtin::from_name(n).is_none()) =>
                {
                    let session_parts;
                    let lookup_name: &[String] = if super::bind::is_session_qualifier(&f.qualifier)
                    {
                        session_parts = {
                            let mut p = f.qualifier.clone();
                            p.push(f.name.clone());
                            p
                        };
                        &session_parts
                    } else {
                        std::slice::from_ref(&f.name)
                    };
                    match self.ctx.functions.lookup(lookup_name, self.ctx.profile) {
                        FunctionLookup::Found(entry) => {
                            !entry.deterministic || !matches!(entry.kind, FunctionKind::Scalar)
                        }
                        // A function the engine lacks but Spark analyzes as
                        // nondeterministic (like `rand`) cannot be
                        // evaluated here either.
                        FunctionLookup::KnownUnsupported => f.unqualified().is_some_and(|n| {
                            self.ctx.functions.spark_deterministic(n) == Some(false)
                        }),
                        FunctionLookup::NotFound => false,
                        // A SQL-bodied function is inlined later; its body
                        // is not checked here. Spark folds such a call, so
                        // this is a gap, not an error of Spark's.
                        FunctionLookup::Sql(_) => {
                            return Err(super::bind::unsupported(
                                "a SQL function in an inline table",
                                e.origin,
                            ));
                        }
                    }
                }
                _ => false,
            };
            if reject {
                return Err(cannot_evaluate(&e, zone));
            }
            e.for_each_child(&mut |c| stack.push(Arc::clone(c)));
        }
        Ok(())
    }

    /// Whether a bound row expression may stay in an inline table: no
    /// aggregate, no window and no nondeterministic call (clock functions
    /// read the query clock, so every row evaluates them alike).
    fn check_inline_bound(&self, b: &Bound) -> Result<(), AnalysisError> {
        let zone = self.ctx.conf.session_zone;
        if b.agg.is_some() || b.win.is_some() {
            return Err(cannot_evaluate(&b.shown(), zone));
        }
        let mut seen = HashSet::new();
        let mut stack = vec![Arc::clone(&b.expr)];
        while let Some(e) = stack.pop() {
            if !seen.insert(Arc::as_ptr(&e) as usize) {
                continue;
            }
            if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node
                && (!f.deterministic || !matches!(f.kind, FunctionKind::Scalar))
            {
                return Err(cannot_evaluate(&e, zone));
            }
            e.for_each_child(&mut |c| stack.push(Arc::clone(c)));
        }
        Ok(())
    }

    /// The inputs of a union, cast to the wider type of each column.
    /// `operator` names the operation in errors.
    pub(super) fn widen_inputs(
        &mut self,
        kids: &[Rel],
        operator: &str,
        o: Origin,
    ) -> Result<Vec<Rel>, AnalysisError> {
        let first = &kids[0];
        let width = first.out.len();
        for (i, k) in kids.iter().enumerate().skip(1) {
            if k.out.len() != width {
                return Err(AnalysisError::new(
                    NumColumnsMismatch {
                        operator: operator.to_owned(),
                        first_num_columns: width.to_string(),
                        invalid_ordinal_num: ordinal(i),
                        invalid_num_columns: k.out.len().to_string(),
                    },
                    o,
                ));
            }
        }
        // The wider type of each column, input by input.
        let mut types = Vec::with_capacity(width);
        for c in 0..width {
            let mut acc = first.out[c].col.data_type.clone();
            // A union whose inputs agree but for field names and nullability
            // needs no cast: it keeps the first input's names and metadata,
            // with nulls from any input (`Union.output`, `unionLikeMerge`).
            if operator == "UNION"
                && kids
                    .iter()
                    .all(|k| k.out[c].col.data_type.equals_structurally(&acc, true))
            {
                for k in &kids[1..] {
                    acc = acc.union_like_merge(&k.out[c].col.data_type);
                }
                types.push(acc);
                continue;
            }
            for (i, k) in kids.iter().enumerate().skip(1) {
                let here = &k.out[c].col.data_type;
                let ansi = self.ctx.conf.ansi;
                let rules = coerce::Rules {
                    ansi,
                    case_sensitive: self.ctx.conf.case_sensitive,
                    concat_binary_as_string: false,
                };
                let wider = coerce::wider_type(&arg(Some(&acc)), &arg(Some(here)), rules);
                acc = wider.map(|t| t.unwrap_or(DataType::Null)).ok_or_else(|| {
                    AnalysisError::new(
                        IncompatibleColumnType {
                            operator: operator.to_owned(),
                            column_ordinal_number: ordinal(c),
                            table_ordinal_number: ordinal(i),
                            data_type1: quoted_type(Some(here)),
                            data_type2: quoted_type(Some(&first.out[c].col.data_type)),
                            hint: String::new(),
                        },
                        o,
                    )
                })?;
            }
            types.push(acc);
        }
        // A column whose type differs only in field names or nullability is
        // cast too: the cast relabels it, so every input reaches the
        // operator with the same physical type.
        kids.iter().map(|k| self.cast_columns(k, &types)).collect()
    }

    /// `unionByName`'s inputs, each projected to the first input's columns
    /// by name (Spark folds the union pairwise, so errors cite the second
    /// input). With `allow_missing`, a column an input lacks is an untyped
    /// NULL there (the union's widening types it) and the columns only
    /// later inputs have follow the first input's.
    fn by_name(
        &mut self,
        kids: &[Rel],
        allow_missing: bool,
        o: Origin,
    ) -> Result<Vec<Rel>, AnalysisError> {
        let cs = self.ctx.conf.case_sensitive;
        for k in kids {
            no_duplicates(k, cs)?;
        }
        let mut names: Vec<String> = kids[0].out.iter().map(|a| a.col.name.clone()).collect();
        for k in &kids[1..] {
            if allow_missing {
                for a in k.out.iter() {
                    if !names.iter().any(|n| same(n, &a.col.name, cs)) {
                        names.push(a.col.name.clone());
                    }
                }
                continue;
            }
            if let Some(n) = names
                .iter()
                .find(|n| !k.out.iter().any(|a| same(&a.col.name, n, cs)))
            {
                let fields: Vec<&str> = k.out.iter().map(|a| a.col.name.as_str()).collect();
                return Err(AnalysisError::new(
                    UnresolvedColumnAmongFieldNames {
                        col_name: n.clone(),
                        field_names: fields.join(", "),
                    },
                    o,
                ));
            }
            if k.out.len() != names.len() {
                return Err(AnalysisError::new(
                    NumColumnsMismatch {
                        operator: "UNION".to_owned(),
                        first_num_columns: names.len().to_string(),
                        invalid_ordinal_num: ordinal(1),
                        invalid_num_columns: k.out.len().to_string(),
                    },
                    o,
                ));
            }
        }
        kids.iter().map(|k| self.by_names(k, &names, cs)).collect()
    }

    /// `k` projected to the columns `names` (a missing one as NULL).
    fn by_names(&mut self, k: &Rel, names: &[String], cs: bool) -> Result<Rel, AnalysisError> {
        let found: Vec<Option<&Attr>> = names
            .iter()
            .map(|n| k.out.iter().find(|a| same(&a.col.name, n, cs)))
            .collect();
        let identity = found.len() == k.out.len()
            && found
                .iter()
                .zip(k.out.iter())
                .all(|(f, a)| f.is_some_and(|f| f.col.id == a.col.id));
        if identity {
            return Ok(k.clone());
        }
        let mut exprs = Vec::with_capacity(names.len());
        let mut out = Vec::with_capacity(names.len());
        for (n, f) in names.iter().zip(found) {
            match f {
                Some(a) => {
                    exprs.push(col_expr(&a.col, Origin::UNKNOWN));
                    out.push(a.clone());
                }
                None => {
                    let null = Arc::new(Expr::new(ExprNode::Literal(Literal::Null(None))));
                    let output = self.attr(
                        n,
                        &ArgType {
                            data_type: Some(DataType::Null),
                            nullable: true,
                        },
                    );
                    exprs.push(Arc::new(Expr::new(ExprNode::Resolved(
                        ResolvedExpr::Alias {
                            expr: null,
                            output: output.clone(),
                        },
                    ))));
                    out.push(Attr {
                        col: output,
                        qual: Arc::from(Vec::new()),
                        source: None,
                        duplicate: false,
                    });
                }
            }
        }
        Ok(self.projection(Origin::UNKNOWN, k, exprs, out))
    }

    /// `INTERSECT` / `EXCEPT`, rewritten as Spark's optimizer rewrites
    /// them (see the module docs).
    pub(super) fn set_op(
        &mut self,
        p: &LogicalPlan,
        left: &Arc<LogicalPlan>,
        right: &Arc<LogicalPlan>,
        op: SetOperation,
        all: bool,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let o = p.origin;
        let l = self.child(left, env)?;
        let mut r = self.child(right, env)?;
        // `df.intersect(df)`: the right side reads its own attributes.
        if let (Some(a), Some(b)) = (l.ids, r.ids)
            && a.0 <= b.1
            && b.0 <= a.1
        {
            r = if r.outer.is_some_and(|k| k < env.outer.len()) {
                self.correlated_instance(&r)?
            } else {
                self.instance(&r)?
            };
        }
        let kids = self.widen_inputs(&[l, r], op.sql(all), o)?;
        let (l, r) = (&kids[0], &kids[1]);
        no_map_columns(&l.out.iter().map(|a| &a.col), o)?;
        // The left attributes; an intersection's are nullable only where
        // both sides' columns are.
        let out: Vec<Attr> = l
            .out
            .iter()
            .zip(r.out.iter())
            .map(|(a, b)| {
                let mut a = a.clone();
                a.col.nullable &= op == SetOperation::Except || b.col.nullable;
                a
            })
            .collect();
        // Over a stream the operation stays as written: the checks of a streaming query name it, and the joins and
        // aggregates below would hide it.
        if self.streams(&l.plan) || self.streams(&r.plan) {
            let node = PlanNode::SetOp {
                left: Arc::clone(&l.plan),
                right: Arc::clone(&r.plan),
                op,
                all,
            };
            return Ok(self.make(o, node, out, &[l, r]));
        }
        let rel = if all {
            self.set_op_all(l, r, op, env)?
        } else {
            self.set_op_distinct(l, r, op, env)?
        };
        let exprs = out
            .iter()
            .map(|a| col_expr(&a.col, Origin::UNKNOWN))
            .collect();
        let node = PlanNode::Project {
            input: Arc::clone(&rel.plan),
            exprs,
        };
        Ok(self.make(o, node, out, &[&rel]))
    }

    /// `DISTINCT`: the distinct left rows with (intersect) or without
    /// (except) a null-safe match on the right.
    fn set_op_distinct(
        &mut self,
        l: &Rel,
        r: &Rel,
        op: SetOperation,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let mut cond: Option<Arc<Expr>> = None;
        for (a, b) in l.out.iter().zip(r.out.iter()) {
            let args = vec![
                col_expr(&a.col, Origin::UNKNOWN),
                col_expr(&b.col, Origin::UNKNOWN),
            ];
            let eq = self.call("<=>", args, env, Origin::UNKNOWN)?;
            cond = Some(match cond {
                None => eq,
                Some(c) => self.call("and", vec![c, eq], env, Origin::UNKNOWN)?,
            });
        }
        let kind = match op {
            SetOperation::Intersect => JoinKind::LeftSemi,
            SetOperation::Except => JoinKind::LeftAnti,
        };
        let node = PlanNode::Join {
            left: Arc::clone(&l.plan),
            right: Arc::clone(&r.plan),
            kind,
            condition: cond.map_or(JoinCondition::None, JoinCondition::On),
        };
        let j = self.make(Origin::UNKNOWN, node, l.out.to_vec(), &[l, r]);
        self.distinct_rel(Origin::UNKNOWN, &j)
    }

    /// `ALL`: each distinct row's count per side (a union of both sides
    /// tagged with `1` and `0` per side, summed per row), then the row
    /// `min(left, right)` (intersect) or `left - right` (except) times.
    fn set_op_all(
        &mut self,
        l: &Rel,
        r: &Rel,
        op: SetOperation,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let tagged = |this: &mut Self, k: &Rel, tags: [i64; 2]| {
            let mut exprs: Vec<Arc<Expr>> = k
                .out
                .iter()
                .map(|a| col_expr(&a.col, Origin::UNKNOWN))
                .collect();
            for (name, v) in ["vcol_l", "vcol_r"].into_iter().zip(tags) {
                exprs.push(alias(lit(v), name));
            }
            let items = this.select_items(k, &exprs, env, "Project")?;
            Ok::<_, AnalysisError>(this.lateral_project(Origin::UNKNOWN, k, &items, &[]))
        };
        // The union below matches its inputs by position, so an input that
        // repeats a column needs distinct attributes (`distinct_output_ids`).
        let lt = tagged(self, l, [1, 0])?;
        let lt = self.distinct_output_ids(&lt);
        let rt = tagged(self, r, [0, 1])?;
        let rt = self.distinct_output_ids(&rt);
        let n = l.out.len();
        let mut uout = lt.out.to_vec();
        for (a, b) in uout.iter_mut().zip(rt.out.iter()) {
            a.col.nullable |= b.col.nullable;
        }
        let node = PlanNode::Union {
            inputs: vec![Arc::clone(&lt.plan), Arc::clone(&rt.plan)],
            by_name: false,
            allow_missing_columns: false,
        };
        let u = self.make(Origin::UNKNOWN, node, uout, &[&lt, &rt]);
        let group: Vec<Bound> = u.out[..n]
            .iter()
            .map(|a| column_bound(a, Origin::UNKNOWN))
            .collect();
        let mut exprs: Vec<Arc<Expr>> = u.out[..n]
            .iter()
            .map(|a| col_expr(&a.col, Origin::UNKNOWN))
            .collect();
        for (name, tag) in ["l", "r"].into_iter().zip(&u.out[n..]) {
            let sum = Arc::new(Expr::new(ExprNode::Function(FunctionCall {
                sql_operator: None,
                name: "sum".to_owned(),
                qualifier: Vec::new(),
                arg_names: Vec::new(),
                args: vec![col_expr(&tag.col, Origin::UNKNOWN)],
                distinct: false,
                filter: None,
                within_group: Vec::new(),
            })));
            exprs.push(alias(sum, name));
        }
        let items = self.select_items(&u, &exprs, env, "Aggregate")?;
        let agg = self.build_aggregate(Origin::UNKNOWN, &u, group, &items, false, None, env)?;
        let col = |i: usize| col_expr(&agg.out[i].col, Origin::UNKNOWN);
        let (lc, rc) = (col(n), col(n + 1));
        let (predicate, count) = match op {
            SetOperation::Intersect => {
                let lp = self.call(">", vec![Arc::clone(&lc), lit(0)], env, Origin::UNKNOWN)?;
                let rp = self.call(">", vec![Arc::clone(&rc), lit(0)], env, Origin::UNKNOWN)?;
                let both = self.call("and", vec![lp, rp], env, Origin::UNKNOWN)?;
                let more = self.call(
                    ">",
                    vec![Arc::clone(&lc), Arc::clone(&rc)],
                    env,
                    Origin::UNKNOWN,
                )?;
                let least = self.call("when", vec![more, rc, lc], env, Origin::UNKNOWN)?;
                (both, least)
            }
            SetOperation::Except => {
                let diff = self.call("-", vec![lc, rc], env, Origin::UNKNOWN)?;
                let kept = self.call(">", vec![Arc::clone(&diff), lit(0)], env, Origin::UNKNOWN)?;
                (kept, diff)
            }
        };
        let node = PlanNode::Filter {
            input: Arc::clone(&agg.plan),
            predicate,
        };
        let f = self.make(Origin::UNKNOWN, node, agg.out.to_vec(), &[&agg]);
        let node = PlanNode::ReplicateRows {
            input: Arc::clone(&f.plan),
            count,
        };
        Ok(self.make(Origin::UNKNOWN, node, f.out.to_vec(), &[&f]))
    }

    /// `k` with its columns cast to `types` where they differ (same names).
    fn cast_columns(&mut self, k: &Rel, types: &[DataType]) -> Result<Rel, AnalysisError> {
        if k.out.iter().zip(types).all(|(a, t)| a.col.data_type == *t) {
            return Ok(k.clone());
        }
        let mut exprs = Vec::with_capacity(types.len());
        let mut out = Vec::with_capacity(types.len());
        for (a, t) in k.out.iter().zip(types) {
            if a.col.data_type == *t {
                exprs.push(col_expr(&a.col, Origin::UNKNOWN));
                out.push(a.clone());
                continue;
            }
            let b = Bound {
                expr: col_expr(&a.col, Origin::UNKNOWN),
                ty: ArgType {
                    data_type: Some(a.col.data_type.clone()),
                    nullable: a.col.nullable,
                },
                agg: None,
                win: None,
                outer: None,
                lateral: Vec::new(),
                shown: None,
            };
            let cast = self.implicit_cast(&b, coerce::cast_to(Some(&a.col.data_type), Some(t)));
            let output = self.attr(&a.col.name, &cast.ty);
            exprs.push(Arc::new(Expr::new(ExprNode::Resolved(
                ResolvedExpr::Alias {
                    expr: cast.expr,
                    output: output.clone(),
                },
            ))));
            // A cast column is a new attribute without a qualifier.
            out.push(Attr {
                col: output,
                qual: Arc::from(Vec::new()),
                source: None,
                duplicate: false,
            });
        }
        // The cast projection is not the input's DataFrame (Spark adds it without a plan id): its
        // new attributes must not stand for `df["*"]` (4.0.5 Connect run: `a.union(c).select(a["*"])`
        // with `a`'s column widened is `CANNOT_RESOLVE_DATAFRAME_COLUMN`).
        let origin = Origin {
            plan_id: None,
            ..k.plan.origin
        };
        Ok(self.projection(origin, k, exprs, out))
    }

    /// `k` with every column that repeats an earlier column's attribute
    /// re-aliased to a new attribute (Spark's `DeduplicateUnionChildOutput`,
    /// SPARK-37865). A union's output is its first input's attributes and
    /// its inputs are matched by position, so `SELECT x, x ... UNION ALL
    /// SELECT 5, 6` would otherwise read `5` for both columns of the second
    /// row. The new attributes are marked [`Attr::duplicate`].
    pub(super) fn distinct_output_ids(&mut self, k: &Rel) -> Rel {
        let mut seen = HashSet::new();
        if k.out.iter().all(|a| seen.insert(a.col.id)) {
            return k.clone();
        }
        seen.clear();
        let mut exprs = Vec::with_capacity(k.out.len());
        let mut out = Vec::with_capacity(k.out.len());
        for a in k.out.iter() {
            let column = col_expr(&a.col, Origin::UNKNOWN);
            if seen.insert(a.col.id) {
                exprs.push(column);
                out.push(a.clone());
                continue;
            }
            let ty = ArgType {
                data_type: Some(a.col.data_type.clone()),
                nullable: a.col.nullable,
            };
            let output = self.attr(&a.col.name, &ty);
            // A repeated column keeps its comment and declared `CHAR`/`VARCHAR` type (Spark 4.2.0:
            // `column-comments/probe5.out`).
            self.carry_column_meta(a.col.id, output.id);
            exprs.push(Arc::new(Expr::new(ExprNode::Resolved(
                ResolvedExpr::Alias {
                    expr: column,
                    output: output.clone(),
                },
            ))));
            // An alias's attribute has no qualifier.
            out.push(Attr {
                col: output,
                qual: Arc::from(Vec::new()),
                source: None,
                duplicate: true,
            });
        }
        self.projection(k.plan.origin, k, exprs, out)
    }

    pub(super) fn distinct(
        &mut self,
        p: &LogicalPlan,
        input: &Arc<LogicalPlan>,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let c = self.child(input, env)?;
        no_map_columns(&c.out.iter().map(|a| &a.col), p.origin)?;
        self.distinct_rel(p.origin, &c)
    }

    /// `c`'s distinct rows: an aggregate grouping every column.
    fn distinct_rel(&self, origin: Origin, c: &Rel) -> Result<Rel, AnalysisError> {
        let cols: Vec<Arc<Expr>> = c
            .out
            .iter()
            .map(|a| col_expr(&a.col, Origin::UNKNOWN))
            .collect();
        self.refuse_session_range(cols.iter().map(|e| &**e), origin)?;
        let input = Arc::clone(&c.plan);
        // Kept over a stream, as a set operation is.
        let node = if self.streams(&c.plan) {
            PlanNode::Distinct { input }
        } else {
            PlanNode::Aggregate {
                input,
                grouping: Grouping::GroupBy(cols.clone()),
                aggregates: cols,
                unsorted_map_keys_from: None,
            }
        };
        Ok(self.make(origin, node, c.out.to_vec(), &[c]))
    }

    /// A hint: rows pass through; [`super::hints::resolve`] applies it
    /// once the plan is resolved. A partitioning hint's parameters are
    /// checked here, against the hinted relation.
    pub(super) fn hint(
        &mut self,
        p: &LogicalPlan,
        input: &Arc<LogicalPlan>,
        name: &str,
        params: &[Arc<Expr>],
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        self.saw_hint = true;
        let upper = name.to_ascii_uppercase();
        let c = self.child(input, env)?;
        if PARTITIONING_HINTS.contains(&upper.as_str()) {
            self.partitioning_params(&upper, params, &c, env, p.origin)?;
        }
        let node = PlanNode::Hint {
            input: Arc::clone(&c.plan),
            name: name.to_owned(),
            params: params.to_vec(),
        };
        let mut r = self.make(p.origin, node, c.out.to_vec(), &[&c]);
        r.widen = Some(Arc::new(Widen::Through { child: c }));
        Ok(r)
    }

    /// The boundary between pipe operators (Spark's `PipeOperator`): the
    /// input as it is, but with nothing below it to add back, so a
    /// `WHERE` or `ORDER BY` after it reads only the columns the operator
    /// before it output (or an enclosing query's). The node itself is not
    /// kept in the resolved plan.
    pub(super) fn pipe_operator(
        &mut self,
        input: &Arc<LogicalPlan>,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let mut c = self.child(input, env)?;
        // An aggregate below is no aggregate to a filter above: its `WHERE
        // sum(..)` is not a `HAVING`.
        // Past the boundary only hidden columns come back (a `USING` join's merged-away keys, a
        // file table's `_metadata`), never a column an earlier step dropped.
        c.widen = if c.hidden.is_empty() || c.widen.is_none() {
            None
        } else {
            Some(Arc::new(Widen::Hidden { child: c.clone() }))
        };
        c.agg = None;
        c.generated_from = None;
        Ok(c)
    }
}

impl Resolver<'_> {
    /// Checks a partitioning hint's parameters as Spark's
    /// `ResolveCoalesceHints` does: `COALESCE(n)`; `REPARTITION`,
    /// `REPARTITION_BY_RANGE` and `REBALANCE` an optional partition number
    /// first, then columns (identifiers or strings), which must resolve
    /// against the hinted relation. A partition number is a positive
    /// `INT` literal. The hint itself changes nothing on one node:
    /// [`super::hints`] drops it with a warning.
    fn partitioning_params(
        &mut self,
        upper: &str,
        params: &[Arc<Expr>],
        c: &Rel,
        env: &Arc<Env>,
        o: Origin,
    ) -> Result<(), AnalysisError> {
        let number = |e: &Expr| match &e.node {
            ExprNode::Literal(Literal::Integer(n)) => Some(*n),
            _ => None,
        };
        let positive = |n: i32| {
            if n > 0 {
                Ok(())
            } else {
                Err(AnalysisError::new(
                    KrishivInvalidPartitionNumber {
                        num_partitions: n.to_string(),
                    },
                    o,
                ))
            }
        };
        if upper == "COALESCE" {
            return match params {
                [one] if let Some(n) = number(one) => positive(n),
                _ => Err(AnalysisError::new(
                    LegacyErrorTemp1048 {
                        hint_name: upper.to_owned(),
                    },
                    o,
                )),
            };
        }
        let (n, columns) = match params.split_first() {
            Some((first, rest)) if let Some(n) = number(first) => (Some(n), rest),
            _ => (None, params),
        };
        let column = |e: &Expr| match &e.node {
            ExprNode::Column(_) => Some(Arc::new(e.clone())),
            ExprNode::Literal(Literal::String(s)) => Some(Arc::new(
                Expr::new(ExprNode::Column(ColumnRef::new(
                    s.split('.').map(str::to_owned).collect(),
                )))
                .with_origin(e.origin),
            )),
            _ => None,
        };
        let invalid: Vec<String> = columns
            .iter()
            .filter(|e| column(e).is_none())
            .map(|e| format!("\"{}\"", hint_value(e)))
            .collect();
        if !invalid.is_empty() {
            return Err(AnalysisError::new(
                LegacyErrorTemp1047 {
                    hint_name: upper.to_owned(),
                    invalid_params: invalid.join(", "),
                },
                o,
            ));
        }
        if let Some(n) = n {
            positive(n)?;
        }
        // Spark resolves them as missing references too: a column a
        // projection below dropped resolves.
        let columns: Vec<Arc<Expr>> = columns.iter().filter_map(|e| column(e)).collect();
        self.bind_missing(c, &columns, env, "Hint", false)?;
        Ok(())
    }
}

/// A hint parameter as Spark's errors print it: a literal by its value.
fn hint_value(e: &Expr) -> String {
    match &e.node {
        ExprNode::Literal(Literal::Null(_)) => "NULL".to_owned(),
        ExprNode::Literal(Literal::Boolean(b)) => b.to_string(),
        ExprNode::Literal(Literal::Byte(n)) => n.to_string(),
        ExprNode::Literal(Literal::Short(n)) => n.to_string(),
        ExprNode::Literal(Literal::Integer(n)) => n.to_string(),
        ExprNode::Literal(Literal::Long(n)) => n.to_string(),
        _ => super::exprs::pretty(e, None),
    }
}

/// A non-literal argument of type `t` (`VOID` is an untyped NULL).
fn arg(t: Option<&DataType>) -> Arg<'_> {
    Arg {
        ty: t.filter(|t| **t != DataType::Null),
        nullable: false,
        literal: None,
    }
}

/// `INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE` for
/// `e`, shown as Spark shows it, at its origin.
fn cannot_evaluate(e: &Expr, zone: Option<SessionZone>) -> AnalysisError {
    AnalysisError::new(
        InvalidInlineTableCannotEvaluateExpressionInInlineTable {
            expr: format!("\"{}\"", pretty(e, zone)),
        },
        e.origin,
    )
}

/// A `BIGINT` literal.
fn lit(v: i64) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Literal(Literal::Long(v))))
}

/// `e AS name`.
fn alias(e: Arc<Expr>, name: &str) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Alias {
        expr: e,
        name: name.to_owned(),
    }))
}

/// Spark's check that no column of a `DISTINCT`, `INTERSECT` or `EXCEPT`, and
/// no key of a `dropDuplicates` over a stream, holds a map (`UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE`) or a variant
/// (`SET_OPERATION_ON_VARIANT_TYPE`; a column with both reports the map).
pub(super) fn no_map_columns<'c>(
    columns: &(impl Iterator<Item = &'c crate::BoundColumn> + Clone),
    origin: Origin,
) -> Result<(), AnalysisError> {
    // As `CheckAnalysis`: a map in any column, then a variant in any
    // column, then any other type that cannot be ordered.
    let find = |holds: fn(&DataType) -> bool| columns.clone().find(|c| holds(&c.data_type));
    let (found, variant) = if let Some(a) = find(super::holds_map) {
        (a, false)
    } else if let Some(a) = find(holds_variant) {
        (a, true)
    } else if let Some(a) = find(|t| !coerce::orderable(t)) {
        (a, false)
    } else {
        return Ok(());
    };
    let col_name = quoted(std::slice::from_ref(&found.name));
    let data_type = quoted_type(Some(&found.data_type));
    Err(if variant {
        AnalysisError::new(
            UnsupportedFeatureSetOperationOnVariantType {
                col_name,
                data_type,
            },
            origin,
        )
    } else {
        AnalysisError::new(
            UnsupportedFeatureSetOperationOnMapType {
                col_name,
                data_type,
            },
            origin,
        )
    })
}

/// Whether `t` is, or nests, a variant.
pub(in crate::analyzer) fn holds_variant(t: &DataType) -> bool {
    match t {
        DataType::Variant => true,
        DataType::Array(a) => holds_variant(a.element_type()),
        DataType::Map(m) => holds_variant(m.key_type()) || holds_variant(m.value_type()),
        DataType::Struct(s) => s.fields().iter().any(|f| holds_variant(f.data_type())),
        _ => false,
    }
}

/// A union input analyzed before (a DataFrame temporary view stores the
/// analyzed plan) is already the projection [`Resolver::distinct_output_ids`]
/// built, whose resolved IR holds no mark: an alias of a column the same
/// projection outputs bare, under the column's own name, is that
/// projection's re-aliased repeat, and is marked [`Attr::duplicate`] again.
/// SQL and DataFrame aliases reach the analyzer unresolved, so only
/// re-analysis takes this path.
fn mark_repeats(input: &LogicalPlan, k: &mut Rel) {
    let PlanNode::Project { exprs, .. } = &input.node else {
        return;
    };
    let mut bare = HashSet::new();
    let mut repeats = HashSet::new();
    for e in exprs {
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => {
                bare.insert(c.id);
            }
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => {
                if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &expr.node
                    && bare.contains(&c.id)
                    && c.name == output.name
                {
                    repeats.insert(output.id);
                }
            }
            _ => {}
        }
    }
    if repeats.is_empty() {
        return;
    }
    k.out = k
        .out
        .iter()
        .map(|a| Attr {
            duplicate: a.duplicate || repeats.contains(&a.col.id),
            ..a.clone()
        })
        .collect();
}

/// `COLUMN_ALREADY_EXISTS` for a name `k` outputs twice (compared as the
/// session compares names; Spark reports it in lower case unless names
/// are case-sensitive).
fn no_duplicates(k: &Rel, cs: bool) -> Result<(), AnalysisError> {
    check_column_name_duplication(k.out.iter().map(|a| a.col.name.as_str()), cs)
        .map_err(|e| AnalysisError::new(e, Origin::UNKNOWN))
}
