// SPDX-License-Identifier: Apache-2.0
//! Row filters and column masks applied (E14, design `0.3.3-E14-row-filters-masks.md`): the read
//! of a catalog table whose `Select` the policy answered `AllowWith` becomes
//! `SecurityBarrier { Project(masks) <- Filter(row filter) <- Scan }`, before any optimizer rule.
//!
//! The policy's expressions are resolved over the table's own columns only: no outer reference,
//! session variable, function parameter, subquery, aggregate, window, user-defined or
//! nondeterministic function. A filter that is not boolean, a mask that does not keep its column's
//! type, a mask of a column the table does not have, or any failure to resolve them is a denial of
//! the read (`INSUFFICIENT_PERMISSIONS`; the policy is told through `AccessPolicy::denied`), never
//! a pass-through: the policy's text and the reason are not shown.
//!
//! A restriction the catalog returned with the table ([`super::restriction`]) goes below the same barrier, also
//! where the policy answered nothing or was not asked (a definer view's text). Both row filters run on the stored
//! values; the catalog's masks come next, so a policy's mask never reads a value the catalog hides. A column both
//! mask is a denial.

use std::sync::Arc;

use krishiv_common::PrincipalKey;
use krishiv_types::DataType;

use super::AnalysisError;
use super::catalog::RowColumnPolicy;
use super::exprs::Bound;
use super::ops::col_expr;
use super::resolve::{Env, Rel, Resolver};
use super::restriction::ReadRestriction;
use crate::barrier::PolicyRef;
use crate::expr::{Expr, ExprNode, ResolvedExpr};
use crate::function::FunctionId;
use crate::origin::Origin;
use crate::{BoundColumn, PlanNode};

impl Resolver<'_> {
    /// `rel`, the read of [`super::bind::Bindings::securables`] entry `securable`, under its row
    /// filter and column masks if the policy answered any or the catalog returned a `restriction`;
    /// `rel` itself otherwise.
    pub(super) fn guard(
        &mut self,
        origin: Origin,
        rel: Rel,
        securable: usize,
        restriction: Option<&ReadRestriction>,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let policy = self.b.policies.get(&securable).cloned();
        if policy.is_none() && restriction.is_none() {
            return Ok(rel);
        }
        let policy = policy.unwrap_or_default();
        let (table, privilege) = self.b.securables[securable].clone();
        // Any failure, the expressions' own errors included, is the same refusal: an error
        // naming a column or a value of the policy would show its text to the reader.
        let guarded = self
            .apply_policy(origin, &rel, &policy, restriction, env)
            .ok()
            .flatten();
        let Some(inner) = guarded else {
            self.ctx
                .policy
                .denied(&self.ctx.principal, &table, privilege);
            return Err(AnalysisError::new(
                super::access::insufficient_permissions(&self.ctx.principal, &table, privilege),
                origin,
            ));
        };
        let node = PlanNode::SecurityBarrier {
            input: Arc::clone(&inner.plan),
            policy: PolicyRef::new(
                table,
                PrincipalKey::of(&self.ctx.principal),
                self.ctx.policy.version().0,
            ),
        };
        // No widen and nothing hidden: above the barrier only its output exists.
        Ok(self.make(origin, node, inner.out.to_vec(), &[&inner]))
    }

    /// Refuses a read of a guarded `securable` whose `options` ask for Delta's change data feed
    /// (`readChangeFeed` or `readChangeData`, keys without regard to case, any value but
    /// `false`): the feed's rows are the table's past rows, which the row filter does not reach
    /// (design §3). A value the session would refuse is refused here too, failing closed.
    pub(super) fn refuse_guarded_change_feed(
        &self,
        origin: Origin,
        securable: usize,
        restricted: bool,
        options: &std::collections::BTreeMap<String, krishiv_common::secret::OptionValue>,
    ) -> Result<(), AnalysisError> {
        if !restricted && !self.b.policies.contains_key(&securable) {
            return Ok(());
        }
        let feed = options.iter().any(|(k, v)| {
            (k.eq_ignore_ascii_case("readChangeFeed") || k.eq_ignore_ascii_case("readChangeData"))
                && !v
                    .as_plain()
                    .is_some_and(|t| t.eq_ignore_ascii_case("false"))
        });
        if !feed {
            return Ok(());
        }
        let (table, privilege) = self.b.securables[securable].clone();
        self.ctx
            .policy
            .denied(&self.ctx.principal, &table, privilege);
        Err(AnalysisError::new(
            super::access::insufficient_permissions(&self.ctx.principal, &table, privilege),
            origin,
        ))
    }

    /// The filter and the masks over `rel`, or `None` if the policy cannot be applied as written.
    fn apply_policy(
        &mut self,
        origin: Origin,
        rel: &Rel,
        policy: &RowColumnPolicy,
        restriction: Option<&ReadRestriction>,
        env: &Arc<Env>,
    ) -> Result<Option<Rel>, AnalysisError> {
        if policy
            .column_masks
            .keys()
            .any(|name| !rel.out.iter().any(|a| a.col.name == *name))
        {
            return Ok(None);
        }
        let mut cur = rel.clone();
        if let Some(r) = restriction {
            if r.masks.keys().any(|name| {
                policy.column_masks.contains_key(name)
                    || rel.out.iter().filter(|a| a.col.name == *name).count() != 1
            }) {
                return Ok(None);
            }
            if let Some(filter) = &r.row_filter {
                let columns: Vec<&BoundColumn> = cur.out.iter().map(|a| &a.col).collect();
                let Some(predicate) = super::restriction::predicate(filter, &columns) else {
                    return Ok(None);
                };
                let node = PlanNode::Filter {
                    input: Arc::clone(&cur.plan),
                    predicate,
                };
                cur = self.make(origin, node, cur.out.to_vec(), &[&cur]);
            }
        }
        if let Some(filter) = &policy.row_filter {
            let b = self.policy_expr(filter, &cur, env)?;
            if !admissible(&b) || b.ty.data_type != Some(DataType::Boolean) {
                return Ok(None);
            }
            let node = PlanNode::Filter {
                input: Arc::clone(&cur.plan),
                predicate: b.expr,
            };
            cur = self.make(origin, node, cur.out.to_vec(), &[&cur]);
        }
        if let Some(r) = restriction
            && !r.masks.is_empty()
        {
            let Some(masked) = self.restriction_masks(origin, &cur, r) else {
                return Ok(None);
            };
            cur = masked;
        }
        if policy.column_masks.is_empty() {
            return Ok(Some(cur));
        }
        let mut exprs = Vec::with_capacity(cur.out.len());
        let mut out = Vec::with_capacity(cur.out.len());
        for a in cur.out.iter() {
            let Some(mask) = policy.column_masks.get(&a.col.name) else {
                exprs.push(col_expr(&a.col, origin));
                out.push(a.clone());
                continue;
            };
            let b = self.policy_expr(mask, &cur, env)?;
            if !admissible(&b) || b.ty.data_type.as_ref() != Some(&a.col.data_type) {
                return Ok(None);
            }
            let col = BoundColumn {
                id: self.fresh(),
                name: a.col.name.clone(),
                data_type: a.col.data_type.clone(),
                nullable: b.ty.nullable,
            };
            exprs.push(Arc::new(
                Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
                    expr: b.expr,
                    output: col.clone(),
                }))
                .with_origin(origin),
            ));
            let mut masked = a.clone();
            masked.col = col;
            out.push(masked);
        }
        Ok(Some(self.projection(origin, &cur, exprs, out)))
    }

    /// `cur` with the catalog's masks, or `None` if one does not take its column.
    fn restriction_masks(&mut self, origin: Origin, cur: &Rel, r: &ReadRestriction) -> Option<Rel> {
        let mut exprs = Vec::with_capacity(cur.out.len());
        let mut out = Vec::with_capacity(cur.out.len());
        for a in cur.out.iter() {
            let Some(mask) = r.masks.get(&a.col.name) else {
                exprs.push(col_expr(&a.col, origin));
                out.push(a.clone());
                continue;
            };
            let (expr, nullable) = super::restriction::mask(mask, &a.col)?;
            let col = BoundColumn {
                id: self.fresh(),
                nullable,
                ..a.col.clone()
            };
            exprs.push(Arc::new(
                Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
                    expr,
                    output: col.clone(),
                }))
                .with_origin(origin),
            ));
            let mut masked = a.clone();
            masked.col = col;
            out.push(masked);
        }
        Some(self.projection(origin, cur, exprs, out))
    }

    /// `e` resolved over `rel`'s columns alone, every call a built-in's.
    fn policy_expr(
        &mut self,
        e: &Arc<Expr>,
        rel: &Rel,
        env: &Arc<Env>,
    ) -> Result<Bound, AnalysisError> {
        let Some(e) = builtin_calls_only(e) else {
            return Err(AnalysisError::new(
                krishiv_common::error::KrishivUnsupportedFeature {
                    feature: "this row filter or column mask".to_owned(),
                },
                Origin::UNKNOWN,
            ));
        };
        let e = &e;
        let rels = [rel];
        let mut cx = Self::cx(&rel.out, &rels, env, "Filter");
        cx.outer = false;
        // `in_policy` ends name lookup at the table's columns and the built-ins. The reader's
        // function parameters and lambda variables are taken away too: a read inside a SQL
        // function's body or a lambda resolves its policy while they are in scope.
        // `admissible` cannot check this afterwards, as a variable or a parameter resolves to
        // its value.
        let policy = std::mem::replace(&mut self.in_policy, true);
        let frame = self.frame.take();
        let lambdas = std::mem::take(&mut self.lambdas);
        // Nor does the `DEFAULT COLLATION` of a view the reader reads the table through type the
        // policy's literals: `'x' = 'X'` has one answer on every path to the table.
        let collation = std::mem::replace(
            &mut self.default_collation,
            krishiv_types::Collation::UTF8_BINARY,
        );
        let bound = self.expr(e, &cx);
        self.default_collation = collation;
        self.lambdas = lambdas;
        self.frame = frame;
        self.in_policy = policy;
        bound
    }
}

/// `e` with every call qualified `system.builtin`, so no temporary, session or catalog
/// function of the reader's session can answer a name the policy calls (a SQL function's body
/// is inlined and would leave no call to refuse after resolution); `None` if a call names
/// another qualifier or `e` holds a subquery. On a profile before Spark 4.2 a qualified call
/// does not resolve, so the read is refused (fail closed).
fn builtin_calls_only(e: &Arc<Expr>) -> Option<Arc<Expr>> {
    Arc::clone(e)
        .transform_up(&mut |x: Arc<Expr>| match &x.node {
            ExprNode::Function(call) if call.qualifier.is_empty() => {
                let mut call = call.clone();
                call.qualifier = vec!["system".to_owned(), "builtin".to_owned()];
                let mut out = (*x).clone();
                out.node = ExprNode::Function(call);
                Ok(Arc::new(out))
            }
            ExprNode::Function(call) if super::bind::names_builtin(&call.qualifier) => Ok(x),
            ExprNode::Function(_) | ExprNode::Subquery { .. } => Err(()),
            _ => Ok(x),
        })
        .ok()
}

/// Whether a resolved policy expression stays within the table's row: no aggregate, window,
/// outer reference, subquery, user-defined or nondeterministic call.
fn admissible(b: &Bound) -> bool {
    if b.agg.is_some() || b.win.is_some() || b.outer.is_some() {
        return false;
    }
    if !crate::raises::is_deterministic(&b.expr) {
        return false;
    }
    let mut ok = true;
    let _ = crate::walk::visit_distinct(crate::walk::Node::Expr(&b.expr), |n| {
        match n {
            crate::walk::Node::Expr(x) => match &x.node {
                ExprNode::Subquery { .. } | ExprNode::Resolved(ResolvedExpr::OuterColumn(_)) => {
                    ok = false;
                }
                ExprNode::Resolved(ResolvedExpr::Function(f))
                    if !matches!(f.id, FunctionId::Builtin(_) | FunctionId::Registry { .. }) =>
                {
                    ok = false;
                }
                _ => {}
            },
            // A plan under an expression is a subquery.
            _ => ok = false,
        }
        if ok {
            std::ops::ControlFlow::Continue(())
        } else {
            std::ops::ControlFlow::Break(())
        }
    });
    ok
}
