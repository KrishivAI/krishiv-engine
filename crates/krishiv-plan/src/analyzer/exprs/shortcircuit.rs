// SPDX-License-Identifier: Apache-2.0
//! `AND` / `OR` calls Spark folds without evaluating every operand: a foldable one stops at a first
//! operand that decides it. One that is not foldable has its foldable operands folded one by one.

use super::*;

/// What one binding pass knows about its `AND` / `OR` calls.
#[derive(Default)]
pub(super) struct Decided {
    /// The calls (by address and context) whose first operand decides them.
    skips: HashSet<(usize, Ctx)>,
    /// The expressions already found foldable, so a long chain is walked once.
    foldable: HashSet<usize>,
}

impl Decided {
    pub(super) fn holds(&self, x: &Expr, ctx: Ctx) -> bool {
        self.skips.contains(&(addr(x), ctx))
    }
}

impl Resolver<'_> {
    /// The operand value that decides `x`, when `x` is an `AND` or an `OR`.
    pub(super) fn decider(x: &Expr) -> Option<bool> {
        let ExprNode::Function(f) = &x.node else {
            return None;
        };
        match f.name.to_ascii_lowercase().as_str() {
            "and" => Some(false),
            "or" => Some(true),
            _ => None,
        }
    }

    /// Whether `first` (the bound first operand of `x`, bound in `ctx`) decides `x`: the whole
    /// call is foldable and the operand evaluates to `false` under `AND`, `true` under `OR`.
    #[inline(never)]
    pub(super) fn decides(&self, decided: &mut Decided, x: &Expr, ctx: Ctx, first: &Bound) -> bool {
        let value = match self.fold(&first.expr, self.ctx.conf.ansi) {
            Some(Constant::Boolean(v)) => Some(v),
            _ => None,
        };
        if value.is_none() || value != Self::decider(x) || !self.is_foldable_call(decided, x) {
            return false;
        }
        decided.skips.insert((addr(x), ctx));
        true
    }

    /// Spark's `foldable` over the unresolved `x`: no column, outer or lambda reference, subquery,
    /// or call that is not a deterministic scalar built from such operands.
    fn is_foldable_call(&self, decided: &mut Decided, x: &Expr) -> bool {
        let mut stack: Vec<&Expr> = vec![x];
        while let Some(e) = stack.pop() {
            if decided.foldable.contains(&addr(e)) {
                continue;
            }
            let node = match &e.node {
                ExprNode::Literal(_)
                | ExprNode::TypedLiteral { .. }
                | ExprNode::Cast { .. }
                | ExprNode::Collate { .. }
                | ExprNode::Field { .. }
                | ExprNode::Alias { .. } => true,
                ExprNode::Function(f) => self.is_foldable_function(f),
                _ => false,
            };
            if !node {
                return false;
            }
            e.for_each_child(&mut |c| stack.push(c));
        }
        decided.foldable.insert(addr(x));
        true
    }

    fn is_foldable_function(&self, f: &FunctionCall) -> bool {
        if f.distinct || f.filter.is_some() || !f.within_group.is_empty() {
            return false;
        }
        if f.qualifier.is_empty() && Builtin::from_name(&f.name).is_some() {
            return true;
        }
        let mut name = f.qualifier.clone();
        name.push(f.name.clone());
        matches!(
            self.ctx.functions.lookup(&name, self.ctx.profile),
            FunctionLookup::Found(entry)
                if entry.kind == FunctionKind::Scalar && entry.deterministic
        )
    }
}
