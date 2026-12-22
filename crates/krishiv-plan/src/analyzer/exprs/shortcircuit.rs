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
    /// Schedules the operands of `x`: all of them, or for an `AND` / `OR` the first one and then
    /// [`Self::enter_operands`]. Out of line, as that is: their locals would grow the frame of
    /// the resolver loop, which recurses once per subquery level.
    #[inline(never)]
    pub(super) fn enter_children(&self, x: &Arc<Expr>, ctx: Ctx, stack: &mut Vec<Step>) {
        let mut kids = self.child_ctx(x, ctx, false).into_iter();
        if Self::decider(x).is_some()
            && let Some((first, k)) = kids.next()
        {
            stack.push(Step::Operands(Arc::clone(x), ctx));
            stack.push(Step::Enter(first, k));
        } else {
            stack.extend(kids.rev().map(|(c, k)| Step::Enter(c, k)));
        }
    }

    /// Schedules the operands after the first of the `AND` / `OR` `x`, whose first operand is in
    /// `done`.
    #[inline(never)]
    pub(super) fn enter_operands(
        &self,
        decided: &mut Decided,
        x: &Expr,
        ctx: Ctx,
        done: &HashMap<(usize, Ctx), Bound>,
        stack: &mut Vec<Step>,
    ) {
        let first = self
            .child_ctx(x, ctx, false)
            .first()
            .and_then(|(c, k)| done.get(&(addr(&**c), *k)));
        let skip = first.is_some_and(|b| self.decides(decided, x, ctx, b));
        let kids = self.child_ctx(x, ctx, skip).into_iter().skip(1);
        stack.extend(kids.rev().map(|(c, k)| Step::Enter(c, k)));
    }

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
        // Expressions are DAGs: a shared operand is walked once.
        let mut seen: HashSet<usize> = HashSet::new();
        while let Some(e) = stack.pop() {
            if decided.foldable.contains(&addr(e)) || !seen.insert(addr(e)) {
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
