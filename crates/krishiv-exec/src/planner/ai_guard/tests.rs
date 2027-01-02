// SPDX-License-Identifier: Apache-2.0
//! Each guard is compared with a small evaluator that skips what Spark skips: on every row of
//! TRUE, FALSE and NULL columns it must be true exactly where the call is evaluated.

use krishiv_plan::{AiCall, AiFunction, AttrId};

use super::*;

type Row = [Option<bool>; 4];

fn node(e: ResolvedExpr) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(e)))
}

fn column(i: u64) -> BoundColumn {
    BoundColumn {
        id: AttrId(i),
        name: format!("c{i}"),
        data_type: DataType::Boolean,
        nullable: true,
    }
}

/// Column `i` of the row.
fn col(i: u64) -> Arc<Expr> {
    node(ResolvedExpr::Column(column(i)))
}

fn registry(name: &str, args: Vec<Arc<Expr>>, deterministic: bool) -> Arc<Expr> {
    node(ResolvedExpr::Function(ResolvedFunction {
        id: FunctionId::Registry {
            name: name.to_owned(),
            id: 0,
        },
        kind: FunctionKind::Scalar,
        args,
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type: DataType::Boolean,
        nullable: true,
        deterministic,
    }))
}

fn case(args: Vec<Arc<Expr>>) -> Arc<Expr> {
    predicate(Builtin::When, args)
}

fn coalesce(args: Vec<Arc<Expr>>) -> Arc<Expr> {
    registry("coalesce", args, true)
}

/// A condition that draws a new value each time (its value here is `of`'s).
fn random(of: &Arc<Expr>) -> Arc<Expr> {
    registry("rand", vec![Arc::clone(of)], false)
}

fn ai(arg: &Arc<Expr>) -> Arc<Expr> {
    let call =
        AiCall::new(AiFunction::Complete, "m").over(vec![Arc::clone(arg)], DataType::Boolean);
    node(ResolvedExpr::Function(call))
}

fn in_mode(ansi: bool, expr: Arc<Expr>) -> Arc<Expr> {
    node(ResolvedExpr::EvalMode {
        ansi,
        expr,
        data_type: DataType::Boolean,
        nullable: true,
    })
}

/// The value of `e` on `row`; adds each node it evaluates to `seen`.
fn eval(e: &Arc<Expr>, row: &Row, seen: &mut HashSet<Key>) -> Option<bool> {
    seen.insert(Arc::as_ptr(e));
    let f = match &e.node {
        ExprNode::Literal(Literal::Boolean(b)) => return Some(*b),
        ExprNode::Resolved(ResolvedExpr::Column(c)) => {
            return row[usize::try_from(c.id.0).unwrap()];
        }
        ExprNode::Resolved(ResolvedExpr::EvalMode { expr, .. }) => return eval(expr, row, seen),
        ExprNode::Resolved(ResolvedExpr::Function(f)) => f,
        other => panic!("not in these tests: {other:?}"),
    };
    let stop = match &f.id {
        FunctionId::Builtin(Builtin::When) => {
            for branch in f.args.chunks(2) {
                match branch {
                    [c, v] if eval(c, row, seen) == Some(true) => return eval(v, row, seen),
                    [_, _] => {}
                    [e] => return eval(e, row, seen),
                    _ => unreachable!(),
                }
            }
            return None;
        }
        FunctionId::Builtin(Builtin::Not) => return eval(&f.args[0], row, seen).map(|v| !v),
        FunctionId::Builtin(Builtin::IsNotNull) => {
            return Some(eval(&f.args[0], row, seen).is_some());
        }
        FunctionId::Builtin(Builtin::And) => Some(false),
        FunctionId::Builtin(Builtin::Or) => Some(true),
        FunctionId::Registry { name, .. } if name == "coalesce" => {
            return f.args.iter().find_map(|a| eval(a, row, seen));
        }
        // `rand`, `ai_complete`: every argument, and the value of the first.
        _ => {
            let values: Vec<_> = f.args.iter().map(|a| eval(a, row, seen)).collect();
            return values[0];
        }
    };
    let mut out = stop.map(|s| !s);
    for a in &f.args {
        match eval(a, row, seen) {
            v if v == stop => return stop,
            None => out = None,
            Some(_) => {}
        }
    }
    out
}

fn rows() -> Vec<Row> {
    let values = [Some(true), Some(false), None];
    let mut rows = Vec::new();
    for a in values {
        for b in values {
            for c in values {
                for d in values {
                    rows.push([a, b, c, d]);
                }
            }
        }
    }
    rows
}

fn columns_of(e: &Arc<Expr>, out: &mut HashSet<Key>) {
    if matches!(e.node, ExprNode::Resolved(ResolvedExpr::Column(_))) {
        out.insert(Arc::as_ptr(e));
    }
    e.for_each_child(&mut |c| columns_of(c, out));
}

/// The guard of `step` is true exactly where `roots` evaluate its expression, and reads no column on
/// a row where `roots` do not (it could raise there).
fn assert_exact(roots: &[Arc<Expr>], step: &Step) {
    let mut columns = HashSet::new();
    roots.iter().for_each(|r| columns_of(r, &mut columns));
    for row in rows() {
        let mut seen = HashSet::new();
        for r in roots {
            eval(r, &row, &mut seen);
        }
        let mut read = HashSet::new();
        let runs = step
            .guard
            .as_ref()
            .map_or(Some(true), |g| eval(g, &row, &mut read));
        assert_eq!(
            runs,
            Some(seen.contains(&Arc::as_ptr(&step.expr))),
            "{row:?}: {:?}",
            step.guard.as_ref().map(ToString::to_string)
        );
        assert!(
            read.intersection(&columns).all(|c| seen.contains(c)),
            "{row:?}: the guard reads more than the expression"
        );
    }
}

/// The steps of `roots`, each with an exact guard.
fn exact(roots: &[Arc<Expr>]) -> Vec<Step> {
    let steps = next_steps(roots).unwrap();
    steps.iter().for_each(|s| assert_exact(roots, s));
    steps
}

/// The one step of `root` is `call`, with an exact guard; the guard.
fn only(root: Arc<Expr>, call: &Arc<Expr>) -> Option<Arc<Expr>> {
    let mut steps = exact(&[root]);
    assert_eq!(steps.len(), 1);
    let step = steps.remove(0);
    assert!(Arc::ptr_eq(&step.expr, call));
    step.guard
}

#[test]
fn a_call_every_row_reaches_has_no_guard() {
    let call = ai(&col(0));
    assert!(only(Arc::clone(&call), &call).is_none());
    assert!(only(predicate(Builtin::Not, vec![Arc::clone(&call)]), &call).is_none());
    // The first condition, the first operand and the first argument too.
    assert!(only(case(vec![Arc::clone(&call), col(1), col(2)]), &call).is_none());
    assert!(
        only(
            predicate(Builtin::And, vec![Arc::clone(&call), col(1)]),
            &call
        )
        .is_none()
    );
    assert!(only(coalesce(vec![Arc::clone(&call), col(1)]), &call).is_none());
    assert!(
        next_steps(&[case(vec![col(0), col(1)])])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn case_branches() {
    let call = ai(&col(3));
    let with = |at: usize| {
        let mut args = vec![col(0), col(1), col(2), col(3), col(1)];
        args[at] = Arc::clone(&call);
        case(args)
    };
    for at in 1..5 {
        assert!(only(with(at), &call).is_some(), "argument {at}");
    }
}

#[test]
fn and_or_operands() {
    for op in [Builtin::And, Builtin::Or] {
        let call = ai(&col(3));
        assert!(only(predicate(op, vec![col(0), Arc::clone(&call)]), &call).is_some());
        let three = predicate(op, vec![col(0), col(1), Arc::clone(&call)]);
        assert!(only(three, &call).is_some());
    }
}

#[test]
fn coalesce_arguments() {
    let call = ai(&col(3));
    let root = coalesce(vec![col(0), col(1), Arc::clone(&call), col(2)]);
    assert!(only(root, &call).is_some());
}

#[test]
fn nested_conditions_run_only_where_the_outer_ones_let_a_row_through() {
    let call = ai(&col(3));
    let inner = case(vec![col(1), col(0), Arc::clone(&call)]);
    let and = predicate(Builtin::And, vec![col(2), inner]);
    assert!(only(case(vec![col(0), and, col(1)]), &call).is_some());

    let or = predicate(Builtin::Or, vec![col(2), Arc::clone(&call)]);
    let root = coalesce(vec![col(0), case(vec![col(1), col(3), or])]);
    assert!(only(root, &call).is_some());
}

#[test]
fn a_shared_call_runs_where_either_place_reaches_it() {
    let call = ai(&col(3));
    let one = case(vec![col(0), Arc::clone(&call)]);
    let two = predicate(Builtin::And, vec![col(1), Arc::clone(&call)]);
    let steps = exact(&[Arc::clone(&one), two]);
    assert_eq!(steps.len(), 1);
    assert!(steps[0].guard.is_some());
    // A place every row reaches drops the guard, whichever comes first.
    for roots in [
        [Arc::clone(&one), Arc::clone(&call)],
        [Arc::clone(&call), one],
    ] {
        let steps = exact(&roots);
        assert_eq!(steps.len(), 1);
        assert!(steps[0].guard.is_none());
    }
}

#[test]
fn equal_calls_that_are_not_shared_stay_two() {
    let arg = col(3);
    let root = case(vec![col(0), ai(&arg), ai(&arg)]);
    assert_eq!(exact(&[root]).len(), 2);
}

#[test]
fn a_call_in_the_way_of_another_goes_first() {
    let first = ai(&col(0));
    let second = ai(&col(1));
    // As a condition, and as an argument.
    let argument = ai(&first);
    for (root, last) in [
        (case(vec![Arc::clone(&first), Arc::clone(&second)]), &second),
        (case(vec![col(1), Arc::clone(&argument)]), &argument),
    ] {
        let mut steps = exact(std::slice::from_ref(&root));
        assert_eq!(steps.len(), 1);
        assert!(Arc::ptr_eq(&steps[0].expr, &first));
        let read = [(steps.remove(0).expr, column(2))];
        let roots = replaced(&[root], &read).unwrap();
        let steps = exact(&roots);
        assert_eq!(steps.len(), 1);
        assert_eq!(ai_call(&steps[0].expr).unwrap().0, ai_call(last).unwrap().0);
        let read = [(Arc::clone(&steps[0].expr), column(3))];
        assert!(
            next_steps(&replaced(&roots, &read).unwrap())
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn a_random_condition_is_computed_once_for_the_guard_and_the_case() {
    let call = ai(&col(3));
    let inner = random(&col(1));
    let outer = random(&col(0));
    let root = case(vec![
        Arc::clone(&outer),
        case(vec![Arc::clone(&inner), Arc::clone(&call)]),
    ]);
    // The outer one first: the inner one's guard reads it.
    let steps = exact(std::slice::from_ref(&root));
    assert_eq!(steps.len(), 1);
    assert!(Arc::ptr_eq(&steps[0].expr, &outer) && steps[0].guard.is_none());

    let roots = replaced(&[root], &[(outer, column(0))]).unwrap();
    let steps = exact(&roots);
    assert_eq!(steps.len(), 1);
    assert!(Arc::ptr_eq(&steps[0].expr, &inner) && steps[0].guard.is_some());

    let roots = replaced(&roots, &[(inner, column(1))]).unwrap();
    let steps = exact(&roots);
    assert_eq!(steps.len(), 1);
    assert!(Arc::ptr_eq(&steps[0].expr, &call) && steps[0].guard.is_some());
}

#[test]
fn a_condition_runs_only_on_the_rows_that_reach_it() {
    let inner = random(&col(1));
    let root = case(vec![col(0), case(vec![Arc::clone(&inner), ai(&col(3))])]);
    let step = exact(&[root]).remove(0);
    assert!(Arc::ptr_eq(&step.expr, &inner));
    let reached = step.where_reached(Arc::clone(&inner), DataType::Boolean);
    for row in rows() {
        let mut seen = HashSet::new();
        let value = eval(&reached, &row, &mut seen);
        let runs = row[0] == Some(true);
        assert_eq!(value, if runs { row[1] } else { None }, "{row:?}");
        assert_eq!(seen.contains(&Arc::as_ptr(&inner)), runs, "{row:?}");
    }

    let step = Step {
        guard: None,
        ..step
    };
    assert!(Arc::ptr_eq(
        &step.where_reached(Arc::clone(&inner), DataType::Boolean),
        &inner
    ));
}

#[test]
fn a_random_value_that_decides_nothing_stays_where_it_is() {
    let call = ai(&col(3));
    let root = case(vec![col(0), Arc::clone(&call), random(&col(1))]);
    assert!(only(root, &call).is_some());
}

#[test]
fn a_function_body_keeps_its_ansi_mode() {
    let call = ai(&col(3));
    let root = in_mode(true, case(vec![col(0), Arc::clone(&call)]));
    let steps = exact(&[case(vec![col(1), root])]);
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].ansi, Some(true));
    // Only the condition inside the body is evaluated in its mode.
    let guard = steps[0].guard.as_ref().unwrap().to_string();
    assert_eq!(guard.matches("eval_mode(ansi=true").count(), 1, "{guard}");

    let error = next_steps(&[Arc::clone(&call), in_mode(true, call)]).unwrap_err();
    assert!(error.to_string().contains("two ANSI modes"), "{error}");
}

#[test]
fn a_call_in_a_lambda_is_refused() {
    let lambda = Arc::new(Expr::new(ExprNode::Lambda {
        params: vec![column(0)],
        body: ai(&col(0)),
    }));
    let error = next_steps(&[lambda]).unwrap_err();
    assert!(error.to_string().contains("inside a lambda"), "{error}");
}

#[test]
fn two_calls_that_wait_for_each_other_give_no_step() {
    let (a, b) = (ai(&col(2)), ai(&col(3)));
    let one = case(vec![col(0), case(vec![Arc::clone(&a), Arc::clone(&b)])]);
    let two = case(vec![col(1), case(vec![b, a])]);
    let roots = [one, two];
    assert!(next_steps(&roots).unwrap().is_empty());
    assert!(roots.iter().all(|r| has_ai_call(r)));
}

#[test]
fn deeply_shared_branches_stay_small() {
    let call = ai(&col(3));
    let mut root = Arc::clone(&call);
    for _ in 0..60 {
        root = case(vec![col(0), Arc::clone(&root), root]);
    }
    let steps = next_steps(&[root]).unwrap();
    assert_eq!(steps.len(), 1);
    // Every row reaches it, so whatever guard is left must be true on every row.
    if let Some(guard) = &steps[0].guard {
        for row in rows() {
            assert_eq!(eval(guard, &row, &mut HashSet::new()), Some(true));
        }
    }
}

#[test]
fn a_replaced_node_stays_shared_between_expressions() {
    let first = ai(&col(0));
    let outer = ai(&first);
    let roots = [
        predicate(Builtin::Not, vec![Arc::clone(&outer)]),
        predicate(Builtin::IsNotNull, vec![outer]),
    ];
    let roots = replaced(&roots, &[(first, column(1))]).unwrap();
    assert_eq!(exact(&roots).len(), 1);
}
