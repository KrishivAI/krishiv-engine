// SPDX-License-Identifier: Apache-2.0
//! XPath 1.0 evaluation over [`Dom`], with Xalan's conversions (the JDK evaluator Spark calls).
//!
//! Node-set work is bounded per evaluation: past [`MAX_WORK`] node visits the evaluation is an error, never a
//! truncated result.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};

use super::dom::{Dom, Kind, NodeId};
use super::expr::{Axis, Expr, Func, Op, Step, Test};

/// Node visits one evaluation may make.
pub(super) const MAX_WORK: usize = 50_000_000;

/// Bytes of string-values one evaluation may build (a string-value copies its whole subtree's text).
pub(super) const MAX_COPIED: usize = 1 << 30;
/// Bytes of string-values one comparison of two node-sets may hold at once.
const MAX_HELD: usize = 64 << 20;

/// An XPath value.
#[derive(Clone, Debug)]
pub(super) enum Val {
    Nodes(Vec<NodeId>),
    Num(f64),
    Str(String),
    Bool(bool),
}

type Res<T> = Result<T, String>;

/// The evaluation state.
pub(super) struct Eval<'a> {
    dom: &'a Dom,
    work: Cell<usize>,
    /// Bytes of string-values built so far.
    copied: Cell<usize>,
}

/// The context of one evaluation step: the node, its position and the size of its list.
#[derive(Clone, Copy)]
struct Ctx {
    node: NodeId,
    pos: i64,
    size: i64,
}

fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}

/// XPath `number(string)` as Xalan does it: only `-`, `.` and digits, then Java's parse.
pub(super) fn str_to_num(s: &str) -> f64 {
    let t = s.trim_matches(|c: char| c <= ' ');
    if t.is_empty()
        || !t
            .chars()
            .all(|c| c == '-' || c == '.' || c.is_ascii_digit())
    {
        return f64::NAN;
    }
    t.parse().unwrap_or(f64::NAN)
}

/// XPath `string(number)` as Xalan's `XNumber.str` writes it: no exponent, `-0` is `0`.
pub(super) fn num_to_str(n: f64) -> String {
    if n.is_nan() {
        "NaN".to_owned()
    } else if n.is_infinite() {
        if n > 0.0 { "Infinity" } else { "-Infinity" }.to_owned()
    } else if n == 0.0 {
        "0".to_owned()
    } else {
        format!("{n}")
    }
}

/// `round` as Xalan does it.
fn round(n: f64) -> f64 {
    if n.is_nan() || n.is_infinite() {
        n
    } else if (-0.5..0.0).contains(&n) {
        -0.0
    } else if n == 0.0 {
        n
    } else {
        (n + 0.5).floor()
    }
}

impl<'a> Eval<'a> {
    pub(super) fn new(dom: &'a Dom) -> Self {
        Self {
            dom,
            work: Cell::new(0),
            copied: Cell::new(0),
        }
    }

    fn spend(&self, n: usize) -> Res<()> {
        self.work.set(self.work.get().saturating_add(n));
        self.check_bounds()
    }

    /// Fails when a bound of the evaluation has been passed, including by a conversion that could not
    /// report it.
    pub(super) fn check_bounds(&self) -> Res<()> {
        if self.work.get() > MAX_WORK {
            return Err("The XPath expression visits too many nodes.".to_owned());
        }
        if self.copied.get() > MAX_COPIED {
            return Err("The XPath expression builds too much text.".to_owned());
        }
        Ok(())
    }

    /// Counts the text a string-value of `id` copies.
    fn charge_text(&self, id: NodeId) {
        let n = self.dom.string_len(id).saturating_add(1);
        self.copied.set(self.copied.get().saturating_add(n));
    }

    /// The string-value of `id`, charged to the copy bound, which is read before the copy is made.
    fn sv(&self, id: NodeId) -> Res<String> {
        self.charge_text(id);
        self.spend(self.dom.walk_len(id))?;
        Ok(self.dom.string_value(id))
    }

    /// The number of the string-value of `id` (one conversion; the text is copied once and charged).
    fn num_of(&self, id: NodeId) -> Res<f64> {
        Ok(str_to_num(&self.sv(id)?))
    }

    /// Evaluates `e` with the document node as the context.
    pub(super) fn run(&mut self, e: &Expr) -> Res<Val> {
        // Xalan's top-level context has no position: `position()` is -1.
        let v = self.eval(
            e,
            Ctx {
                node: 0,
                pos: -1,
                size: 0,
            },
        )?;
        self.check_bounds()?;
        Ok(v)
    }

    // ---- conversions ----

    pub(super) fn to_str(&self, v: &Val) -> String {
        match v {
            Val::Str(s) => s.clone(),
            Val::Num(n) => num_to_str(*n),
            Val::Bool(b) => b.to_string(),
            // A string-value past the copy bound is empty here; the bound stays exceeded and the run fails
            // at its next check.
            Val::Nodes(n) => n
                .first()
                .map_or_else(String::new, |id| self.sv(*id).unwrap_or_default()),
        }
    }

    pub(super) fn to_num(&self, v: &Val) -> f64 {
        match v {
            Val::Num(n) => *n,
            Val::Bool(b) => f64::from(u8::from(*b)),
            Val::Str(s) => str_to_num(s),
            Val::Nodes(_) => str_to_num(&self.to_str(v)),
        }
    }

    pub(super) fn to_bool(v: &Val) -> bool {
        match v {
            Val::Bool(b) => *b,
            Val::Num(n) => *n != 0.0 && !n.is_nan(),
            Val::Str(s) => !s.is_empty(),
            Val::Nodes(n) => !n.is_empty(),
        }
    }

    // ---- expressions ----

    fn eval(&mut self, e: &Expr, cx: Ctx) -> Res<Val> {
        match e {
            Expr::Num(n) => Ok(Val::Num(*n)),
            Expr::Str(s) => {
                // The literal is copied on every evaluation: charge it, so a predicate over millions of nodes is bounded.
                self.copied
                    .set(self.copied.get().saturating_add(s.len().saturating_add(1)));
                self.check_bounds()?;
                Ok(Val::Str(s.clone()))
            }
            Expr::Neg(a) => {
                let v = self.eval(a, cx)?;
                Ok(Val::Num(-self.to_num(&v)))
            }
            Expr::Bin(op, a, b) => self.binary(*op, a, b, cx),
            Expr::Group(a) => self.eval(a, cx),
            Expr::Union(a, b) => {
                let (x, y) = (self.eval(a, cx)?, self.eval(b, cx)?);
                match (x, y) {
                    (Val::Nodes(mut x), Val::Nodes(y)) => {
                        x.extend(y);
                        x.sort_unstable();
                        x.dedup();
                        Ok(Val::Nodes(x))
                    }
                    _ => Err("Can not convert to a NodeList!".to_owned()),
                }
            }
            Expr::Call(f, args) => self.call(*f, args, cx),
            Expr::Filter(base, preds) => {
                let Val::Nodes(nodes) = self.eval(base, cx)? else {
                    return Err("Can not convert to a NodeList!".to_owned());
                };
                let mut cur = nodes;
                for p in preds {
                    cur = self.filter(cur, p)?;
                }
                Ok(Val::Nodes(cur))
            }
            Expr::Path {
                base,
                absolute,
                steps,
            } => {
                let mut cur: Vec<NodeId> = if let Some(b) = base {
                    match self.eval(b, cx)? {
                        Val::Nodes(n) => n,
                        _ => return Err("Can not convert to a NodeList!".to_owned()),
                    }
                } else if *absolute {
                    vec![0]
                } else {
                    vec![cx.node]
                };
                for s in steps {
                    cur = self.step(&cur, s)?;
                }
                Ok(Val::Nodes(cur))
            }
        }
    }

    fn binary(&mut self, op: Op, a: &Expr, b: &Expr, cx: Ctx) -> Res<Val> {
        match op {
            Op::Or => {
                let x = self.eval(a, cx)?;
                if Self::to_bool(&x) {
                    return Ok(Val::Bool(true));
                }
                let y = self.eval(b, cx)?;
                Ok(Val::Bool(Self::to_bool(&y)))
            }
            Op::And => {
                let x = self.eval(a, cx)?;
                if !Self::to_bool(&x) {
                    return Ok(Val::Bool(false));
                }
                let y = self.eval(b, cx)?;
                Ok(Val::Bool(Self::to_bool(&y)))
            }
            Op::Eq | Op::Ne | Op::Lt | Op::Le | Op::Gt | Op::Ge => {
                let (x, y) = (self.eval(a, cx)?, self.eval(b, cx)?);
                Ok(Val::Bool(self.compare(op, &x, &y)?))
            }
            _ => {
                let (x, y) = (self.eval(a, cx)?, self.eval(b, cx)?);
                let (x, y) = (self.to_num(&x), self.to_num(&y));
                Ok(Val::Num(match op {
                    Op::Add => x + y,
                    Op::Sub => x - y,
                    Op::Mul => x * y,
                    Op::Div => x / y,
                    _ => x % y,
                }))
            }
        }
    }

    /// The XPath 1.0 comparison rules (section 3.4).
    fn compare(&mut self, op: Op, x: &Val, y: &Val) -> Res<bool> {
        let rel = |op: Op, a: f64, b: f64| match op {
            Op::Eq => a == b,
            Op::Ne => a != b,
            Op::Lt => a < b,
            Op::Le => a <= b,
            Op::Gt => a > b,
            _ => a >= b,
        };
        let eq_like = matches!(op, Op::Eq | Op::Ne);
        match (x, y) {
            (Val::Nodes(a), Val::Nodes(b)) => {
                if a.is_empty() || b.is_empty() {
                    return Ok(false);
                }
                self.spend(a.len().saturating_mul(b.len()))?;
                let held: usize = b.iter().map(|n| self.dom.string_len(*n)).sum();
                if held > MAX_HELD {
                    return Err("The XPath comparison holds too much text.".to_owned());
                }
                if eq_like {
                    // By set membership: a comparison per pair would read both texts once per pair.
                    let bs: HashSet<String> = b
                        .iter()
                        .map(|n| self.sv(*n))
                        .collect::<Res<HashSet<String>>>()?;
                    for n in a {
                        let s = self.sv(*n)?;
                        // Some text of `b` differs from `s` unless `s` is the only one.
                        let hit = if op == Op::Eq {
                            bs.contains(&s)
                        } else {
                            bs.len() > 1 || !bs.contains(&s)
                        };
                        if hit {
                            return Ok(true);
                        }
                    }
                    return Ok(false);
                }
                // Each side is converted to a number once, not once per pair.
                let bn: Vec<f64> = b
                    .iter()
                    .map(|n| self.num_of(*n))
                    .collect::<Res<Vec<f64>>>()?;
                for n in a {
                    let l = self.num_of(*n)?;
                    if bn.iter().any(|r| rel(op, l, *r)) {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            (Val::Nodes(a), other) | (other, Val::Nodes(a)) => {
                let swapped = matches!(y, Val::Nodes(_)) && !matches!(x, Val::Nodes(_));
                if let Val::Bool(b) = other {
                    let l = !a.is_empty();
                    return Ok(if swapped {
                        cmp_bool(op, *b, l)
                    } else {
                        cmp_bool(op, l, *b)
                    });
                }
                self.spend(a.len())?;
                // A string operand compared by order is converted once.
                let k = match other {
                    Val::Num(k) => *k,
                    Val::Str(t) if !eq_like => str_to_num(t),
                    _ => f64::NAN,
                };
                for n in a {
                    if let Val::Str(t) = other
                        && eq_like
                    {
                        // Compared in place: no copy of a large subtree's text. Texts of one length walk it.
                        if self.dom.string_len(*n) == t.len() {
                            self.spend(self.dom.walk_len(*n))?;
                        }
                        let same = self.dom.string_is(*n, t);
                        if same == (op == Op::Eq) {
                            return Ok(true);
                        }
                        continue;
                    }
                    if !matches!(other, Val::Num(_) | Val::Str(_)) {
                        return Ok(false);
                    }
                    let v = self.num_of(*n)?;
                    let hit = if swapped {
                        rel(op, k, v)
                    } else {
                        rel(op, v, k)
                    };
                    if hit {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            _ => {
                if eq_like {
                    if matches!(x, Val::Bool(_)) || matches!(y, Val::Bool(_)) {
                        return Ok(cmp_bool(op, Self::to_bool(x), Self::to_bool(y)));
                    }
                    if matches!(x, Val::Num(_)) || matches!(y, Val::Num(_)) {
                        return Ok(rel(op, self.to_num(x), self.to_num(y)));
                    }
                    let (s, t) = (self.to_str(x), self.to_str(y));
                    return Ok(if op == Op::Eq { s == t } else { s != t });
                }
                Ok(rel(op, self.to_num(x), self.to_num(y)))
            }
        }
    }

    // ---- steps ----

    /// One location step over the nodes of `from`; the result is in document order, without duplicates.
    fn step(&mut self, from: &[NodeId], s: &Step) -> Res<Vec<NodeId>> {
        let mut out: Vec<NodeId> = Vec::new();
        for &n in from {
            let mut axis = self.axis(s.axis, n)?;
            axis.retain(|&m| self.matches(s.axis, &s.test, m));
            for p in &s.preds {
                axis = self.filter(axis, p)?;
            }
            out.extend(axis);
        }
        out.sort_unstable();
        out.dedup();
        Ok(out)
    }

    /// Keeps the nodes of `list` (in axis order) that satisfy `p`.
    fn filter(&mut self, list: Vec<NodeId>, p: &Expr) -> Res<Vec<NodeId>> {
        let size = i64::try_from(list.len()).unwrap_or(i64::MAX);
        let mut out = Vec::new();
        for (i, n) in list.into_iter().enumerate() {
            self.spend(1)?;
            let pos = i64::try_from(i).unwrap_or(i64::MAX) + 1;
            let v = self.eval(p, Ctx { node: n, pos, size })?;
            let keep = match v {
                Val::Num(k) => k == pos as f64,
                other => Self::to_bool(&other),
            };
            if keep {
                out.push(n);
            }
        }
        Ok(out)
    }

    fn matches(&self, axis: Axis, test: &Test, n: NodeId) -> bool {
        let node = self.dom.node(n);
        let principal = match axis {
            Axis::Attribute => Kind::Attribute,
            Axis::Namespace => Kind::Namespace,
            _ => Kind::Element,
        };
        match test {
            Test::Node => true,
            Test::Any => node.kind == principal,
            // The document is not namespace aware: a name test reads the local part of a qualified name.
            Test::Name(name) => {
                node.kind == principal && node.name.rsplit(':').next() == Some(name.as_str())
            }
            Test::Exact(name) => node.kind == principal && node.name == *name,
            Test::Prefixed => false,
            Test::Text => node.kind == Kind::Text,
            Test::Comment => node.kind == Kind::Comment,
            Test::Pi(target) => {
                node.kind == Kind::Pi && target.as_ref().is_none_or(|t| *t == node.name)
            }
        }
    }

    /// The nodes of an axis from `n`, in the axis's own order (reverse axes nearest first).
    fn axis(&mut self, axis: Axis, n: NodeId) -> Res<Vec<NodeId>> {
        let d = self.dom;
        let node = d.node(n);
        let content = |k: Kind| !matches!(k, Kind::Attribute | Kind::Namespace);
        let out = match axis {
            Axis::Child => node.children.clone(),
            Axis::Attribute => node.attrs.clone(),
            Axis::Namespace => node.namespaces.clone(),
            Axis::This => vec![n],
            Axis::Parent => node.parent.into_iter().collect(),
            Axis::Ancestor | Axis::AncestorOrSelf => {
                let mut v = Vec::new();
                if axis == Axis::AncestorOrSelf {
                    v.push(n);
                }
                let mut cur = node.parent;
                while let Some(p) = cur {
                    v.push(p);
                    cur = d.node(p).parent;
                }
                v
            }
            Axis::Descendant | Axis::DescendantOrSelf => {
                let mut v = Vec::new();
                if axis == Axis::DescendantOrSelf {
                    v.push(n);
                }
                let mut stack: Vec<NodeId> = node.children.iter().rev().copied().collect();
                while let Some(c) = stack.pop() {
                    v.push(c);
                    stack.extend(d.node(c).children.iter().rev());
                }
                v
            }
            Axis::FollowingSibling | Axis::PrecedingSibling => {
                let Some(p) = node.parent.filter(|_| content(node.kind)) else {
                    return Ok(Vec::new());
                };
                let sib = &d.node(p).children;
                // Children are in document order, which is id order.
                let at = sib.binary_search(&n).unwrap_or(0);
                if axis == Axis::FollowingSibling {
                    sib[at + 1..].to_vec()
                } else {
                    sib[..at].iter().rev().copied().collect()
                }
            }
            Axis::Following => {
                self.spend(d.len())?;
                let from = if content(node.kind) {
                    subtree_end(d, n)
                } else {
                    n
                };
                (from + 1..d.len())
                    .filter(|&m| content(d.node(m).kind))
                    .collect()
            }
            Axis::Preceding => {
                self.spend(d.len())?;
                let base = if content(node.kind) {
                    n
                } else {
                    node.parent.unwrap_or(0)
                };
                let mut ancestor_seen = vec![false; base + 1];
                let mut cur = d.node(base).parent;
                while let Some(p) = cur {
                    ancestor_seen[p] = true;
                    cur = d.node(p).parent;
                }
                (0..base)
                    .rev()
                    .filter(|&m| content(d.node(m).kind) && !ancestor_seen[m])
                    .collect()
            }
        };
        self.spend(out.len())?;
        Ok(out)
    }

    // ---- functions ----

    fn nodes_arg(&mut self, args: &[Expr], i: usize, cx: Ctx) -> Res<Vec<NodeId>> {
        match args.get(i) {
            None => Ok(vec![cx.node]),
            Some(a) => match self.eval(a, cx)? {
                Val::Nodes(n) => Ok(n),
                _ => Err("Can not convert to a NodeList!".to_owned()),
            },
        }
    }

    fn str_arg(&mut self, args: &[Expr], i: usize, cx: Ctx) -> Res<String> {
        match args.get(i) {
            None => self.sv(cx.node),
            Some(a) => {
                let v = self.eval(a, cx)?;
                Ok(self.to_str(&v))
            }
        }
    }

    fn num_arg(&mut self, args: &[Expr], i: usize, cx: Ctx) -> Res<f64> {
        match args.get(i) {
            None => self.num_of(cx.node),
            Some(a) => {
                let v = self.eval(a, cx)?;
                Ok(self.to_num(&v))
            }
        }
    }

    #[expect(clippy::too_many_lines, reason = "one arm per XPath core function")]
    fn call(&mut self, f: Func, args: &[Expr], cx: Ctx) -> Res<Val> {
        let d = self.dom;
        Ok(match f {
            Func::Last => Val::Num(cx.size as f64),
            Func::Position => Val::Num(cx.pos as f64),
            Func::Current => Val::Nodes(vec![cx.node]),
            Func::True => Val::Bool(true),
            Func::False => Val::Bool(false),
            Func::Count => Val::Num(self.nodes_arg(args, 0, cx)?.len() as f64),
            Func::Id => {
                // IDs are the values of the attributes the document's DTD declares `ID`. A node-set argument
                // names the IDs in each node's string-value, anything else those in its string.
                let mut found = Vec::new();
                let value = self.eval(&args[0], cx)?;
                // One string at a time: together the string-values of nested nodes can be very large.
                let mut look_up = |text: &str| -> Res<()> {
                    for id in text
                        .split([' ', '\t', '\r', '\n'])
                        .filter(|id| !id.is_empty())
                    {
                        self.spend(1)?;
                        found.extend(d.element_by_id(id));
                    }
                    Ok(())
                };
                match value {
                    Val::Nodes(nodes) => {
                        for n in nodes {
                            look_up(&self.sv(n)?)?;
                        }
                    }
                    v => look_up(&self.to_str(&v))?,
                }
                found.sort_unstable();
                found.dedup();
                Val::Nodes(found)
            }
            Func::LocalName | Func::NamespaceUri | Func::Name => {
                let nodes = self.nodes_arg(args, 0, cx)?;
                let name = nodes
                    .iter()
                    .min()
                    .map_or_else(String::new, |&n| d.node(n).name.clone());
                Val::Str(match f {
                    Func::NamespaceUri => String::new(),
                    Func::LocalName => name.rsplit(':').next().unwrap_or_default().to_owned(),
                    _ => name,
                })
            }
            Func::String => Val::Str(self.str_arg(args, 0, cx)?),
            Func::Concat => {
                let mut s = String::new();
                for i in 0..args.len() {
                    s.push_str(&self.str_arg(args, i, cx)?);
                }
                Val::Str(s)
            }
            Func::StartsWith => Val::Bool(
                self.str_arg(args, 0, cx)?
                    .starts_with(&self.str_arg(args, 1, cx)?),
            ),
            Func::Contains => Val::Bool(
                self.str_arg(args, 0, cx)?
                    .contains(&self.str_arg(args, 1, cx)?),
            ),
            Func::SubstringBefore | Func::SubstringAfter => {
                let (s, t) = (self.str_arg(args, 0, cx)?, self.str_arg(args, 1, cx)?);
                Val::Str(match s.find(&t) {
                    None => String::new(),
                    Some(i) if f == Func::SubstringBefore => s[..i].to_owned(),
                    Some(i) => s[i + t.len()..].to_owned(),
                })
            }
            Func::Substring => {
                let s: Vec<u16> = self.str_arg(args, 0, cx)?.encode_utf16().collect();
                let start = round(self.num_arg(args, 1, cx)?);
                let end = if args.len() > 2 {
                    start + round(self.num_arg(args, 2, cx)?)
                } else {
                    f64::INFINITY
                };
                let picked: Vec<u16> = s
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| {
                        let p = (*i + 1) as f64;
                        p >= start && p < end
                    })
                    .map(|(_, c)| *c)
                    .collect();
                Val::Str(String::from_utf16_lossy(&picked))
            }
            Func::StringLength => {
                Val::Num(self.str_arg(args, 0, cx)?.encode_utf16().count() as f64)
            }
            Func::NormalizeSpace => {
                let s = self.str_arg(args, 0, cx)?;
                Val::Str(
                    s.split(is_space)
                        .filter(|w| !w.is_empty())
                        .collect::<Vec<_>>()
                        .join(" "),
                )
            }
            Func::Translate => {
                let s = self.str_arg(args, 0, cx)?;
                let from = self.str_arg(args, 1, cx)?;
                let to: Vec<char> = self.str_arg(args, 2, cx)?.chars().collect();
                // The first occurrence of a character in `from` decides what it becomes.
                let mut map: HashMap<char, Option<char>> = HashMap::new();
                for (i, f) in from.chars().enumerate() {
                    map.entry(f).or_insert_with(|| to.get(i).copied());
                }
                Val::Str(
                    s.chars()
                        .filter_map(|c| match map.get(&c) {
                            None => Some(c),
                            Some(t) => *t,
                        })
                        .collect(),
                )
            }
            Func::Boolean => Val::Bool(Self::to_bool(&self.eval(&args[0], cx)?)),
            Func::Not => Val::Bool(!Self::to_bool(&self.eval(&args[0], cx)?)),
            Func::Lang => {
                let want = self.str_arg(args, 0, cx)?.to_lowercase();
                let mut cur = Some(cx.node);
                let mut found = false;
                while let Some(n) = cur {
                    if let Some(a) = d
                        .node(n)
                        .attrs
                        .iter()
                        .find(|a| d.node(**a).name == "xml:lang")
                    {
                        let have = d.node(*a).value.to_lowercase();
                        found = have == want
                            || have.strip_prefix(&want).is_some_and(|r| r.starts_with('-'));
                        break;
                    }
                    cur = d.node(n).parent;
                }
                Val::Bool(found)
            }
            Func::Number => Val::Num(self.num_arg(args, 0, cx)?),
            Func::Sum => {
                let nodes = self.nodes_arg(args, 0, cx)?;
                let mut total = 0.0;
                for n in &nodes {
                    total += self.num_of(*n)?;
                }
                Val::Num(total)
            }
            Func::Floor => Val::Num(self.num_arg(args, 0, cx)?.floor()),
            Func::Ceiling => Val::Num(self.num_arg(args, 0, cx)?.ceil()),
            Func::Round => Val::Num(round(self.num_arg(args, 0, cx)?)),
        })
    }
}

/// The highest id in the subtree of `n` (its last descendant, or its own attribute and namespace nodes).
fn subtree_end(d: &Dom, mut n: NodeId) -> NodeId {
    loop {
        let node = d.node(n);
        match node.children.last() {
            Some(&c) => n = c,
            None => {
                let own = node.attrs.iter().chain(&node.namespaces).copied().max();
                return own.map_or(n, |o| o.max(n));
            }
        }
    }
}

fn cmp_bool(op: Op, a: bool, b: bool) -> bool {
    let (a, b) = (f64::from(u8::from(a)), f64::from(u8::from(b)));
    match op {
        Op::Eq => a == b,
        Op::Ne => a != b,
        Op::Lt => a < b,
        Op::Le => a <= b,
        Op::Gt => a > b,
        _ => a >= b,
    }
}
