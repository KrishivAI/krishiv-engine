// SPDX-License-Identifier: Apache-2.0
//! The canonical encoding and the structural hash (ADR 0003 #6, owner
//! decisions 3 and 4).
//!
//! The canonical encoding is a byte string written field by field with
//! fixed tags, little-endian fixed-width integers and length-prefixed
//! strings, so it is the same on every platform, toolchain and process.
//! It leaves out origins (spans, `plan_id`s). It starts with
//! [`ENCODING_VERSION`] and [`crate::IR_VERSION`]; a change to the layout
//! bumps the version. A layout change is a change to an existing node's bytes: a new node kind
//! takes a new tag and leaves every existing plan's encoding as it was, so it does not bump it.
//!
//! It never holds secret plaintext (ADR 0038). A `secret('scope', 'key')`
//! reference is encoded as its scope and key. An inline secret, given as an
//! option or found inside a URL option, is encoded as its keyed fingerprint
//! ([`krishiv_common::secret::SecretString::fingerprint`]): plans that differ
//! only in an inline secret get different keys, but the fingerprint key is
//! random per process, so the keys of such plans (only those) differ
//! between processes. That is intended: another credential may mean other
//! data or permissions, and a cache entry must not outlive its process's
//! view of it.
//!
//! A `plan_id` reference (`df["a"]`) is encoded by where its candidate
//! targets are, relative to the operator that holds the reference: every
//! relation carrying that `plan_id` in the operator's subtree (Spark
//! resolves DataFrame columns in that subtree), as a carrier record that
//! mirrors the subtree's shape and marks each carrier. A reference inside a
//! subquery with no carrier there is looked up in the subtrees of the
//! enclosing operators, innermost first, and encoded as (levels out,
//! carriers). A reference found nowhere is encoded by order of first
//! appearance among the operator's unfound references. So consistently
//! renumbered plans encode the same, and two plans with equal encodings
//! resolve every reference alike under any rule that depends only on where
//! the carriers are (the nearest one, or an error when there are several).
//!
//! A recursive loop's id (`UnionLoop` / `UnionLoopRef`, taken by lowering from a process-wide counter) is
//! encoded by order of first appearance in the encoding, as the normalized cache hash does, so two lowerings
//! of one recursive query encode the same. The numbering is one-to-one within a plan, so distinct loops stay
//! distinct. An unresolved call encodes its `sql_operator` (version 14): a SQL `a > b` and a Spark Connect
//! function `>` analyze differently when an argument is a star.
//! An aggregate encodes its map-order boundary (`unsorted_map_keys_from`, version 15): where a distinct
//! argument that holds a map keeps its entry order instead of being sorted.
//! A scan encodes its variant requests (version 16).
//!
//! Plans and expressions can share subtrees through `Arc` (a DAG), so the
//! encoding is a canonical DAG rather than an expanded tree: one record per
//! distinct relation or expression (its own fields, with child references
//! as record indices), records in post-order of first appearance, equal
//! records stored once. Structurally equal plans have equal encodings
//! however their subtrees are shared.
//!
//! Cost: records and digests are linear in the distinct nodes. Encoding a
//! `plan_id` reference walks only the part of the referencing operator's
//! subtree that holds a carrier of that id: each relation keeps a bit set of
//! the ids carried below it (one word-wise merge per distinct relation), and
//! subtrees without the id are skipped. A chain of N operators each
//! referencing the previous one, the common PySpark `withColumn`/`df["x"]`
//! shape, is then O(N) walks plus O(N²/64) bit-set words; references whose
//! carriers sit deep under the operator still walk down to them. A benchmark
//! tracks the chain case.
//!
//! The structural hash is a Merkle hash: each record's digest is XXH3-128
//! (seeded with [`ENCODING_VERSION`]) of its own fields with child
//! references replaced by the children's digests. Every subtree's key is
//! computed once, bottom-up.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use krishiv_common::secret::{OptionValue, SecretUrl, SecretValue, UrlPart};
use twox_hash::XxHash3_128;

use crate::{BoundColumn, CteRef, Scan};
use crate::{
    CastMode, ColumnRef, DayTimeField, Expr, ExprNode, FieldOp, FunctionCall, Grouping,
    JoinCondition, JoinKind, Literal, LogicalPlan, NullOrdering, Plan, PlanId, PlanNode,
    ReadSource, ResolvedExpr, ResolvedFunction, SortDirection, SqlArgs, Star, SubqueryKind,
    YearMonthField,
};

mod approx_nearest;
mod time_travel;
mod variant;

/// The version of the canonical encoding layout.
pub const ENCODING_VERSION: u16 = 17;

/// The tag that starts a plan node's encoding: one per node kind, never
/// reused (`plan_tags_are_unique`). A new kind takes the next number; a
/// changed number bumps [`ENCODING_VERSION`].
pub(crate) fn plan_tag(node: &PlanNode) -> u8 {
    match node {
        PlanNode::Read(_) => 1,
        PlanNode::Sql { .. } => 2,
        PlanNode::Scan(_) => 3,
        PlanNode::Project { .. } => 4,
        PlanNode::WithColumns { .. } => 5,
        PlanNode::Filter { .. } => 6,
        PlanNode::Aggregate { .. } => 7,
        PlanNode::Join { .. } => 8,
        PlanNode::Sort { .. } => 9,
        PlanNode::Limit { .. } => 10,
        PlanNode::SubqueryAlias { .. } => 11,
        PlanNode::WithCte { .. } => 12,
        PlanNode::CteRef(_) => 13,
        PlanNode::Shift { .. } => 14,
        PlanNode::OneRowRelation => 15,
        PlanNode::Hint { .. } => 16,
        PlanNode::JoinHint { .. } => 17,
        PlanNode::Union { .. } => 18,
        PlanNode::Distinct { .. } => 19,
        PlanNode::SetOp { .. } => 20,
        PlanNode::ReplicateRows { .. } => 21,
        PlanNode::Offset { .. } => 22,
        PlanNode::Window { .. } => 23,
        PlanNode::Expand { .. } => 24,
        PlanNode::InlineTable { .. } => 25,
        PlanNode::Pivot { .. } => 26,
        PlanNode::Unpivot { .. } => 27,
        PlanNode::TableFunction { .. } => 28,
        PlanNode::Range { .. } => 29,
        PlanNode::PartialAggregate { .. } => 30,
        PlanNode::UnionLoop { .. } => 31,
        PlanNode::UnionLoopRef { .. } => 32,
        PlanNode::Generate { .. } => 33,
        PlanNode::PipeOperator { .. } => 34,
        PlanNode::Repartition { .. } => 35,
        PlanNode::Sample { .. } => 36,
        PlanNode::MapPartitions { .. } => 37,
        PlanNode::GroupMap { .. } => 38,
        PlanNode::CoGroupMap { .. } => 39,
        PlanNode::PythonTableFunction { .. } => 40,
        PlanNode::CollectMetrics { .. } => 41,
        PlanNode::ColumnNames { .. } => 42,
        PlanNode::Tail { .. } => 43,
        PlanNode::MetricViewRead { .. } => 44,
        PlanNode::AsOfJoin { .. } => 45,
        PlanNode::SecurityBarrier { .. } => 46,
        PlanNode::Zip { .. } => 47,
        PlanNode::VectorSearch { .. } => 48,
        PlanNode::KeywordSearch { .. } => 49,
    }
}

/// The tag that starts an expression node's encoding: one per node kind,
/// never reused (`expr_tags_are_unique`). A new kind takes the next unused
/// number; a changed number bumps [`ENCODING_VERSION`].
pub(crate) fn expr_tag(node: &ExprNode) -> u8 {
    match node {
        ExprNode::Column(_) => 1,
        ExprNode::Literal(_) => 2,
        ExprNode::Star(_) => 3,
        ExprNode::Function(_) => 4,
        ExprNode::Cast { .. } => 5,
        ExprNode::Alias { .. } => 6,
        ExprNode::Subquery { .. } => 7,
        ExprNode::Resolved(ResolvedExpr::Column(_)) => 8,
        ExprNode::Resolved(ResolvedExpr::OuterColumn(_)) => 9,
        ExprNode::Resolved(ResolvedExpr::Function(_)) => 10,
        ExprNode::Resolved(ResolvedExpr::Alias { .. }) => 11,
        ExprNode::Window(_) => 12,
        ExprNode::TypedLiteral { .. } => 13,
        ExprNode::Field { .. } => 14,
        ExprNode::Lambda { .. } => 15,
        ExprNode::Resolved(ResolvedExpr::LambdaVar(_)) => 16,
        ExprNode::UpdateFields { .. } => 17,
        ExprNode::Resolved(ResolvedExpr::Field { .. }) => 18,
        ExprNode::Resolved(ResolvedExpr::StateInput { .. }) => 30,
        ExprNode::MultiAlias { .. } => 33,
        ExprNode::Pipe { .. } => 34,
        ExprNode::Collate { .. } => 40,
        ExprNode::StoredField { .. } => 41,
        ExprNode::Resolved(ResolvedExpr::EvalMode { .. }) => 42,
        ExprNode::Resolved(ResolvedExpr::FinalizeState { .. }) => 43,
    }
}

/// A 128-bit structural key of a plan or subtree: XXH3-128 over the
/// canonical encoding (see the module docs). Equal plans, ignoring origins,
/// have equal keys in every process and on every platform, except plans
/// with inline secrets, whose keys hold only within a process. A cache that
/// finds a key confirms the hit with [`Plan::structurally_eq`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StructuralHash(u128);

impl StructuralHash {
    /// The hash value.
    #[must_use]
    pub const fn as_u128(self) -> u128 {
        self.0
    }
}

impl fmt::Display for StructuralHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

impl Plan {
    /// The canonical encoding of the plan, origins excluded: the header,
    /// the records, then the root record's index.
    #[must_use]
    pub fn canonical_encoding(&self) -> Vec<u8> {
        let mut keys = Keys::default();
        let (root, _) = keys.plan(self.root(), &[], 0);
        let mut out = Vec::new();
        out.extend_from_slice(&ENCODING_VERSION.to_le_bytes());
        out.extend_from_slice(&self.ir_version().to_le_bytes());
        put_len(&mut out, keys.records.len());
        for record in &keys.records {
            put_len(&mut out, record.len());
            out.extend_from_slice(record);
        }
        out.extend_from_slice(&root.to_le_bytes());
        out
    }

    /// The structural hash of the plan.
    #[must_use]
    pub fn structural_hash(&self) -> StructuralHash {
        StructuralHash(Keys::default().plan(self.root(), &[], 0).1)
    }

    /// Whether the plans are equal ignoring origins and `plan_id` values:
    /// their canonical encodings are equal.
    #[must_use]
    pub fn structurally_eq(&self, other: &Self) -> bool {
        self.canonical_encoding() == other.canonical_encoding()
    }

    /// [`structurally_eq`](Self::structurally_eq) with attribute ids
    /// compared by position, as Spark's `sameResult` does: each id stands
    /// for the order in which the encoding first meets it, so two
    /// independently resolved `range(0, 3)` plans are equal.
    #[must_use]
    pub fn structurally_eq_modulo_attr_ids(&self, other: &Self) -> bool {
        let encode = |p: &Self| {
            let mut keys = Keys {
                renumber: Some(HashMap::new()),
                ..Keys::default()
            };
            let (root, _) = keys.plan(p.root(), &[], 0);
            (keys.records, root)
        };
        encode(self) == encode(other)
    }

    /// The structural hash of every distinct relation of the main query
    /// (not of subquery plans), in pre-order, root first; a relation shared
    /// by several parents appears once. All are computed in one bottom-up
    /// pass.
    #[must_use]
    pub fn subtree_hashes(&self) -> Vec<(&LogicalPlan, StructuralHash)> {
        let mut keys = Keys::default();
        keys.plan(self.root(), &[], 0);
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let mut stack = vec![&**self.root()];
        let mut next = Vec::new();
        while let Some(p) = stack.pop() {
            if !seen.insert(std::ptr::from_ref(p)) {
                continue;
            }
            if let Some(&(_, digest)) = keys.plans.get(&(std::ptr::from_ref(p), 0)) {
                out.push((p, StructuralHash(digest)));
            }
            p.for_each_child(&mut |c| next.push(&**c));
            stack.extend(next.drain(..).rev());
        }
        out
    }
}

/// A 128-bit identity of every distinct relation under `root` (subquery
/// plans included), by address: relations that are equal field by field,
/// `plan_id`s included (as values) and origins otherwise excluded, get one
/// identity. The analyzer resolves equal relations once, whether or not
/// they share an `Arc`, so equal input keys give equal resolved plans.
pub(crate) fn identity_keys(root: &LogicalPlan) -> HashMap<*const LogicalPlan, u128> {
    let mut keys = Keys {
        absolute: true,
        ..Keys::default()
    };
    keys.plan(root, &[], 0);
    keys.plans
        .into_iter()
        .map(|((p, _), (_, digest))| (p, digest))
        .collect()
}

/// A record's index and digest.
type Key = (u64, u128);

/// The state of one encoding: interned records and memoised keys.
#[derive(Default)]
struct Keys {
    /// The carrier record of a `plan_id` in a subtree; `None` when no
    /// relation in it carries the `plan_id`.
    carriers: HashMap<(*const LogicalPlan, PlanId), Option<Key>>,
    /// Per relation, the bit set of `plan_id`s carried anywhere in its
    /// subtree, so carrier walks skip subtrees that cannot hold the id.
    below: HashMap<*const LogicalPlan, Rc<[u64]>>,
    /// Dense bit index of each carried `plan_id`.
    id_bits: HashMap<PlanId, usize>,
    records: Vec<Vec<u8>>,
    index: HashMap<Vec<u8>, u64>,
    /// Relation keys per (relation, enclosing-operator context).
    plans: HashMap<(*const LogicalPlan, usize), Key>,
    /// Expression keys per (expression, operator pass).
    exprs: HashMap<(*const Expr, usize), Key>,
    /// Contexts and operator passes handed out so far.
    counter: usize,
    /// Identity mode (see [`identity_keys`]): `plan_id`s are encoded as
    /// themselves, not by where their carriers are.
    absolute: bool,
    /// Attribute ids renumbered by first appearance (see
    /// [`Plan::structurally_eq_modulo_attr_ids`]); `None` keeps them as they are.
    renumber: Option<HashMap<u64, u64>>,
    /// Loop ids renumbered by first appearance (always: the raw ids come from a process-wide counter).
    loops: HashMap<u32, u32>,
    /// Whether a relation's subtree (subquery plans included) holds a
    /// `plan_id` reference: only then does its key depend on the enclosing
    /// operators, so a subtree without one is encoded once.
    refs: HashMap<*const LogicalPlan, bool>,
}

/// The operator whose expressions are being encoded.
struct Op<'a> {
    node: &'a LogicalPlan,
    /// Enclosing operators, innermost last (for subquery plans).
    outer: Vec<&'a LogicalPlan>,
    /// `plan_id`s found nowhere, in order of first appearance.
    unbound: Vec<PlanId>,
    pass: usize,
}

impl Keys {
    fn next_id(&mut self) -> usize {
        self.counter += 1;
        self.counter
    }

    /// The carrier record of `id` in the subtree of `p`: whether `p`
    /// carries `id`, then each child's carrier record or "none". It mirrors
    /// the subtree's shape, so it fixes every carrier's position. `None`
    /// when no relation in the subtree carries `id`. Memoised per
    /// (relation, id), and only relations whose subtree holds the id are
    /// visited.
    fn carriers(&mut self, p: &LogicalPlan, id: PlanId) -> Option<Key> {
        let key = (std::ptr::from_ref(p), id);
        if let Some(&found) = self.carriers.get(&key) {
            return found;
        }
        // Pruning only: a subtree without the id yields `None` either way,
        // so the encoding is unchanged.
        if !self.carried_below(p, id) {
            self.carriers.insert(key, None);
            return None;
        }
        let mut children = Vec::new();
        p.for_each_child(&mut |c| children.push(Arc::clone(c)));
        let marks: Vec<Option<Key>> = children.iter().map(|c| self.carriers(c, id)).collect();
        // `carried_below` holds, so `p` carries `id` or some mark is set:
        // the record always marks at least one carrier.
        let carries = p.origin.plan_id == Some(id);
        let mut rec = vec![b'C', u8::from(carries)];
        put_len(&mut rec, marks.len());
        let mut dig = rec.clone();
        for mark in marks {
            match mark {
                None => {
                    rec.push(0);
                    dig.push(0);
                }
                Some((index, digest)) => {
                    rec.push(1);
                    rec.extend_from_slice(&index.to_le_bytes());
                    dig.push(1);
                    dig.extend_from_slice(&digest.to_le_bytes());
                }
            }
        }
        let found = Some(self.intern(rec, &dig));
        self.carriers.insert(key, found);
        found
    }

    /// Whether the subtree of `root` holds a `plan_id` reference, memoised
    /// per relation, without recursion. The walk stops at the first
    /// reference (a hit marks the relations on the path to it), so a chain
    /// of operators that each reference the previous one costs one step per
    /// operator; a subtree without a reference is scanned once.
    fn has_refs(&mut self, root: &LogicalPlan) -> bool {
        use crate::walk::{Node, children};
        if let Some(&known) = self.refs.get(&std::ptr::from_ref(root)) {
            return known;
        }
        let mut stack = vec![(Node::Plan(root), false)];
        let mut next = Vec::new();
        // Expressions finished without a reference (shared ones once).
        let mut clean: HashSet<*const Expr> = HashSet::new();
        while let Some((node, expanded)) = stack.pop() {
            if expanded {
                // Everything below finished without a reference.
                match node {
                    Node::Plan(p) => {
                        self.refs.entry(std::ptr::from_ref(p)).or_insert(false);
                    }
                    Node::Expr(e) => {
                        clean.insert(std::ptr::from_ref(e));
                    }
                }
                continue;
            }
            let hit = match node {
                Node::Plan(p) => self.refs.get(&std::ptr::from_ref(p)).copied(),
                Node::Expr(e) if clean.contains(&std::ptr::from_ref(e)) => Some(false),
                Node::Expr(e) => match &e.node {
                    ExprNode::Column(c) => c.plan_id.is_some().then_some(true),
                    ExprNode::Star(s) => s.plan_id.is_some().then_some(true),
                    _ => None,
                },
            };
            match hit {
                Some(true) => {
                    // The relations being scanned all contain this one.
                    for (n, done) in &stack {
                        if let (Node::Plan(p), true) = (n, done) {
                            self.refs.insert(std::ptr::from_ref(*p), true);
                        }
                    }
                    return true;
                }
                Some(false) => continue,
                None => {}
            }
            children(node, &mut next);
            stack.push((node, true));
            stack.extend(next.drain(..).map(|c| (c, false)));
        }
        self.refs
            .get(&std::ptr::from_ref(root))
            .copied()
            .unwrap_or(false)
    }

    /// Whether any relation in the subtree of `p` carries `id`.
    fn carried_below(&mut self, p: &LogicalPlan, id: PlanId) -> bool {
        let bits = self.ids_below(p);
        self.id_bits
            .get(&id)
            .is_some_and(|&b| bits.get(b / 64).is_some_and(|w| w & (1 << (b % 64)) != 0))
    }

    /// The bit set of `plan_id`s carried in the subtree of `p`, memoised per
    /// relation: one pass over the distinct relations, each merging its
    /// children's sets word by word.
    fn ids_below(&mut self, p: &LogicalPlan) -> Rc<[u64]> {
        let ptr = std::ptr::from_ref(p);
        if let Some(bits) = self.below.get(&ptr) {
            return Rc::clone(bits);
        }
        let mut bits: Vec<u64> = Vec::new();
        if let Some(id) = p.origin.plan_id {
            let next = self.id_bits.len();
            let b = *self.id_bits.entry(id).or_insert(next);
            bits.resize(b / 64 + 1, 0);
            bits[b / 64] |= 1 << (b % 64);
        }
        let mut children = Vec::new();
        p.for_each_child(&mut |c| children.push(Arc::clone(c)));
        for child in &children {
            let theirs = self.ids_below(child);
            if theirs.len() > bits.len() {
                bits.resize(theirs.len(), 0);
            }
            for (word, other) in bits.iter_mut().zip(theirs.iter()) {
                *word |= other;
            }
        }
        let bits: Rc<[u64]> = bits.into();
        self.below.insert(ptr, Rc::clone(&bits));
        bits
    }

    /// Where `id` may point from `op`: (levels out, carrier record) at the
    /// innermost level with a carrier, level 0 being `op` itself.
    fn locate(
        &mut self,
        id: PlanId,
        op: &LogicalPlan,
        outer: &[&LogicalPlan],
    ) -> Option<(usize, Key)> {
        std::iter::once(op)
            .chain(outer.iter().rev().copied())
            .enumerate()
            .find_map(|(level, p)| Some((level, self.carriers(p, id)?)))
    }

    /// The `plan_id`s that `op`'s expressions reference but that are found
    /// nowhere, in order of first appearance.
    fn unbound(&mut self, op: &LogicalPlan, outer: &[&LogicalPlan]) -> Vec<PlanId> {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let mut stack = Vec::new();
        op.for_each_expr(&mut |e| stack.push(&**e));
        stack.reverse();
        let mut next = Vec::new();
        while let Some(e) = stack.pop() {
            if !seen.insert(std::ptr::from_ref(e)) {
                continue;
            }
            let id = match &e.node {
                ExprNode::Column(c) => c.plan_id,
                ExprNode::Star(s) => s.plan_id,
                _ => None,
            };
            if let Some(id) = id
                && !out.contains(&id)
                && self.locate(id, op, outer).is_none()
            {
                out.push(id);
            }
            e.for_each_child(&mut |c| next.push(&**c));
            stack.extend(next.drain(..).rev());
        }
        out
    }

    fn intern(&mut self, record: Vec<u8>, hashed: &[u8]) -> Key {
        let digest = XxHash3_128::oneshot_with_seed(u64::from(ENCODING_VERSION), hashed);
        let index = match self.index.get(&record) {
            Some(&i) => i,
            None => {
                let i = u64::try_from(self.records.len()).unwrap_or(u64::MAX);
                self.records.push(record.clone());
                self.index.insert(record, i);
                i
            }
        };
        (index, digest)
    }

    /// The key of relation `p` under the enclosing operators `outer`
    /// (context `ctx`).
    fn plan<'a>(&mut self, p: &'a LogicalPlan, outer: &[&'a LogicalPlan], ctx: usize) -> Key {
        let ctx = if self.has_refs(p) { ctx } else { 0 };
        if let Some(&key) = self.plans.get(&(std::ptr::from_ref(p), ctx)) {
            return key;
        }
        let unbound = if self.absolute {
            Vec::new()
        } else {
            self.unbound(p, outer)
        };
        let op = Op {
            node: p,
            outer: outer.to_vec(),
            unbound,
            pass: self.next_id(),
        };
        let mut enc = Encoder::new(self, &op, b'P');
        enc.plan_fields(p);
        if enc.keys.absolute {
            // The relation's own `plan_id` is part of its identity.
            match p.origin.plan_id {
                None => enc.u8(0),
                Some(id) => {
                    enc.u8(1);
                    enc.i64(id.0);
                }
            }
        }
        let mut children = Vec::new();
        p.for_each_child(&mut |c| children.push(&**c));
        for c in children {
            let key = enc.keys.plan(c, outer, ctx);
            enc.child(key);
        }
        let (record, hashed) = (enc.rec, enc.dig);
        let key = self.intern(record, &hashed);
        self.plans.insert((std::ptr::from_ref(p), ctx), key);
        key
    }

    /// The key of expression `e` of operator `op`.
    fn expr<'a>(&mut self, e: &'a Expr, op: &Op<'a>) -> Key {
        if let Some(&key) = self.exprs.get(&(std::ptr::from_ref(e), op.pass)) {
            return key;
        }
        let mut enc = Encoder::new(self, op, b'E');
        enc.expr_fields(e);
        let (record, hashed) = (enc.rec, enc.dig);
        let key = self.intern(record, &hashed);
        self.exprs.insert((std::ptr::from_ref(e), op.pass), key);
        key
    }
}

/// Writes one record: its own fields, child references as indices in
/// `rec` and as digests in `dig`.
struct Encoder<'k, 'a> {
    keys: &'k mut Keys,
    op: &'k Op<'a>,
    rec: Vec<u8>,
    dig: Vec<u8>,
}

fn put_len(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(&u64::try_from(len).unwrap_or(u64::MAX).to_le_bytes());
}

impl<'k, 'a> Encoder<'k, 'a> {
    fn new(keys: &'k mut Keys, op: &'k Op<'a>, kind: u8) -> Self {
        Self {
            keys,
            op,
            rec: vec![kind],
            dig: vec![kind],
        }
    }

    fn put(&mut self, b: &[u8]) {
        self.rec.extend_from_slice(b);
        self.dig.extend_from_slice(b);
    }

    /// A reference to a child record.
    fn child(&mut self, (index, digest): Key) {
        self.rec.extend_from_slice(&index.to_le_bytes());
        self.dig.extend_from_slice(&digest.to_le_bytes());
    }

    /// A star's `|> SET` assignments (out of line: `expr_fields` recurses,
    /// and its frame must stay small).
    #[inline(never)]
    fn replacements(&mut self, replace: &'a [(String, Arc<Expr>)]) {
        for (name, expr) in replace {
            self.str(name);
            self.expr(expr);
        }
    }

    /// A child expression, as a reference to its record.
    fn expr(&mut self, e: &'a Expr) {
        let key = self.keys.expr(e, self.op);
        self.child(key);
    }

    fn u8(&mut self, v: u8) {
        self.put(&[v]);
    }

    fn bool(&mut self, v: bool) {
        self.u8(u8::from(v));
    }

    fn u32(&mut self, v: u32) {
        self.put(&v.to_le_bytes());
    }

    fn i64(&mut self, v: i64) {
        self.put(&v.to_le_bytes());
    }

    fn len(&mut self, len: usize) {
        self.put(&u64::try_from(len).unwrap_or(u64::MAX).to_le_bytes());
    }

    fn str(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }

    /// A function's identity in a key: its canonical name, never a registry
    /// id (see `FunctionId`), and for a UDF its version, so a re-registered
    /// UDF never shares a key with the version it replaced. Kept out of line
    /// so the recursive expression encoder's frame stays small.
    #[inline(never)]
    fn function_id(&mut self, id: &crate::FunctionId) {
        self.str(id.name());
        match id {
            crate::FunctionId::Udf { version, .. } => self.u32(*version),
            crate::FunctionId::PythonUdf {
                version,
                eval_type,
                thread_safe,
                ..
            } => {
                // A tag no Rust UDF key has, so the two never share a key.
                self.u32(u32::MAX);
                self.u32(*version);
                self.u32(eval_type.code().unsigned_abs());
                self.u32(u32::from(*thread_safe));
            }
            _ => {}
        }
    }

    /// A relation node's Python UDF and its declared result columns.
    fn python_udf(&mut self, udf: &crate::PythonUdfRef, output: &[BoundColumn]) {
        self.function_id(&udf.function_id());
        self.len(output.len());
        output.iter().for_each(|c| self.bound(c));
    }

    fn bytes(&mut self, b: &[u8]) {
        self.len(b.len());
        self.put(b);
    }

    fn strs(&mut self, v: &[String]) {
        self.len(v.len());
        v.iter().for_each(|s| self.str(s));
    }

    fn options(&mut self, m: &BTreeMap<String, OptionValue>) {
        self.len(m.len());
        for (k, v) in m {
            self.str(k);
            self.option_value(v);
        }
    }

    /// A barrier's policy reference: the securable (a path as its option value, so a secret
    /// never enters in plaintext), the principal key and the version.
    fn policy(&mut self, p: &crate::PolicyRef) {
        match &p.securable {
            crate::analyzer::Securable::Path(v) => {
                self.u8(1);
                self.option_value(v);
            }
            other => {
                self.u8(0);
                self.str(&other.to_string());
            }
        }
        self.str(&p.principal.to_string());
        self.put(&p.version.to_le_bytes());
    }

    /// An option value or path: a plain value as itself, a reference as its
    /// (scope, key), an inline secret (alone or inside a URL) as its keyed
    /// fingerprint, never its plaintext (ADR 0038).
    fn option_value(&mut self, v: &OptionValue) {
        match v {
            OptionValue::Plain(s) => {
                self.u8(1);
                self.str(s);
            }
            OptionValue::Secret(SecretValue::Reference { scope, key }) => {
                self.u8(2);
                self.str(scope);
                self.str(key);
            }
            OptionValue::Secret(SecretValue::Inline(s)) => {
                self.u8(3);
                self.put(&s.fingerprint());
            }
            OptionValue::Url(url) => {
                self.u8(4);
                self.len(url.parts().len());
                for part in url.parts() {
                    match part {
                        UrlPart::Text(s) => {
                            self.u8(1);
                            self.str(s);
                        }
                        UrlPart::Secret(s) => {
                            self.u8(2);
                            self.put(&s.fingerprint());
                        }
                    }
                }
            }
        }
    }

    /// An Arrow schema as names, Spark types and nullability (never data).
    fn arrow_schema(&mut self, schema: &arrow_schema::Schema) {
        self.len(schema.fields().len());
        for f in schema.fields() {
            self.str(f.name());
            self.str(&crate::local::type_text(f));
            self.bool(f.is_nullable());
        }
    }

    fn data_type(&mut self, t: &krishiv_types::DataType) {
        self.str(&t.simple_string());
    }

    /// A nested literal's type without loss: `simple_string` drops
    /// nullability, comments and fields past the 25th, which `Literal::eq`
    /// keeps. Bounded by `DataType::MAX_NESTING_DEPTH`.
    fn lossless_type(&mut self, t: &krishiv_types::DataType) {
        use krishiv_types::DataType;
        match t {
            DataType::Array(a) => {
                self.u8(1);
                self.bool(a.contains_null());
                self.lossless_type(a.element_type());
            }
            DataType::Map(m) => {
                self.u8(2);
                self.bool(m.value_contains_null());
                self.lossless_type(m.key_type());
                self.lossless_type(m.value_type());
            }
            DataType::Struct(st) => {
                self.u8(3);
                self.len(st.fields().len());
                for f in st.fields() {
                    self.str(f.name());
                    self.bool(f.nullable());
                    // The map is ordered by key, so its debug text is stable.
                    let md = f.metadata();
                    self.str(&if md.is_empty() {
                        String::new()
                    } else {
                        format!("{:?}", md.as_map())
                    });
                    self.lossless_type(f.data_type());
                }
            }
            leaf => {
                self.u8(0);
                self.data_type(leaf);
            }
        }
    }

    fn exprs(&mut self, v: &'a [Arc<Expr>]) {
        self.len(v.len());
        v.iter().for_each(|e| self.expr(e));
    }

    /// An unresolved struct update, out of line so [`Self::expr_fields`]
    /// keeps its frame: plans at the depth cap must still fit a 2 MiB
    /// stack (see `tests::depth`).
    #[inline(never)]
    fn update_fields(&mut self, e: &'a Expr) {
        if let ExprNode::UpdateFields { base, ops } = &e.node {
            self.expr(base);
            self.len(ops.len());
            for op in ops {
                match op {
                    FieldOp::With { name, value } => {
                        self.u8(1);
                        self.str(name);
                        self.expr(value);
                    }
                    FieldOp::Drop { name } => {
                        self.u8(2);
                        self.str(name);
                    }
                }
            }
        }
    }

    fn plan_fields(&mut self, p: &'a LogicalPlan) {
        self.u8(plan_tag(&p.node));
        match &p.node {
            PlanNode::Read(s) => {
                self.source(s);
            }
            PlanNode::PartialAggregate {
                keys,
                aggregates,
                states,
                merged,
                ..
            } => {
                self.exprs(keys);
                self.exprs(aggregates);
                self.len(states.len());
                for c in states {
                    self.bound(c);
                }
                self.u8(u8::from(*merged));
            }
            PlanNode::Sql { query, args } => {
                self.str(query);
                match args {
                    SqlArgs::None => self.u8(0),
                    SqlArgs::Positional(v) => {
                        self.u8(1);
                        self.exprs(v);
                    }
                    SqlArgs::Named(m) => {
                        self.u8(2);
                        self.len(m.len());
                        for (k, e) in m {
                            self.str(k);
                            self.expr(e);
                        }
                    }
                }
            }
            PlanNode::Scan(Scan {
                source,
                output,
                version,
                variant_requests,
                approx_nearest,
            }) => {
                self.source(source);
                self.len(output.len());
                output.iter().for_each(|c| self.bound(c));
                match version {
                    None => self.u8(0),
                    Some(v) => {
                        self.u8(1);
                        self.i64(v.0);
                    }
                }
                self.scan_requests(variant_requests, *approx_nearest);
            }
            PlanNode::Project { exprs, .. } => {
                self.exprs(exprs);
            }
            PlanNode::WithColumns { columns, .. } => {
                self.len(columns.len());
                for (name, e) in columns {
                    self.str(name);
                    self.expr(e);
                }
            }
            PlanNode::Filter { predicate, .. } => {
                self.expr(predicate);
            }
            PlanNode::Aggregate {
                grouping,
                aggregates,
                unsorted_map_keys_from,
                ..
            } => {
                match grouping {
                    Grouping::GroupBy(v) => {
                        self.u8(1);
                        self.exprs(v);
                    }
                    Grouping::Rollup(v) => {
                        self.u8(2);
                        self.exprs(v);
                    }
                    Grouping::Cube(v) => {
                        self.u8(3);
                        self.exprs(v);
                    }
                    Grouping::GroupingSets { exprs, sets } => {
                        self.u8(4);
                        self.exprs(exprs);
                        self.len(sets.len());
                        sets.iter().for_each(|s| self.exprs(s));
                    }
                }
                self.exprs(aggregates);
                match unsorted_map_keys_from {
                    None => self.u8(0),
                    Some(n) => {
                        self.u8(1);
                        self.len(*n);
                    }
                }
            }
            PlanNode::Join {
                kind, condition, ..
            }
            | PlanNode::AsOfJoin {
                kind, condition, ..
            } => {
                let tag: u8 = match kind {
                    JoinKind::Inner => 1,
                    JoinKind::LeftOuter => 2,
                    JoinKind::RightOuter => 3,
                    JoinKind::FullOuter => 4,
                    JoinKind::LeftSemi => 5,
                    JoinKind::LeftAnti => 6,
                    JoinKind::Cross => 7,
                    JoinKind::Existence(_) => 8,
                    JoinKind::Single => 9,
                    JoinKind::LateralInner => 10,
                    JoinKind::LateralLeft => 11,
                };
                self.u8(tag);
                if let JoinKind::Existence(id) = kind {
                    self.attr_id(id.0);
                }
                match condition {
                    JoinCondition::None => self.u8(0),
                    JoinCondition::On(e) => {
                        self.u8(1);
                        self.expr(e);
                    }
                    JoinCondition::Using(cols) => {
                        self.u8(2);
                        self.strs(cols);
                    }
                    JoinCondition::Natural => self.u8(3),
                }
                if let PlanNode::AsOfJoin { as_of, .. } = &p.node {
                    self.expr(&as_of.left);
                    self.expr(&as_of.right);
                    self.u8(match as_of.direction {
                        crate::AsOfDirection::Backward => 1,
                        crate::AsOfDirection::Forward => 2,
                        crate::AsOfDirection::Nearest => 3,
                    });
                    self.bool(as_of.allow_exact);
                    self.bool(as_of.as_written);
                    self.bool(as_of.distance_on_every_pair);
                    for e in [&as_of.tolerance, &as_of.distance] {
                        match e {
                            None => self.u8(0),
                            Some(t) => {
                                self.u8(1);
                                self.expr(t);
                            }
                        }
                    }
                    match &as_of.sort {
                        None => self.u8(0),
                        Some((l, r)) => {
                            self.u8(1);
                            self.expr(l);
                            self.expr(r);
                        }
                    }
                }
            }
            PlanNode::Sort { order, global, .. } => {
                self.bool(*global);
                self.orders(order);
            }
            PlanNode::Limit { limit, .. } | PlanNode::Tail { limit, .. } => {
                self.expr(limit);
            }
            PlanNode::SubqueryAlias { alias, columns, .. } => {
                self.str(alias);
                self.strs(columns);
            }
            PlanNode::WithCte { ctes, .. } => {
                self.len(ctes.len());
                ctes.iter().for_each(|c| self.str(&c.name));
            }
            PlanNode::CteRef(CteRef {
                name,
                source,
                output,
            }) => {
                self.str(name);
                self.len(source.len());
                source.iter().for_each(|id| self.attr_id(id.0));
                self.len(output.len());
                output.iter().for_each(|c| self.bound(c));
            }
            PlanNode::Shift { offset, .. } => {
                self.put(&offset.to_le_bytes());
            }
            PlanNode::Hint { name, params, .. } => {
                self.str(name);
                self.exprs(params);
            }
            // Only the tag.
            PlanNode::OneRowRelation
            | PlanNode::PipeOperator { .. }
            | PlanNode::Zip { .. }
            | PlanNode::Distinct { .. } => {}
            PlanNode::Repartition { exprs, .. } => self.exprs(exprs),
            PlanNode::ColumnNames { op, .. } => match op {
                crate::ColumnNamesOp::ToDf(names) => {
                    self.u8(0);
                    self.strs(names);
                }
                crate::ColumnNamesOp::Rename(pairs) => {
                    self.u8(1);
                    self.len(pairs.len());
                    for (from, to) in pairs {
                        self.str(from);
                        self.str(to);
                    }
                }
                crate::ColumnNamesOp::Drop { names, columns } => {
                    self.u8(2);
                    self.strs(names);
                    self.strs(columns);
                }
                crate::ColumnNamesOp::Deduplicate { subset } => {
                    self.u8(6);
                    self.strs(subset);
                }
                crate::ColumnNamesOp::DropNa {
                    subset,
                    min_non_nulls,
                } => {
                    self.u8(3);
                    self.strs(subset);
                    match min_non_nulls {
                        Some(n) => {
                            self.u8(1);
                            self.u32(*n);
                        }
                        None => self.u8(0),
                    }
                }
                crate::ColumnNamesOp::Replace { cols, pairs } => {
                    self.u8(5);
                    self.strs(cols);
                    self.exprs(pairs);
                }
                crate::ColumnNamesOp::FillNa { cols, values } => {
                    self.u8(4);
                    self.strs(cols);
                    self.exprs(values);
                }
            },
            PlanNode::CollectMetrics { name, metrics, .. } => {
                self.str(name);
                self.exprs(metrics);
            }
            PlanNode::MetricViewRead {
                name,
                dimensions,
                measures,
                output,
                ansi,
                ..
            } => {
                self.strs(name);
                for cols in [dimensions, measures] {
                    self.len(cols.len());
                    for c in cols {
                        self.str(&c.name);
                        self.expr(&c.expr);
                        // Lossless: two reads whose column types differ only in nested
                        // nullability, comments or fields are different plans.
                        self.lossless_type(&c.data_type);
                        self.u8(u8::from(c.nullable));
                    }
                }
                self.len(output.len());
                for c in output {
                    self.put(&c.id.0.to_le_bytes());
                    self.str(&c.name);
                    self.lossless_type(&c.data_type);
                    self.bool(c.nullable);
                }
                self.u8(match ansi {
                    None => 0,
                    Some(false) => 1,
                    Some(true) => 2,
                });
            }
            PlanNode::JoinHint { strategy, .. } => {
                self.str(strategy.name());
            }
            PlanNode::SecurityBarrier { policy, .. } => self.policy(policy),
            PlanNode::Union {
                inputs,
                by_name,
                allow_missing_columns,
            } => {
                self.len(inputs.len());
                self.u8(u8::from(*by_name));
                self.u8(u8::from(*allow_missing_columns));
            }
            PlanNode::SetOp { op, all, .. } => {
                self.u8(match op {
                    crate::SetOperation::Intersect => 0,
                    crate::SetOperation::Except => 1,
                });
                self.u8(u8::from(*all));
            }
            PlanNode::ReplicateRows { count, .. } => {
                self.expr(count);
            }
            PlanNode::Sample { bounds, seed, .. } => {
                self.i64(bounds.lower.to_bits().cast_signed());
                self.i64(bounds.upper.to_bits().cast_signed());
                self.bool(seed.is_some());
                self.i64(seed.unwrap_or(0));
            }
            PlanNode::Offset { offset, .. } => {
                self.expr(offset);
            }
            PlanNode::KeywordSearch {
                column,
                words,
                stats,
                top_k,
                exact,
                output,
                ..
            } => {
                self.expr(column);
                self.strs(words);
                self.expr(stats);
                self.i64(i64::from(*top_k));
                self.bool(*exact);
                self.bound(output);
            }
            PlanNode::VectorSearch {
                column,
                query,
                top_k,
                exact,
                output,
                ..
            } => {
                self.expr(column);
                self.len(query.0.len());
                for v in query.0.iter() {
                    self.i64(i64::from(v.to_bits()));
                }
                self.i64(i64::from(*top_k));
                self.bool(*exact);
                self.bound(output);
            }
            PlanNode::Window {
                exprs,
                partition_by,
                order_by,
                ..
            } => {
                self.exprs(exprs);
                self.exprs(partition_by);
                self.orders(order_by);
            }
            PlanNode::Expand {
                projections,
                output,
                ..
            } => {
                self.len(projections.len());
                projections.iter().for_each(|p| self.exprs(p));
                self.len(output.len());
                output.iter().for_each(|c| self.bound(c));
            }
            PlanNode::InlineTable { rows, columns } => {
                self.len(rows.len());
                rows.iter().for_each(|r| self.exprs(r));
                self.strs(columns);
            }
            PlanNode::Pivot {
                pivot_columns,
                values,
                aggregates,
                ..
            } => {
                self.exprs(pivot_columns);
                self.len(values.len());
                for v in values {
                    self.exprs(&v.exprs);
                    self.u8(u8::from(v.alias.is_some()));
                    if let Some(alias) = &v.alias {
                        self.str(alias);
                    }
                }
                self.exprs(aggregates);
            }
            PlanNode::Unpivot {
                value_columns,
                name_column,
                column_sets,
                include_nulls,
                ..
            } => {
                self.strs(value_columns);
                self.str(name_column);
                self.len(column_sets.len());
                for s in column_sets {
                    self.exprs(&s.columns);
                    self.u8(u8::from(s.alias.is_some()));
                    if let Some(alias) = &s.alias {
                        self.str(alias);
                    }
                }
                self.u8(u8::from(*include_nulls));
            }
            PlanNode::UnionLoop {
                id,
                max_level,
                limit,
                output,
                ..
            } => {
                self.loop_id(*id);
                match limit {
                    None => self.u8(0),
                    Some(n) => {
                        self.u8(1);
                        self.put(&n.to_le_bytes());
                    }
                }
                match max_level {
                    None => self.u8(0),
                    Some(n) => {
                        self.u8(1);
                        self.put(&n.to_le_bytes());
                    }
                }
                self.len(output.len());
                output.iter().for_each(|c| self.bound(c));
            }
            PlanNode::UnionLoopRef { id, output } => {
                self.loop_id(*id);
                self.len(output.len());
                output.iter().for_each(|c| self.bound(c));
            }
            PlanNode::Generate {
                kind,
                outer,
                arg,
                output,
                names,
                qualifier,
                ..
            } => {
                self.u8(match kind {
                    crate::GeneratorKind::Explode => 0,
                    crate::GeneratorKind::PosExplode => 1,
                    crate::GeneratorKind::Inline => 2,
                    crate::GeneratorKind::VariantExplode => 3,
                    crate::GeneratorKind::PythonUdtf => 4,
                });
                self.u8(u8::from(*outer));
                self.expr(arg);
                self.len(output.len());
                output.iter().for_each(|c| self.bound(c));
                self.strs(names);
                match qualifier {
                    None => self.u8(0),
                    Some(q) => {
                        self.u8(1);
                        self.str(q);
                    }
                }
            }
            PlanNode::TableFunction { name, args } => {
                self.str(name);
                self.exprs(args);
            }
            PlanNode::MapPartitions {
                udf,
                output,
                barrier,
                ..
            } => {
                self.python_udf(udf, output);
                self.u8(u8::from(*barrier));
            }
            PlanNode::GroupMap {
                keys, udf, output, ..
            } => {
                self.exprs(keys);
                self.python_udf(udf, output);
            }
            PlanNode::CoGroupMap {
                left_keys,
                right_keys,
                udf,
                output,
                ..
            } => {
                self.exprs(left_keys);
                self.exprs(right_keys);
                self.python_udf(udf, output);
            }
            PlanNode::PythonTableFunction {
                args,
                table_arg,
                udf,
                output,
                lateral,
                analyzed,
            } => {
                self.exprs(args);
                match table_arg {
                    None => self.u8(0),
                    Some(t) => {
                        self.u8(1);
                        self.exprs(&t.partition_by);
                        self.orders(&t.order_by);
                        self.u8(u8::from(t.single_partition));
                        self.exprs(&t.select);
                        self.len(t.position);
                        match &t.name {
                            None => self.u8(0),
                            Some(n) => {
                                self.u8(1);
                                self.str(n);
                            }
                        }
                    }
                }
                self.python_udf(udf, output);
                self.u8(u8::from(lateral.is_some()));
                match analyzed {
                    None => self.u8(0),
                    Some(bytes) => {
                        self.u8(1);
                        self.bytes(bytes);
                    }
                }
            }
            PlanNode::Range {
                start,
                end,
                step,
                num_slices,
                output,
            } => {
                self.i64(*start);
                self.i64(*end);
                self.i64(*step);
                match num_slices {
                    None => self.u8(0),
                    Some(n) => {
                        self.u8(1);
                        self.put(&n.to_le_bytes());
                    }
                }
                self.bound(output);
            }
        }
    }

    fn orders(&mut self, order: &'a [crate::SortOrder]) {
        self.len(order.len());
        for o in order {
            self.u8(match o.direction {
                SortDirection::Ascending => 1,
                SortDirection::Descending => 2,
            });
            self.u8(match o.nulls {
                NullOrdering::NullsFirst => 1,
                NullOrdering::NullsLast => 2,
            });
            self.expr(&o.expr);
        }
    }

    fn frame_bound(&mut self, b: &'a crate::FrameBound) {
        match b {
            crate::FrameBound::UnboundedPreceding => self.u8(1),
            crate::FrameBound::CurrentRow => self.u8(2),
            crate::FrameBound::UnboundedFollowing => self.u8(3),
            crate::FrameBound::Offset(e) => {
                self.u8(4);
                self.expr(e);
            }
        }
    }

    fn source(&mut self, s: &'a ReadSource) {
        match s {
            ReadSource::Table {
                name,
                options,
                time_travel,
            } => {
                // Tag 1 stays byte-identical for a read of the current
                // version; one with a time-travel clause is tag 5 (tag-1
                // fields, then the clause).
                self.u8(if time_travel.is_some() { 5 } else { 1 });
                self.strs(name);
                self.options(options);
                if let Some(t) = time_travel {
                    self.time_travel(t);
                }
            }
            ReadSource::Local(l) => {
                self.u8(3);
                self.put(l.relation().hash.as_bytes());
                self.arrow_schema(l.schema());
                self.len(l.batches());
                self.put(&l.rows().to_le_bytes());
            }
            ReadSource::Files {
                format,
                paths,
                options,
                schema,
                time_travel,
            } => {
                // Tag 2 stays byte-identical for a read that infers; a
                // declared schema is tag 4 (tag-2 fields, then the schema).
                // With a time-travel clause they are 6 and 7 (their fields,
                // then the clause).
                self.u8(match (schema.is_some(), time_travel.is_some()) {
                    (false, false) => 2,
                    (true, false) => 4,
                    (false, true) => 6,
                    (true, true) => 7,
                });
                self.str(format);
                self.len(paths.len());
                paths.iter().for_each(|p| self.option_value(p));
                self.options(options);
                if let Some(schema) = schema {
                    self.lossless_type(&krishiv_types::DataType::Struct(schema.clone()));
                }
                if let Some(t) = time_travel {
                    self.time_travel(t);
                }
            }
            ReadSource::Connector { .. } => self.connector(s),
        }
    }

    /// Encodes a loop id by order of first meeting (#1193).
    fn loop_id(&mut self, raw: u32) {
        let next = u32::try_from(self.keys.loops.len()).unwrap_or(u32::MAX);
        let id = *self.keys.loops.entry(raw).or_insert(next);
        self.put(&id.to_le_bytes());
    }

    /// Encodes an attribute id: raw, or by order of first meeting when ids are compared by position.
    fn attr_id(&mut self, raw: u64) {
        let id = match &mut self.keys.renumber {
            Some(seen) => {
                let next = seen.len() as u64;
                *seen.entry(raw).or_insert(next)
            }
            None => raw,
        };
        self.put(&id.to_le_bytes());
    }

    fn bound(&mut self, c: &BoundColumn) {
        self.attr_id(c.id.0);
        self.str(&c.name);
        self.data_type(&c.data_type);
        self.bool(c.nullable);
    }

    /// Encodes where `id` points (see the module docs).
    fn plan_ref(&mut self, id: Option<PlanId>) {
        let Some(id) = id else {
            return self.u8(0);
        };
        if self.keys.absolute {
            self.u8(4);
            return self.i64(id.0);
        }
        match self.keys.locate(id, self.op.node, &self.op.outer) {
            Some((0, carriers)) => {
                self.u8(1);
                self.child(carriers);
            }
            Some((level, carriers)) => {
                self.u8(2);
                self.len(level);
                self.child(carriers);
            }
            None => {
                let k = self
                    .op
                    .unbound
                    .iter()
                    .position(|&u| u == id)
                    .unwrap_or(usize::MAX);
                self.u8(3);
                self.len(k);
            }
        }
    }

    fn call(&mut self, args: &'a [Arc<Expr>], distinct: bool, filter: Option<&'a Arc<Expr>>) {
        self.exprs(args);
        self.bool(distinct);
        match filter {
            None => self.u8(0),
            Some(e) => {
                self.u8(1);
                self.expr(e);
            }
        }
    }

    /// The `WITHIN GROUP` orderings of a call node, as a length prefix
    /// (empty for almost every node). Takes the node (already bound by
    /// the caller) rather than the orderings so `expr_fields` grows no
    /// new local on its recursive path: a plan at `MAX_DEPTH` must
    /// survive this encoding on a 2 MiB stack.
    fn call_within_group(&mut self, e: &'a Expr) {
        // Both call sites are function arms, so this always matches;
        // the fallback keeps the helper total without growing the
        // callers' frames.
        let (ExprNode::Function(FunctionCall { within_group, .. })
        | ExprNode::Resolved(ResolvedExpr::Function(ResolvedFunction { within_group, .. }))) =
            &e.node
        else {
            return;
        };
        if within_group.is_empty() {
            self.len(0);
        } else {
            self.orders(within_group);
        }
    }

    fn expr_fields(&mut self, e: &'a Expr) {
        self.u8(expr_tag(&e.node));
        match &e.node {
            ExprNode::Column(ColumnRef {
                name,
                plan_id,
                by_identifier,
            }) => {
                self.strs(name);
                self.plan_ref(*plan_id);
                self.u8(u8::from(*by_identifier));
            }
            ExprNode::Literal(v) => {
                self.literal(v);
            }
            ExprNode::Star(Star {
                qualifier,
                except,
                replace,
                position,
                regex,
                plan_id,
            }) => {
                self.strs(qualifier);
                self.len(except.len());
                except.iter().for_each(|path| self.strs(path));
                self.plan_ref(*plan_id);
                // Only a replacing star writes more, so the encoding of
                // every other plan is unchanged.
                if !replace.is_empty() {
                    self.len(replace.len());
                    self.replacements(replace);
                }
                if let Some(n) = position {
                    self.len(*n);
                }
                if let Some(r) = regex {
                    self.str(r);
                }
            }
            ExprNode::Function(FunctionCall {
                name,
                qualifier,
                args,
                arg_names,
                distinct,
                filter,
                sql_operator,
                within_group: _,
            }) => {
                self.str(name);
                self.strs(qualifier);
                self.len(arg_names.len());
                for n in arg_names {
                    match n {
                        None => self.u8(0),
                        Some(n) => {
                            self.u8(1);
                            self.str(n);
                        }
                    }
                }
                match sql_operator {
                    None => self.u8(0),
                    Some(pretty) => {
                        self.u8(1);
                        self.str(pretty);
                    }
                }
                self.call(args, *distinct, filter.as_ref());
                self.call_within_group(e);
            }
            ExprNode::StoredField { expr, comment } => {
                self.u8(41);
                match comment {
                    None => self.u8(0),
                    Some(c) => {
                        self.u8(1);
                        self.str(c);
                    }
                }
                self.expr(expr);
            }
            ExprNode::Collate {
                expr,
                collation,
                name,
            } => {
                self.u8(40);
                self.str(&collation.name());
                self.str(name);
                self.expr(expr);
            }
            ExprNode::Cast { expr, to, mode } => {
                self.data_type(to);
                self.u8(match mode {
                    CastMode::Default => 1,
                    CastMode::Legacy => 2,
                    CastMode::Ansi => 3,
                    CastMode::Try => 4,
                });
                self.expr(expr);
            }
            ExprNode::Alias { expr, name } => {
                self.str(name);
                self.expr(expr);
            }
            ExprNode::Pipe { expr, clause } => {
                self.u8(match clause {
                    crate::PipeClause::Extend => 0,
                    crate::PipeClause::Set => 1,
                    crate::PipeClause::Aggregate => 2,
                });
                self.expr(expr);
            }
            ExprNode::MultiAlias { expr, names } => {
                self.len(names.len());
                names.iter().for_each(|n| self.str(n));
                self.expr(expr);
            }
            ExprNode::Subquery { kind, plan } => {
                match kind {
                    SubqueryKind::Scalar => self.u8(1),
                    SubqueryKind::Exists => self.u8(2),
                    SubqueryKind::In(values) => {
                        self.u8(3);
                        self.exprs(values);
                    }
                    SubqueryKind::Table(t) => {
                        self.u8(4);
                        self.exprs(&t.partition_by);
                        self.orders(&t.order_by);
                        self.u8(u8::from(t.single_partition));
                    }
                }
                let mut outer = self.op.outer.clone();
                outer.push(self.op.node);
                let ctx = if self.keys.absolute {
                    0
                } else {
                    self.keys.next_id()
                };
                let key = self.keys.plan(plan, &outer, ctx);
                self.child(key);
            }
            // The tag tells the two apart.
            ExprNode::Resolved(
                ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c) | ResolvedExpr::LambdaVar(c),
            ) => {
                self.bound(c);
            }
            ExprNode::Resolved(ResolvedExpr::Function(ResolvedFunction {
                id,
                kind,
                args,
                distinct,
                filter,
                data_type,
                nullable,
                // Follows from the identity (see `ResolvedFunction`).
                ..
            })) => {
                self.function_id(id);
                self.u8(kind.code());
                self.data_type(data_type);
                self.bool(*nullable);
                self.call(args, *distinct, filter.as_ref());
                self.call_within_group(e);
            }
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => {
                self.bound(output);
                self.expr(expr);
            }
            ExprNode::Resolved(ResolvedExpr::EvalMode {
                ansi,
                expr,
                data_type,
                nullable,
            }) => {
                self.bool(*ansi);
                self.data_type(data_type);
                self.bool(*nullable);
                self.expr(expr);
            }
            ExprNode::Lambda { params, body } => {
                self.len(params.len());
                params.iter().for_each(|c| self.bound(c));
                self.expr(body);
            }
            ExprNode::Window(crate::WindowExpr { function, window }) => {
                self.expr(function);
                match window {
                    crate::WindowSpecRef::Named(name) => {
                        self.u8(1);
                        self.str(name);
                    }
                    crate::WindowSpecRef::Spec(spec) => {
                        self.u8(2);
                        self.exprs(&spec.partition_by);
                        self.orders(&spec.order_by);
                        match &spec.frame {
                            None => self.u8(0),
                            Some(f) => {
                                self.u8(match f.units {
                                    crate::FrameUnits::Rows => 1,
                                    crate::FrameUnits::Range => 2,
                                });
                                self.frame_bound(&f.lower);
                                self.frame_bound(&f.upper);
                            }
                        }
                    }
                }
            }
            ExprNode::TypedLiteral { kind, value } => {
                self.u8(match kind {
                    crate::TypedLiteralKind::Date => 1,
                    crate::TypedLiteralKind::Timestamp => 2,
                    crate::TypedLiteralKind::TimestampNtz => 3,
                    crate::TypedLiteralKind::TimestampLtz => 4,
                    crate::TypedLiteralKind::Time => 5,
                });
                self.str(value);
            }
            ExprNode::Field { base, name } => {
                self.str(name);
                self.expr(base);
            }
            ExprNode::Resolved(ResolvedExpr::StateInput { columns, raw_type }) => {
                self.data_type(raw_type);
                self.exprs(columns);
            }
            // The call's arguments and `FILTER` are empty: the states carry
            // them. `WITHIN GROUP` is encoded as for a plain call (as the
            // cache key does); `deterministic` follows from the identity.
            ExprNode::Resolved(ResolvedExpr::FinalizeState {
                function,
                columns,
                raw_type,
            }) => {
                let ResolvedFunction {
                    id,
                    kind,
                    distinct,
                    within_group,
                    data_type,
                    nullable,
                    ..
                } = &**function;
                self.function_id(id);
                self.u8(kind.code());
                self.data_type(data_type);
                self.bool(*nullable);
                self.bool(*distinct);
                if within_group.is_empty() {
                    self.len(0);
                } else {
                    self.orders(within_group);
                }
                self.data_type(raw_type);
                self.exprs(columns);
            }
            ExprNode::Resolved(ResolvedExpr::Field {
                base,
                ordinal,
                name,
                data_type,
                nullable,
            }) => {
                self.str(name);
                self.len(*ordinal);
                self.data_type(data_type);
                self.bool(*nullable);
                self.expr(base);
            }
            ExprNode::UpdateFields { .. } => self.update_fields(e),
        }
    }

    fn literal(&mut self, v: &Literal) {
        match v {
            Literal::Null(t) => {
                self.u8(1);
                match t {
                    None => self.u8(0),
                    Some(t) => {
                        self.u8(1);
                        self.data_type(t);
                    }
                }
            }
            Literal::Boolean(b) => {
                self.u8(2);
                self.bool(*b);
            }
            Literal::Byte(x) => {
                self.u8(3);
                self.put(&x.to_le_bytes());
            }
            Literal::Short(x) => {
                self.u8(4);
                self.put(&x.to_le_bytes());
            }
            Literal::Integer(x) => {
                self.u8(5);
                self.put(&x.to_le_bytes());
            }
            Literal::Long(x) => {
                self.u8(6);
                self.i64(*x);
            }
            Literal::Float(x) => {
                self.u8(7);
                self.u32(x.to_bits());
            }
            Literal::Double(x) => {
                self.u8(8);
                self.put(&x.to_bits().to_le_bytes());
            }
            Literal::Decimal {
                unscaled,
                data_type,
            } => {
                self.u8(9);
                self.put(&unscaled.to_le_bytes());
                self.u8(data_type.precision());
                self.u8(data_type.scale());
            }
            // A URL's credentials enter as keyed fingerprints, like an
            // option's (see the module docs).
            Literal::String(s) => match SecretUrl::parse(s) {
                Some(url) => {
                    self.u8(17);
                    self.option_value(&OptionValue::Url(url));
                }
                None => {
                    self.u8(10);
                    self.str(s);
                }
            },
            Literal::Binary(b) => {
                self.u8(11);
                self.bytes(b);
            }
            Literal::Map(pairs) => {
                self.u8(18);
                self.len(pairs.len());
                for (k, v) in pairs {
                    self.str(k);
                    self.str(v);
                }
            }
            Literal::Date(d) => {
                self.u8(12);
                self.put(&d.to_le_bytes());
            }
            Literal::Timestamp(us) => {
                self.u8(13);
                self.i64(*us);
            }
            Literal::TimestampNtz(us) => {
                self.u8(14);
                self.i64(*us);
            }
            Literal::YearMonthInterval { months, start, end } => {
                self.u8(15);
                self.put(&months.to_le_bytes());
                for f in [start, end] {
                    self.u8(match f {
                        YearMonthField::Year => 1,
                        YearMonthField::Month => 2,
                    });
                }
            }
            Literal::DayTimeInterval { micros, start, end } => {
                self.u8(16);
                self.i64(*micros);
                for f in [start, end] {
                    self.u8(match f {
                        DayTimeField::Day => 1,
                        DayTimeField::Hour => 2,
                        DayTimeField::Minute => 3,
                        DayTimeField::Second => 4,
                    });
                }
            }
            Literal::CalendarInterval {
                months,
                days,
                micros,
            } => {
                self.u8(19);
                self.put(&months.to_le_bytes());
                self.put(&days.to_le_bytes());
                self.i64(*micros);
            }
            // Nested values: the type, then the values (the type bounds the
            // depth, `Literal::array` and friends check it).
            Literal::Array {
                data_type,
                elements,
            } => {
                self.u8(20);
                self.lossless_type(&krishiv_types::DataType::Array(Arc::clone(data_type)));
                self.len(elements.len());
                for e in elements {
                    self.literal(e);
                }
            }
            Literal::KeyValueMap { data_type, entries } => {
                self.u8(21);
                self.lossless_type(&krishiv_types::DataType::Map(Arc::clone(data_type)));
                self.len(entries.len());
                for (k, v) in entries {
                    self.literal(k);
                    self.literal(v);
                }
            }
            Literal::Struct { data_type, fields } => {
                self.u8(22);
                self.lossless_type(&krishiv_types::DataType::Struct((**data_type).clone()));
                self.len(fields.len());
                for f in fields {
                    self.literal(f);
                }
            }
        }
    }
}
