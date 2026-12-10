// SPDX-License-Identifier: Apache-2.0

//! Variant pushdown into Parquet scans (design 0.4-VS1 §3; Spark 4.2's
//! `PushVariantIntoScan`): the `variant_get`, `try_variant_get` and casts of a
//! variant of a Parquet file scan (a column, or a field of struct columns)
//! become fields the scan decodes ([`krishiv_io::VariantRequest`]), so the
//! variant is read as the struct of those fields and the uses read struct
//! fields instead. A struct holding a variant that is read whole keeps that
//! variant as it is (rebuilding the struct around it would cost the whole
//! variant anyway).
//!
//! An operation is a `Project` over `Filter`s over the scan (pass one) or,
//! with no `Project` above, `Filter`s over the scan (pass two, where the whole
//! variant is also requested and a `Project` puts the variant columns back).
//! A scan that already carries requests is never rewritten again.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_io::{ColumnPath, VariantField, VariantFieldKind, VariantRequest};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, CastMode, Expr, ExprNode, FunctionId, Literal, LogicalPlan,
    PlanNode, ReadSource, ResolvedExpr, Scan,
};
use krishiv_types::{DataType, StructField, StructType};

use crate::Statistics;
use crate::dag;

/// The time zone of a whole-variant request (Spark's `fullVariant`).
const FULL_VARIANT_ZONE: &str = "UTC";

/// Rewrites every eligible operation of `root`; `time_zone` is the session
/// time zone the casts run in, `stats` says which tables read requests
/// ([`Statistics::reads_variant_requests`]).
pub(crate) fn push(
    root: Arc<LogicalPlan>,
    time_zone: &str,
    stats: Option<&dyn Statistics>,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let outer = outer_columns(&root);
    let root = dag::rewrite_up(root, &mut |p| {
        Ok(at_project(&p, time_zone, stats, &outer).unwrap_or(p))
    })?;
    dag::rewrite_up(root, &mut |p| {
        Ok(at_filter(&p, time_zone, stats, &outer).unwrap_or(p))
    })
}

/// The attributes any subquery of `root` reads as outer columns. A scan with
/// such a column is never rewritten: the reference is neither collected nor
/// retyped (expression walks do not enter subquery plans), so a rewrite would
/// leave it typed `VARIANT` over a struct. Spark never meets it (its
/// subqueries are joins by then), so the operation is left as it is (design
/// 0.4-VS1 §3 item 1). The whole plan is searched, not the operation's own
/// filters: the rewrite runs bottom-up, so a `Filter` with the subquery above
/// a shorter `Filter` chain is seen only after that chain was rewritten.
fn outer_columns(root: &Arc<LogicalPlan>) -> crate::expr::Attrs {
    let mut out = crate::expr::Attrs::default();
    let mut seen = crate::expr::AddrSet::<LogicalPlan>::default();
    let mut stack = vec![root];
    while let Some(p) = stack.pop() {
        if !seen.insert(Arc::as_ptr(p)) {
            continue;
        }
        p.for_each_expr(&mut |e| crate::expr::outer_columns_into(e, &mut out));
        p.for_each_child(&mut |c| stack.push(c));
    }
    out
}

/// `Project` over `Filter`s over an eligible scan, rewritten.
fn at_project(
    p: &Arc<LogicalPlan>,
    time_zone: &str,
    stats: Option<&dyn Statistics>,
    outer: &crate::expr::Attrs,
) -> Option<Arc<LogicalPlan>> {
    let PlanNode::Project { input, exprs } = &p.node else {
        return None;
    };
    let (filters, scan) = chain(input, stats)?;
    if correlated(scan, outer) {
        return None;
    }
    let mut requests = Requests::new(scan, time_zone, true)?;
    for e in exprs.iter().chain(&filters) {
        requests.collect(e);
    }
    if requests.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(exprs.len());
    for e in exprs {
        let new = requests.rewrite(e);
        if Arc::ptr_eq(&new, e) {
            out.push(new);
            continue;
        }
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { .. }) => out.push(new),
            ExprNode::Resolved(ResolvedExpr::Column(c)) => out.push(alias(new, c.clone())),
            // An item that is neither names no attribute to keep.
            _ => return None,
        }
    }
    let below = requests.rebuild(input);
    Some(Arc::new(LogicalPlan::new(PlanNode::Project {
        input: below,
        exprs: out,
    })))
}

/// `Filter`s over an eligible scan with no `Project` above, rewritten under a
/// `Project` that returns the variant columns as they were.
fn at_filter(
    p: &Arc<LogicalPlan>,
    time_zone: &str,
    stats: Option<&dyn Statistics>,
    outer: &crate::expr::Attrs,
) -> Option<Arc<LogicalPlan>> {
    if !matches!(p.node, PlanNode::Filter { .. }) {
        return None;
    }
    let (filters, scan) = chain(p, stats)?;
    if correlated(scan, outer) {
        return None;
    }
    // The scan's own columns are the output, so a struct holding a variant
    // is read whole: only top-level variants are pushed (Spark's rule drops
    // the nested ones for that reason).
    let mut requests = Requests::new(scan, time_zone, false)?;
    let whole: Vec<Slot> = requests.slots.keys().cloned().collect();
    for slot in &whole {
        let full = requests.full();
        requests.add(slot, full);
    }
    let before = requests.field_count();
    for e in &filters {
        requests.collect(e);
    }
    if requests.field_count() == before {
        return None;
    }
    let exprs = scan
        .output
        .iter()
        .map(|c| {
            let column = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
                c.clone(),
            ))));
            if requests.rewrites(c.id) {
                alias(requests.rewrite(&column), c.clone())
            } else {
                column
            }
        })
        .collect();
    let below = requests.rebuild(p);
    Some(Arc::new(LogicalPlan::new(PlanNode::Project {
        input: below,
        exprs,
    })))
}

/// The predicates of the `Filter`s from `p` down to an eligible scan, and the
/// scan.
fn chain<'a>(
    p: &'a Arc<LogicalPlan>,
    stats: Option<&dyn Statistics>,
) -> Option<(Vec<Arc<Expr>>, &'a Scan)> {
    let mut filters = Vec::new();
    let mut at = p;
    loop {
        match &at.node {
            PlanNode::Filter { input, predicate } => {
                filters.push(Arc::clone(predicate));
                at = input;
            }
            PlanNode::Scan(scan) if eligible(scan, stats) => return Some((filters, scan)),
            _ => return None,
        }
    }
}

/// Whether a subquery reads a column of `scan` as an outer column (see
/// [`outer_columns`]).
fn correlated(scan: &Scan, outer: &crate::expr::Attrs) -> bool {
    scan.output.iter().any(|c| outer.contains(&c.id))
}

/// A scan of Parquet files (read by path, or a table whose provider reads
/// requests) with a variant column, top level or inside structs, and no
/// requests yet.
fn eligible(scan: &Scan, stats: Option<&dyn Statistics>) -> bool {
    let reads = match &scan.source {
        ReadSource::Files { format, .. } => format.eq_ignore_ascii_case("parquet"),
        _ => stats.is_some_and(|s| s.reads_variant_requests(scan)),
    };
    reads
        && scan.variant_requests.is_empty()
        && scan.output.iter().any(|c| holds_variant(&c.data_type))
}

/// Whether `t` is a variant or a struct with one at some depth (Spark's
/// `addVariantFields` walks structs only, never arrays or maps).
fn holds_variant(t: &DataType) -> bool {
    match t {
        DataType::Variant => true,
        DataType::Struct(s) => s.fields().iter().any(|f| holds_variant(f.data_type())),
        _ => false,
    }
}

/// `expr AS output` (keeping the attribute id).
fn alias(expr: Arc<Expr>, output: BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
        expr,
        output,
    })))
}

/// A variant of a scan: its column and the struct field ordinals from the
/// column to it (empty for a top-level variant column), Spark's
/// `(ExprId, Seq[Int])` key.
type Slot = (AttrId, Vec<usize>);

/// The struct path `e` is (Spark's `StructPath`): a column, or fields of
/// fields of one; the column and the ordinals.
fn struct_path(e: &Expr) -> Option<(&BoundColumn, Vec<usize>)> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some((c, Vec::new())),
        ExprNode::Resolved(ResolvedExpr::Field { base, ordinal, .. }) => {
            let (c, mut path) = struct_path(base)?;
            path.push(*ordinal);
            Some((c, path))
        }
        _ => None,
    }
}

/// What reading one expression does to the requests, applied in reading
/// order once the walk ends.
enum Seen {
    /// Field `f` of a variant.
    Field(Slot, VariantField),
    /// A struct read whole: the variants in it (`path` a prefix of theirs)
    /// are no longer pushed (Spark rebuilds no struct around them).
    Whole(AttrId, Vec<usize>),
    /// A null test of a struct holding a variant.
    Nullness,
}

/// The fields requested of each variant of one scan.
struct Requests<'a> {
    scan: &'a Scan,
    time_zone: &'a str,
    /// Per pushed variant, its distinct fields in first-seen order.
    slots: HashMap<Slot, Vec<VariantField>>,
    /// Whether an `isnull`/`isnotnull` of a path holding a variant was seen:
    /// it requests no field but reads the struct's nullness, so a rewrite
    /// with no field (the placeholder struct) still pays.
    nullness: bool,
}

impl<'a> Requests<'a> {
    /// The variants of `scan`: top-level ones, and with `nested` those inside
    /// structs too.
    fn new(scan: &'a Scan, time_zone: &'a str, nested: bool) -> Option<Self> {
        fn walk(
            id: AttrId,
            t: &DataType,
            path: &mut Vec<usize>,
            nested: bool,
            out: &mut HashMap<Slot, Vec<VariantField>>,
        ) {
            match t {
                DataType::Variant => {
                    out.insert((id, path.clone()), Vec::new());
                }
                DataType::Struct(s) if nested => {
                    for (i, f) in s.fields().iter().enumerate() {
                        path.push(i);
                        walk(id, f.data_type(), path, nested, out);
                        path.pop();
                    }
                }
                _ => {}
            }
        }
        let mut slots = HashMap::new();
        for c in &scan.output {
            walk(c.id, &c.data_type, &mut Vec::new(), nested, &mut slots);
        }
        (!slots.is_empty()).then_some(Self {
            scan,
            time_zone,
            slots,
            nullness: false,
        })
    }

    /// Nothing read from a variant: no field and no nullness test.
    fn is_empty(&self) -> bool {
        self.field_count() == 0 && !self.nullness
    }

    fn field_count(&self) -> usize {
        self.slots.values().map(Vec::len).sum()
    }

    /// Whether column `id` keeps a pushed variant.
    fn rewrites(&self, id: AttrId) -> bool {
        self.slots.keys().any(|(c, _)| *c == id)
    }

    /// The whole variant (Spark's `fullVariant`).
    fn full(&self) -> VariantField {
        field("$", DataType::Variant, true, FULL_VARIANT_ZONE)
    }

    /// Adds `f` to `slot` when the slot is still pushed.
    fn add(&mut self, slot: &Slot, f: VariantField) {
        if let Some(fields) = self.slots.get_mut(slot)
            && !fields.contains(&f)
        {
            fields.push(f);
        }
    }

    /// The pushed variant `e` is.
    fn slot_of(&self, e: &Expr) -> Option<Slot> {
        let (c, path) = struct_path(e)?;
        let slot = (c.id, path);
        self.slots.contains_key(&slot).then_some(slot)
    }

    /// The variant and field `e` reads, when it is one of the arms; with the
    /// variant's expression.
    fn matched<'e>(&self, e: &'e Expr) -> Option<(Slot, VariantField, &'e Arc<Expr>)> {
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Function(f)) => {
                let FunctionId::Registry { name, .. } = &f.id else {
                    return None;
                };
                let strict = match name.as_str() {
                    "variant_get" => true,
                    "try_variant_get" => false,
                    _ => return None,
                };
                let arg = f.args.first()?;
                let slot = self.slot_of(arg)?;
                let ExprNode::Literal(Literal::String(path)) = &f.args.get(1)?.node else {
                    return None;
                };
                Some((
                    slot,
                    field(path, f.data_type.clone(), strict, self.time_zone),
                    arg,
                ))
            }
            ExprNode::Cast { expr, to, mode } => {
                let slot = self.slot_of(expr)?;
                let strict = !matches!(mode, CastMode::Try);
                Some((slot, field("$", to.clone(), strict, self.time_zone), expr))
            }
            _ => None,
        }
    }

    /// The struct path `e` tests for `NULL` (`isnull`/`isnotnull` of any
    /// struct path, Spark's `IsNull(StructPath)` arm): it requests no field
    /// and drops no variant, and the rewritten struct is `NULL` exactly where
    /// the value it replaces is.
    fn null_test(e: &Expr) -> Option<&Arc<Expr>> {
        let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node else {
            return None;
        };
        match (&f.id, f.args.as_slice()) {
            (FunctionId::Builtin(Builtin::IsNull | Builtin::IsNotNull), [a])
                if struct_path(a).is_some() =>
            {
                Some(a)
            }
            _ => None,
        }
    }

    /// Records the fields `e` reads (Spark's `collectRequestedFields`).
    fn collect(&mut self, e: &Arc<Expr>) {
        let mut seen = Vec::new();
        let Ok(_) = Arc::clone(e).transform_down_pruned(&mut |x: Arc<Expr>| {
            if let Some(a) = Self::null_test(&x) {
                if let Some((c, path)) = struct_path(a)
                    && self
                        .slots
                        .keys()
                        .any(|(id, p)| *id == c.id && p.starts_with(&path))
                {
                    seen.push(Seen::Nullness);
                }
                return Ok::<_, Infallible>((x, false));
            }
            if let Some((slot, f, _)) = self.matched(&x) {
                seen.push(Seen::Field(slot, f));
                return Ok((x, false));
            }
            if let Some((c, path)) = struct_path(&x) {
                let slot = (c.id, path);
                if self.slots.contains_key(&slot) {
                    seen.push(Seen::Field(slot, self.full()));
                } else {
                    seen.push(Seen::Whole(slot.0, slot.1));
                }
                return Ok((x, false));
            }
            Ok((x, true))
        });
        for s in seen {
            match s {
                Seen::Field(slot, f) => self.add(&slot, f),
                Seen::Whole(id, path) => self
                    .slots
                    .retain(|(c, p), _| *c != id || !p.starts_with(&path)),
                Seen::Nullness => self.nullness = true,
            }
        }
    }

    /// `e` reading the fields of the rewritten scan (every field it reads
    /// already collected); `e` itself when it reads none (Spark's
    /// `rewriteExpr`).
    fn rewrite(&self, e: &Arc<Expr>) -> Arc<Expr> {
        let Ok(out) = Arc::clone(e).transform_down_pruned(&mut |x: Arc<Expr>| {
            if let Some(a) = Self::null_test(&x) {
                let ExprNode::Resolved(ResolvedExpr::Function(f)) = &x.node else {
                    return Ok::<_, Infallible>((x, false));
                };
                let arg = self.retype(a);
                if Arc::ptr_eq(&arg, a) {
                    return Ok((x, false));
                }
                let mut f = f.clone();
                f.args = vec![arg];
                let out = Expr {
                    node: ExprNode::Resolved(ResolvedExpr::Function(f)),
                    origin: x.origin,
                };
                return Ok((Arc::new(out), false));
            }
            if let Some((slot, f, arg)) = self.matched(&x) {
                return Ok((self.read(&slot, &f, arg).unwrap_or(x), false));
            }
            if struct_path(&x).is_some() {
                let new = match self.slot_of(&x) {
                    Some(slot) => self.read(&slot, &self.full(), &x),
                    None => None,
                };
                return Ok((new.unwrap_or_else(|| self.retype(&x)), false));
            }
            Ok((x, true))
        });
        out
    }

    /// Field `f` of the rewritten variant at `path_expr` (the struct path to
    /// `slot`).
    fn read(&self, slot: &Slot, f: &VariantField, path_expr: &Arc<Expr>) -> Option<Arc<Expr>> {
        let ordinal = self.slots.get(slot)?.iter().position(|g| g == f)?;
        Some(Arc::new(Expr::new(ExprNode::Resolved(
            ResolvedExpr::Field {
                base: self.retype(path_expr),
                ordinal,
                name: ordinal.to_string(),
                data_type: f.data_type.clone(),
                nullable: true,
            },
        ))))
    }

    /// The struct path `e` over the rewritten column, each step typed as the
    /// scan now returns it; `e` itself when its column is not rewritten.
    fn retype(&self, e: &Arc<Expr>) -> Arc<Expr> {
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) if self.rewrites(c.id) => Arc::new(Expr {
                node: ExprNode::Resolved(ResolvedExpr::Column(self.struct_column(c))),
                origin: e.origin,
            }),
            ExprNode::Resolved(ResolvedExpr::Field {
                base,
                ordinal,
                name,
                data_type,
                nullable,
            }) => {
                let new_base = self.retype(base);
                if Arc::ptr_eq(&new_base, base) {
                    return Arc::clone(e);
                }
                let data_type = match base_type(&new_base) {
                    Some(DataType::Struct(s)) => s
                        .fields()
                        .get(*ordinal)
                        .map_or_else(|| data_type.clone(), |f| f.data_type().clone()),
                    _ => data_type.clone(),
                };
                Arc::new(Expr {
                    node: ExprNode::Resolved(ResolvedExpr::Field {
                        base: new_base,
                        ordinal: *ordinal,
                        name: name.clone(),
                        data_type,
                        nullable: *nullable,
                    }),
                    origin: e.origin,
                })
            }
            _ => Arc::clone(e),
        }
    }

    /// Column `c` as the scan returns it.
    fn struct_column(&self, c: &BoundColumn) -> BoundColumn {
        BoundColumn {
            data_type: self.new_type(c.id, &c.data_type, &mut Vec::new()),
            ..c.clone()
        }
    }

    /// Type `t` at `path` of column `id` with each pushed variant replaced by
    /// the struct of its fields (Spark's `rewriteType`).
    fn new_type(&self, id: AttrId, t: &DataType, path: &mut Vec<usize>) -> DataType {
        match t {
            DataType::Variant => match self.slots.get(&(id, path.clone())) {
                Some(fields) => struct_type(fields),
                None => t.clone(),
            },
            DataType::Struct(s) => DataType::Struct(StructType::new(
                s.fields().iter().enumerate().map(|(i, f)| {
                    path.push(i);
                    let data_type = self.new_type(id, f.data_type(), path);
                    path.pop();
                    StructField::new(f.name(), data_type, f.nullable())
                        .with_metadata(f.metadata().clone())
                }),
            )),
            _ => t.clone(),
        }
    }

    /// The requests of column `c` in field order: one per pushed variant,
    /// named by the field names from the column to it.
    fn requests_of(&self, c: &BoundColumn, out: &mut Vec<VariantRequest>) {
        fn walk(
            r: &Requests<'_>,
            id: AttrId,
            t: &DataType,
            path: &mut Vec<usize>,
            names: &mut Vec<String>,
            out: &mut Vec<VariantRequest>,
        ) {
            match t {
                DataType::Variant => {
                    if let Some(fields) = r.slots.get(&(id, path.clone())) {
                        out.push(VariantRequest {
                            column: ColumnPath(names.clone()),
                            fields: fields.clone(),
                        });
                    }
                }
                DataType::Struct(s) => {
                    for (i, f) in s.fields().iter().enumerate() {
                        path.push(i);
                        names.push(f.name().to_owned());
                        walk(r, id, f.data_type(), path, names, out);
                        names.pop();
                        path.pop();
                    }
                }
                _ => {}
            }
        }
        walk(
            self,
            c.id,
            &c.data_type,
            &mut Vec::new(),
            &mut vec![c.name.clone()],
            out,
        );
    }

    /// `p` (`Filter`s over the scan) over the scan with the requests.
    fn rebuild(&self, p: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
        match &p.node {
            PlanNode::Filter { input, predicate } => {
                let predicate = self.rewrite(predicate);
                let input = self.rebuild(input);
                Arc::new(LogicalPlan::new(PlanNode::Filter { input, predicate }))
            }
            _ => {
                let mut scan = self.scan.clone();
                let mut requests = Vec::new();
                for c in &mut scan.output {
                    if self.rewrites(c.id) {
                        self.requests_of(c, &mut requests);
                        *c = self.struct_column(c);
                    }
                }
                scan.variant_requests = requests;
                Arc::new(LogicalPlan::new(PlanNode::Scan(scan)))
            }
        }
    }
}

/// The type of a struct path expression.
fn base_type(e: &Expr) -> Option<&DataType> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(&c.data_type),
        ExprNode::Resolved(ResolvedExpr::Field { data_type, .. }) => Some(data_type),
        _ => None,
    }
}

/// A [`VariantFieldKind::Value`] field.
fn field(path: &str, data_type: DataType, fail_on_error: bool, time_zone: &str) -> VariantField {
    VariantField {
        kind: VariantFieldKind::Value,
        path: path.to_owned(),
        data_type,
        fail_on_error,
        time_zone: time_zone.to_owned(),
    }
}

/// The Spark twin of [`VariantRequest::output_type`]: fields `"0"`, `"1"`,
/// ..., nullable, or the placeholder when there is none.
fn struct_type(fields: &[VariantField]) -> DataType {
    if fields.is_empty() {
        return DataType::Struct(StructType::new([StructField::new(
            krishiv_io::VARIANT_PLACEHOLDER_FIELD,
            DataType::Boolean,
            true,
        )]));
    }
    DataType::Struct(StructType::new(fields.iter().enumerate().map(|(i, f)| {
        StructField::new(i.to_string(), f.data_type.clone(), true)
    })))
}

#[cfg(test)]
#[path = "variant_pushdown/tests.rs"]
mod tests;
