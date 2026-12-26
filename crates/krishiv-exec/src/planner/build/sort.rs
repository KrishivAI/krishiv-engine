// SPDX-License-Identifier: Apache-2.0
//! Planning of sorts, limits and top-N.

use super::*;

impl<'a> Planner<'a> {
    /// `input` with a column for each sort key that is not one already, and
    /// the keys.
    pub(crate) fn sort_keys(
        &mut self,
        input: Planned,
        order: &[SortOrder],
    ) -> Result<(Planned, Vec<SortKey>)> {
        let exprs: Vec<Arc<Expr>> = order.iter().map(|o| Arc::clone(&o.expr)).collect();
        // Keys calling Python UDFs read the calls' columns of a `PythonEval` below (R1-E-6).
        let (input, exprs) = self.extract_python(input, &exprs)?;
        let input = self.with_columns(input, &exprs)?;
        let keys = order
            .iter()
            .zip(&input.1)
            .map(|(o, column)| {
                let key = match o.direction {
                    SortDirection::Ascending => SortKey::asc(*column),
                    SortDirection::Descending => SortKey::desc(*column),
                };
                key.nulls_first(o.nulls == NullOrdering::NullsFirst)
            })
            .collect();
        Ok((input.0, keys))
    }

    /// `input` with a computed column appended for each of `exprs` that is
    /// not a column of it, and the column of each.
    pub(crate) fn with_columns(
        &mut self,
        input: Planned,
        exprs: &[Arc<Expr>],
    ) -> Result<(Planned, Vec<usize>)> {
        // A vector carrier (design P3-T075) is never handed to an aggregate, window or key as it is stored: it goes
        // through a computed column, where the expression input guard turns it into Spark's plain list.
        let plain = |c: &usize| {
            input
                .stored(*c)
                .is_ok_and(|t| !krishiv_types::arrow::is_vector_carrier(t))
        };
        let computed: Vec<&Expr> = exprs
            .iter()
            .filter(|e| {
                column_of(e)
                    .and_then(|id| input.column(id).ok())
                    .is_none_or(|c| !plain(&c))
            })
            .map(AsRef::as_ref)
            .collect();
        if computed.is_empty() {
            let columns = exprs
                .iter()
                .map(|e| input.column(column_of(e).unwrap_or(AttrId(u64::MAX))))
                .collect::<Result<Vec<_>>>()?;
            return Ok((input, columns));
        }
        let prepared = self.prepare(&computed)?;
        let mut items: Vec<ProjectItemPlan> = (0..input.layout.len())
            .map(|index| ProjectItemPlan::Column { index, name: None })
            .collect();
        let mut layout = input.layout.clone();
        let mut columns = Vec::with_capacity(exprs.len());
        let mut values = prepared.exprs.iter();
        for e in exprs {
            match column_of(e)
                .and_then(|id| input.column(id).ok())
                .filter(plain)
            {
                Some(c) => columns.push(c),
                None => {
                    let value = values.next().ok_or_else(|| internal("key arity"))?;
                    columns.push(items.len());
                    let id = self.fresh_id();
                    items.push(ProjectItemPlan::Expr {
                        name: format!("_key{}", items.len()),
                        expr: Arc::clone(value),
                    });
                    layout.push(id);
                }
            }
        }
        let detail = list(exprs);
        let op = project_op(
            &input.schema,
            &input.layout,
            &items,
            None,
            &self.values(&prepared),
        )?;
        Ok((
            Self::attach(
                input,
                prepared,
                op.schema(),
                layout,
                ("Project", detail),
                |input, layout, subqueries| PhysNode::Project {
                    input,
                    layout,
                    items,
                    nullable: None,
                    subqueries,
                },
            ),
            columns,
        ))
    }

    /// A sort; a global one (`ORDER BY`) needs its input in ranges of the
    /// keys, a local one (`SORT BY`) sorts each partition.
    pub(super) fn sort(
        &mut self,
        input: Planned,
        order: &[SortOrder],
        global: bool,
    ) -> Result<Planned> {
        let (input, keys) = self.sort_keys(input, order)?;
        let input = if global {
            let by = range_keys(&keys, &input.layout)?;
            self.require(input, Distribution::Ordered(&by))?
        } else {
            input
        };
        let schema = sort_op(&input.schema, &keys, None)?.schema();
        let layout = input.layout.clone();
        let sites = input.sites.clone();
        let ordering = OrderKey::of(&keys, &layout).unwrap_or_default();
        let mut planned = input.wrap(
            |input| PhysNode::Sort { input, keys },
            schema,
            layout,
            ("Sort", orders(order)),
        );
        planned.sites = sites;
        planned.ordering = ordering;
        Ok(planned)
    }

    /// `input` cut to its first `n` rows by `keys` in each partition,
    /// shown with `detail`.
    pub(crate) fn local_top_n(
        input: Planned,
        keys: &[SortKey],
        n: u64,
        detail: String,
        bound: Option<FilterId>,
    ) -> Result<Planned> {
        let schema = top_n_op(&input.schema, keys, n)?.schema();
        let layout = input.layout.clone();
        let local = keys.to_vec();
        let mut local = input.wrap(
            |input| PhysNode::TopN {
                input,
                keys: local,
                limit: n,
                bound,
            },
            schema,
            layout,
            ("LocalTopN", detail),
        );
        // A runtime filter below would drop rows the top-N ranks.
        local.sites.clear();
        Ok(local)
    }

    /// `input` cut to `n` rows in each partition.
    pub(crate) fn local_limit(input: Planned, n: u64) -> Planned {
        let schema = Arc::clone(&input.schema);
        let layout = input.layout.clone();
        let mut local = input.wrap(
            |input| PhysNode::Limit {
                input,
                offset: 0,
                limit: n,
            },
            schema,
            layout,
            ("LocalLimit", n.to_string()),
        );
        local.sites.clear();
        local
    }

    /// The runtime filter a top-N of `n` rows over `input` offers its bound
    /// on `keys`' first key through (design P2-T063), if a scan can use it:
    /// the key is a column of a scan directly below, read in byte order.
    /// `deterministic`: nothing below changes with the rows it sees (dropping
    /// rows moves what `rand()` returns for later ones). A conjunct that may
    /// raise has already cleared the scan's sites: the filter above must see
    /// every row.
    pub(super) fn top_n_bound(
        &mut self,
        input: &Planned,
        keys: &[SortKey],
        n: u64,
        deterministic: bool,
    ) -> Option<FilterId> {
        fn scan_below(node: &PhysNode) -> Option<&ScanNode> {
            match node {
                PhysNode::Scan(s) => Some(s),
                PhysNode::Filter { input, .. } => scan_below(input),
                // Column pruning puts a column-only projection between the
                // top-N and its filter (ClickBench q25-q27: the sort key is
                // not selected). It evaluates nothing, so it raises on no
                // row the bound drops; the site below still checks that the
                // key is the scan's own column. A computed item may raise.
                PhysNode::Project {
                    input,
                    items,
                    subqueries,
                    ..
                } if subqueries.is_empty()
                    && items.iter().all(|i| {
                        matches!(
                            i,
                            ProjectItemPlan::Column { .. } | ProjectItemPlan::NullOf { .. }
                        )
                    }) =>
                {
                    scan_below(input)
                }
                _ => None,
            }
        }
        if n == 0 || !deterministic {
            return None;
        }
        let key = keys.first()?;
        let attr = *input.layout.get(key.column)?;
        let key_type = input.schema.fields().get(key.column)?.data_type().clone();
        let scan = scan_below(&input.node)?;
        let bound_column = scan.scan.output.iter().find(|c| c.id == attr)?;
        if !krishiv_io::runtime_filter::supported_key_type(&key_type)
            || bound_column.data_type.contains_collation()
        {
            return None;
        }
        let site = input
            .sites
            .iter()
            .find(|s| s.attr == attr && s.scan == scan.id && !s.dpp_only)?;
        let id = FilterId(self.next_filter);
        self.next_filter += 1;
        self.scan_filters
            .entry(site.scan)
            .or_default()
            .push(ScanRuntimeFilter {
                id,
                column: site.column.clone(),
                key_type,
                spark_dpp: false,
            });
        Some(id)
    }

    pub(in crate::planner) fn top_n(
        &mut self,
        input: Planned,
        order: &[SortOrder],
        n: u64,
        deterministic: bool,
    ) -> Result<Planned> {
        let (input, keys) = self.sort_keys(input, order)?;
        let bound = self.top_n_bound(&input, &keys, n, deterministic);
        let detail = |bound: Option<FilterId>| match bound {
            Some(id) => format!("{n}, {}, bound {id}", orders(order)),
            None => format!("{n}, {}", orders(order)),
        };
        // Each partition keeps its best `n` rows before the gather, and that
        // is where the rows are ranked first, so that top-N offers the bound.
        let (input, bound) = if input.placement.satisfies(Distribution::Single) {
            (input, bound)
        } else {
            let local = Self::local_top_n(input, &keys, n, detail(bound), bound)?;
            (local, None)
        };
        let input = self.require(input, Distribution::Single)?;
        let schema = top_n_op(&input.schema, &keys, n)?.schema();
        let layout = input.layout.clone();
        let mut planned = input.wrap(
            |input| PhysNode::TopN {
                input,
                keys,
                limit: n,
                bound,
            },
            schema,
            layout,
            ("TopN", detail(bound)),
        );
        planned.sites.clear();
        Ok(planned)
    }
}
