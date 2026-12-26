// SPDX-License-Identifier: Apache-2.0
//! Planning of sorts, top-Ns and per-partition limits.

use super::*;

impl Planner<'_> {
    /// A sort; a global one (`ORDER BY`) needs its input in ranges of the
    /// keys, a local one (`SORT BY`) sorts each partition.
    pub(super) fn sort(
        &mut self,
        logical: &LogicalPlan,
        input: Planned,
        order: &[SortOrder],
        global: bool,
    ) -> Result<Planned> {
        let (input, keys) = self.sort_keys(input, order)?;
        let memory = self.sort_memory(
            logical,
            &input,
            &keys.iter().map(|k| k.column).collect::<Vec<_>>(),
        );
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
        planned.explain = planned.explain.with_facts(crate::planner::NodeFacts {
            memory: Some(memory),
            ..crate::planner::NodeFacts::default()
        });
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
    fn top_n_bound(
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
        logical: &LogicalPlan,
        input: Planned,
        order: &[SortOrder],
        n: u64,
        deterministic: bool,
    ) -> Result<Planned> {
        let (input, keys) = self.sort_keys(input, order)?;
        let memory = self.topn_memory(
            logical,
            &input,
            &keys.iter().map(|k| k.column).collect::<Vec<_>>(),
            n,
        );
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
        planned.explain = planned.explain.with_facts(crate::planner::NodeFacts {
            memory: Some(memory),
            ..crate::planner::NodeFacts::default()
        });
        planned.sites.clear();
        Ok(planned)
    }
}
