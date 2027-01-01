// SPDX-License-Identifier: Apache-2.0
//! A [`Resolver`] that has read nothing.

use std::collections::{BTreeSet, HashMap, HashSet};

use super::Resolver;
use crate::analyzer::AnalysisContext;
use crate::analyzer::bind::Bindings;

impl<'a> Resolver<'a> {
    /// A resolver that has read nothing; `flipped` is `ctx` with the other ANSI mode.
    pub(in crate::analyzer) fn new(
        ctx: &'a AnalysisContext,
        flipped: &'a AnalysisContext,
        b: &'a Bindings,
    ) -> Self {
        Self {
            ctx,
            flipped,
            b,
            next_id: 0,
            next_env: 0,
            loops: Vec::new(),
            memo: HashMap::new(),
            closed: HashMap::new(),
            canon: HashMap::new(),
            observed: HashMap::new(),
            observing: false,
            keys: HashMap::new(),
            uncacheable: false,
            warm_started: false,
            read_tables: Vec::new(),
            pass_exprs: HashMap::new(),
            columns: vec![BTreeSet::new(); b.securables.len()],
            depth: 0,
            expr_depth: 0,
            implicit_casts: std::cell::Cell::new(0),
            secret: std::collections::HashSet::new(),
            rebound: std::collections::HashMap::new(),
            secret_scope: false,
            in_cond: false,
            op_outer: None,
            root_env: None,
            folds: std::cell::RefCell::default(),
            lambdas: Vec::new(),
            frame: None,
            fn_path: Vec::new(),
            view_nodes: HashSet::new(),
            view_collation_nodes: HashMap::new(),
            collation_scopes: None,
            default_collation: ctx.conf.default_collation,
            in_stored_view: false,
            in_policy: false,
            sql_calls: 0,
            inlined_calls: Vec::new(),
            pending_nondeterministic: None,
            built_ids: std::collections::HashSet::new(),
            folded_limits: Vec::new(),
            declared: HashMap::new(),
            comments: HashMap::new(),
            field_metadata: HashMap::new(),
            session_ranges: std::collections::HashSet::new(),
            window_columns: std::collections::HashSet::new(),
            saw_hint: false,
            saw_stream: false,
            streaming_ctes: std::collections::HashSet::new(),
        }
    }
}
