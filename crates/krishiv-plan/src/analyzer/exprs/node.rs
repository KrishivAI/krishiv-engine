// SPDX-License-Identifier: Apache-2.0
//! `expr_node`: the resolution of one expression node from its resolved children.

use super::*;

/// The JSON writer's option that leaves out null struct fields.
const IGNORE_NULL_FIELDS: &str = "ignoreNullFields";

/// The arguments of `to_json(s)` under `spark.sql.jsonGenerator.ignoreNullFields=false`: the options naming it, then
/// the call's filter. Out of line: the recursive resolver calls it, and its frame must stay small.
#[inline(never)]
fn with_null_fields_option(kids: &[Bound], n: usize, origin: Origin) -> Vec<Bound> {
    let mut args = kids[..n].to_vec();
    args.push(default_argument(
        Literal::Map(vec![(IGNORE_NULL_FIELDS.to_owned(), "false".to_owned())]),
        DataType::Map(
            krishiv_types::MapType::new(DataType::String, DataType::String, false).into(),
        ),
        false,
        origin,
    ));
    if let Some(filter) = kids.get(n) {
        args.push(filter.clone());
    }
    args
}

impl Resolver<'_> {
    /// The options of a literal `map(...)`. Spark evaluates it: a repeated key is `DUPLICATED_MAP_KEY` unless the
    /// session keeps the last one. `keeps_null_fields` adds `ignoreNullFields=false` when no key names it. Out of
    /// line: the recursive resolver calls it, and its frame must stay small.
    #[inline(never)]
    fn option_pairs(
        &self,
        pairs: Vec<(String, String)>,
        keeps_null_fields: bool,
        origin: Origin,
    ) -> Result<Vec<(String, String)>, AnalysisError> {
        let mut distinct: Vec<(String, String)> = Vec::new();
        for (key, value) in pairs {
            if let Some(seen) = distinct.iter_mut().find(|(k, _)| *k == key) {
                if !self.ctx.conf.map_key_dedup_last_win {
                    return Err(AnalysisError::new(
                        DuplicatedMapKey {
                            key,
                            map_key_dedup_policy: "\"spark.sql.mapKeyDedupPolicy\"".to_owned(),
                        },
                        origin,
                    ));
                }
                seen.1 = value;
            } else {
                distinct.push((key, value));
            }
        }
        if keeps_null_fields
            && !distinct
                .iter()
                .any(|(k, _)| k.eq_ignore_ascii_case(IGNORE_NULL_FIELDS))
        {
            distinct.push((IGNORE_NULL_FIELDS.to_owned(), "false".to_owned()));
        }
        Ok(distinct)
    }

    /// Whether `f` passes its named arguments to a Python UDF, with their order checked. A Python UDF gets the
    /// names as they are: Python matches them to its parameters when it is called. Never inlined: its temporaries
    /// would grow the frame of the recursive resolver, which a deep plan must fit on a worker's stack.
    #[inline(never)]
    fn named_to_python(
        &self,
        f: &FunctionCall,
        parts: &[String],
        lookup_name: &str,
        session_qualified: bool,
        origin: crate::Origin,
    ) -> Result<bool, AnalysisError> {
        if f.arg_names.iter().all(Option::is_none) {
            return Ok(false);
        }
        let found = if session_qualified {
            self.ctx.functions.lookup(parts, self.ctx.profile)
        } else {
            self.ctx.functions.lookup(
                std::slice::from_ref(&lookup_name.to_owned()),
                self.ctx.profile,
            )
        };
        if !passes_names(&found, self.ctx.profile) {
            return Ok(false);
        }
        // Spark 4.0 compares the names exactly; later releases as the session resolves names.
        let exact =
            self.ctx.conf.case_sensitive || self.ctx.profile < crate::analyzer::SparkProfile::V4_1;
        check_argument_order(parts, &f.arg_names, exact, origin)?;
        Ok(true)
    }

    /// One node from its resolved children. A subquery is handled here: nested subqueries recurse through
    /// this function, and `expr_node_any`'s frame is too large for one per level of a deep plan.
    pub(super) fn expr_node_inner(
        &mut self,
        e: &Arc<Expr>,
        kids: &[Bound],
        in_agg: bool,
        window_fn: bool,
        cx: &Cx<'_>,
    ) -> Result<Bound, AnalysisError> {
        if let ExprNode::Subquery { kind, plan } = &e.node {
            let plain = without_binary_markers(kids);
            let kids = plain.as_deref().unwrap_or(kids);
            let b = self.subquery_node(e, kind, plan, kids, cx)?;
            return Ok(with_shown_children(b, kids));
        }
        self.expr_node_any(e, kids, in_agg, window_fn, cx)
    }

    #[inline(never)]
    fn expr_node_any(
        &mut self,
        e: &Arc<Expr>,
        kids: &[Bound],
        in_agg: bool,
        window_fn: bool,
        cx: &Cx<'_>,
    ) -> Result<Bound, AnalysisError> {
        let reads_type = matches!(&e.node, ExprNode::Alias { .. })
            || matches!(&e.node, ExprNode::Function(f)
                if f.name.eq_ignore_ascii_case("typeof") || f.name.eq_ignore_ascii_case("collation"));
        let plain_kids = if reads_type {
            None
        } else {
            without_binary_markers(kids)
        };
        let kids = plain_kids.as_deref().unwrap_or(kids);
        let outer = kids.iter().filter_map(|k| k.outer).min();
        let agg = kids.iter().find_map(|k| k.agg);
        let win = kids.iter().find_map(|k| k.win);
        let mut lateral: Vec<AttrId> = Vec::new();
        for id in kids.iter().flat_map(|k| k.lateral.iter()) {
            if !lateral.contains(id) {
                lateral.push(*id);
            }
        }
        let keep = |ty| Bound {
            expr: Arc::clone(e),
            ty,
            agg,
            win,
            outer,
            lateral: lateral.clone(),
            shown: None,
        };
        let rebuilt = |node: ExprNode| Arc::new(Expr::new(node).with_origin(e.origin));
        let args: Vec<Arc<Expr>> = kids.iter().map(|k| Arc::clone(&k.expr)).collect();
        let mut b = match &e.node {
            ExprNode::Column(c) => self.column(c, e.origin, in_agg, cx)?,
            // Under `spark.sql.legacy.interval.enabled` an interval literal is a calendar interval
            // (Spark's `Literal(CalendarInterval)`): months, whole days only when the leading field
            // is `DAY`, and the rest as microseconds.
            ExprNode::Literal(Literal::YearMonthInterval { months, .. })
                if self.ctx.conf.legacy_interval =>
            {
                let lit = Literal::CalendarInterval {
                    months: *months,
                    days: 0,
                    micros: 0,
                };
                let ty = literal_type(&lit);
                Bound {
                    expr: rebuilt(ExprNode::Literal(lit)),
                    ..keep(ArgType {
                        nullable: false,
                        data_type: ty,
                    })
                }
            }
            ExprNode::Literal(Literal::DayTimeInterval { micros, start, .. })
                if self.ctx.conf.legacy_interval =>
            {
                const DAY: i64 = 86_400_000_000;
                let (days, micros) = if *start == krishiv_types::DayTimeField::Day {
                    (micros / DAY, micros % DAY)
                } else {
                    (0, *micros)
                };
                let lit = Literal::CalendarInterval {
                    months: 0,
                    // At most about 1.07e8 days (the day-time interval range), far inside `i32`.
                    days: i32::try_from(days).unwrap_or(i32::MAX),
                    micros,
                };
                let ty = literal_type(&lit);
                Bound {
                    expr: rebuilt(ExprNode::Literal(lit)),
                    ..keep(ArgType {
                        nullable: false,
                        data_type: ty,
                    })
                }
            }
            // A string literal in the text of a view with a `DEFAULT COLLATION` takes it.
            ExprNode::Literal(Literal::String(_)) if !self.default_collation.is_utf8_binary() => {
                // Spark names it `'a' collate C`: the literal shown cast to the default.
                let mut b = keep(ArgType {
                    nullable: false,
                    data_type: Some(DataType::collated_string(self.default_collation)),
                });
                b.shown = Some(rebuilt(ExprNode::Cast {
                    expr: Arc::clone(e),
                    to: DataType::collated_string(self.default_collation),
                    mode: CastMode::Default,
                }));
                b
            }
            ExprNode::Literal(v) => keep(ArgType {
                nullable: matches!(v, Literal::Null(_)),
                data_type: literal_type(v),
            }),
            ExprNode::TypedLiteral {
                kind: TypedLiteralKind::Time,
                value,
            } => {
                let (cast, shown, precision) = self.time_literal(e, value)?;
                Bound {
                    expr: cast,
                    shown: Some(shown),
                    ..keep(ArgType {
                        nullable: false,
                        data_type: Some(DataType::Time { precision }),
                    })
                }
            }
            // `DATE 'today'` and `TIMESTAMP 'now'`: Spark's special values read
            // the clock; they bind as the clock calls they stand for (the
            // query-start instant), `epoch` as a constant.
            ExprNode::TypedLiteral { kind, value }
                if *kind != TypedLiteralKind::Time
                    && let Some(special) = special_value(value) =>
            {
                if special == "epoch" {
                    let text = match special_kind(*kind, self.ctx.conf.timestamp_ntz) {
                        SpecialKind::Date => "1970-01-01",
                        SpecialKind::Instant => "1970-01-01 00:00:00+00:00",
                        SpecialKind::Local => "1970-01-01 00:00:00",
                    };
                    let literal = typed_literal(*kind, text, &self.ctx.conf, e.origin)?;
                    let ty = ArgType {
                        nullable: false,
                        data_type: literal_type(&literal),
                    };
                    return Ok(Bound {
                        expr: Arc::new(Expr::new(ExprNode::Literal(literal)).with_origin(e.origin)),
                        ..keep(ty)
                    });
                }
                let call = special_clock(special, special_kind(*kind, self.ctx.conf.timestamp_ntz))
                    .with_origin(e.origin);
                return self.expr(&Arc::new(call), cx);
            }
            // `TIMESTAMP '11:00'`: that time today, in the session zone (Spark reads a time of day alone
            // against the current date), bound as the clock calls it stands for.
            ExprNode::TypedLiteral { kind, value }
                if let Some(clock) = time_only_today(*kind, value, self.ctx.conf.timestamp_ntz) =>
            {
                return self.expr(&Arc::new(clock.with_origin(e.origin)), cx);
            }
            ExprNode::TypedLiteral { kind, value } => {
                let literal = typed_literal(*kind, value, &self.ctx.conf, e.origin)?;
                let ty = ArgType {
                    nullable: false,
                    data_type: literal_type(&literal),
                };
                // Shown as the resolved literal: Spark's names show the
                // normalized value (`TIMESTAMP '2016-03-11 20:54:00'` for
                // `.000`), formatted in the session zone by `pretty`.
                Bound {
                    expr: Arc::new(Expr::new(ExprNode::Literal(literal)).with_origin(e.origin)),
                    ..keep(ty)
                }
            }
            ExprNode::Star(_) => {
                return Err(AnalysisError::new(
                    InvalidUsageOfStarOrRegex {
                        elem: "'*'".to_owned(),
                        pretty_name: match cx.stars {
                            StarUse::Operator(op) => op,
                            _ => cx.op,
                        }
                        .to_owned(),
                    },
                    e.origin,
                ));
            }
            // A lambda outside a higher-order function's argument list:
            // lambdas in argument position are bound by the higher-order
            // call itself (see `hof`), never here. An already-bound lambda
            // (re-analysis of a resolved plan) is preserved as-is; its body
            // already holds `LambdaVar` leaves.
            ExprNode::Lambda { body, .. } => {
                let bound = crate::walk::visit_distinct(crate::walk::Node::Expr(body), |n| {
                    if let crate::walk::Node::Expr(x) = n
                        && matches!(&x.node, ExprNode::Resolved(ResolvedExpr::LambdaVar(_)))
                    {
                        return std::ops::ControlFlow::Break(());
                    }
                    std::ops::ControlFlow::Continue(())
                })
                .is_break();
                if bound && let Some(kid) = kids.first() {
                    keep(kid.ty.clone())
                } else {
                    return Err(unsupported(
                        "lambda functions outside a higher-order function",
                        e.origin,
                    ));
                }
            }
            // `m.k` on a map is the lookup `m['k']` (Spark's `ExtractValue`).
            ExprNode::Field { base: _, name }
                if matches!(kids[0].ty.data_type, Some(DataType::Map(_))) =>
            {
                let call = Expr::function(
                    "__subscript",
                    vec![
                        Expr::clone(&kids[0].expr),
                        Expr::new(ExprNode::Literal(Literal::String(name.clone())))
                            .with_origin(e.origin),
                    ],
                )
                .with_origin(e.origin);
                let mut b = self.expr(&Arc::new(call), cx)?;
                b.carry_markers(kids);
                return Ok(b);
            }
            ExprNode::Field { base: _, name } => {
                let (expr, ty) = self.struct_field(e, &kids[0], name)?;
                Bound {
                    expr,
                    ty: ty.clone(),
                    ..keep(ty)
                }
            }
            ExprNode::UpdateFields { ops, .. } => {
                return self.update_fields(e, ops, kids, cx);
            }
            ExprNode::Function(f) => {
                let n = f.args.len();
                // The filter is the child after the arguments, when the
                // call has one; any `WITHIN GROUP` ordering keys follow it
                // and are never the filter.
                if f.filter.is_some()
                    && let Some(filter) = kids.get(n)
                    && filter.ty.data_type != Some(DataType::Boolean)
                {
                    return Err(AnalysisError::new(
                        InvalidAggregateFilterNotBoolean {
                            filter_expr: format!(
                                "\"{}\"",
                                pretty(&filter.shown(), self.ctx.conf.session_zone)
                            ),
                        },
                        e.origin,
                    ));
                }
                if f.filter.is_some()
                    && let Some(filter) = kids.get(n)
                    && filter.win.is_some()
                {
                    return Err(super::super::windows::window_in_filter(filter, e.origin));
                }
                // `builtin.f` / `system.builtin.f` resolve to the builtin;
                // `session.f` / `system.session.f` reach a session UDF only;
                // any other qualifier is an unresolved routine.
                // Grouping functions are never qualified.
                // A function stored in a namespace of the session's catalog,
                // named by its qualifier (`default.f`, `spark_catalog.default.f`).
                if !f.qualifier.is_empty()
                    && !super::super::bind::is_session_qualifier(&f.qualifier)
                    && !super::super::bind::is_builtin_qualifier(&f.qualifier, self.ctx.profile)
                {
                    let mut named = f.qualifier.clone();
                    named.push(f.name.clone());
                    if let FunctionLookup::Sql(def) =
                        self.ctx.functions.lookup(&named, self.ctx.profile)
                    {
                        return self.sql_call(&def, e, f, kids, cx.op);
                    }
                }
                super::super::bind::check_function_namespace(self.ctx, f, e.origin)?;
                let (parts, builtin) =
                    qualified_parts(f, self.ctx.profile, &self.b.search_path, e.origin)?;
                let session_qualified = super::super::bind::is_session_qualifier(&f.qualifier);
                let lookup_name = builtin.as_deref().unwrap_or(&f.name);
                // A SQL-bodied function of the session: the call is replaced by
                // its body. Built-ins and the operators rank first.
                if !session_qualified
                    && builtin.is_none()
                    && f.qualifier.is_empty()
                    && GroupingFn::from_name(lookup_name).is_none()
                    && builtin_op(lookup_name, n).is_none()
                    && let FunctionLookup::Sql(def) = self
                        .ctx
                        .functions
                        .lookup(std::slice::from_ref(&f.name), self.ctx.profile)
                {
                    return self.sql_call(&def, e, f, kids, cx.op);
                }
                // `session.f` / `system.session.f` reach a temporary SQL
                // function as well as a session UDF.
                if session_qualified
                    && let FunctionLookup::Sql(def) =
                        self.ctx.functions.lookup(&parts, self.ctx.profile)
                {
                    return self.sql_call(&def, e, f, kids, cx.op);
                }
                // A call of a function with a named-parameter signature is
                // rearranged into positional order (Spark's
                // `FunctionBuilderBase` rearrangement), filling defaults; any
                // other call with named arguments is unsupported.
                let by_name =
                    self.named_to_python(f, &parts, lookup_name, session_qualified, e.origin)?;
                let signature = if session_qualified || by_name {
                    None
                } else {
                    named_signature(lookup_name)
                };
                let ai = if session_qualified {
                    None
                } else {
                    super::ai::ai_function(lookup_name)
                };
                // An AI call is named after its arguments as written, not as rearranged.
                let similarity = !session_qualified
                    && lookup_name.eq_ignore_ascii_case(super::ai_tasks::SIMILARITY);
                let written = if ai.is_some() || similarity {
                    &kids[..n]
                } else {
                    &[]
                };
                let mut kids = kids.to_vec();
                if signature.is_some() {
                    let filter = kids.get(n).cloned();
                    // Any `WITHIN GROUP` ordering keys follow the filter;
                    // keep them after it (`mask` and `count_min_sketch`
                    // refuse the ordering, but the slice below must still
                    // count it).
                    let orders: Vec<Bound> = kids
                        .get(n + usize::from(f.filter.is_some())..)
                        .unwrap_or(&[])
                        .to_vec();
                    let mut reordered = self.rearrange_named(
                        &parts,
                        signature.unwrap_or(&[]),
                        f,
                        &kids[..n],
                        e.origin,
                    )?;
                    reordered.extend(filter);
                    reordered.extend(orders);
                    kids = reordered;
                } else if !by_name && f.arg_names.iter().any(Option::is_some) {
                    return Err(AnalysisError::new(
                        NamedParametersNotSupported {
                            function_name: quoted(&parts),
                        },
                        e.origin,
                    ));
                }
                // The bound argument children: after any named-argument
                // rearrangement (which fills defaults, so `f.args.len()`
                // undercounts `mask`), minus the filter and any
                // `WITHIN GROUP` ordering keys (which follow it, so
                // `kids.len()` overcounts `mode`/`listagg`).
                let n = kids.len() - usize::from(f.filter.is_some()) - f.within_group.len();
                if !session_qualified && let Some(which) = GroupingFn::from_name(lookup_name) {
                    return self.grouping_call(which, e, &kids[..n], cx);
                }
                if let Some(ai) = ai {
                    return self.ai_call(ai, e, f, &kids[..n], written, window_fn);
                }
                if similarity {
                    return self.ai_similarity(e, f, &kids[..n], written, window_fn);
                }
                // `to_char(datetime, fmt)` and `to_varchar` (nanosecond timestamps too, 4.3) are `date_format` to
                // Spark (`ToCharacterBuilder`), which names them so; a number or
                // a binary keeps `to_char`.
                if !session_qualified
                    && n == 2
                    && !window_fn
                    && (lookup_name.eq_ignore_ascii_case("to_char")
                        || lookup_name.eq_ignore_ascii_case("to_varchar"))
                    && matches!(
                        kids[0].ty.data_type,
                        Some(
                            DataType::Date
                                | DataType::Timestamp
                                | DataType::TimestampNtz
                                | DataType::TimestampNanos { .. }
                                | DataType::TimestampNtzNanos { .. }
                        )
                    )
                {
                    // Spark builds `date_format` first, so its clauses are
                    // refused under that name.
                    let syntax = if f.distinct {
                        Some("DISTINCT")
                    } else if f.filter.is_some() {
                        Some("FILTER CLAUSE")
                    } else if !f.within_group.is_empty() {
                        Some("WITHIN GROUP (ORDER BY ...)")
                    } else {
                        None
                    };
                    if let Some(syntax) = syntax {
                        return Err(AnalysisError::new(
                            InvalidSqlSyntaxFunctionWithUnsupportedSyntax {
                                pretty_name: "`date_format`".to_owned(),
                                syntax: syntax.to_owned(),
                            },
                            e.origin,
                        ));
                    }
                    let call = Expr::function(
                        "date_format",
                        vec![Expr::clone(&kids[0].expr), Expr::clone(&kids[1].expr)],
                    )
                    .with_origin(e.origin);
                    let mut b = self.expr(&Arc::new(call), cx)?;
                    b.carry_markers(&kids[..n]);
                    b.shown = Some(Arc::new(
                        Expr::function(
                            "date_format",
                            vec![kids[0].shown(), kids[1].shown()]
                                .into_iter()
                                .map(|k| Expr::clone(&k))
                                .collect(),
                        )
                        .with_origin(e.origin),
                    ));
                    return Ok(b);
                }
                if !session_qualified
                    && let Some(b) =
                        self.collect_union_call(window_fn, lookup_name, e, f, &kids, cx)?
                {
                    return Ok(b);
                }
                // Under `spark.sql.timestampType = TIMESTAMP_NTZ`, `to_timestamp`
                // and the numeric forms of `make_timestamp` produce a
                // `TIMESTAMP_NTZ` (a zone argument is ignored) and Spark
                // still names them as written.
                if !session_qualified
                    && self.ctx.conf.timestamp_ntz
                    && let Some((ntz, take)) = ntz_variant(lookup_name, &kids[..n])
                {
                    let call = Expr::function(
                        ntz,
                        kids[..take].iter().map(|k| Expr::clone(&k.expr)).collect(),
                    )
                    .with_origin(e.origin);
                    // The children are bound already, and rebinding a
                    // resolved child drops its markers: carry them over.
                    let mut b = self.expr(&Arc::new(call), cx)?;
                    b.carry_markers(&kids[..take]);
                    b.shown = Some(Arc::new(
                        Expr::function(
                            lookup_name.to_ascii_lowercase(),
                            kids[..n].iter().map(|k| Expr::clone(&k.shown())).collect(),
                        )
                        .with_origin(e.origin),
                    ));
                    return Ok(b);
                }
                if !session_qualified
                    && let Some(b) =
                        self.interval_operator(lookup_name, e.origin, &kids[..n], cx)?
                {
                    return Ok(b);
                }
                // `date + int`, `int + date` and `date - int` are `date_add`
                // and `date_sub` to Spark, which names them so.
                if !session_qualified
                    && n == 2
                    && let Some((name, swap)) =
                        date_with_days(lookup_name, &kids[0].ty, &kids[1].ty)
                {
                    let (first, second) = if swap { (1, 0) } else { (0, 1) };
                    let call = Expr::function(
                        name,
                        vec![
                            Expr::clone(&kids[first].expr),
                            Expr::clone(&kids[second].expr),
                        ],
                    )
                    .with_origin(e.origin);
                    // The children are bound already, and rebinding a
                    // resolved child drops its markers: carry them over.
                    let mut b = self.expr(&Arc::new(call), cx)?;
                    b.carry_markers(&kids[..n]);
                    // The `try_` forms are nullable, as Spark types them.
                    if lookup_name.starts_with("try_") {
                        b = make_nullable(b);
                    }
                    // Shown as Spark names it, over the operands as written
                    // (a session variable keeps its name): `date_add` / `date_sub`, or the `try_` call
                    // itself with its operands in the order written.
                    let (shown_name, a, c) = if lookup_name.starts_with("try_") {
                        (lookup_name, 0, 1)
                    } else {
                        (name, first, second)
                    };
                    b.shown = Some(Arc::new(
                        Expr::function(
                            shown_name,
                            vec![kids[a].shown(), kids[c].shown()]
                                .into_iter()
                                .map(|k| bare_variable(&k))
                                .collect(),
                        )
                        .with_origin(e.origin),
                    ));
                    return Ok(b);
                }
                if !session_qualified && let Some(op) = builtin_op(lookup_name, n) {
                    // `ILIKE` and `LIKE|ILIKE ANY|SOME|ALL` are rewritten to
                    // the calls they denote, keeping Spark's display name.
                    if op == Builtin::ILike {
                        return self.ilike_call(e, &kids[..n]);
                    }
                    if op.quantified_like().is_some() {
                        return self.like_quantified_call(op, e, &kids[..n]);
                    }
                    // `and`, `or`, `between`, the comparisons, the arithmetic operators and `not` are
                    // callable by name and take exactly their operands (Spark 4.2.0 and 4.3.0 runs; a
                    // Spark Connect `col("*") > 1` is the function `>` over the star's columns).
                    if let Some(want) = match op {
                        Builtin::And
                        | Builtin::Or
                        | Builtin::Eq
                        | Builtin::EqNullSafe
                        | Builtin::Lt
                        | Builtin::LtEq
                        | Builtin::Gt
                        | Builtin::GtEq
                        | Builtin::Add
                        | Builtin::Subtract
                        | Builtin::Multiply
                        | Builtin::Divide
                        | Builtin::Remainder => Some(2),
                        Builtin::Not | Builtin::IsNull | Builtin::IsNotNull => Some(1),
                        Builtin::Between => Some(3),
                        _ => None,
                    } && n != want
                    {
                        return Err(AnalysisError::new(
                            WrongNumArgsWithoutSuggestion {
                                function_name: format!("`{}`", op.name()),
                                expected_num: want.to_string(),
                                actual_num: n.to_string(),
                                docroot: SPARK_DOC_ROOT.to_owned(),
                            },
                            e.origin,
                        ));
                    }
                    return self.operator_call(op, e.origin, &kids[..n]);
                }
                let mut entry = if session_qualified {
                    match self.ctx.functions.lookup(&parts, self.ctx.profile) {
                        FunctionLookup::Found(entry) => entry,
                        FunctionLookup::KnownUnsupported => {
                            return Err(unsupported(
                                format!("function {}", parts.join(".")),
                                e.origin,
                            ));
                        }
                        FunctionLookup::NotFound | FunctionLookup::Sql(_) => {
                            return Err(AnalysisError::new(
                                UnresolvedRoutine {
                                    routine_name: quoted(&parts),
                                    search_path: self.b.search_path.clone(),
                                },
                                e.origin,
                            ));
                        }
                    }
                } else {
                    match self.ctx.functions.lookup(
                        std::slice::from_ref(&lookup_name.to_owned()),
                        self.ctx.profile,
                    ) {
                        // A builtin-qualified call (`builtin.f`,
                        // `system.builtin.f`) reaches built-ins only: a
                        // session UDF of the same name, Rust or Python,
                        // stays unresolved.
                        FunctionLookup::Found(entry)
                            if builtin.is_some()
                                && matches!(
                                    entry.id,
                                    FunctionId::Udf { .. } | FunctionId::PythonUdf { .. }
                                ) =>
                        {
                            return Err(super::super::bind::builtin_miss(
                                self.ctx,
                                &parts,
                                &self.b.search_path,
                                e.origin,
                            ));
                        }
                        FunctionLookup::NotFound | FunctionLookup::Sql(_) if builtin.is_some() => {
                            return Err(super::super::bind::builtin_miss(
                                self.ctx,
                                &parts,
                                &self.b.search_path,
                                e.origin,
                            ));
                        }
                        FunctionLookup::Found(entry) => entry,
                        FunctionLookup::KnownUnsupported => {
                            return Err(unsupported(
                                format!("function {}", parts.join(".")),
                                e.origin,
                            ));
                        }
                        FunctionLookup::NotFound | FunctionLookup::Sql(_) => {
                            return Err(AnalysisError::new(
                                UnresolvedRoutine {
                                    routine_name: quoted(&parts),
                                    search_path: self.b.search_path.clone(),
                                },
                                e.origin,
                            ));
                        }
                    }
                };
                // A session aggregate UDF (ADR 0045): `DISTINCT` only when it
                // allows it (a window refuses `DISTINCT` for every aggregate).
                if !is_builtin_entry(&entry)
                    && entry.kind == FunctionKind::Aggregate
                    && f.distinct
                    && self.ctx.functions.rejects_distinct(entry.id.name())
                {
                    return Err(AnalysisError::new(
                        InvalidSqlSyntaxFunctionWithUnsupportedSyntax {
                            pretty_name: format!("`{lookup_name}`"),
                            syntax: "DISTINCT".to_owned(),
                        },
                        e.origin,
                    ));
                }
                if by_name && let FunctionId::PythonUdf { arg_names, .. } = &mut entry.id {
                    arg_names.clone_from(&f.arg_names);
                }
                // A Python UDAF takes no `DISTINCT` or `FILTER` (Spark 4.2.0
                // `checkUnsupportedAggregateClause`); its `prettyName` has no
                // alias tag, so it is the class name `pythonudaf`.
                if entry.kind == FunctionKind::Aggregate
                    && matches!(entry.id, FunctionId::PythonUdf { .. })
                    && (f.distinct || f.filter.is_some())
                {
                    return Err(AnalysisError::new(
                        InvalidSqlSyntaxFunctionWithUnsupportedSyntax {
                            pretty_name: "`pythonudaf`".to_owned(),
                            syntax: if f.distinct {
                                "DISTINCT"
                            } else {
                                "FILTER CLAUSE"
                            }
                            .to_owned(),
                        },
                        e.origin,
                    ));
                }
                // `array_agg` is Spark's spelling of `collect_list` (its
                // result column is named `collect_list(...)`): resolve it
                // as `collect_list` throughout.
                if is_builtin_entry(&entry) && entry.id.name() == "array_agg" {
                    entry = match self
                        .ctx
                        .functions
                        .lookup(&["collect_list".to_owned()], self.ctx.profile)
                    {
                        FunctionLookup::Found(entry) => entry,
                        _ => {
                            return Err(unsupported("function array_agg".to_owned(), e.origin));
                        }
                    };
                }
                // `string_agg` is Spark's alias of `listagg`: resolve it as
                // `listagg` throughout, and name the column as written (Spark
                // 4.0.5, 4.2.1 and 4.3.0 runs).
                let mut written_alias = None;
                if is_builtin_entry(&entry) && entry.id.name() == "string_agg" {
                    written_alias = Some(entry.id.clone());
                    entry = match self
                        .ctx
                        .functions
                        .lookup(&["listagg".to_owned()], self.ctx.profile)
                    {
                        FunctionLookup::Found(entry) => entry,
                        _ => {
                            return Err(unsupported("function string_agg".to_owned(), e.origin));
                        }
                    };
                }
                // `mode` and `listagg` take `WITHIN GROUP` orderings, which
                // lower into the resolved call (see `mode_call` and
                // `listagg_call`); any other function keeps Spark's
                // `FUNCTION_WITH_UNSUPPORTED_SYNTAX` error.
                if !f.within_group.is_empty()
                    && !(is_builtin_entry(&entry)
                        && matches!(
                            entry.id.name(),
                            "mode" | "listagg" | "percentile_cont" | "percentile_disc"
                        ))
                {
                    return Err(AnalysisError::new(
                        InvalidSqlSyntaxFunctionWithUnsupportedSyntax {
                            pretty_name: format!("`{lookup_name}`"),
                            syntax: "WITHIN GROUP (ORDER BY ...)".to_owned(),
                        },
                        e.origin,
                    ));
                }
                if !window_fn && entry.kind == FunctionKind::Aggregate {
                    self.nondeterministic_arguments(e, &kids[..n]);
                }
                if is_builtin_entry(&entry) && entry.id.name() == "mode" {
                    return self.mode_call(&entry, e, f, &kids, window_fn, cx.windows);
                }
                if is_builtin_entry(&entry) && entry.id.name() == "listagg" {
                    let mut b = self.listagg_call(&entry, e, f, &kids, window_fn, cx.windows)?;
                    if let Some(alias) = written_alias {
                        b.shown = Some(renamed(&b.shown(), alias));
                    }
                    return Ok(b);
                }
                if is_builtin_entry(&entry)
                    && matches!(
                        entry.id.name(),
                        "percentile"
                            | "percentile_approx"
                            | "approx_percentile"
                            | "median"
                            | "percentile_cont"
                            | "percentile_disc"
                            | "approx_count_distinct"
                    )
                {
                    return self.quantile_call(
                        &entry,
                        e,
                        f,
                        &kids,
                        n,
                        (!window_fn).then_some(cx.windows),
                    );
                }
                if !window_fn {
                    call_checks(&entry, e, &kids, n, self.observing, cx.windows)?;
                }
                // `struct(a, ...)`: children with names keep them (a column
                // contributes its name, a struct field its field name), so a
                // call with any named child becomes `named_struct(name, ...)`
                // with `colN` defaults; all-default calls stay `struct`
                // (even one written with aliases: the alias is its default).
                // Only for the built-in: a qualified session UDF named
                // `struct` runs the UDF.
                if is_builtin_entry(&entry)
                    && entry.id.name() == "struct"
                    && let Some(rewritten) = self.struct_names(f, &kids[..n], e.origin)
                {
                    // The children are bound already, and rebinding a
                    // resolved child drops its markers: carry them over.
                    let mut b = self.expr(&rewritten, cx)?;
                    b.carry_markers(&kids[..n]);
                    // Shown as written (`struct(1 AS a)`), not the
                    // `named_struct` it binds as: aliases keep `AS name`.
                    let mut shown_kids = Vec::with_capacity(n);
                    for (arg, k) in f.args.iter().zip(&kids[..n]) {
                        if let ExprNode::Alias { name, .. } = &arg.node {
                            // The bound child is the alias itself: show what it names.
                            let shown = k.shown();
                            let inner = match &shown.node {
                                ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => {
                                    Arc::clone(expr)
                                }
                                _ => shown,
                            };
                            shown_kids.push(Arc::new(
                                Expr::new(ExprNode::Alias {
                                    expr: inner,
                                    name: name.clone(),
                                })
                                .with_origin(arg.origin),
                            ));
                        } else {
                            shown_kids.push(k.shown());
                        }
                    }
                    b.shown = Some(with_children(e, shown_kids));
                    return Ok(b);
                }
                // `max_by(x, y, k)` / `min_by(x, y, k)` (`by_k.rs`).
                if is_builtin_entry(&entry)
                    && matches!(entry.id.name(), "max_by" | "min_by")
                    && n == 3
                    && !window_fn
                    && !f.distinct
                {
                    return self.aggregate_by_k(e, f, entry.id.name(), &kids, cx);
                }
                if is_builtin_entry(&entry)
                    && n == 2
                    && Self::is_decimal_regr_avg(entry.id.name(), &kids)
                {
                    let top = Ctx {
                        agg: in_agg,
                        window_fn,
                        cond: self.in_cond,
                    };
                    return self.decimal_regr_avg(e, f, entry.id.name(), &kids, top, cx);
                }
                if is_builtin_entry(&entry) && entry.id.name() == "count" && n == 0 {
                    return self.parameterless_count(e, &entry, &kids, agg, window_fn);
                }
                // `assert_true(c)` is `assert_true(c, '<c>' is not true!)`:
                // Spark's constructor materializes the default message, so
                // the schema names it (`assert_true(true, 'true' is not
                // true!)`) and the kernel raises it. Only for the built-in:
                // a qualified session UDF named `assert_true` takes its
                // arguments as written.
                // Only for built-ins: a qualified session UDF named `assert_true`
                // takes its arguments as written, as do the other built-in
                // constructors below and the conditional rewrites.
                // The catalog probes up to six arguments, too few to see
                // these limits.
                if is_builtin_entry(&entry)
                    && let Some((least, total, _)) = interval_defaults(entry.id.name())
                    && n > total
                {
                    let counts: Vec<String> = (least..=total).map(|c| c.to_string()).collect();
                    return Err(AnalysisError::new(
                        WrongNumArgsWithoutSuggestion {
                            function_name: format!("`{}`", entry.id.name()),
                            expected_num: format!("[{}]", counts.join(", ")),
                            actual_num: n.to_string(),
                            docroot: SPARK_DOC_ROOT.to_owned(),
                        },
                        e.origin,
                    ));
                }
                // `aes_encrypt` takes two to six arguments (seven pass the six the catalog probes).
                if is_builtin_entry(&entry) && entry.id.name() == "aes_encrypt" && n > 6 {
                    return Err(AnalysisError::new(
                        WrongNumArgsWithoutSuggestion {
                            function_name: "`aes_encrypt`".to_owned(),
                            expected_num: "[2, 3, 4, 5, 6]".to_owned(),
                            actual_num: n.to_string(),
                            docroot: SPARK_DOC_ROOT.to_owned(),
                        },
                        e.origin,
                    ));
                }
                // `spark.sql.jsonGenerator.ignoreNullFields=false`, for a `to_json` that names no such option.
                let keeps_null_fields = !self.ctx.conf.json_ignore_null_fields
                    && is_builtin_entry(&entry)
                    && entry.id.name() == "to_json";
                let mut owned: Vec<Bound>;
                let (kids, n) = if is_builtin_entry(&entry)
                    && entry.id.name() == "assert_true"
                    && n == 1
                {
                    owned = kids.clone();
                    owned.insert(
                        1,
                        assert_message(&owned[0], e.origin, self.ctx.conf.session_zone),
                    );
                    (&owned[..], 2)
                } else if is_builtin_entry(&entry)
                    && entry.id.name() == "mask"
                    && (1..5).contains(&n)
                {
                    owned = kids[..n].to_vec();
                    owned.extend(MASK_DEFAULTS.iter().skip(n - 1).map(|d| match d {
                        Some(text) => default_argument(
                            Literal::String((*text).to_owned()),
                            DataType::String,
                            false,
                            e.origin,
                        ),
                        None => default_argument(
                            Literal::Null(Some(DataType::String)),
                            DataType::String,
                            true,
                            e.origin,
                        ),
                    }));
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], 5)
                } else if is_builtin_entry(&entry) && entry.id.name() == "overlay" && n == 3 {
                    // `overlay(input, replace, pos)` is `overlay(input, replace, pos, -1)`: Spark's
                    // constructor writes the default length into the call, so names show it.
                    owned = kids.clone();
                    owned.push(default_argument(
                        Literal::Integer(-1),
                        DataType::Integer,
                        false,
                        e.origin,
                    ));
                    (&owned[..], 4)
                } else if is_builtin_entry(&entry)
                    && matches!(entry.id.name(), "st_geomfromwkb" | "st_asbinary")
                    && n == 1
                {
                    // `st_geomfromwkb(wkb)` is `st_geomfromwkb(wkb, 0)` and
                    // `st_asbinary(g)` is `st_asbinary(g, 'NDR')`.
                    owned = kids[..n].to_vec();
                    owned.push(if entry.id.name() == "st_asbinary" {
                        default_argument(
                            Literal::String("NDR".to_owned()),
                            DataType::String,
                            false,
                            e.origin,
                        )
                    } else {
                        default_argument(Literal::Integer(0), DataType::Integer, false, e.origin)
                    });
                    (&owned[..], 2)
                } else if is_builtin_entry(&entry)
                    && matches!(entry.id.name(), "locate" | "position")
                    && n == 2
                {
                    // `locate(sub, str)` is `locate(sub, str, 1)`.
                    owned = kids[..n].to_vec();
                    owned.push(default_argument(
                        Literal::Integer(1),
                        DataType::Integer,
                        false,
                        e.origin,
                    ));
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], 3)
                } else if is_builtin_entry(&entry)
                    && let Some((args, total)) = tuple_args(entry.id.name(), &kids, n, e.origin)
                {
                    // The Tuple sketch functions' omitted size and mode (see `tuple_defaults`).
                    owned = args;
                    (&owned[..], total)
                } else if is_builtin_entry(&entry)
                    && let Some(default) = hll_default(entry.id.name(), n, e.origin)
                {
                    // Spark's constructors write the omitted constants (see `hll_default`).
                    owned = kids[..n].to_vec();
                    owned.push(default);
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], n + 1)
                } else if is_builtin_entry(&entry) && entry.id.name() == "time_bucket" && n == 2 {
                    owned = kids[..n].to_vec();
                    owned.push(self.time_bucket_origin(&kids[1], e.origin));
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], 3)
                } else if is_builtin_entry(&entry)
                    && let Some((least, total, seconds)) = interval_defaults(entry.id.name())
                    && (least..total).contains(&n)
                {
                    // `make_dt_interval(1)` is `make_dt_interval(1, 0, 0,
                    // 0.000000)`; Spark names the column with the defaults.
                    owned = kids[..n].to_vec();
                    owned.extend((n..total).map(|at| {
                        if seconds && at + 1 == total {
                            let seconds =
                                DecimalType::try_new(18, 6).unwrap_or(DecimalType::USER_DEFAULT);
                            default_argument(
                                Literal::Decimal {
                                    unscaled: 0,
                                    data_type: seconds,
                                },
                                DataType::Decimal(seconds),
                                false,
                                e.origin,
                            )
                        } else {
                            default_argument(
                                Literal::Integer(0),
                                DataType::Integer,
                                false,
                                e.origin,
                            )
                        }
                    }));
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], total)
                } else if is_builtin_entry(&entry) && entry.id.name() == "sort_array" && n == 1 {
                    // `sort_array(arr)` is `sort_array(arr, true)`.
                    owned = kids[..n].to_vec();
                    owned.push(default_argument(
                        Literal::Boolean(true),
                        DataType::Boolean,
                        false,
                        e.origin,
                    ));
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], 2)
                } else if is_builtin_entry(&entry)
                    && let Some(default) = regexp_default_index(entry.id.name(), n)
                {
                    // `regexp_extract(str, re)` is `regexp_extract(str, re, 1)`,
                    // `regexp_instr(str, re)` takes index 0 and
                    // `regexp_replace(str, re, rep)` position 1; Spark names
                    // the column with the default shown.
                    owned = kids[..n].to_vec();
                    owned.push(default_argument(
                        Literal::Integer(default),
                        DataType::Integer,
                        false,
                        e.origin,
                    ));
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], n + 1)
                } else if is_builtin_entry(&entry) && entry.id.name() == "split" && n == 2 {
                    // `split(str, pattern)` is `split(str, pattern, -1)`.
                    owned = kids[..n].to_vec();
                    owned.push(default_argument(
                        Literal::Integer(-1),
                        DataType::Integer,
                        false,
                        e.origin,
                    ));
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], 3)
                } else if is_builtin_entry(&entry)
                    && let Some(at) = options_index(entry.id.name(), n)
                    && n > at
                    && let Some(pairs) = self.options_pairs(entry.id.name(), &kids[at], e.origin)?
                {
                    // A `map('k', 'v', ...)` of string literals is the
                    // options literal Spark's `convertToMapData` reads at
                    // analysis; the executor binds it as a literal.
                    let pairs = self.option_pairs(pairs, keeps_null_fields, e.origin)?;
                    owned = kids[..n].to_vec();
                    let original = Arc::clone(&owned[at].expr);
                    owned[at].shown = Some(Arc::clone(&original));
                    owned[at].expr = Arc::new(
                        Expr::new(ExprNode::Literal(Literal::Map(pairs)))
                            .with_origin(original.origin),
                    );
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], n)
                } else if keeps_null_fields && n == 1 {
                    owned = with_null_fields_option(&kids, n, e.origin);
                    (&owned[..], 2)
                } else if is_builtin_entry(&entry)
                    && matches!(entry.id.name(), "vector_norm" | "vector_normalize")
                    && n == 1
                {
                    // `vector_norm(v)` is `vector_norm(v, 2.0)`.
                    owned = kids[..n].to_vec();
                    owned.push(default_argument(
                        Literal::Float(2.0),
                        DataType::Float,
                        false,
                        e.origin,
                    ));
                    if let Some(filter) = kids.get(n) {
                        owned.push(filter.clone());
                    }
                    (&owned[..], 2)
                } else if is_builtin_entry(&entry) && entry.id.name() == "named_struct" && n > 0 {
                    owned = kids.clone();
                    // A foldable name that is not a literal becomes one, so
                    // the executor binds it (the result rule already read it
                    // folded; the shown form keeps the written argument for
                    // error quotes).
                    for k in owned.iter_mut().step_by(2) {
                        if !matches!(k.expr.node, ExprNode::Literal(_))
                            && let Some(Constant::String(name)) =
                                self.fold(&k.expr, self.ctx.conf.ansi)
                        {
                            let lit = Arc::new(
                                Expr::new(ExprNode::Literal(Literal::String(name)))
                                    .with_origin(k.expr.origin),
                            );
                            k.shown = Some(Arc::clone(&k.expr));
                            k.expr = lit;
                        }
                    }
                    (&owned[..], n)
                } else {
                    (&kids[..], n)
                };
                // Only for built-ins: a qualified session UDF named like a
                // conditional (`session.nvl`, `system.session.nvl`, ...) runs
                // the UDF, while a bare `nvl` runs the built-in (which wins
                // the search path).
                if is_builtin_entry(&entry)
                    && let Some(which) = Conditional::of(lookup_name, n)
                {
                    return self.conditional_call(which, &entry, e, f, kids, in_agg, window_fn, cx);
                }
                // A cast-named function (`float(x)`, `int(x)`, ...) is a
                // cast, never a call: the plan only ever holds the `Cast`
                // node. `DISTINCT` and `FILTER` have no cast form: Spark
                // rejects them as unsupported syntax on the function. Only for
                // built-ins: a qualified session UDF named `int` runs the UDF.
                if is_builtin_entry(&entry)
                    && let Some(to) = cast_target(&f.name)
                {
                    if f.distinct {
                        return Err(AnalysisError::new(
                            InvalidSqlSyntaxFunctionWithUnsupportedSyntax {
                                pretty_name: "`cast`".to_owned(),
                                syntax: "DISTINCT".to_owned(),
                            },
                            e.origin,
                        ));
                    }
                    if f.filter.is_some() {
                        return Err(AnalysisError::new(
                            InvalidSqlSyntaxFunctionWithUnsupportedSyntax {
                                pretty_name: "`cast`".to_owned(),
                                syntax: "FILTER CLAUSE".to_owned(),
                            },
                            e.origin,
                        ));
                    }
                    return self.cast_named_call(&entry, e, f, kids, to);
                }
                // `ExtractValue.applyOrNull`: an element or key of a `NULL` (`void`) base is `NULL`.
                if is_builtin_entry(&entry)
                    && entry.id.name() == "__subscript"
                    && n == 2
                    && kids[0].ty.data_type.is_none()
                {
                    let ty = arg_type(DataType::Null, true);
                    return Ok(Bound {
                        expr: Arc::new(
                            Expr::new(ExprNode::Literal(Literal::Null(None))).with_origin(e.origin),
                        ),
                        shown: Some(Arc::clone(e)),
                        ty: ty.clone(),
                        ..keep(ty)
                    });
                }
                // `s['a']` on a struct is the field `a` (Spark's
                // `ExtractValue`): the extraction is a non-null string.
                if is_builtin_entry(&entry)
                    && entry.id.name() == "__subscript"
                    && n == 2
                    && matches!(kids[0].ty.data_type, Some(DataType::Struct(_)))
                {
                    let ExprNode::Literal(Literal::String(name)) = &kids[1].expr.node else {
                        return Err(AnalysisError::new(
                            InvalidExtractFieldType {
                                extraction: format!(
                                    "\"{}\"",
                                    pretty(&kids[1].shown(), self.ctx.conf.session_zone)
                                ),
                            },
                            e.origin,
                        ));
                    };
                    let (expr, ty) = self.struct_field(e, &kids[0], name)?;
                    return Ok(Bound {
                        expr,
                        ty: ty.clone(),
                        ..keep(ty)
                    });
                }
                // `array_of_structs['a']` is Spark's `GetArrayStructFields`: the
                // field of every element, a NULL element giving NULL. It is
                // built as `transform(arr, x -> x.a)` once the field is known.
                if is_builtin_entry(&entry)
                    && entry.id.name() == "__subscript"
                    && n == 2
                    && let Some(DataType::Array(arr)) = &kids[0].ty.data_type
                    && let DataType::Struct(st) = arr.element_type()
                    && let ExprNode::Literal(Literal::String(name)) = &kids[1].expr.node
                {
                    let cs = self.ctx.conf.case_sensitive;
                    let Some(field) = st.fields().iter().find(|f| same(f.name(), name, cs)) else {
                        return Err(unresolved_field(
                            &[
                                pretty(&kids[0].shown(), self.ctx.conf.session_zone),
                                name.clone(),
                            ],
                            st,
                            e.origin,
                        ));
                    };
                    let element = Expr::new(ExprNode::Column(ColumnRef::new(vec![
                        "__subscript_element".to_owned(),
                    ])))
                    .with_origin(e.origin);
                    let body = Expr::new(ExprNode::Field {
                        base: Arc::new(element),
                        name: field.name().to_owned(),
                    })
                    .with_origin(e.origin);
                    let call = Expr::function(
                        "transform",
                        vec![
                            Expr::clone(&kids[0].expr),
                            Expr::lambda(vec!["__subscript_element".to_owned()], body),
                        ],
                    )
                    .with_origin(e.origin);
                    let mut b = self.expr(&Arc::new(call), cx)?;
                    b.carry_markers(&kids[..n]);
                    // Spark names it as the field of the array (`x.a`).
                    b.shown = Some(Arc::new(
                        Expr::new(ExprNode::Field {
                            base: Arc::new(Expr::clone(&kids[0].shown())),
                            name: field.name().to_owned(),
                        })
                        .with_origin(e.origin),
                    ));
                    return Ok(b);
                }
                let (mut call_kids, mut ty) = self.typed_call(&entry, e, &kids[..n])?;
                // Spark 4.3's `current_timestamp(6)` is the call without its
                // argument (`typed_call` drops it), and so named.
                let trimmed =
                    (call_kids.len() < n).then(|| drop_arguments(kids, call_kids.len(), n));
                let (kids, n) = match &trimmed {
                    Some(t) => (&t[..], call_kids.len()),
                    None => (kids, n),
                };
                // `histogram_numeric` and `count_min_sketch`: their constant arguments, checked after
                // the implicit casts and replaced by the folded literals the executor reads.
                if is_builtin_entry(&entry) {
                    self.aggregate_constants(entry.id.name(), e, &kids[..n], &mut call_kids)?;
                }
                // `arrays_zip(a, b)` names its struct fields after columns,
                // struct fields and aliases (`0`, `1`, ... otherwise): the
                // result is renamed and the names follow the arrays as
                // string literals, which the executor reads.
                let mut zip_names: Vec<Arc<Expr>> = Vec::new();
                // Under `spark.sql.legacy.negativeIndexInArrayInsert`,
                // `array_insert` carries the switch as a trailing literal.
                if is_builtin_entry(&entry)
                    && entry.id.name() == "array_insert"
                    && self.ctx.conf.legacy_negative_index_in_array_insert
                {
                    zip_names.push(Arc::new(
                        Expr::new(ExprNode::Literal(Literal::Boolean(true))).with_origin(e.origin),
                    ));
                }
                if is_builtin_entry(&entry) {
                    self.time_trailing_args(
                        entry.id.name(),
                        n,
                        &call_kids,
                        e.origin,
                        &mut zip_names,
                    );
                }
                if is_builtin_entry(&entry)
                    && entry.id.name() == "arrays_zip"
                    && let Some(DataType::Array(a)) = &ty.data_type
                    && let DataType::Struct(st) = a.element_type()
                {
                    let names: Vec<String> = kids[..n]
                        .iter()
                        .enumerate()
                        .map(|(i, k)| match &k.expr.node {
                            ExprNode::Resolved(
                                ResolvedExpr::Column(c)
                                | ResolvedExpr::OuterColumn(c)
                                | ResolvedExpr::LambdaVar(c),
                            ) => c.name.clone(),
                            ExprNode::Resolved(ResolvedExpr::Field { name, .. }) => name.clone(),
                            ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => {
                                output.name.clone()
                            }
                            _ => i.to_string(),
                        })
                        .collect();
                    let fields = st
                        .fields()
                        .iter()
                        .zip(&names)
                        .map(|(f, name)| {
                            StructField::new(name.clone(), f.data_type().clone(), f.nullable())
                        })
                        .collect::<Vec<_>>();
                    ty.data_type = Some(DataType::Array(
                        ArrayType::new(
                            DataType::Struct(StructType::new(fields)),
                            a.contains_null(),
                        )
                        .into(),
                    ));
                    zip_names = names
                        .into_iter()
                        .map(|name| {
                            Arc::new(
                                Expr::new(ExprNode::Literal(Literal::String(name)))
                                    .with_origin(e.origin),
                            )
                        })
                        .collect();
                }
                // `schema_of_csv(lit)` resolves below to the DDL literal.
                // The registry lookup is ASCII case-insensitive and
                // `id.name()` is the canonical lower-case name, so a
                // case-variant call (`SCHEMA_OF_CSV`) resolves here too.
                // Only for the built-in: a qualified session UDF of the
                // same name runs the UDF.
                let is_schema_of_csv = is_builtin_entry(&entry)
                    && matches!(
                        entry.id.name(),
                        "schema_of_csv" | "schema_of_xml" | "schema_of_json"
                    );
                let of_xml = entry.id.name() == "schema_of_xml";
                let of_json = entry.id.name() == "schema_of_json";
                // `from_csv` and `to_csv` show only their first argument.
                let is_csv = is_builtin_entry(&entry)
                    && matches!(
                        entry.id.name(),
                        "from_csv" | "to_csv" | "from_xml" | "to_xml"
                    );
                if is_builtin_entry(&entry) && entry.id.name() == "mask" {
                    self.check_mask_replacements(lookup_name, &kids[..n], &call_kids[..n])?;
                }
                let nanos_clock = (is_builtin_entry(&entry)
                    && matches!(
                        ty.data_type,
                        Some(DataType::TimestampNanos { .. } | DataType::TimestampNtzNanos { .. })
                    ))
                .then(|| match entry.id.name() {
                    "current_timestamp" | "now" => Some("current_timestamp"),
                    "localtimestamp" => Some("localtimestamp"),
                    _ => None,
                })
                .flatten();
                let data_type = ty.data_type.clone().unwrap_or(DataType::Null);
                call_kids.extend(kids.get(n).cloned());
                // `typeof(x)` is Spark's `RuntimeReplaceable`; its type
                // name is known once the call is typed. Only for the
                // built-in: a qualified session UDF named `typeof` runs
                // the UDF.
                let is_typeof = is_builtin_entry(&entry) && entry.id.name() == "typeof";
                let is_collation = is_builtin_entry(&entry) && entry.id.name() == "collation";
                let session_value_early = if is_builtin_entry(&entry) {
                    match entry.id.name() {
                        "current_schema" | "current_database" => {
                            Some(self.ctx.catalogs.current_namespace().join("."))
                        }
                        "current_catalog" => Some(self.ctx.catalogs.current_catalog().to_owned()),
                        "current_path" => Some(super::super::current_path(&*self.ctx.catalogs)),
                        _ => None,
                    }
                } else {
                    None
                };
                // The reader sets these with `USE`, `SET PATH` and `SET TIME ZONE`, so an access
                // policy that asks for one would let the reader choose its answer: the read is
                // refused.
                if self.in_policy
                    && (session_value_early.is_some()
                        || is_builtin_entry(&entry) && entry.id.name() == "current_timezone")
                {
                    return Err(AnalysisError::new(
                        krishiv_common::error::KrishivUnsupportedFeature {
                            feature: "this row filter or column mask".to_owned(),
                        },
                        Origin::UNKNOWN,
                    ));
                }
                let plain_args: Vec<Arc<Expr>> =
                    call_kids[..n].iter().map(|k| Arc::clone(&k.expr)).collect();
                let zipped = !zip_names.is_empty();
                let call = ResolvedFunction {
                    id: entry.id,
                    kind: entry.kind,
                    args: plain_args.iter().cloned().chain(zip_names).collect(),
                    distinct: f.distinct,
                    filter: call_kids.get(n).map(|k| Arc::clone(&k.expr)),
                    within_group: Vec::new(),
                    data_type,
                    nullable: ty.nullable,
                    deterministic: entry.deterministic,
                };
                // The names `arrays_zip` carries are not part of the call as
                // written.
                let plain = zipped.then(|| {
                    rebuilt(ExprNode::Resolved(ResolvedExpr::Function(
                        ResolvedFunction {
                            args: plain_args,
                            ..call.clone()
                        },
                    )))
                });
                let expr = rebuilt(ExprNode::Resolved(ResolvedExpr::Function(call)));
                let shown = match plain {
                    Some(plain) => self
                        .call_shown(&parts, &plain, kids, &call_kids)
                        .or(Some(plain)),
                    None => self.call_shown(&parts, &expr, kids, &call_kids),
                };
                // `typeof(x)` is Spark's `RuntimeReplaceable`: the analyzer
                // replaces it with the type name literal, keeping the call
                // as the shown form (the executor gets no type logic).
                // `current_schema()`, `current_database()` and `current_path()`
                // read the session: the analyzer replaces them with the
                // value, as the query sees it.
                let session_value = session_value_early;
                let (expr, shown) = if let Some(value) = session_value {
                    (
                        rebuilt(ExprNode::Literal(Literal::String(value))),
                        Some(expr),
                    )
                } else if is_collation {
                    // `collation(x)` is the qualified name of the collation of `x`
                    // (Spark's `RuntimeReplaceable` `Collation`); a plain string is `UTF8_BINARY`.
                    let child = call_kids.first();
                    let name = match child.and_then(|k| k.ty.data_type.as_ref()) {
                        Some(DataType::String) | None => {
                            krishiv_types::Collation::UTF8_BINARY.qualified_name()
                        }
                        // Spark prints no qualifier for the indeterminate collation.
                        Some(DataType::CollatedString(c)) if c.is_indeterminate() => c.name(),
                        Some(DataType::CollatedString(c)) => c.qualified_name(),
                        other => {
                            let shown = child
                                .map(|k| pretty(&k.shown(), self.ctx.conf.session_zone))
                                .unwrap_or_default();
                            return Err(AnalysisError::new(
                                krishiv_common::error::DatatypeMismatchUnexpectedInputType {
                                    sql_expr: format!("\"collation({shown})\""),
                                    param_index: "first".to_owned(),
                                    required_type: "\"STRING\"".to_owned(),
                                    input_sql: format!("\"{shown}\""),
                                    input_type: coerce::quoted_type(other),
                                },
                                e.origin,
                            ));
                        }
                    };
                    (
                        rebuilt(ExprNode::Literal(Literal::String(name))),
                        shown.or(Some(expr)),
                    )
                } else if is_typeof {
                    let name = call_kids
                        .first()
                        .and_then(|k| k.ty.data_type.clone())
                        .map_or_else(|| "void".to_owned(), |t| t.catalog_string());
                    (
                        rebuilt(ExprNode::Literal(Literal::String(name))),
                        shown.or(Some(expr)),
                    )
                } else {
                    (expr, shown)
                };
                let mut bound = Bound {
                    agg: if entry.kind == FunctionKind::Aggregate && !window_fn {
                        Some(e.origin)
                    } else {
                        agg
                    },
                    shown,
                    expr,
                    ..keep(ty)
                };
                // Spark 4.3's `CurrentTimestampNanos` / `LocalTimestampNanos` carry the
                // precision outside their children, so `now(9)` is named
                // `current_timestamp()` and `localtimestamp(9)` `localtimestamp()`.
                if let Some(name) = nanos_clock {
                    bound.shown = Some(Arc::new(
                        Expr::function(name, Vec::new()).with_origin(e.origin),
                    ));
                }
                // `schema_of_csv(lit)` resolves during analysis (Spark's
                // `SchemaOfCsv` evaluates its foldable child): the DDL
                // literal, shown as the call.
                if is_schema_of_csv {
                    self.resolve_schema_of_csv(e, &kids[..n], &mut bound, of_xml, of_json)?;
                }
                // `from_csv` and `to_csv` show only their first argument
                // (Spark's `toPrettySQL` drops the schema and options).
                if is_csv
                    && let Some(first) = kids.first()
                    && let ExprNode::Resolved(ResolvedExpr::Function(call)) = &bound.expr.node
                {
                    let mut new_call = call.clone();
                    new_call.args = vec![first.shown()];
                    bound.shown = Some(Arc::new(
                        Expr::new(ExprNode::Resolved(ResolvedExpr::Function(new_call)))
                            .with_origin(bound.expr.origin),
                    ));
                }
                bound
            }
            ExprNode::Cast {
                expr: inner,
                to,
                mode,
            } => {
                let from_literal = is_time_literal_cast(inner, to, *mode);
                // A written cast to `STRING` in the text of a view or table with a `DEFAULT
                // COLLATION` is typed with it (`ApplyDefaultCollation`, a `USER_SPECIFIED_CAST`).
                let to = &if matches!(*mode, CastMode::Default | CastMode::Try)
                    && !self.default_collation.is_utf8_binary()
                {
                    to.with_default_collation(self.default_collation)
                } else {
                    to.clone()
                };
                let mode = match mode {
                    CastMode::Default if self.ctx.conf.ansi => CastMode::Ansi,
                    CastMode::Default => CastMode::Legacy,
                    m => *m,
                };
                // Spark's parser rejects the `TIME` type before any cast
                // is checked (`spark.sql.timeType.enabled` is false by
                // default; TIME cannot be evaluated here either way).
                if !self.ctx.conf.time_type
                    && !from_literal
                    && to.any_type(&|t| matches!(t, DataType::Time { .. }))
                {
                    return Err(AnalysisError::new(
                        krishiv_common::error::UnsupportedTimeType {},
                        e.origin,
                    ));
                }
                let child = &kids[0].ty;
                if let Err(bad) = coerce::can_cast(
                    child.data_type.as_ref(),
                    to,
                    mode,
                    self.ctx.profile >= crate::analyzer::SparkProfile::V4_3,
                ) {
                    return Err(bad_cast(
                        bad,
                        e.origin,
                        &kids[0],
                        to,
                        mode,
                        self.ctx.conf.session_zone,
                    ));
                }
                let nullable = child.nullable
                    || child
                        .data_type
                        .as_ref()
                        .is_some_and(|from| coerce::cast_may_yield_null(from, to, mode));
                Bound {
                    expr: rebuilt(ExprNode::Cast {
                        expr: Arc::clone(&args[0]),
                        to: to.clone(),
                        mode,
                    }),
                    ..keep(arg_type(to.clone(), nullable))
                }
            }
            // Spark's `ValidateAndStripPipeExpressions`: the item itself,
            // once its aggregate functions fit the operator.
            ExprNode::Pipe { clause, .. } => {
                let first = first_aggregate(&kids[0].expr);
                match (clause, first) {
                    (crate::PipeClause::Aggregate, None) => {
                        return Err(AnalysisError::new(
                            krishiv_common::error::PipeOperatorAggregateExpressionContainsNoAggregateFunction {
                                expr: kids[0].expr.to_string(),
                            },
                            e.origin,
                        ));
                    }
                    (crate::PipeClause::Extend | crate::PipeClause::Set, Some(a)) => {
                        return Err(AnalysisError::new(
                            krishiv_common::error::PipeOperatorContainsAggregateFunction {
                                expr: a.to_string(),
                                clause: clause.name().to_owned(),
                            },
                            a.origin,
                        ));
                    }
                    _ => kids[0].clone(),
                }
            }
            // Metadata only: the comment is taken from the written form by the alias above it
            // (`carry_declared_item`).
            ExprNode::StoredField { .. } => kids[0].clone(),
            ExprNode::Collate {
                collation, name, ..
            } => {
                // Collations are the 4.2 profile's (ADR 0043 Decision 9).
                if self.ctx.profile < crate::analyzer::SparkProfile::V4_2 {
                    return Err(unsupported("COLLATE under this Spark profile", e.origin));
                }
                let child = &kids[0].ty;
                if !matches!(
                    child.data_type.as_ref(),
                    Some(DataType::String | DataType::CollatedString(_)) | None
                ) {
                    return Err(AnalysisError::new(
                        krishiv_common::error::DatatypeMismatchUnexpectedInputType {
                            sql_expr: format!(
                                "\"collate({}, {name})\"",
                                pretty(&kids[0].shown(), self.ctx.conf.session_zone)
                            ),
                            param_index: "first".to_owned(),
                            required_type: "\"STRING\"".to_owned(),
                            input_sql: format!(
                                "\"{}\"",
                                pretty(&kids[0].shown(), self.ctx.conf.session_zone)
                            ),
                            input_type: coerce::quoted_type(child.data_type.as_ref()),
                        },
                        e.origin,
                    ));
                }
                // A cast to the collated type: the carrier is unchanged, so it costs nothing at
                // run time. The unresolved node stays the display form.
                let to = DataType::collated_string(*collation);
                let mut bound = Bound {
                    expr: rebuilt(ExprNode::Cast {
                        expr: Arc::clone(&args[0]),
                        to: to.clone(),
                        mode: CastMode::Ansi,
                    }),
                    ..keep(arg_type(to, child.nullable))
                };
                bound.shown = Some(Arc::clone(e));
                bound
            }
            // Generators take their several names before this point
            // (`extract_generator`, lowering): any other expression with
            // a multi-part alias is an error.
            // Spark shows the resolved expression (`current_date()`, `localtime` as
            // `current_time(6)`).
            // A call of the `json_tuple` generator keeps its names for
            // `Resolver::generator_project`, which reads them from the unresolved item.
            ExprNode::MultiAlias { .. } if super::super::ops::is_generator(&args[0]) => {
                kids[0].clone()
            }
            ExprNode::MultiAlias { names, .. } => {
                return Err(AnalysisError::new(
                    krishiv_common::error::MultiAliasWithoutGenerator {
                        names: names.join(", "),
                        expr: format!(
                            "\"{}\"",
                            pretty(&kids[0].shown(), self.ctx.conf.session_zone)
                        ),
                    },
                    e.origin,
                ));
            }
            ExprNode::Alias { name, .. } => {
                let output = self.attr(name, &kids[0].ty);
                Bound {
                    expr: rebuilt(ExprNode::Resolved(ResolvedExpr::Alias {
                        expr: Arc::clone(&args[0]),
                        output: output.clone(),
                    })),
                    ..keep(column(&output))
                }
            }
            ExprNode::Subquery { kind, plan } => self.subquery_node(e, kind, plan, kids, cx)?,
            ExprNode::Window(w) => self.window(e, w, kids, cx)?,
            ExprNode::Resolved(r) => keep({
                use ResolvedExpr::{Column, LambdaVar, OuterColumn};
                match r {
                    Column(c) | OuterColumn(c) | LambdaVar(c) => column(c),
                    ResolvedExpr::Alias { output, .. } => column(output),
                    ResolvedExpr::Function(f) => arg_type(f.data_type.clone(), f.nullable),
                    ResolvedExpr::FinalizeState { function, .. } => {
                        arg_type(function.data_type.clone(), function.nullable)
                    }
                    ResolvedExpr::StateInput { raw_type, .. } => arg_type(raw_type.clone(), true),
                    ResolvedExpr::EvalMode {
                        data_type,
                        nullable,
                        ..
                    }
                    | ResolvedExpr::Field {
                        data_type,
                        nullable,
                        ..
                    } => arg_type(data_type.clone(), *nullable),
                }
            }),
        };
        if let ExprNode::Function(f) = &e.node
            && matches!(
                &b.expr.node,
                ExprNode::Resolved(ResolvedExpr::Function(r)) if !matches!(r.id, FunctionId::Udf { .. } | FunctionId::PythonUdf { .. })
            )
            && let Some(shown) = super::display::spark_display(
                &f.name,
                &kids.iter().map(Bound::shown).collect::<Vec<_>>(),
                kids.first().and_then(|k| k.ty.data_type.as_ref()),
                self.ctx.profile,
                e.origin,
            )
        {
            b.shown = Some(shown);
        }
        Ok(with_shown_children(b, kids))
    }
}

/// The children without the display-only `UTF8_BINARY` marker (ADR 0043, update 2026-11-07), which is a
/// plain STRING to every operator and function: only an alias passes it on to the schema (calls re-mark
/// their result in `expr_node`). `None` when no child carries it.
fn without_binary_markers(kids: &[Bound]) -> Option<Vec<Bound>> {
    let marked = |k: &Bound| {
        k.ty.data_type
            .as_ref()
            .is_some_and(|t| t.any_type(&DataType::is_binary_marker))
    };
    kids.iter().any(marked).then(|| {
        kids.iter()
            .map(|k| {
                let mut k = k.clone();
                k.ty.data_type = k.ty.data_type.as_ref().map(DataType::without_binary_marker);
                k
            })
            .collect()
    })
}

/// `b` with a shown form built from the children's, when it has none and a child has one.
fn with_shown_children(mut b: Bound, kids: &[Bound]) -> Bound {
    if b.shown.is_none() && kids.iter().any(|k| k.shown.is_some()) {
        b.shown = Some(with_children(
            &b.expr,
            kids.iter().map(Bound::shown).collect(),
        ));
    }
    b
}

/// `call`, a resolved function call, shown under `id`.
fn renamed(call: &Arc<Expr>, id: FunctionId) -> Arc<Expr> {
    let mut shown = Expr::clone(call);
    if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &mut shown.node {
        f.id = id;
    }
    Arc::new(shown)
}

/// `b` typed nullable (the expression's own flag too).
fn make_nullable(mut b: Bound) -> Bound {
    b.ty.nullable = true;
    if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &b.expr.node {
        let mut f = f.clone();
        f.nullable = true;
        b.expr = Arc::new(
            Expr::new(ExprNode::Resolved(ResolvedExpr::Function(f))).with_origin(b.expr.origin),
        );
    }
    b
}

/// The first aggregate call in `e`, in Spark's order (a node before its
/// children); window expressions are not entered, as Spark's
/// `findFirstAggregate` does not enter them.
fn first_aggregate(e: &Arc<Expr>) -> Option<Arc<Expr>> {
    let mut stack = vec![Arc::clone(e)];
    while let Some(x) = stack.pop() {
        match &x.node {
            ExprNode::Resolved(ResolvedExpr::Function(f)) if f.kind == FunctionKind::Aggregate => {
                return Some(x);
            }
            ExprNode::Window(_) => {}
            _ => {
                let mut kids = Vec::new();
                x.for_each_child(&mut |k| kids.push(Arc::clone(k)));
                stack.extend(kids.into_iter().rev());
            }
        }
    }
    None
}

/// `kids` without the call arguments `kept..n` that `typed_call` dropped (the
/// kids after `n` stay). Out of line so the recursive `expr` frame stays small.
#[inline(never)]
fn drop_arguments(kids: &[Bound], kept: usize, n: usize) -> Vec<Bound> {
    kids[..kept].iter().chain(&kids[n..]).cloned().collect()
}
