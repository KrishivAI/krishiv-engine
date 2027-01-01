// SPDX-License-Identifier: Apache-2.0
//! Column and field resolution, and Spark's `UNRESOLVED_COLUMN`/`UNRESOLVED_FIELD` errors with their suggestions.

use super::*;
use crate::analyzer::VariableValue;

/// `FIELD_NOT_FOUND` for a struct field `parts` names below a struct with
/// `fields` (Spark's `GetStructField` by an unknown name, checked against
/// Spark 4.2.0 for `s.f`, `(s).f`, nested paths and `Column.getField`): the
/// missing name, and every field of the struct.
pub(in crate::analyzer) fn unresolved_field(
    parts: &[String],
    fields: &krishiv_types::StructType,
    origin: Origin,
) -> AnalysisError {
    let name = parts.last().map_or_else(String::new, |n| format!("`{n}`"));
    let list = fields
        .fields()
        .iter()
        .map(|f| format!("`{}`", f.name()))
        .collect::<Vec<_>>()
        .join(", ");
    AnalysisError::new(
        FieldNotFound {
            field_name: name,
            fields: list,
        },
        origin,
    )
}

/// The field of `st` that the last of `parts` names, with its ordinal (Spark's `ExtractValue.findField`):
/// `FIELD_NOT_FOUND` when there is none, `AMBIGUOUS_REFERENCE_TO_FIELDS` when several match.
pub(in crate::analyzer) fn find_field<'s>(
    parts: &[String],
    st: &'s krishiv_types::StructType,
    case_sensitive: bool,
    origin: Origin,
) -> Result<(usize, &'s krishiv_types::StructField), AnalysisError> {
    let name = parts.last().map_or("", String::as_str);
    let mut found = st
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| same(f.name(), name, case_sensitive));
    let Some(first) = found.next() else {
        return Err(unresolved_field(parts, st, origin));
    };
    match found.count() {
        0 => Ok(first),
        more => Err(AnalysisError::new(
            AmbiguousReferenceToFields {
                field: format!("`{name}`"),
                count: (more + 1).to_string(),
            },
            origin,
        )),
    }
}

/// `UNRESOLVED_COLUMN`, with up to five of `scope`'s columns ranked by edit
/// distance (qualified as [`strip_shared_qualifiers`] leaves them).
/// Distances are over the quoted candidate and the unquoted target with
/// ties in name order, as Spark's `orderSuggestedIdentifiersBySimilarity`
/// orders them (checked against Spark 4.2.0: `` `id`, `name`, `power`,
/// `city`, `country` `` for `non_exist`, `` `id`, `name`, `data` `` for
/// `invalid_column`).
pub(in crate::analyzer) fn unresolved(
    parts: &[String],
    scope: &[Attr],
    origin: Origin,
) -> AnalysisError {
    let candidates = scope
        .iter()
        .map(|a| {
            let mut p = a.qual.to_vec();
            p.push(a.col.name.clone());
            p
        })
        .collect();
    let candidates = strip_shared_qualifiers(parts.len(), candidates);
    let ranked = closest(&parts.join("."), candidates);
    let object_name = quoted(parts);
    if ranked.is_empty() {
        return AnalysisError::new(UnresolvedColumnWithoutSuggestion { object_name }, origin);
    }
    let proposal = ranked
        .iter()
        .map(|p| quoted(p))
        .collect::<Vec<_>>()
        .join(", ");
    AnalysisError::new(
        UnresolvedColumnWithSuggestion {
            object_name,
            proposal,
        },
        origin,
    )
}

/// `UNRESOLVED_COLUMN` for `parts` named in `s.* EXCEPT (...)`, proposing the
/// fields of the struct `s` (Spark resolves the entry against them).
pub(in crate::analyzer) fn unresolved_in_fields(
    parts: &[String],
    fields: &krishiv_types::StructType,
    origin: Origin,
) -> AnalysisError {
    let candidates = fields
        .fields()
        .iter()
        .map(|f| vec![f.name().to_owned()])
        .collect();
    let ranked = closest(&parts.join("."), candidates);
    let object_name = quoted(parts);
    if ranked.is_empty() {
        return AnalysisError::new(UnresolvedColumnWithoutSuggestion { object_name }, origin);
    }
    let proposal = ranked
        .iter()
        .map(|p| quoted(p))
        .collect::<Vec<_>>()
        .join(", ");
    AnalysisError::new(
        UnresolvedColumnWithSuggestion {
            object_name,
            proposal,
        },
        origin,
    )
}

/// The quoted names of `attrs`, comma-separated.
pub(in crate::analyzer) fn names(attrs: &[Attr], _qualified: bool) -> String {
    attrs
        .iter()
        .map(|a| quoted(std::slice::from_ref(&a.col.name)))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The `UNRECOGNIZED_PARAMETER_NAME` proposal for `name`: the parameter
/// names most similar to it, up to three, as Spark's
/// `orderSuggestedIdentifiersBySimilarity` orders them (Levenshtein over
/// the backticked names, ties in Scala-`Set` order).
pub(super) fn suggestions(name: &str, params: impl Iterator<Item = &'static str>) -> String {
    let params: Vec<&str> = params.collect();
    let order = scala_set_order(&params);
    let mut scored: Vec<(usize, usize, String)> = params
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let quoted = format!("`{}`", p.replace('`', "``"));
            let rank = order.iter().position(|o| *o == i).unwrap_or(i);
            (utf16_distance(&quoted, name), rank, quoted)
        })
        .collect();
    scored.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    scored
        .into_iter()
        .take(3)
        .map(|(_, _, q)| q)
        .collect::<Vec<_>>()
        .join(" ")
}

/// The Levenshtein distance of `a` and `b` in UTF-16 units, as Apache
/// Commons Text computes it.
pub(super) fn utf16_distance(a: &str, b: &str) -> usize {
    let a: Vec<u16> = a.encode_utf16().collect();
    let b: Vec<u16> = b.encode_utf16().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.iter().enumerate() {
        let mut prev = row[0];
        row[0] = i + 1;
        for (j, y) in b.iter().enumerate() {
            let cur = row[j + 1];
            row[j + 1] = (prev + usize::from(x != y)).min(row[j] + 1).min(cur + 1);
            prev = cur;
        }
    }
    row[b.len()]
}

/// Java's `String.hashCode` in UTF-16 units.
pub(super) fn java_hash(s: &str) -> i32 {
    s.encode_utf16()
        .fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(i32::from(c)))
}

/// Scala's hash-code spread for hash tries.
pub(super) fn improve(hcode: i32) -> i32 {
    let h = hcode.wrapping_add(!hcode.wrapping_shl(9));
    let h = h ^ (h.cast_unsigned() >> 14) as i32;
    let h = h.wrapping_add(h.wrapping_shl(4));
    h ^ (h.cast_unsigned() >> 10) as i32
}

/// The iteration order of a small Scala `Set` of `strings`, as position in
/// the returned order: a hash trie walked in ascending 5-bit chunks of the
/// improved hash.
pub(super) fn scala_set_order(strings: &[&str]) -> Vec<usize> {
    fn walk(items: Vec<(u32, usize)>, shift: u32, out: &mut Vec<usize>) {
        if items.len() <= 1 || shift >= 32 {
            out.extend(items.into_iter().map(|(_, i)| i));
            return;
        }
        let mut groups: Vec<(u32, Vec<(u32, usize)>)> = Vec::new();
        for (h, i) in items {
            let chunk = (h >> shift) & 31;
            match groups.iter_mut().find(|(c, _)| *c == chunk) {
                Some((_, g)) => g.push((h, i)),
                None => groups.push((chunk, vec![(h, i)])),
            }
        }
        groups.sort_by_key(|(c, _)| *c);
        for (_, g) in groups {
            walk(g, shift + 5, out);
        }
    }
    let items: Vec<(u32, usize)> = strings
        .iter()
        .enumerate()
        .map(|(i, s)| (improve(java_hash(s)).cast_unsigned(), i))
        .collect();
    let mut out = Vec::new();
    walk(items, 0, &mut out);
    out
}

impl Resolver<'_> {
    /// A new attribute named `name` of type `ty`.
    pub(in crate::analyzer) fn attr(&mut self, name: &str, ty: &ArgType) -> BoundColumn {
        let data_type = ty.data_type.clone().unwrap_or(DataType::Null);
        BoundColumn {
            id: self.fresh(),
            name: name.to_owned(),
            data_type,
            nullable: ty.nullable,
        }
    }

    /// A column reference, in Spark's order: the input, lateral column
    /// aliases (a select list), select-list aliases (a `GROUP BY`), the
    /// enclosing query (only the immediately enclosing one).
    pub(super) fn column(
        &mut self,
        c: &ColumnRef,
        origin: Origin,
        in_agg: bool,
        cx: &Cx<'_>,
    ) -> Result<Bound, AnalysisError> {
        let bound = |expr: ExprNode, col: &BoundColumn, outer| Bound {
            expr: Arc::new(Expr::new(expr).with_origin(origin)),
            ty: column(col),
            agg: None,
            win: None,
            outer,
            lateral: Vec::new(),
            shown: None,
        };
        let renamed = |a: &Attr, parts: &[String], used: usize| {
            // A reference keeps the spelling it was written with.
            let mut col = a.col.clone();
            col.name.clone_from(&parts[used - 1]);
            col
        };
        if c.plan_id.is_none()
            && let [name] = &c.name[..]
            && let Some(var) = self.lambda_var(name)
        {
            // A lambda variable shadows the enclosing query's columns.
            let mut col = var;
            col.name.clone_from(name);
            return Ok(bound(
                ExprNode::Resolved(ResolvedExpr::LambdaVar(col.clone())),
                &col,
                None,
            ));
        }
        // `acc.sum`: a field of a struct-typed lambda variable.
        if c.plan_id.is_none()
            && c.name.len() > 1
            && let Some(var) = self.lambda_var(&c.name[0])
        {
            let a = Attr {
                col: var,
                qual: super::super::ops::no_qual(),
                source: None,
                duplicate: false,
            };
            return self.resolve_attr(&a, 1, &c.name, origin, None, cx, true);
        }
        if let Some(id) = c.plan_id {
            // An aggregate call's argument over an aggregate reads its input,
            // as Spark resolves it there by name (`resolveColWithAgg`).
            let a = match cx.agg_scope {
                Some(input) if in_agg => {
                    let mut inner = *cx;
                    inner.scope = input;
                    inner.extra = None;
                    inner.agg_scope = None;
                    self.plan_column(id, &c.name, c.metadata, &inner, origin)?
                }
                _ => self.plan_column(id, &c.name, c.metadata, cx, origin)?,
            };
            self.used(&a);
            let col = renamed(&a, &c.name, c.name.len());
            return Ok(bound(
                ExprNode::Resolved(ResolvedExpr::Column(col.clone())),
                &col,
                None,
            ));
        }
        let (scope, extra) = match cx.agg_scope {
            Some(input) if in_agg => (input, None),
            _ => (cx.scope, cx.extra),
        };
        // With leniency (an `ORDER BY` over duplicate outputs, a `HAVING`
        // or `ORDER BY` over an aggregate whose select list repeats a
        // name), duplicates in the first level are looked up below it; when
        // nothing below resolves them either, they stay ambiguous rather
        // than unresolved.
        let mut lenient_dup = false;
        // The columns a `USING` join merged away answer to a qualified name.
        let joined: Vec<Attr>;
        let hidden = match (cx.rels, cx.agg_scope.is_some() && in_agg) {
            ([r], false) if c.name.len() > 1 || is_metadata(&c.name) => Some(&r.hidden[..]),
            ([r], true) if c.name.len() > 1 || is_metadata(&c.name) => {
                r.agg.as_ref().map(|i| &i.input.hidden[..])
            }
            // A join condition reads the merged-away columns of both inputs.
            (rels, false) if c.name.len() > 1 && rels.len() > 1 => {
                joined = rels.iter().flat_map(|r| r.hidden.iter().cloned()).collect();
                Some(&joined[..])
            }
            _ => None,
        };
        // Spark resolves lateral column aliases before it extracts a select-list generator, so a
        // generated column is no input column yet: an earlier plain lateral alias of its name
        // takes the name, and is ambiguous with an earlier generator's own single alias (those
        // keep their generator qualifier in `cx.lateral`; a name list or none is no alias).
        let mut lateral_first = false;
        if let ([name], Some(lateral)) = (&c.name[..], cx.lateral) {
            let cs = self.ctx.conf.case_sensitive;
            let named = |a: &&Attr| same(&a.col.name, name, cs);
            let generated = |a: &Attr| {
                a.qual
                    .iter()
                    .any(|q| q.starts_with(crate::GENERATE_QUALIFIER_PREFIX))
            };
            let plain = lateral
                .iter()
                .filter(named)
                .filter(|a| !generated(a))
                .count();
            if plain > 0
                && scope.iter().filter(named).all(&generated)
                && scope.iter().filter(named).any(&generated)
            {
                lateral_first = true;
            }
        }
        // A select-list generator's column is no input column yet (see above): an input column of
        // its name is the one an unqualified reference reads (`SELECT explode(a) AS col, col`),
        // when the generator's column is named by the select list (an alias or a name list; an unaliased `explode(a), col`
        // stays ambiguous).
        let unshadowed: Vec<Attr>;
        let scope = match &c.name[..] {
            [name] if !lateral_first => {
                let cs = self.ctx.conf.case_sensitive;
                let generated = |a: &Attr| {
                    a.qual
                        .iter()
                        .any(|q| q.starts_with(crate::GENERATE_QUALIFIER_PREFIX))
                };
                let named = |a: &&Attr| same(&a.col.name, name, cs);
                let aliased = cx
                    .lateral
                    .is_some_and(|l| l.iter().filter(named).any(generated))
                    || scope.iter().filter(named).any(|a| {
                        a.qual.iter().any(|q| {
                            q.starts_with(crate::GENERATE_QUALIFIER_PREFIX)
                                && q.ends_with(crate::GENERATE_NAMES_SUFFIX)
                        })
                    });
                if aliased
                    && scope.iter().filter(named).any(generated)
                    && scope.iter().filter(named).any(|a| !generated(a))
                {
                    unshadowed = scope
                        .iter()
                        .filter(|a| !(named(a) && generated(a)))
                        .cloned()
                        .collect();
                    &unshadowed[..]
                } else {
                    scope
                }
            }
            _ => scope,
        };
        for (i, level) in [(!lateral_first).then_some(scope), extra, hidden]
            .into_iter()
            .enumerate()
        {
            let Some(level) = level else { continue };
            let lenient = cx.lenient && i == 0;
            match self.find(level, &c.name, origin, lenient) {
                Ok(Some((a, used))) => {
                    // A `HAVING` prefers a grouping column to a select-list alias of the same
                    // name (Spark 4.2: "HAVING condition should prefer table columns over
                    // aliases").
                    if i == 0
                        && !in_agg
                        && matches!(cx.windows, WindowUse::Having)
                        && let Some(keys) = extra
                        && let Ok(Some((k, k_used))) = self.find(keys, &c.name, origin, false)
                        && k.col.id != a.col.id
                        && self.serves_path(&k, &c.name[k_used..])
                    {
                        self.used(&k);
                        return self.resolve_attr(&k, k_used, &c.name, origin, None, cx, false);
                    }
                    self.used(&a);
                    return self.resolve_attr(&a, used, &c.name, origin, None, cx, false);
                }
                Ok(None) => {
                    lenient_dup = lenient_dup || lenient;
                }
                Err(e) => return Err(e),
            }
        }
        if lenient_dup {
            // Duplicates in the first level, nothing below resolved them:
            // they stay ambiguous rather than unresolved, before a
            // function, alias, outer column or session variable can match.
            self.find(scope, &c.name, origin, false)?;
        }
        // A name no input column has may be a function written without
        // parentheses (what the parser leaves a column unless ANSI reserved
        // keywords are on). Spark 4.2 tries it before lateral aliases,
        // GROUP BY aliases and outer references.
        if let [name] = &c.name[..]
            && !(self.ctx.conf.udf_parameter_shadows_function && self.has_parameter(name))
            && let Some((written, function)) = LITERAL_FUNCTIONS
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(name))
                .copied()
            // A release without the function reads the name as a column.
            && matches!(
                self.ctx.functions.lookup(&[written.to_owned()], self.ctx.profile),
                FunctionLookup::Found(_) | FunctionLookup::KnownUnsupported
            )
        {
            // A policy's call is the built-in's, whatever the session's function order.
            let qualifier = if self.in_policy {
                vec!["system".to_owned(), "builtin".to_owned()]
            } else {
                Vec::new()
            };
            let call = Arc::new(
                Expr::new(ExprNode::Function(FunctionCall {
                    sql_operator: None,
                    name: function.to_owned(),
                    qualifier,
                    arg_names: Vec::new(),
                    args: Vec::new(),
                    distinct: false,
                    filter: None,
                    within_group: Vec::new(),
                }))
                .with_origin(origin),
            );
            return self.expr(&call, cx);
        }
        // Everything below belongs to the reader's query or session (aliases, outer columns,
        // function parameters, variables): it must not answer a name an access policy holds.
        if self.in_policy {
            return Err(unresolved(&c.name, cx.scope, origin));
        }
        if let ([name], Some(lateral)) = (&c.name[..], cx.lateral) {
            let cs = self.ctx.conf.case_sensitive;
            let hits: Vec<&Attr> = lateral
                .iter()
                .filter(|a| same(&a.col.name, name, cs))
                .collect();
            match hits[..] {
                [] => {}
                [a] => {
                    let mut col = a.col.clone();
                    col.name.clone_from(name);
                    let mut b = bound(
                        ExprNode::Resolved(ResolvedExpr::Column(col.clone())),
                        &col,
                        None,
                    );
                    b.lateral.push(col.id);
                    return Ok(b);
                }
                _ => {
                    return Err(AnalysisError::new(
                        AmbiguousLateralColumnAlias {
                            name: quoted(std::slice::from_ref(name)),
                            n: hits.len().to_string(),
                        },
                        Origin::UNKNOWN,
                    ));
                }
            }
        }
        if let [name] = &c.name[..]
            && let Some((_, alias)) = cx
                .aliases
                .iter()
                .find(|(n, _)| same(n, name, self.ctx.conf.case_sensitive))
        {
            let inner = Cx {
                aliases: &[],
                ..*cx
            };
            return self.expr(alias, &inner);
        }
        // Only the immediately enclosing query, as Spark 4.2 resolves (a
        // nested lateral join's right side sees its own left side only).
        let levels = cx.env.outer.iter().enumerate().rev().take(1);
        for (level, outer) in levels.filter(|_| cx.outer) {
            // Spark binds an unqualified outer name to the aggregate's input
            // first (an output alias of the same name is then not reached),
            // so the input columns the output does not carry come first.
            let mut hit = if outer.fallback.is_empty() {
                None
            } else {
                self.find(&outer.fallback, &c.name, origin, false)?
            };
            if hit.is_none() {
                hit = self.find(&outer.scope, &c.name, origin, false)?;
            }
            if hit.is_none() && outer.lateral && c.name.len() > 1 {
                hit = self.find(&outer.hidden, &c.name, origin, false)?;
            }
            if let Some((a, used)) = hit {
                self.used(&a);
                let b = self.resolve_attr(&a, used, &c.name, origin, Some(level), cx, false)?;
                return Ok(if outer.lateral && used == c.name.len() {
                    qualify_lateral(b, &a)
                } else {
                    b
                });
            }
        }
        // `grouping__id` is the grouping id Spark's aggregate rule reads
        // before a function parameter of that name can: outside a grouping
        // context it is `UNSUPPORTED_GROUPING_EXPRESSION`.
        if let [name] = &c.name[..]
            && name.eq_ignore_ascii_case("grouping__id")
            && !cx.grouping
            && !self.ctx.conf.udf_parameter_shadows_function
            && self.has_parameter(name)
        {
            return Err(AnalysisError::new(UnsupportedGroupingExpression {}, origin));
        }
        // The parameters of the SQL function being resolved rank after
        // everything else, but before a session variable.
        if let Some(b) = self.parameter(&c.name, origin, cx.env.outer.len())? {
            return Ok(b);
        }
        // A name no column or outer reference has may be a session
        // variable (`v`, `session.v` or `system.session.v`): Spark
        // resolves columns and outer references first, then variables. A
        // name of another shape, or one naming no variable, stays an
        // unresolved column. The reference becomes the variable's current
        // value as a typed literal, so no physical, executor or plan-codec
        // change is needed; the expression keeps the spelling it was
        // written with for names and errors.
        // A nested value resolves from its constructor; `v.f` of a struct
        // variable reads its field.
        let nested = match self.variables().get(&c.name) {
            Some(var) => match &var.value {
                VariableValue::Nested(e) => Some((var, Arc::clone(e), c.name.len())),
                VariableValue::Scalar(_) => None,
            },
            None => {
                self.variables()
                    .get_struct_prefix(&c.name)
                    .and_then(|(var, used)| match &var.value {
                        VariableValue::Nested(e) => Some((var, Arc::clone(e), used)),
                        // A NULL struct: its fields are NULLs of the declared type.
                        VariableValue::Scalar(Literal::Null(_)) => {
                            let null = Arc::new(Expr::new(ExprNode::Literal(Literal::Null(None))));
                            let typed = Arc::new(Expr::new(ExprNode::Cast {
                                expr: null,
                                to: var.data_type.clone(),
                                mode: crate::CastMode::Default,
                            }));
                            Some((var, typed, used))
                        }
                        VariableValue::Scalar(_) => None,
                    })
            }
        };
        if let Some((var, ctor, used)) = nested {
            let value = var.value.sql();
            let mut e = ctor;
            for field in &c.name[used..] {
                e = Arc::new(
                    Expr::new(ExprNode::Field {
                        base: e,
                        name: field.clone(),
                    })
                    .with_origin(origin),
                );
            }
            let mut b = self.expr(&e, cx)?;
            let (top, var_name) = (&c.name[c.name.len() - 1], &c.name[used - 1]);
            let mut text = format!(
                "variablereference(system.session.{}={})",
                var_name.to_lowercase(),
                value
            );
            for field in &c.name[used..] {
                text = format!("{text}.{field}");
            }
            b.shown = Some(named_as(top, text, c, origin));
            return Ok(b);
        }
        if let Some(var) = self.variables().get(&c.name) {
            let Some(name) = c.name.last() else {
                debug_assert!(false, "a variable name is never empty");
                return Err(unresolved(&c.name, cx.scope, origin));
            };
            let col = BoundColumn {
                id: self.fresh(),
                name: name.clone(),
                data_type: var.data_type.clone(),
                nullable: matches!(var.value, VariableValue::Scalar(Literal::Null(_))),
            };
            return Ok(Bound {
                expr: Arc::new(
                    Expr::new(ExprNode::Literal(
                        var.value
                            .as_literal()
                            .cloned()
                            .unwrap_or(Literal::Null(None)),
                    ))
                    .with_origin(origin),
                ),
                ty: column(&col),
                agg: None,
                win: None,
                outer: None,
                lateral: Vec::new(),
                // Inside another expression's name Spark spells a variable
                // `variablereference(system.session.v=<value>)`; a bare select item keeps `v`.
                shown: Some(named_as(
                    name,
                    format!(
                        "variablereference(system.session.{}={})",
                        name.to_lowercase(),
                        var.value.sql()
                    ),
                    c,
                    origin,
                )),
            });
        }
        if self.parameter_attrs().is_empty() {
            return Err(unresolved(&c.name, cx.scope, origin));
        }
        // A parameter the name matches is out of reach here (the body
        // nests deeper than a parameter is visible), and Spark proposes
        // nothing for it.
        let cs = self.ctx.conf.case_sensitive;
        let candidates: Vec<Attr> = cx
            .scope
            .iter()
            .chain(
                self.parameter_attrs()
                    .iter()
                    .filter(|a| !matches!(&c.name[..], [n] if same(&a.col.name, n, cs))),
            )
            .cloned()
            .collect();
        Err(unresolved(&c.name, &candidates, origin))
    }

    /// `df["a"]`: the column `name` of the relations carrying `id` in the
    /// operator's subtree. With `metadata`, `df.metadataColumn("a")`: only
    /// their metadata columns.
    pub(super) fn plan_column(
        &self,
        id: crate::PlanId,
        name: &[String],
        metadata: bool,
        cx: &Cx<'_>,
        origin: Origin,
    ) -> Result<Attr, AnalysisError> {
        let cs = self.ctx.conf.case_sensitive;
        let carried = || {
            if metadata {
                metadata_carriers(cx, id)
            } else {
                carriers(cx, id)
            }
        };
        let pick = |carried: Vec<Attr>, scope: &[Attr]| {
            let mut hits: Vec<Attr> = Vec::new();
            for a in carried {
                let seen = scope.iter().find(|s| s.col.id == a.col.id);
                if let Some(seen) = seen
                    && name.len() == 1
                    && same(&a.col.name, &name[0], cs)
                    && !hits.iter().any(|h| h.col.id == a.col.id)
                {
                    let duplicate = a.duplicate || seen.duplicate;
                    // The scope's attribute knows the nullability after an
                    // outer join; the carrier's is the input's own.
                    let mut col = a.col;
                    col.nullable = seen.col.nullable;
                    hits.push(Attr {
                        duplicate,
                        col,
                        ..a
                    });
                }
            }
            // As `find`: a union input's repeat of a column does not count
            // among several matches.
            if hits.len() > 1 {
                hits.retain(|a| !a.duplicate);
            }
            hits
        };
        let sql_name = format!("\"{}\"", name.join("."));
        let written = origin;
        // The error names the DataFrame the reference belongs to.
        let origin = match origin.plan_id {
            Some(_) => origin,
            None => origin.with_plan_id(id),
        };
        // Only the operator's own subtree: Spark 4.2 does not resolve a
        // DataFrame reference against an enclosing query (golden case
        // `outer`).
        let mut hits = pick(carried(), cx.scope);
        if hits.is_empty() {
            // A key a `USING` join merged away (`right["id"]` after
            // `left.join(right, "id")`) is hidden, not gone: Spark resolves
            // the reference to the input's own attribute, and the operator
            // reveals it from the hidden list as for a qualified name.
            let hidden: Vec<Attr> = cx
                .rels
                .iter()
                .flat_map(|r| r.hidden.iter().cloned())
                .collect();
            hits = pick(carried(), &hidden);
        }
        // A filter's or sort's retry: the columns a projection below
        // dropped, which Spark adds back (`ResolveMissingReferences`).
        if hits.is_empty()
            && let Some(extra) = cx.extra
        {
            hits = pick(carried(), extra);
        }
        if hits.is_empty()
            && !metadata
            && !(cx.widens && cx.extra.is_none())
            && self.ctx.profile < crate::analyzer::SparkProfile::V4_0
            && let Some(err) = self.missing_on_3_5(id, name, cx, origin)
        {
            return Err(err);
        }
        // Over an aggregate, from Spark 4.0, a reference whose DataFrame is below but whose column
        // the aggregate drops resolves by name in the aggregate's input (`resolveColWithAgg`), and
        // outside an aggregate's inputs it is a name without its DataFrame again
        // (`RemoveTempResolvedColumn`): `CheckAnalysis` proposes the operator's input (Spark 4.2.1
        // Connect `a.groupBy(a["id"]).count().filter(a["x"] > 1)`).
        if hits.is_empty()
            && !metadata
            && self.ctx.profile >= crate::analyzer::SparkProfile::V4_0
            && let Some(input) = cx.agg_scope
            && let [n] = name
            && !carriers(cx, id).is_empty()
            && input.iter().filter(|a| same(&a.col.name, n, cs)).count() == 1
        {
            return Err(unresolved(name, cx.scope, written));
        }
        match hits.len() {
            1 => Ok(hits.remove(0)),
            0 => Err(AnalysisError::new(
                CannotResolveDataframeColumn { name: sql_name },
                origin,
            )),
            _ => Err(AnalysisError::new(
                AmbiguousColumnReference { name: sql_name },
                origin,
            )),
        }
    }

    /// Spark 3.5 resolves `df["a"]` to the DataFrame's own attribute even when it does not reach the
    /// operator (no union leaf rule, no plan id on a widening cast), and `CheckAnalysis` refuses
    /// the operator: `MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION` when the input has
    /// a column of that name, else `RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT` (Spark 3.5.7 Connect
    /// run: `a.union(c).select(a["id"])` with `c`'s `id` a double, and `a.union(b).select(b["id"])`).
    /// `None` when the DataFrame below has no such column.
    fn missing_on_3_5(
        &self,
        id: crate::PlanId,
        name: &[String],
        cx: &Cx<'_>,
        origin: Origin,
    ) -> Option<AnalysisError> {
        let cs = self.ctx.conf.case_sensitive;
        let [n] = name else { return None };
        let a = carriers(cx, id)
            .into_iter()
            .find(|a| same(&a.col.name, n, cs))?;
        let quoted = |s: &str| format!("\"{s}\"");
        let missing = quoted(&a.col.name);
        let input = cx
            .scope
            .iter()
            .map(|b| quoted(&b.col.name))
            .collect::<Vec<_>>()
            .join(", ");
        let operator = format!("!{}", cx.op);
        let same_name = cx.scope.iter().any(|b| same(&b.col.name, n, cs));
        Some(if same_name {
            AnalysisError::new(
                krishiv_common::error::MissingAttributesResolvedAttributeAppearInOperation {
                    missing_attributes: missing.clone(),
                    input,
                    operator,
                    operation: missing,
                },
                origin,
            )
        } else {
            AnalysisError::new(
                krishiv_common::error::MissingAttributesResolvedAttributeMissingFromInput {
                    missing_attributes: missing,
                    input,
                    operator,
                },
                origin,
            )
        })
    }

    /// The attribute `parts` names in `scope` and how many parts it used:
    /// with the longest qualifier that matches (a suffix of the attribute's;
    /// `catalog.db.table.branch_b` has four parts), then by name alone; the
    /// first form with any match decides. Several matches are
    /// `AMBIGUOUS_REFERENCE`, or no match when `lenient`. A single match with
    /// leftover parts resolves them as struct fields in
    /// [`Self::resolve_attr`].
    pub(in crate::analyzer) fn find(
        &self,
        scope: &[Attr],
        parts: &[String],
        origin: Origin,
        lenient: bool,
    ) -> Result<Option<(Attr, usize)>, AnalysisError> {
        let cs = self.ctx.conf.case_sensitive;
        for q in (0..parts.len()).rev() {
            let mut hits: Vec<&Attr> = Vec::new();
            for a in scope {
                let qualified = a.qual.len() >= q
                    && a.qual[a.qual.len() - q..]
                        .iter()
                        .zip(&parts[..q])
                        .all(|(x, y)| same(x, y, cs));
                if qualified
                    && same(&a.col.name, &parts[q], cs)
                    && !hits.iter().any(|h| h.col.id == a.col.id)
                {
                    hits.push(a);
                }
            }
            // Spark's `getCandidatesForResolution`: among several matches,
            // a union input's re-aliased repeat of a column does not count.
            if hits.len() > 1 {
                hits.retain(|a| !a.duplicate);
            }
            match hits[..] {
                [] => continue,
                [a] if parts.len() > q + 1 => {
                    // A longer path may name struct fields below the
                    // column; the caller resolves them (or reports the
                    // base type when the column is not a struct).
                    return Ok(Some((a.clone(), q + 1)));
                }
                [a] => return Ok(Some((a.clone(), q + 1))),
                _ if lenient => return Ok(None),
                _ => {
                    let mut names: Vec<String> = hits
                        .iter()
                        .map(|a| {
                            // A select-list generator's reserved qualifier is
                            // internal; Spark prints its columns bare.
                            let mut p: Vec<String> = a
                                .qual
                                .iter()
                                .filter(|q| !q.starts_with(crate::GENERATE_QUALIFIER_PREFIX))
                                .cloned()
                                .collect();
                            p.push(a.col.name.clone());
                            quoted(&p)
                        })
                        .collect();
                    names.sort();
                    return Err(AnalysisError::new(
                        AmbiguousReference {
                            name: quoted(parts),
                            reference_names: format!("[{}]", names.join(", ")),
                        },
                        origin,
                    ));
                }
            }
        }
        Ok(None)
    }

    /// Whether the struct fields `rest` exist below the column `k` (a path longer than the column
    /// reads fields; a column that holds none of them leaves the name to another candidate).
    fn serves_path(&self, k: &Attr, rest: &[String]) -> bool {
        let cs = self.ctx.conf.case_sensitive;
        let mut ty = &k.col.data_type;
        for part in rest {
            // A field of a `NULL` (`void`) column is `NULL`.
            if matches!(ty, krishiv_types::DataType::Null) {
                return true;
            }
            let krishiv_types::DataType::Struct(s) = ty else {
                return false;
            };
            let Some(f) = s.fields().iter().find(|f| same(f.name(), part, cs)) else {
                return false;
            };
            ty = f.data_type();
        }
        true
    }

    /// `struct` with named children as `named_struct`, or `None` when every
    /// child defaults to `colN`: a column contributes its (written) name, a
    /// struct field its field name, an alias its output name.
    pub(super) fn struct_names(
        &self,
        f: &FunctionCall,
        kids: &[Bound],
        origin: Origin,
    ) -> Option<Arc<Expr>> {
        let mut names = Vec::with_capacity(kids.len());
        for (i, k) in kids.iter().enumerate() {
            let name = match &k.expr.node {
                ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::LambdaVar(c)) => {
                    c.name.clone()
                }
                // A lateral reference is named `outer(t.x)` for display; the
                // struct field is the column's own name.
                ExprNode::Resolved(ResolvedExpr::OuterColumn(c)) => outer_column_name_of(&c.name),
                ExprNode::Resolved(ResolvedExpr::Field { name, .. }) => name.clone(),
                ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => output.name.clone(),
                // A column written in the call names its field even when it
                // binds to a value (a SQL function's parameter, `STRUCT(a, b)`).
                _ => match f.args.get(i).map(|a| &a.node) {
                    Some(ExprNode::Column(c)) => c
                        .name
                        .last()
                        .cloned()
                        .unwrap_or_else(|| format!("col{}", i + 1)),
                    _ => format!("col{}", i + 1),
                },
            };
            names.push(name);
        }
        if names
            .iter()
            .enumerate()
            .all(|(i, n)| *n == format!("col{}", i + 1))
            && !f
                .args
                .iter()
                .any(|a| matches!(a.node, ExprNode::Alias { .. }))
        {
            return None;
        }
        let mut args = Vec::with_capacity(2 * kids.len());
        for (name, k) in names.into_iter().zip(kids) {
            args.push(Arc::new(
                Expr::new(ExprNode::Literal(Literal::String(name))).with_origin(origin),
            ));
            args.push(Arc::clone(&k.expr));
        }
        Some(Arc::new(
            Expr::new(ExprNode::Function(FunctionCall {
                sql_operator: None,
                name: "named_struct".to_owned(),
                qualifier: Vec::new(),
                args,
                arg_names: Vec::new(),
                distinct: f.distinct,
                filter: None,
                within_group: Vec::new(),
            }))
            .with_origin(origin),
        ))
    }

    /// `UpdateFields(base, ops)` (PySpark `withField`/`dropFields`): the
    /// struct is rebuilt by `named_struct`, keeping every field the ops do
    /// not touch, so the executor and the kernels get nothing new. A `With`
    /// replaces every field matching its name (compared per
    /// `spark.sql.caseSensitive`) in place, else appends the field last; a
    /// `Drop` removes every matching field and ignores names that match
    /// nothing. The rewrite is `CASE WHEN base IS NULL THEN CAST(NULL AS
    /// <new type>) ELSE named_struct(...) END`, bound here, so its field
    /// order, names, types and nullability are the rewritten
    /// `named_struct`'s and no resolved plan holds the node. The base
    /// appears several times in the rewrite: a nondeterministic base would
    /// read a different value per use, and nothing below binds it once, so
    /// that is `KRISHIV_UNSUPPORTED_FEATURE`.
    pub(super) fn update_fields(
        &mut self,
        e: &Arc<Expr>,
        ops: &[FieldOp],
        kids: &[Bound],
        cx: &Cx<'_>,
    ) -> Result<Bound, AnalysisError> {
        let base = &kids[0];
        let struct_type = match &base.ty.data_type {
            Some(DataType::Struct(st)) => st.clone(),
            _ => {
                let shown = with_children(e, kids.iter().map(Bound::shown).collect());
                return Err(AnalysisError::new(
                    DatatypeMismatchUnexpectedInputType {
                        sql_expr: format!("\"{}\"", pretty(&shown, self.ctx.conf.session_zone)),
                        param_index: ordinal(0),
                        required_type: "\"STRUCT\"".to_owned(),
                        input_sql: format!(
                            "\"{}\"",
                            pretty(&base.shown(), self.ctx.conf.session_zone)
                        ),
                        input_type: quoted_type(base.ty.data_type.as_ref()),
                    },
                    e.origin,
                ));
            }
        };
        if !is_deterministic(&base.expr) {
            return Err(unsupported(
                "withField/dropFields of a nondeterministic expression",
                e.origin,
            ));
        }
        let cs = self.ctx.conf.case_sensitive;
        // One output field per kept struct field (a field extraction of the
        // resolved base, as the SQL path reads it), then the appended ones.
        let mut out: Vec<(String, Arc<Expr>, DataType, bool)> = Vec::new();
        for (ordinal, field) in struct_type.fields().iter().enumerate() {
            // The new struct keeps each field's declared nullability (Spark's `UpdateFields`): a NULL
            // base is the NULL branch below, not a NULL field.
            let nullable = field.nullable();
            let value = Arc::new(
                Expr::new(ExprNode::Resolved(ResolvedExpr::Field {
                    base: Arc::clone(&base.expr),
                    ordinal,
                    name: field.name().to_owned(),
                    data_type: field.data_type().clone(),
                    nullable,
                }))
                .with_origin(e.origin),
            );
            out.push((
                field.name().to_owned(),
                value,
                field.data_type().clone(),
                nullable,
            ));
        }
        let mut values = kids[1..].iter();
        for op in ops {
            match op {
                FieldOp::With { name, .. } => {
                    let Some(v) = values.next() else {
                        return Err(unsupported("a struct update without its value", e.origin));
                    };
                    let updated = (
                        name.clone(),
                        Arc::clone(&v.expr),
                        v.ty.data_type.clone().unwrap_or(DataType::Null),
                        v.ty.nullable,
                    );
                    let mut matched = false;
                    for slot in out.iter_mut() {
                        if same(&slot.0, name, cs) {
                            *slot = updated.clone();
                            matched = true;
                        }
                    }
                    if !matched {
                        out.push(updated);
                    }
                }
                FieldOp::Drop { name } => {
                    out.retain(|slot| !same(&slot.0, name, cs));
                }
            }
        }
        if out.is_empty() {
            return Err(AnalysisError::new(
                DatatypeMismatchCannotDropAllFields {
                    sql_expr: format!(
                        "\"{}\"",
                        pretty(
                            &with_children(e, kids.iter().map(Bound::shown).collect()),
                            self.ctx.conf.session_zone
                        )
                    ),
                },
                e.origin,
            ));
        }
        let new_type = DataType::Struct(StructType::new(
            out.iter()
                .map(|(name, _, t, n)| StructField::new(name.clone(), t.clone(), *n)),
        ));
        // `named_struct(name0, val0, ...)`: bound here, so the output field
        // names, types and nullability are the analyzer's own.
        let mut struct_args: Vec<Arc<Expr>> = Vec::with_capacity(2 * out.len());
        for (name, value, _, _) in &out {
            struct_args.push(Arc::new(
                Expr::new(ExprNode::Literal(Literal::String(name.clone()))).with_origin(e.origin),
            ));
            struct_args.push(Arc::clone(value));
        }
        let struct_call = Arc::new(
            Expr::new(ExprNode::Function(FunctionCall {
                sql_operator: None,
                within_group: Vec::new(),
                name: "named_struct".to_owned(),
                qualifier: Vec::new(),
                args: struct_args,
                arg_names: Vec::new(),
                distinct: false,
                filter: None,
            }))
            .with_origin(e.origin),
        );
        let rebuilt = self.expr(&struct_call, cx)?;
        let cond = self.operator_call(Builtin::IsNull, e.origin, std::slice::from_ref(base))?;
        let null_branch = {
            let null =
                Arc::new(Expr::new(ExprNode::Literal(Literal::Null(None))).with_origin(e.origin));
            let cast = Arc::new(
                Expr::new(ExprNode::Cast {
                    expr: null,
                    to: new_type,
                    mode: CastMode::Default,
                })
                .with_origin(e.origin),
            );
            self.expr(&cast, cx)?
        };
        let mut b = self.operator_call(Builtin::When, e.origin, &[cond, null_branch, rebuilt])?;
        // The field values were bound before and rebinding them in the
        // `named_struct` dropped their markers (an aggregate, a window
        // expression, an outer or lateral reference): carry them over.
        b.carry_markers(kids);
        // Shown as written (`update_fields(...)`), not the rewrite.
        b.shown = Some(shown_update(e, ops, kids, cs));
        Ok(b)
    }

    /// The attribute `a` matched with `used` of `parts`: the column itself,
    /// or the struct fields the leftover parts name below it (Spark's
    /// `GetStructField` chain), resolved under `spark.sql.caseSensitive`.
    /// `outer` is `Some` for a column of the enclosing query.
    #[expect(
        clippy::too_many_arguments,
        reason = "one binding site shared by columns, outer references and lambda variables"
    )]
    pub(in crate::analyzer) fn resolve_attr(
        &mut self,
        a: &Attr,
        used: usize,
        parts: &[String],
        origin: Origin,
        outer: Option<usize>,
        cx: &Cx<'_>,
        lambda: bool,
    ) -> Result<Bound, AnalysisError> {
        // A reference keeps the spelling it was written with.
        let mut col = a.col.clone();
        col.name.clone_from(&parts[used - 1]);
        let node = match outer {
            None if lambda => ExprNode::Resolved(ResolvedExpr::LambdaVar(col.clone())),
            None => ExprNode::Resolved(ResolvedExpr::Column(col.clone())),
            Some(_) => ExprNode::Resolved(ResolvedExpr::OuterColumn(col.clone())),
        };
        if used == parts.len() {
            return Ok(Bound {
                expr: Arc::new(Expr::new(node).with_origin(origin)),
                ty: column(&col),
                agg: None,
                win: None,
                outer,
                lateral: Vec::new(),
                shown: None,
            });
        }
        let cs = self.ctx.conf.case_sensitive;
        let mut ty = column(&col);
        let mut base = Arc::new(Expr::new(node).with_origin(origin));
        let mut parent = parts[used - 1].clone();
        for (i, part) in parts.iter().enumerate().skip(used) {
            // `ExtractValue.applyOrNull`: a field of a `NULL` (`void`) base is `NULL`, and stays so below it.
            if ty.data_type.is_none() {
                base =
                    Arc::new(Expr::new(ExprNode::Literal(Literal::Null(None))).with_origin(origin));
                parent.clone_from(&parts[parts.len() - 1]);
                break;
            }
            // A map or an array below the path: the rest are lookups (`m.a.b` is `m['a']['b']`, and
            // `items.price` over an array of structs is the price of every element).
            if matches!(ty.data_type, Some(DataType::Map(_) | DataType::Array(_))) {
                let mut chain = Expr::clone(&base);
                for rest in &parts[i..] {
                    chain = Expr::new(ExprNode::Field {
                        base: Arc::new(chain),
                        name: rest.clone(),
                    })
                    .with_origin(origin);
                }
                let mut bound = self.expr(&Arc::new(chain), cx)?;
                // Spark names the path by its last part (`col1.field` over a map is `field`,
                // so a later item reads it as a lateral alias), spelled in full in other names.
                let text = pretty(&bound.shown(), None);
                bound.shown = Some(named_as(
                    &parts[parts.len() - 1],
                    text,
                    &crate::ColumnRef::new(Vec::new()),
                    origin,
                ));
                return Ok(bound);
            }
            let st = match &ty.data_type {
                Some(DataType::Struct(st)) => st.clone(),
                _ => {
                    let other = ty
                        .data_type
                        .as_ref()
                        .map_or_else(|| "VOID".to_owned(), DataType::sql);
                    return Err(AnalysisError::new(
                        InvalidExtractBaseFieldType {
                            base: format!("\"{parent}\""),
                            other: format!("\"{other}\""),
                        },
                        origin,
                    ));
                }
            };
            let (ordinal, field) = find_field(&parts[..=i], &st, cs, origin)?;
            parent.clone_from(part);
            let field_ty = arg_type(field.data_type().clone(), field.nullable() || ty.nullable);
            base = Arc::new(
                Expr::new(ExprNode::Resolved(ResolvedExpr::Field {
                    base: Arc::clone(&base),
                    ordinal,
                    name: part.clone(),
                    data_type: field_ty.data_type.clone().unwrap_or(DataType::Null),
                    nullable: field_ty.nullable,
                }))
                .with_origin(origin),
            );
            ty = field_ty;
        }
        // A dotted column path that reads fields is named by the last field (Spark wraps the
        // resolved path in an alias), but spelled in full inside other names.
        let shown = Some(named_as(
            &parent,
            pretty(&base, None),
            &crate::ColumnRef::new(Vec::new()),
            origin,
        ));
        Ok(Bound {
            expr: base,
            ty,
            agg: None,
            win: None,
            outer,
            lateral: Vec::new(),
            shown,
        })
    }

    pub(in crate::analyzer) fn sub_env(&mut self, cx: &Cx<'_>) -> Arc<Env> {
        let mut outer = cx.env.outer.clone();
        // Over an aggregate, a subquery also sees its grouping attributes.
        let mut scope = cx.scope.to_vec();
        if cx.agg_scope.is_some() {
            scope.extend(cx.extra.unwrap_or_default().iter().cloned());
        }
        // Spark resolves a reference to an input column that is no grouping
        // column too (the check after analysis refuses it), before the
        // aggregate's own output.
        let fallback: Arc<[Attr]> = cx.agg_scope.map_or_else(
            || Arc::from(Vec::new()),
            |input| {
                input
                    .iter()
                    .filter(|a| !scope.iter().any(|s| s.col.id == a.col.id))
                    .cloned()
                    .collect()
            },
        );
        let hidden: Vec<Attr> = cx
            .rels
            .iter()
            .flat_map(|r| r.hidden.iter().cloned())
            .collect();
        // Only `HAVING` lends its aggregate to the subquery: in a select
        // list or `ORDER BY`, Spark raises what the call raises in the
        // subquery (`INVALID_WHERE_CONDITION`).
        let having = cx
            .agg_scope
            .filter(|_| cx.op == "Filter")
            .map(Arc::<[Attr]>::from);
        outer.push(super::super::resolve::Level {
            scope: scope.into(),
            lateral: false,
            hidden: hidden.into(),
            fallback,
            having,
            ids: None,
        });
        self.env(cx.env.ctes.clone(), cx.env.ctes_id, outer)
    }

    /// The field `name` of the struct `b`, as `b.name` or `b['name']`.
    pub(super) fn struct_field(
        &self,
        e: &Expr,
        b: &Bound,
        name: &str,
    ) -> Result<(Arc<Expr>, ArgType), AnalysisError> {
        let st = match &b.ty.data_type {
            Some(DataType::Struct(st)) => st.clone(),
            _ => {
                let other =
                    b.ty.data_type
                        .as_ref()
                        .map_or_else(|| "VOID".to_owned(), DataType::sql);
                return Err(AnalysisError::new(
                    InvalidExtractBaseFieldType {
                        base: format!("\"{}\"", pretty(&b.shown(), self.ctx.conf.session_zone)),
                        other: format!("\"{other}\""),
                    },
                    e.origin,
                ));
            }
        };
        let cs = self.ctx.conf.case_sensitive;
        let (ordinal, field) = find_field(&[name.to_owned()], &st, cs, e.origin)?;
        let ty = arg_type(field.data_type().clone(), field.nullable() || b.ty.nullable);
        let expr = Arc::new(
            Expr::new(ExprNode::Resolved(ResolvedExpr::Field {
                base: Arc::clone(&b.expr),
                ordinal,
                name: name.to_owned(),
                data_type: ty.data_type.clone().unwrap_or(DataType::Null),
                nullable: ty.nullable,
            }))
            .with_origin(e.origin),
        );
        Ok((expr, ty))
    }
}

/// The update `e` as its column is named: over its resolved children, and, when every op adds a field
/// and names repeat, with one `WithField` per name (first position, last name and value), as Spark's
/// `OptimizeUpdateFields` does before naming.
fn shown_update(e: &Arc<Expr>, ops: &[FieldOp], kids: &[Bound], cs: bool) -> Arc<Expr> {
    let all_with = ops.iter().all(|op| matches!(op, FieldOp::With { .. }));
    let mut values = kids[1..].iter();
    let mut named: Vec<FieldOp> = Vec::with_capacity(ops.len());
    for op in ops {
        match op {
            FieldOp::With { name, value } => {
                let value = values
                    .next()
                    .map_or_else(|| Arc::clone(value), Bound::shown);
                let next = FieldOp::With {
                    name: name.clone(),
                    value,
                };
                let repeated = named.iter_mut().find(
                    |seen| matches!(seen, FieldOp::With { name: n, .. } if same(n, name, cs)),
                );
                match repeated {
                    Some(seen) if all_with => *seen = next,
                    _ => named.push(next),
                }
            }
            FieldOp::Drop { name } => named.push(FieldOp::Drop { name: name.clone() }),
        }
    }
    let base = kids[0].shown();
    Arc::new(Expr::new(ExprNode::UpdateFields { base, ops: named }).with_origin(e.origin))
}

/// The outer reference `b` to `a`, a column of a lateral join's left side,
/// named as Spark prints it inside a name: `outer(t.c)`, qualified.
fn qualify_lateral(mut b: Bound, a: &Attr) -> Bound {
    let ExprNode::Resolved(ResolvedExpr::OuterColumn(c)) = &b.expr.node else {
        return b;
    };
    let mut col = c.clone();
    let qual: Vec<&str> = a.qual.iter().map(String::as_str).collect();
    // A column name holding a dot is quoted, so the name taken back out of
    // this text (`pretty::outer_column_name`) is the column's, not its tail.
    let name = if c.name.contains('.') {
        format!("`{}`", c.name.replace('`', "``"))
    } else {
        c.name.clone()
    };
    col.name = format!(
        "outer({}{}{})",
        qual.join("."),
        if qual.is_empty() { "" } else { "." },
        name
    );
    b.expr = Arc::new(
        Expr::new(ExprNode::Resolved(ResolvedExpr::OuterColumn(col))).with_origin(b.expr.origin),
    );
    b
}

/// The column an `outer(..)` display name stands for; any other name as it is.
fn outer_column_name_of(name: &str) -> String {
    match name
        .strip_prefix("outer(")
        .and_then(|n| n.strip_suffix(')'))
    {
        Some(inner) => super::pretty::outer_column_name(inner),
        None => name.to_owned(),
    }
}
