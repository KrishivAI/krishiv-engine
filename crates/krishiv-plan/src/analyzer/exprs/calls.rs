// SPDX-License-Identifier: Apache-2.0
//! Function calls: named arguments, typed and folded calls, `schema_of_csv`, `ntile` and the legacy day count.

use super::*;

/// The session `TIME` gate, given to `schema_of_csv` inference as the CSV
/// option named as the conf.
const TIME_TYPE_CONF: &str = krishiv_common::config::TIME_TYPE_ENABLED;

/// The session's parser policy, given to `schema_of_csv` inference as the
/// CSV option named as the conf.
const PARSER_POLICY_CONF: &str = "spark.sql.legacy.timeParserPolicy";

/// The default message of `assert_true(cond)`: `'<cond>' is not true!`,
/// with casts stripped as Spark's `toPrettySQL` strips them.
pub(super) fn assert_message(cond: &Bound, origin: Origin, zone: Option<SessionZone>) -> Bound {
    let mut shown = cond.shown();
    while let ExprNode::Cast { expr, .. } = &shown.node {
        shown = Arc::clone(expr);
    }
    let message = format!("'{}' is not true!", pretty(&shown, zone));
    Bound {
        expr: Arc::new(Expr::new(ExprNode::Literal(Literal::String(message))).with_origin(origin)),
        ty: arg_type(DataType::String, false),
        agg: None,
        win: None,
        outer: None,
        lateral: Vec::new(),
        shown: None,
    }
}

/// The omitted constant of `hll_sketch_agg(c)` (`lgConfigK` 12), `hll_union_agg(s)` and `hll_union(a, b)` (`allowDifferentLgK`
/// `false`): Spark's constructors write them, and the column name shows them.
pub(super) fn hll_default(name: &str, n: usize, origin: Origin) -> Option<Bound> {
    match (name, n) {
        // Theta: `lgNomEntries` 12 when omitted (`ThetaSketchUtils.DEFAULT_LG_NOM_LONGS`).
        ("hll_sketch_agg" | "theta_sketch_agg" | "theta_union_agg", 1) | ("theta_union", 2) => {
            Some(default_argument(
                Literal::Integer(12),
                DataType::Integer,
                false,
                origin,
            ))
        }
        ("hll_union_agg", 1) | ("hll_union", 2) => Some(default_argument(
            Literal::Boolean(false),
            DataType::Boolean,
            false,
            origin,
        )),
        _ => None,
    }
}

/// The omitted trailing constants of the Tuple sketch functions (`lgNomEntries` 12, mode `'sum'`), as Spark's constructors
/// write them: `tuple_sketch_agg_*(key, summary[, lg[, mode]])`, `tuple_union_agg_*(sketch[, lg[, mode]])`,
/// `tuple_union_*(a, b[, lg[, mode]])`, `tuple_intersection_agg_*(sketch[, mode])`, `tuple_intersection_*(a, b[, mode])`
/// and `tuple_sketch_summary_*(sketch[, mode])`.
pub(super) fn tuple_defaults(name: &str, n: usize, origin: Origin) -> Vec<Bound> {
    let lg = || default_argument(Literal::Integer(12), DataType::Integer, false, origin);
    let mode = || {
        default_argument(
            Literal::String("sum".to_owned()),
            DataType::String,
            false,
            origin,
        )
    };
    let Some(rest) = name.strip_prefix("tuple_") else {
        return Vec::new();
    };
    let sized = |base: usize| match n.checked_sub(base) {
        Some(0) => vec![lg(), mode()],
        Some(1) => vec![mode()],
        _ => Vec::new(),
    };
    if rest.starts_with("sketch_agg_") {
        sized(2)
    } else if rest.starts_with("union_agg_") {
        sized(1)
    } else if rest.starts_with("union_") {
        sized(2)
    } else if rest.starts_with("intersection_agg_") {
        if n == 1 { vec![mode()] } else { Vec::new() }
    } else if rest.starts_with("intersection_") || rest.starts_with("sketch_summary_") {
        let base = if rest.starts_with("sketch_summary_") {
            1
        } else {
            2
        };
        if n == base { vec![mode()] } else { Vec::new() }
    } else {
        Vec::new()
    }
}

/// The omitted trailing constants of the `approx_top_k` family, as Spark's constructors write them: `k` 5 and
/// `maxItemsTracked` 10000 (`approx_top_k(x[, k[, max]])`, `approx_top_k_accumulate(x[, max])`,
/// `approx_top_k_estimate(state[, k])`) and the combine's `-1`, "no size given" (`approx_top_k_combine(state[, max])`).
pub(super) fn top_k_defaults(name: &str, n: usize, origin: Origin) -> Vec<Bound> {
    use krishiv_functions::registry::approx_top_k::{
        DEFAULT_K, DEFAULT_MAX_ITEMS_TRACKED, VOID_MAX_ITEMS_TRACKED,
    };
    let int = |v: i32| default_argument(Literal::Integer(v), DataType::Integer, false, origin);
    match (name, n) {
        ("approx_top_k", 1) => vec![int(DEFAULT_K), int(DEFAULT_MAX_ITEMS_TRACKED)],
        ("approx_top_k", 2) | ("approx_top_k_accumulate", 1) => {
            vec![int(DEFAULT_MAX_ITEMS_TRACKED)]
        }
        ("approx_top_k_estimate", 1) => vec![int(DEFAULT_K)],
        ("approx_top_k_combine", 1) => vec![int(VOID_MAX_ITEMS_TRACKED)],
        _ => Vec::new(),
    }
}

/// The arguments of a Tuple sketch call whose size or mode is omitted: the written ones, the defaults, then the
/// aggregate's `FILTER` (kept after them), and how many precede the filter. Out of line: the recursive resolver
/// calls it, and its frame must stay small.
#[inline(never)]
pub(super) fn tuple_args(
    name: &str,
    kids: &[Bound],
    n: usize,
    origin: Origin,
) -> Option<(Vec<Bound>, usize)> {
    let defaults = if name.starts_with("tuple_") {
        tuple_defaults(name, n, origin)
    } else if name.starts_with("approx_top_k") {
        top_k_defaults(name, n, origin)
    } else {
        return None;
    };
    if defaults.is_empty() {
        return None;
    }
    let mut args = kids[..n].to_vec();
    args.extend(defaults);
    let total = args.len();
    if let Some(filter) = kids.get(n) {
        args.push(filter.clone());
    }
    Some((args, total))
}

/// The position of the options argument of the CSV and JSON functions (`n` arguments in the call: `from_protobuf` and `to_protobuf`
/// take the options third in a three-argument call and fourth otherwise).
pub(super) fn options_index(name: &str, n: usize) -> Option<usize> {
    match name {
        "from_protobuf" | "to_protobuf" => Some(if n == 3 { 2 } else { 3 }),
        "from_csv" | "from_json" | "from_xml" | "from_avro" => Some(2),
        "to_csv" | "schema_of_csv" | "to_json" | "schema_of_json" | "to_xml" | "schema_of_xml" => {
            Some(1)
        }
        _ => None,
    }
}

impl Resolver<'_> {
    /// The pairs of the options argument of `name`, when analysis can read them.
    ///
    /// For `to_json` this is Spark's `convertToMapData`: the options must be a `map()` call
    /// (`INVALID_OPTIONS.NON_MAP_FUNCTION`) that is evaluated at analysis
    /// (`FAILED_FUNCTION_CALL` when it cannot be), a NULL key is `NULL_MAP_KEY` and a NULL value
    /// is the text `null`.
    pub(in crate::analyzer) fn options_pairs(
        &self,
        name: &str,
        options: &Bound,
        origin: Origin,
    ) -> Result<Option<Vec<(String, String)>>, AnalysisError> {
        let string_map = matches!(
            &options.ty.data_type,
            Some(DataType::Map(m))
                if *m.key_type() == DataType::String && *m.value_type() == DataType::String
        );
        let ExprNode::Resolved(ResolvedExpr::Function(call)) = &options.expr.node else {
            return Ok(literal_map_pairs(&options.expr));
        };
        // Another map type is `NON_STRING_TYPE`, which the result type rule raises.
        if name != "to_json" || !string_map {
            return Ok(literal_map_pairs(&options.expr));
        }
        if call.id.name() != "map" {
            return Err(AnalysisError::new(InvalidOptionsNonMapFunction {}, origin));
        }
        if !call.args.iter().all(|a| self.foldable(a)) {
            return Err(AnalysisError::new(
                FailedFunctionCall {
                    func_name: format!("`{name}`"),
                },
                origin,
            ));
        }
        let mut pairs = Vec::with_capacity(call.args.len() / 2);
        for kv in call.args.as_chunks::<2>().0 {
            let mut texts = [None, None];
            for (i, (text, arg)) in texts.iter_mut().zip(kv).enumerate() {
                *text = match self.fold(arg, self.ctx.conf.ansi) {
                    Some(Constant::String(s)) => Some(s),
                    Some(Constant::Null) if i == 0 => {
                        return Err(AnalysisError::new(NullMapKey {}, origin));
                    }
                    Some(Constant::Null) => Some("null".to_owned()),
                    Some(Constant::Error(e)) => return Err(AnalysisError::new(e, origin)),
                    // Not a value the folder knows: the call keeps its argument.
                    _ => return Ok(None),
                };
            }
            if let [Some(key), Some(value)] = texts {
                pairs.push((key, value));
            }
        }
        Ok(Some(pairs))
    }
}

/// The pairs of a `map('k', 'v', ...)` call whose arguments are all `STRING`
/// literals, if `e` is one (a call with any other argument keeps its call).
pub(super) fn literal_map_pairs(e: &Expr) -> Option<Vec<(String, String)>> {
    let ExprNode::Resolved(ResolvedExpr::Function(call)) = &e.node else {
        return None;
    };
    if call.id.name() != "map" || call.args.len() % 2 != 0 || call.filter.is_some() {
        return None;
    }
    let text = |x: &Arc<Expr>| match &x.node {
        ExprNode::Literal(Literal::String(s)) => Some(s.clone()),
        _ => None,
    };
    call.args
        .chunks(2)
        .map(|kv| Some((text(&kv[0])?, text(&kv[1])?)))
        .collect()
}

/// What a Spark 4.3 clock call's precision argument asks for
/// (`Resolver::timestamp_precision_call`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClockPrecision {
    /// Not such a call: the arity check decides.
    None,
    /// `p = 6`: the plain call.
    Micros,
    /// `p` in `7..=9` with the nanosecond types on.
    Nanos(u8),
}

/// Whether the call `parts`, found as `found`, passes named arguments to the function itself: a Python UDF that
/// takes them, from Spark 4.0 (3.5 accepts such a query but its worker then fails, so it is refused here).
pub(in crate::analyzer) fn passes_names(
    found: &FunctionLookup,
    profile: crate::analyzer::SparkProfile,
) -> bool {
    profile >= crate::analyzer::SparkProfile::V4_0
        && matches!(found, FunctionLookup::Found(entry) if entry.id.takes_named_arguments())
}

/// Spark's `NamedParametersSupport.splitAndCheckNamedArguments`: positional arguments come first, then named ones; a
/// positional argument after a named one, and a name given twice (compared as the session resolves names), are errors.
pub(in crate::analyzer) fn check_argument_order(
    parts: &[String],
    names: &[Option<String>],
    case_sensitive: bool,
    origin: Origin,
) -> Result<(), AnalysisError> {
    let routine = || quoted(parts);
    let param = |name: &str| quoted(std::slice::from_ref(&name.to_owned()));
    let Some(first) = names.iter().position(Option::is_some) else {
        return Ok(());
    };
    let mut seen: Vec<&str> = Vec::new();
    for (i, name) in names.iter().enumerate().skip(first) {
        match name {
            None => {
                let prev = i
                    .checked_sub(1)
                    .and_then(|j| names.get(j))
                    .and_then(Option::as_deref)
                    .unwrap_or_default();
                return Err(AnalysisError::new(
                    UnexpectedPositionalArgument {
                        routine_name: routine(),
                        parameter_name: param(prev),
                    },
                    origin,
                ));
            }
            Some(name) => {
                if seen.iter().any(|s| same(s, name, case_sensitive)) {
                    return Err(AnalysisError::new(
                        DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference {
                            routine_name: routine(),
                            parameter_name: param(name),
                        },
                        origin,
                    ));
                }
                seen.push(name);
            }
        }
    }
    Ok(())
}

impl Resolver<'_> {
    /// The origin Spark's `time_bucket` builder writes: 1970-01-01 00:00:00 in the session zone for a `TIMESTAMP` (or anything that
    /// is not a `TIMESTAMP_NTZ`), the epoch for a `TIMESTAMP_NTZ`.
    pub(super) fn time_bucket_origin(&self, ts: &Bound, origin: Origin) -> Bound {
        if ts.ty.data_type == Some(DataType::TimestampNtz) {
            return default_argument(
                Literal::TimestampNtz(0),
                DataType::TimestampNtz,
                false,
                origin,
            );
        }
        let offset = self.ctx.conf.session_zone.map_or(0, |z| {
            krishiv_kernels::cast::TimeZoneRules::offset_for_local(&z, 0)
        });
        default_argument(
            Literal::Timestamp(i64::from(offset).saturating_mul(-1_000_000)),
            DataType::Timestamp,
            false,
            origin,
        )
    }

    /// Spark 4.3's `current_timestamp(p)`, `now(p)` and `localtimestamp(p)`
    /// (`CurrentTimestampPrecision.validate`, `datetimeExpressions.scala`): `true` when the call
    /// is one with `p = 6`, the plain call. A non-foldable argument is `NON_FOLDABLE_ARGUMENT` (with
    /// its own type), then a non-integral one `UNEXPECTED_INPUT_TYPE`; the value is read as Java's
    /// `intValue()` (a long wraps);
    /// 7..=9 asks for the nanosecond types, which Spark keeps behind
    /// `spark.sql.timestampNanosTypes.enabled` (off): `FEATURE_NOT_ENABLED`; any other value is
    /// `INVALID_TIMESTAMP_PRECISION`. With the flag on, 7..=9 is `ClockPrecision::Nanos`: Spark's
    /// `CurrentTimestampNanos` / `LocalTimestampNanos`. Before 4.3 (and for other calls)
    /// `ClockPrecision::None`: the arity check refuses the argument.
    fn timestamp_precision_call(
        &self,
        entry: &FunctionEntry,
        e: &Arc<Expr>,
        arg: &Bound,
    ) -> Result<ClockPrecision, AnalysisError> {
        let name = entry.id.name();
        if self.ctx.profile < crate::analyzer::SparkProfile::V4_3
            || !is_builtin_entry(entry)
            || !matches!(name, "current_timestamp" | "now" | "localtimestamp")
        {
            return Ok(ClockPrecision::None);
        }
        let zone = self.ctx.conf.session_zone;
        let sql_type = |t: Option<&DataType>| {
            t.map_or_else(|| "\"VOID\"".to_owned(), |t| format!("\"{}\"", t.sql()))
        };
        // Spark 4.3's `CurrentTimestampPrecision.validate` checks foldability first, naming the
        // argument's own type (`now(p)` over a DOUBLE column: "DOUBLE"), then the type.
        if crate::analyzer::ops::not_constant(&arg.expr) {
            return Err(AnalysisError::new(
                krishiv_common::error::NonFoldableArgument {
                    func_name: format!("`{name}`"),
                    param_name: "`precision`".to_owned(),
                    param_type: sql_type(arg.ty.data_type.as_ref()),
                },
                e.origin,
            ));
        }
        let integral = matches!(
            arg.ty.data_type,
            Some(DataType::Byte | DataType::Short | DataType::Integer | DataType::Long)
        );
        if !integral {
            return Err(AnalysisError::new(
                krishiv_common::error::UnexpectedInputType {
                    param_index: "first".to_owned(),
                    function_name: format!("`{name}`"),
                    required_type: "\"INT\"".to_owned(),
                    input_sql: format!("\"{}\"", pretty(&arg.shown(), zone)),
                    input_type: sql_type(arg.ty.data_type.as_ref()),
                },
                e.origin,
            ));
        }
        let p = match self.fold(&arg.expr, self.ctx.conf.ansi) {
            // Spark reads the value's `Number.intValue()`: a long wraps
            // (`current_timestamp(4294967302L)` is 6).
            Some(Constant::Integral(p)) => {
                let [a, b, c, d, ..] = p.to_le_bytes();
                i32::from_le_bytes([a, b, c, d])
            }
            // `now(CAST(NULL AS INT))` (Spark 4.3: `DATATYPE_MISMATCH.UNEXPECTED_NULL`).
            Some(Constant::Null) => {
                return Err(AnalysisError::new(
                    krishiv_common::error::DatatypeMismatchUnexpectedNull {
                        sql_expr: format!("\"{}\"", pretty(&arg.shown(), zone)),
                        expr_name: "`precision`".to_owned(),
                    },
                    e.origin,
                ));
            }
            // A foldable precision the folder cannot evaluate (`dayofweek(DATE '1970-01-02')`):
            // Spark evaluates it; Krishiv refuses it by name (an explicit divergence).
            _ => {
                return Err(AnalysisError::new(
                    krishiv_common::error::KrishivUnsupportedFeature {
                        feature: format!(
                            "`{name}({})` with a precision Krishiv cannot fold",
                            pretty(&arg.shown(), zone)
                        ),
                    },
                    e.origin,
                ));
            }
        };
        match p {
            6 => Ok(ClockPrecision::Micros),
            // `7..=9` fits a `u8`.
            7..=9 if self.ctx.conf.timestamp_nanos_types => {
                Ok(ClockPrecision::Nanos(u8::try_from(p).unwrap_or(9)))
            }
            7..=9 => Err(AnalysisError::new(
                krishiv_common::error::FeatureNotEnabled {
                    feature_name: "Nanosecond-precision timestamp types".to_owned(),
                    config_key: "spark.sql.timestampNanosTypes.enabled".to_owned(),
                    config_value: "true".to_owned(),
                },
                e.origin,
            )),
            _ => Err(AnalysisError::new(
                krishiv_common::error::InvalidTimestampPrecision {
                    precision: p.to_string(),
                    r#type: if name == "localtimestamp" {
                        "TIMESTAMP_NTZ"
                    } else {
                        "TIMESTAMP_LTZ"
                    }
                    .to_owned(),
                },
                e.origin,
            )),
        }
    }

    /// A registry call's arguments after their implicit casts, and its
    /// result type: Spark's arity check, then the function's input types
    /// and result rule. Out of line: it keeps the recursive `expr` frame
    /// small (deep plans resolve on a small stack).
    #[inline(never)]
    pub(super) fn typed_call(
        &self,
        entry: &FunctionEntry,
        e: &Arc<Expr>,
        kids: &[Bound],
    ) -> Result<(Vec<Bound>, ArgType), AnalysisError> {
        let n = kids.len();
        if n == 1 {
            match self.timestamp_precision_call(entry, e, &kids[0])? {
                ClockPrecision::None => {}
                // `current_timestamp(6)` is the call without its argument, and so named.
                ClockPrecision::Micros => return self.typed_call(entry, e, &[]),
                // `current_timestamp(9)`: the call keeps the folded precision as an `INT`
                // literal, which the executor's bind reads; `node.rs` names it as Spark does.
                ClockPrecision::Nanos(p) => {
                    let precision = Bound {
                        expr: Arc::new(
                            Expr::new(ExprNode::Literal(Literal::Integer(i32::from(p))))
                                .with_origin(kids[0].expr.origin),
                        ),
                        ty: arg_type(DataType::Integer, false),
                        shown: Some(kids[0].shown()),
                        ..kids[0].clone()
                    };
                    let ty = if entry.id.name() == "localtimestamp" {
                        DataType::TimestampNtzNanos { precision: p }
                    } else {
                        DataType::TimestampNanos { precision: p }
                    };
                    return Ok((vec![precision], ArgType::new(ty, false)));
                }
            }
        }
        if !entry.arity.accepts(n) {
            return Err(AnalysisError::new(
                WrongNumArgsWithoutSuggestion {
                    function_name: format!("`{}`", entry.id.name()),
                    expected_num: entry.arity.expected().to_owned(),
                    actual_num: n.to_string(),
                    docroot: SPARK_DOC_ROOT.to_owned(),
                },
                e.origin,
            ));
        }
        // `equal_null(a, b)` is `a <=> b` (Spark's `EqualNull` replacement), so a bare `char(n)` operand pads as
        // it does for the operator (`ApplyCharTypePadding`).
        let padded = (matches!(entry.id, crate::FunctionId::Registry { .. })
            && entry.id.name() == "equal_null")
            .then(|| self.pad_char_comparison(kids))
            .flatten();
        let kids = padded.as_deref().unwrap_or(kids);
        let mut constants: Vec<Option<Constant>> = kids
            .iter()
            .map(|k| self.fold(&k.expr, self.ctx.conf.ansi))
            .collect();
        if is_builtin_entry(entry) && matches!(entry.id.name(), "from_protobuf" | "to_protobuf") {
            // A binary literal is the descriptor set and the rewritten options `map(..)` of string literals the options: values the
            // result type reads (Spark folds both). Other functions keep seeing neither as a constant.
            for (c, k) in constants.iter_mut().zip(kids) {
                match &k.expr.node {
                    ExprNode::Literal(Literal::Binary(b)) => *c = Some(Constant::Binary(b.clone())),
                    ExprNode::Literal(Literal::Map(pairs)) => {
                        *c = Some(Constant::StringMap(
                            pairs
                                .iter()
                                .map(|(k, v)| (k.clone(), Some(v.clone())))
                                .collect(),
                        ));
                    }
                    _ => {}
                }
            }
            // A descriptor path Bind read under the access policy: the file's bytes, or why it could not be read.
            if let Some(path) = Self::descriptor_literal(kids)
                && let Some(read) = self.b.descriptors.get(path)
            {
                constants[2] = Some(match read {
                    Ok(bytes) => Constant::Binary(bytes.clone()),
                    Err(e) => Constant::Error(e.clone()),
                });
            }
        }
        // A type string argument reads a bare `TIMESTAMP` as `spark.sql.timestampType` names it.
        let session_typed = self.session_type_argument(entry, kids, &constants);
        if let Some((i, text)) = &session_typed {
            constants[*i] = Some(Constant::String(text.clone()));
        }
        let literals: Vec<bool> = kids.iter().map(|k| fold::is_literal(&k.expr)).collect();
        let foldable: Vec<bool> = kids
            .iter()
            .map(|k| !crate::analyzer::ops::not_constant(&k.expr))
            .collect();
        // Rendered only if a rule's error quotes an argument.
        let zone = self.ctx.conf.session_zone;
        // `window_time` of a renamed window column: its rule reads the name the window rules gave.
        let renamed_window = entry.id.name() == "__window_time"
            && matches!(kids.first().map(|k| &k.expr.node),
                Some(ExprNode::Resolved(ResolvedExpr::Column(c))) if self.is_window_attr(c));
        let sql = |i: usize| {
            if i == 0 && renamed_window {
                return Some("window".to_owned());
            }
            kids.get(i).map(|k| pretty(&k.shown(), zone))
        };
        let given: Vec<ArgType> = kids.iter().map(|k| k.ty.clone()).collect();
        let ansi = self.ctx.conf.ansi;
        let loss = self.ctx.conf.decimal_precision_loss;
        let call = CallTypes::new(&given, &constants)
            .with_literals(&literals)
            .with_sql(&sql)
            .with_ansi(ansi)
            .with_profile(self.ctx.profile)
            .with_nanos_types(self.ctx.conf.timestamp_nanos_types)
            .with_decimal_loss(loss)
            .with_case_sensitive(self.ctx.conf.case_sensitive)
            .with_concat_binary_as_string(self.ctx.conf.concat_binary_as_string)
            .with_elt_output_as_string(self.ctx.conf.elt_output_as_string)
            .with_allow_hash_on_map(self.ctx.conf.allow_hash_on_map);
        let coerced: Vec<Arg<'_>> = kids.iter().map(arg_of).collect();
        let casts = coerce::inputs(&entry.inputs, &coerced, &call).map_err(|m| {
            // `nullif` and `nullifzero` fail on the comparison Spark rewrites them to.
            match super::conditionals::nullif_comparison(
                entry.id.name(),
                kids,
                self.nullif_shares(),
                e.origin,
            ) {
                Some(eq) => self.mismatch(m, &eq, kids, "==", e.origin),
                None => self.mismatch(m, e, kids, entry.id.name(), e.origin),
            }
        })?;
        // `try_add('x', 1)` casts its arguments in TRY mode: NULL, not an error.
        let try_casts = matches!(entry.inputs, Inputs::TryOperator(_));
        let call_kids: Vec<Bound> = kids
            .iter()
            .zip(casts)
            .map(|(k, to)| self.implicit_cast_as(k, to, try_casts))
            .collect();
        let types: Vec<ArgType> = call_kids.iter().map(|k| k.ty.clone()).collect();
        let bound_sql = |i: usize| call_kids.get(i).map(|k| pretty(&k.expr, zone));
        let elements = self.created_element_nullability(entry, &call_kids);
        let mut call = CallTypes::new(&types, &constants)
            .with_literals(&literals)
            .with_foldable(&foldable)
            .with_sql(&sql)
            .with_bound_sql(&bound_sql)
            .with_ansi(ansi)
            .with_profile(self.ctx.profile)
            .with_nanos_types(self.ctx.conf.timestamp_nanos_types)
            .with_decimal_loss(loss)
            .with_case_sensitive(self.ctx.conf.case_sensitive)
            .with_concat_binary_as_string(self.ctx.conf.concat_binary_as_string)
            .with_elt_output_as_string(self.ctx.conf.elt_output_as_string)
            .with_allow_hash_on_map(self.ctx.conf.allow_hash_on_map);
        if let Some(elements) = &elements {
            call = call.with_array_elements(elements);
        }
        let ty = (entry.result)(&call).map_err(|err| {
            // An error folding an argument is Spark's, cited at the argument.
            let origin = constants
                .iter()
                .zip(kids)
                .find_map(|(c, k)| match c {
                    Some(Constant::Error(folded)) if *folded == err => Some(k.expr.origin),
                    _ => None,
                })
                .unwrap_or(e.origin);
            AnalysisError::new(err, origin)
        })?;
        let mut call_kids = call_kids;
        // A constant map key cast to the key type: Spark folds the cast before it runs, so a key
        // that cannot be cast raises even over no rows (`m.field` on `MAP<BIGINT, ..>`).
        if is_builtin_entry(entry)
            && !self.in_cond
            && matches!(entry.id.name(), "__subscript" | "element_at")
            && matches!(
                kids.first().and_then(|k| k.ty.data_type.as_ref()),
                Some(DataType::Map(_))
            )
            && let Some(map) = call_kids.first()
        {
            let null_map = matches!(
                self.fold_array(&map.expr, ansi),
                Some(Ok(a)) if a.logical_null_count() > 0
            );
            if let Some(key) = call_kids.get_mut(1)
                && let Some(Constant::Error(err)) = self.fold(&key.expr, ansi)
            {
                if !null_map {
                    return Err(AnalysisError::new(err, kids[1].expr.origin));
                }
                // A constant NULL map is NULL before its key is read: the failing cast never runs.
                key.shown = Some(Arc::clone(&key.expr));
                key.expr = Arc::new(
                    Expr::new(ExprNode::Literal(Literal::Null(key.ty.data_type.clone())))
                        .with_origin(key.expr.origin),
                );
            }
        }
        if is_builtin_entry(entry)
            && matches!(entry.id.name(), "from_protobuf" | "to_protobuf")
            && Self::descriptor_literal(kids).is_some()
            && let Some(Some(Constant::Binary(bytes))) = constants.get(2)
            && let Some(k) = call_kids.get_mut(2)
        {
            // The call binds from the bytes read here, never from the path (shown as written).
            k.shown = Some(Arc::clone(&k.expr));
            k.expr = Arc::new(
                Expr::new(ExprNode::Literal(Literal::Binary(bytes.clone())))
                    .with_origin(k.expr.origin),
            );
            k.ty = arg_type(DataType::Binary, false);
        }
        if let Some((i, text)) = session_typed
            && let Some(k) = call_kids.get_mut(i)
        {
            // The call binds from the resolved type, shown as written (its name never shows it).
            k.shown = Some(Arc::clone(&k.expr));
            k.expr = Arc::new(
                Expr::new(ExprNode::Literal(Literal::String(text))).with_origin(k.expr.origin),
            );
        }
        let call_kids = Self::folded_ntile(entry, &constants, call_kids);
        Ok((
            Self::folded_sketch_constants(entry, &constants, call_kids),
            ty,
        ))
    }

    /// For an element read of an `array(..)` call, whether each element can be NULL: none when
    /// the array holds no NULL, else what each element's type says, as Spark's `CreateArray`
    /// reads them (`try_cast('1' AS INT)` can be, although it never is).
    fn created_element_nullability(
        &self,
        entry: &FunctionEntry,
        kids: &[Bound],
    ) -> Option<Vec<bool>> {
        if !is_builtin_entry(entry)
            || !matches!(
                entry.id.name(),
                "element_at" | "try_element_at" | "get" | "__subscript"
            )
        {
            return None;
        }
        let array = kids.first()?;
        let ExprNode::Resolved(ResolvedExpr::Function(f)) = &array.expr.node else {
            return None;
        };
        let Some(DataType::Array(ty)) = &array.ty.data_type else {
            return None;
        };
        if !super::is_array_constructor(&f.id) {
            return None;
        }
        Some(
            f.args
                .iter()
                .map(|e| ty.contains_null() && element_nullable(e))
                .collect(),
        )
    }

    /// Under `spark.sql.timestampType = TIMESTAMP_NTZ`, the type string argument of `from_json`,
    /// `from_csv`, `from_xml` (the schema) or `variant_get` / `try_variant_get` (the target type)
    /// whose bare `TIMESTAMP` that setting changes: its position and the resolved type as SQL
    /// text. Spark parses these strings with the session's `DataTypeAstBuilder` (a Spark 4.2.0 run:
    /// `from_json(j, 'a timestamp')` is `struct<a:timestamp_ntz>`, named `from_json(j)`). The call
    /// then carries the resolved text, so its result rule and the executor's bind read the same
    /// type; a string the setting leaves alone (or that does not parse) is kept as written.
    fn session_type_argument(
        &self,
        entry: &FunctionEntry,
        kids: &[Bound],
        constants: &[Option<Constant>],
    ) -> Option<(usize, String)> {
        if !self.ctx.conf.timestamp_ntz || !is_builtin_entry(entry) {
            return None;
        }
        let i = match entry.id.name() {
            "from_json" | "from_csv" | "from_xml" => 1,
            "variant_get" | "try_variant_get" => 2,
            _ => return None,
        };
        let Some(Some(Constant::String(text))) = constants.get(i) else {
            return None;
        };
        if !fold::is_literal(&kids.get(i)?.expr) {
            return None;
        }
        let grammar = krishiv_types::TypeGrammar::new(
            self.ctx.profile >= crate::analyzer::SparkProfile::V4_3,
        );
        // A schema may be a bare field list (`a INT, b TIMESTAMP`): read as a struct of them.
        let parse = |ntz: bool| {
            krishiv_types::parse_data_type_with(text, grammar, ntz).or_else(|_| {
                krishiv_types::parse_data_type_with(&format!("STRUCT<{text}>"), grammar, ntz)
            })
        };
        match (parse(true), parse(false)) {
            (Ok(session), Ok(plain)) if session != plain => Some((i, session.sql())),
            _ => None,
        }
    }

    /// The non-empty string literal path in the descriptor position of a `from_protobuf` / `to_protobuf` call (the third of three
    /// or four arguments), as Bind found it (`bind/descriptors.rs`).
    fn descriptor_literal(kids: &[Bound]) -> Option<&str> {
        if !matches!(kids.len(), 3 | 4) {
            return None;
        }
        match &kids[2].expr.node {
            ExprNode::Literal(Literal::String(s)) if !s.is_empty() => Some(s),
            _ => None,
        }
    }

    /// `count()` with no arguments: `WRONG_NUM_ARGS.WITH_SUGGESTION`,
    /// or `count(NULL)` — which counts no rows — when
    /// `spark.sql.legacy.allowParameterlessCount`. The output still shows
    /// as `count()`, as Spark names it.
    pub(super) fn parameterless_count(
        &self,
        e: &Arc<Expr>,
        entry: &FunctionEntry,
        kids: &[Bound],
        agg: Option<Origin>,
        window_fn: bool,
    ) -> Result<Bound, AnalysisError> {
        if !self.ctx.conf.allow_parameterless_count {
            return Err(AnalysisError::new(
                WrongNumArgsWithSuggestion {
                    function_name: format!("`{}`", entry.id.name()),
                    expected_num: entry.arity.expected().to_owned(),
                    actual_num: "0".to_owned(),
                    legacy_num: "0".to_owned(),
                    legacy_conf_key: "\"spark.sql.legacy.allowParameterlessCount\"".to_owned(),
                    legacy_conf_value: "\"true\"".to_owned(),
                },
                e.origin,
            ));
        }
        let null = Bound {
            expr: Arc::new(Expr::new(ExprNode::Literal(Literal::Null(None))).with_origin(e.origin)),
            ty: ArgType {
                data_type: Some(DataType::Null),
                nullable: true,
            },
            agg: None,
            win: None,
            outer: None,
            lateral: Vec::new(),
            shown: None,
        };
        let (mut call_kids, ty) = self.typed_call(entry, e, std::slice::from_ref(&null))?;
        let data_type = ty.data_type.clone().unwrap_or(DataType::Null);
        // `kids.first()` is the `FILTER`, if any (`n == 0`).
        call_kids.extend(kids.first().cloned());
        let call = ResolvedFunction {
            within_group: Vec::new(),
            id: entry.id.clone(),
            kind: entry.kind,
            args: call_kids
                .first()
                .map(|k| vec![Arc::clone(&k.expr)])
                .unwrap_or_default(),
            distinct: match &e.node {
                ExprNode::Function(f) => f.distinct,
                _ => false,
            },
            filter: call_kids.get(1).map(|k| Arc::clone(&k.expr)),
            data_type,
            nullable: ty.nullable,
            deterministic: entry.deterministic,
        };
        // Shown as written: no argument, the `FILTER` after the call.
        let shown = Arc::new(
            Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
                ResolvedFunction {
                    args: Vec::new(),
                    ..call.clone()
                },
            )))
            .with_origin(e.origin),
        );
        let expr = Arc::new(
            Expr::new(ExprNode::Resolved(ResolvedExpr::Function(call))).with_origin(e.origin),
        );
        // The `FILTER`'s markers ride along, as for any other call.
        let mut lateral: Vec<AttrId> = Vec::new();
        for id in kids.iter().flat_map(|k| k.lateral.iter()) {
            if !lateral.contains(id) {
                lateral.push(*id);
            }
        }
        Ok(Bound {
            expr,
            ty,
            agg: if entry.kind == FunctionKind::Aggregate && !window_fn {
                Some(e.origin)
            } else {
                agg
            },
            win: kids.iter().find_map(|k| k.win),
            outer: kids.iter().filter_map(|k| k.outer).min(),
            lateral,
            // Shown as written (`count()`), not as bound (`count(NULL)`).
            shown: Some(shown),
        })
    }

    /// `ntile`'s bucket count as the literal it folds to (`ntile(1 + 1)`):
    /// the window operator reads a literal. The rule above checked it is an
    /// `int` constant. Only for the built-in: a session UDF named `ntile`
    /// keeps its arguments as written.
    #[inline(never)]
    pub(super) fn folded_ntile(
        entry: &FunctionEntry,
        constants: &[Option<Constant>],
        mut kids: Vec<Bound>,
    ) -> Vec<Bound> {
        if is_builtin_entry(entry)
            && entry.id.name() == "ntile"
            && let (Some(Some(Constant::Integral(n))), Some(k)) =
                (constants.first(), kids.first_mut())
            && let Ok(n) = i32::try_from(*n)
        {
            k.expr = Arc::new(
                Expr::new(ExprNode::Literal(Literal::Integer(n))).with_origin(k.expr.origin),
            );
        }
        kids
    }

    /// The size (`k`, `lgNomEntries`) and mode arguments of the KLL and Tuple sketch aggregates as the literals they
    /// fold to (`kll_sketch_agg_bigint(x, 100 + 100)`): the planner reads literals. The rule checked them. Only for the
    /// built-ins.
    #[inline(never)]
    pub(super) fn folded_sketch_constants(
        entry: &FunctionEntry,
        constants: &[Option<Constant>],
        mut kids: Vec<Bound>,
    ) -> Vec<Bound> {
        if !is_builtin_entry(entry) {
            return kids;
        }
        let name = entry.id.name();
        let (ints, strings): (&[usize], &[usize]) = if name.starts_with("kll_sketch_agg_")
            || name.starts_with("kll_merge_agg_")
            || matches!(name, "approx_top_k_accumulate" | "approx_top_k_combine")
        {
            (&[1], &[])
        } else if name == "approx_top_k" {
            (&[1, 2], &[])
        } else if name.starts_with("tuple_sketch_agg_") {
            (&[2], &[3])
        } else if name.starts_with("tuple_union_agg_") {
            (&[1], &[2])
        } else if name.starts_with("tuple_intersection_agg_") {
            (&[], &[1])
        } else {
            return kids;
        };
        for (at, constant) in constants.iter().enumerate() {
            let literal = match constant {
                // A fractional constant (`24.0D / 2.0D`) was cast to `INT` by the rule's check as well.
                Some(Constant::Integral(n) | Constant::Fractional(n)) if ints.contains(&at) => {
                    i32::try_from(*n).ok().map(Literal::Integer)
                }
                // A string size (`concat('1', '2')`) is cast to `INT` as the rule's check did.
                Some(Constant::String(m)) if ints.contains(&at) => {
                    m.trim().parse::<i32>().ok().map(Literal::Integer)
                }
                // `approx_top_k` checks a NULL size when it runs (`APPROX_TOP_K_NULL_ARG`).
                Some(Constant::Null) if ints.contains(&at) && name.starts_with("approx_top_k") => {
                    Some(Literal::Null(Some(DataType::Integer)))
                }
                Some(Constant::String(m)) if strings.contains(&at) => {
                    Some(Literal::String(m.clone()))
                }
                _ => None,
            };
            if let (Some(literal), Some(k)) = (literal, kids.get_mut(at)) {
                k.expr = Arc::new(Expr::new(ExprNode::Literal(literal)).with_origin(k.expr.origin));
            }
        }
        kids
    }

    /// `schema_of_csv(csv[, options])` as the DDL literal it resolves to (Spark's
    /// `SchemaOfCsv` evaluates its foldable child during analysis, keeping
    /// the call as the output name). The signature's result rule already
    /// rejected a non-foldable, null or non-string child, so anything but
    /// a folded string here (a custom registry's rule) keeps the call;
    /// that call has no scalar binding and fails at execution binding, so
    /// it never resolves silently. The options argument resolves when it is
    /// a map literal (the `map('k', 'v')` rewrite above); any other map
    /// keeps the call. Out of line: it is on the path of every call.
    #[inline(never)]
    pub(super) fn resolve_schema_of_csv(
        &self,
        e: &Arc<Expr>,
        kids: &[Bound],
        bound: &mut Bound,
        xml: bool,
        json: bool,
    ) -> Result<(), AnalysisError> {
        if kids.is_empty() || kids.len() > 2 {
            return Ok(());
        }
        let csv = kids
            .first()
            .and_then(|k| self.fold(&k.expr, self.ctx.conf.ansi));
        let Some(Constant::String(csv)) = csv else {
            return Ok(());
        };
        let ddl = if json {
            // `schema_of_json`: only a `map(...)` literal of options folds;
            // anything else keeps the call.
            let pairs = match kids.get(1) {
                None => Vec::new(),
                Some(opts) => match &opts.expr.node {
                    ExprNode::Literal(Literal::Map(pairs)) => pairs.clone(),
                    _ => return Ok(()),
                },
            };
            match self
                .json_ddl(&csv, &pairs)
                .map_err(|err| AnalysisError::new(err, e.origin))?
            {
                Some(ddl) => ddl,
                None => return Ok(()),
            }
        } else if xml {
            // `schema_of_xml`: the document under the written options.
            let mut pairs = match kids.get(1) {
                None => Vec::new(),
                Some(opts) => match &opts.expr.node {
                    ExprNode::Literal(Literal::Map(pairs)) => pairs.clone(),
                    // Spark reads the options only from a `map(...)` call.
                    _ => {
                        return Err(AnalysisError::new(
                            krishiv_common::error::InvalidOptionsNonMapFunction {},
                            e.origin,
                        ));
                    }
                },
            };
            // Spark takes the case rule from the session, over a written one.
            pairs.push((
                "spark.sql.caseSensitive".to_owned(),
                self.ctx.conf.case_sensitive.to_string(),
            ));
            krishiv_functions::scalar::schema_of_xml_ddl(&csv, &pairs, self.infers_time())
                .map_err(|err| AnalysisError::new(err, e.origin))?
        } else {
            // Options other than a map literal keep the call (the signature
            // accepts them; the executor has no binding for it).
            if kids
                .get(1)
                .is_some_and(|o| !matches!(o.expr.node, ExprNode::Literal(Literal::Map(_))))
            {
                return Ok(());
            }
            self.csv_ddl(e, &csv, kids.get(1))?
        };
        self.show_schema_literal(e, kids.len(), bound, ddl);
        Ok(())
    }

    /// Whether schema inference over a JSON or XML text knows `TIME`: `spark.sql.timeType.enabled`
    /// under the 4.3 profile (Spark 4.2.1 runs infer no `TIME` with it on:
    /// `tests/fixtures/spark-4.2.1/{time-text-profiles,xml-time-infer}.json`).
    fn infers_time(&self) -> bool {
        self.ctx.conf.time_type && self.ctx.profile >= crate::analyzer::SparkProfile::V4_3
    }

    /// The DDL `schema_of_json(json, options)` folds to, under the session
    /// settings Spark's `JsonInferSchema` reads from `SQLConf`: the `TIME`
    /// gate ([`Self::infers_time`]), the
    /// default timestamp type, the parser policy and the zone (the options'
    /// `timeZone`, else the session's).
    fn json_ddl(
        &self,
        json: &str,
        pairs: &[(String, String)],
    ) -> Result<Option<String>, krishiv_common::error::KrishivError> {
        let conf = &self.ctx.conf;
        let named = pairs
            .iter()
            .rev()
            .find(|(k, _)| k.eq_ignore_ascii_case("timeZone"))
            .map(|(_, v)| krishiv_kernels::datetime::resolve_zone(v))
            .transpose()?;
        let utc = krishiv_kernels::cast::FixedOffset(0);
        // An unset session zone is UTC, as on the cast path (`AnalyzerConf::session_zone`).
        let zone: &dyn krishiv_kernels::cast::TimeZoneRules = match &named {
            Some(z) => z,
            None => conf
                .session_zone
                .as_ref()
                .map_or(&utc as &dyn krishiv_kernels::cast::TimeZoneRules, |z| z),
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_micros()).ok())
            .unwrap_or(0);
        let session = krishiv_kernels::json::InferSession {
            time_type: self.infers_time(),
            default_ntz: conf.timestamp_ntz,
            zone,
            today: krishiv_kernels::text::today_in(now, zone),
        };
        krishiv_functions::scalar::schema_of_json_ddl(
            json,
            pairs,
            conf.legacy_time_parser,
            &session,
            self.ctx.profile.name_rule(),
        )
    }

    /// The DDL `schema_of_csv(csv[, options])` resolves to (`None`: defaults).
    pub(super) fn csv_ddl(
        &self,
        e: &Arc<Expr>,
        csv: &str,
        options: Option<&Bound>,
    ) -> Result<String, AnalysisError> {
        // Option names are case-insensitive: of two spellings of one name,
        // the one written last wins (Spark's `CaseInsensitiveMap`).
        let mut user: std::collections::BTreeMap<String, krishiv_common::secret::OptionValue> =
            std::collections::BTreeMap::new();
        if let Some(opts) = options {
            // Options other than a literal map keep the call (the signature
            // accepts them; the executor has no binding).
            let ExprNode::Literal(Literal::Map(pairs)) = &opts.expr.node else {
                return Err(AnalysisError::new(
                    InternalError {
                        message: "schema_of_csv options are not a map literal".to_owned(),
                    },
                    e.origin,
                ));
            };
            for (k, v) in pairs {
                user.retain(|seen, _| !seen.eq_ignore_ascii_case(k));
                user.insert(
                    k.clone(),
                    krishiv_common::secret::OptionValue::from_user(k, v.clone()),
                );
            }
        }
        // Inference gives `TIME` only under the session's gate (Spark 4.3.0's
        // `CSVInferSchema` reads `SQLConf.isTimeTypeEnabled`), never an option,
        // and only under the 4.3 profile: Spark 4.2.1 infers `TIMESTAMP` with
        // the gate on (`tests/fixtures/spark-4.2.1/time-text-profiles.json`).
        let infers_time =
            self.ctx.conf.time_type && self.ctx.profile >= crate::analyzer::SparkProfile::V4_3;
        let schema = krishiv_io::csv::option_schema();
        let mut user = schema.without_session_confs(&user).into_owned();
        user.insert(
            TIME_TYPE_CONF.to_owned(),
            krishiv_common::secret::OptionValue::from_user(TIME_TYPE_CONF, infers_time.to_string()),
        );
        // Under `timeParserPolicy=LEGACY` Spark's `CSVInferSchema` tries only
        // the `FastDateFormat` timestamp pattern and never a DATE (4.2.1 and
        // 4.3.0 runs, `csv_expr` of `time-text-profiles.json`), as the file
        // read does: the session's policy, never an option.
        if self.ctx.conf.legacy_time_parser {
            user.insert(
                PARSER_POLICY_CONF.to_owned(),
                krishiv_common::secret::OptionValue::from_user(
                    PARSER_POLICY_CONF,
                    "LEGACY".to_owned(),
                ),
            );
        }
        let options = schema
            .parse(&user, &krishiv_common::config::Config::new())
            .map_err(|err| AnalysisError::new(err, e.origin))?
            .0;
        krishiv_io::csv::ddl_of_string(csv, &options).map_err(|err| {
            AnalysisError::new(
                match err {
                    krishiv_io::FormatError::Other(e) => e,
                    other => InternalError {
                        message: other.to_string(),
                    }
                    .into(),
                },
                e.origin,
            )
        })
    }

    /// Replaces the resolved call by its DDL literal, shown as the call
    /// without its options.
    pub(super) fn show_schema_literal(
        &self,
        e: &Arc<Expr>,
        args: usize,
        bound: &mut Bound,
        ddl: String,
    ) {
        // Keep the form the call already shows (a session variable's name,
        // not its value); otherwise show the call itself.
        if bound.shown.is_none() {
            bound.shown = Some(Arc::clone(&bound.expr));
        }
        // Spark's output name drops the options (`schema_of_csv(1|abc)`).
        if args == 2
            && let Some(shown) = &bound.shown
            && let ExprNode::Resolved(ResolvedExpr::Function(call)) = &shown.node
        {
            let mut one = call.clone();
            one.args.truncate(1);
            bound.shown = Some(Arc::new(
                Expr::new(ExprNode::Resolved(ResolvedExpr::Function(one)))
                    .with_origin(shown.origin),
            ));
        }
        bound.expr =
            Arc::new(Expr::new(ExprNode::Literal(Literal::String(ddl))).with_origin(e.origin));
    }

    /// The shown form of the call `expr` (see [`shown_call`]); `date_add(d,
    /// ' 12 ')` and `date_add(d, '1' || '2')` without ANSI show the day count
    /// as an integer (`date_add(d, 12)`): Spark folds the string it casts to
    /// `INT`. Out of line: it is on the path of every call.
    #[inline(never)]
    pub(super) fn call_shown(
        &self,
        name: &[String],
        expr: &Expr,
        kids: &[Bound],
        cast: &[Bound],
    ) -> Option<Arc<Expr>> {
        let days = self.legacy_day_count(name, kids);
        shown_call(expr, days.as_deref().unwrap_or(kids), cast)
    }

    /// The value of `e` as a constant (`fold::constant`) under this
    /// session's settings, with `ansi` for the arithmetic: shared with
    /// every other fold of the pass.
    pub(in crate::analyzer) fn fold(&self, e: &Arc<Expr>, ansi: bool) -> Option<Constant> {
        fold::constant(
            e,
            self.fold_conf(ansi),
            &mut self.folds.borrow_mut(),
            self.ctx.functions.as_ref(),
        )
    }

    /// The value of `e` as the one-row array folding evaluates
    /// (`fold::array`), under the same settings as [`Self::fold`].
    pub(in crate::analyzer) fn fold_array(
        &self,
        e: &Arc<Expr>,
        ansi: bool,
    ) -> Option<Result<arrow_array::ArrayRef, krishiv_common::error::KrishivError>> {
        fold::array(
            e,
            self.fold_conf(ansi),
            &mut self.folds.borrow_mut(),
            self.ctx.functions.as_ref(),
        )
    }

    /// The folding settings of this session, with `ansi` for the
    /// arithmetic.
    pub(super) fn fold_conf(&self, ansi: bool) -> fold::Conf {
        fold::Conf::new(
            ansi,
            self.ctx.conf.decimal_precision_loss,
            self.ctx.conf.map_key_dedup_last_win,
            (
                self.ctx.conf.legacy_java_charsets,
                self.ctx.conf.legacy_coding_error_action,
            ),
            self.ctx.profile,
            self.ctx.conf.session_zone.and_then(SessionZone::fixed),
        )
    }

    pub(super) fn legacy_day_count(&self, name: &[String], kids: &[Bound]) -> Option<Vec<Bound>> {
        let last = name.last().map(String::as_str).unwrap_or("");
        if self.ctx.conf.ansi
            || !["date_add", "dateadd", "date_sub"]
                .iter()
                .any(|n| last.eq_ignore_ascii_case(n))
        {
            return None;
        }
        let kid = kids.get(1)?;
        if kid.ty.data_type != Some(DataType::String) {
            return None;
        }
        let Some(Constant::String(text)) = self.fold(&kid.expr, false) else {
            return None;
        };
        let days = krishiv_functions::registry::legacy_day_count(&text)?;
        let mut shown = kids.to_vec();
        shown[1].shown = Some(Arc::new(Expr::new(ExprNode::Literal(Literal::String(
            days.to_string(),
        )))));
        Some(shown)
    }

    /// Rearranges a call of a function with a named-parameter signature
    /// into positional order (Spark's `FunctionBuilderBase`
    /// rearrangement): positional arguments first, then named arguments in
    /// signature order with defaults filled in. Short positional calls are
    /// expanded with defaults too.
    ///
    /// `parts` names the routine in errors, as written (qualified when the
    /// call was). `kids` holds the bound arguments (no filter).
    pub(super) fn rearrange_named(
        &self,
        parts: &[String],
        signature: &[NamedParam],
        f: &FunctionCall,
        kids: &[Bound],
        origin: Origin,
    ) -> Result<Vec<Bound>, AnalysisError> {
        let cs = self.ctx.conf.case_sensitive;
        let routine = || quoted(parts);
        let param = |name: &str| quoted(std::slice::from_ref(&name.to_owned()));
        check_argument_order(parts, &f.arg_names, cs, origin)?;
        let positional = f
            .arg_names
            .iter()
            .position(Option::is_some)
            .unwrap_or(kids.len());
        // Unrecognized names, and names that are both positional (by their
        // position) and named, are errors.
        for name in f.arg_names.iter().flatten() {
            if !signature.iter().any(|p| same(p.name, name, cs)) {
                return Err(AnalysisError::new(
                    UnrecognizedParameterName {
                        routine_name: routine(),
                        argument_name: param(name),
                        proposal: suggestions(name, signature.iter().map(|p| p.name)),
                    },
                    origin,
                ));
            }
            if signature[..positional.min(signature.len())]
                .iter()
                .any(|p| same(p.name, name, cs))
            {
                return Err(AnalysisError::new(
                    DuplicateRoutineParameterAssignmentBothPositionalAndNamed {
                        routine_name: routine(),
                        parameter_name: param(name),
                    },
                    origin,
                ));
            }
        }
        // Spark's arity check over the valid sizes.
        let required = signature
            .iter()
            .take_while(|p| matches!(p.default, NamedDefault::Required))
            .count();
        if signature.len() < kids.len() {
            let valid: Vec<String> = (required..=signature.len())
                .map(|v| v.to_string())
                .collect();
            let expected = match valid.as_slice() {
                [only] => only.clone(),
                _ => format!("[{}]", valid.join(", ")),
            };
            return Err(AnalysisError::new(
                WrongNumArgsWithoutSuggestion {
                    function_name: routine(),
                    expected_num: expected,
                    actual_num: kids.len().to_string(),
                    docroot: SPARK_DOC_ROOT.to_owned(),
                },
                origin,
            ));
        }
        // Positional arguments keep their order; the rest follows the
        // signature, filling defaults.
        let mut reordered: Vec<Bound> = kids[..positional.min(kids.len())].to_vec();
        for (i, p) in signature.iter().enumerate().skip(positional) {
            if let Some((_, kid)) =
                f.arg_names
                    .iter()
                    .zip(kids)
                    .find_map(|(name, kid)| match name {
                        Some(name) if same(name, p.name, cs) => Some((name, kid)),
                        _ => None,
                    })
            {
                reordered.push(kid.clone());
            } else if matches!(p.default, NamedDefault::Required) {
                return Err(AnalysisError::new(
                    RequiredParameterNotFound {
                        routine_name: routine(),
                        parameter_name: param(p.name),
                        index: (i - positional).to_string(),
                    },
                    origin,
                ));
            } else {
                let literal = match p.default {
                    NamedDefault::Null => Literal::Null(None),
                    NamedDefault::Text(s) => Literal::String(s.to_owned()),
                    NamedDefault::Bool(b) => Literal::Boolean(b),
                    NamedDefault::Int(v) => Literal::Integer(v),
                    NamedDefault::Required => {
                        return Err(unsupported("a required parameter default", origin));
                    }
                };
                let data_type = literal_type(&literal);
                let nullable = matches!(literal, Literal::Null(_));
                reordered.push(Bound {
                    expr: Arc::new(Expr::new(ExprNode::Literal(literal)).with_origin(origin)),
                    ty: ArgType {
                        data_type,
                        nullable,
                    },
                    agg: None,
                    win: None,
                    outer: None,
                    lateral: Vec::new(),
                    shown: None,
                });
            }
        }
        Ok(reordered)
    }

    /// `lower(b)` as a call of the registry's `lower` (`entry`), keeping the
    /// argument's aggregate, window and outer-reference bookkeeping.
    pub(super) fn lowered(
        &self,
        entry: &FunctionEntry,
        e: &Arc<Expr>,
        b: &Bound,
    ) -> Result<Bound, AnalysisError> {
        let (mut v, ty) = self.typed_call(entry, e, std::slice::from_ref(b))?;
        if v.is_empty() {
            return Err(unsupported("function lower", e.origin));
        }
        let arg = v.remove(0);
        let data_type = ty.data_type.clone().unwrap_or(DataType::Null);
        Ok(Bound {
            expr: Arc::new(
                Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
                    ResolvedFunction {
                        id: entry.id.clone(),
                        kind: entry.kind,
                        args: vec![Arc::clone(&arg.expr)],
                        distinct: false,
                        filter: None,
                        within_group: Vec::new(),
                        data_type,
                        nullable: ty.nullable,
                        deterministic: entry.deterministic,
                    },
                )))
                .with_origin(e.origin),
            ),
            ty,
            agg: arg.agg,
            win: arg.win,
            outer: arg.outer,
            lateral: arg.lateral,
            shown: None,
        })
    }
}

/// Whether the resolved value `e` may be NULL by its type, as Spark's `Expression.nullable`
/// says (true when it cannot tell).
fn element_nullable(e: &Expr) -> bool {
    match &e.node {
        ExprNode::Resolved(
            ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c) | ResolvedExpr::LambdaVar(c),
        ) => c.nullable,
        ExprNode::Resolved(ResolvedExpr::Function(f)) => f.nullable,
        ExprNode::Resolved(ResolvedExpr::Field { nullable, .. }) => *nullable,
        ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => output.nullable,
        ExprNode::Literal(l) => matches!(l, Literal::Null(_)),
        ExprNode::Cast { expr, to, mode } => {
            element_nullable(expr)
                || expr.resolved_type().is_none_or(|from| {
                    if *mode == CastMode::Try {
                        coerce::try_nullable(&from, to)
                    } else {
                        coerce::force_nullable(&from, to)
                    }
                })
        }
        _ => true,
    }
}
