// SPDX-License-Identifier: Apache-2.0
//! Krishiv's AI functions (`ai_complete`, `ai_embed`, `ai_count_tokens`; the task functions in `ai_tasks`): checks a call and gives it its result type.
//!
//! Everything but the input text is a constant, so that one call has one model, one set of options and one type.

use std::borrow::Cow;
use std::collections::BTreeMap;

use krishiv_common::error::{KrishivAiFunctionCallFailed, UnsupportedExprForWindow};
use krishiv_common::redact::redact;
use serde_json::Value;

use super::*;
use crate::ai::{AiCall, AiFunction};

/// How many levels a `response_format` may nest.
const MAX_FORMAT_DEPTH: usize = 64;

/// The AI function `name` calls and whether it is the `try_` form; `None` for any other function.
pub(super) fn ai_function(name: &str) -> Option<(AiFunction, bool)> {
    let name = name.to_ascii_lowercase();
    let (name, is_try) = match name.strip_prefix("try_") {
        Some(rest) => (rest, true),
        None => (name.as_str(), false),
    };
    let function = match name {
        "ai_complete" => AiFunction::Complete,
        "ai_embed" if !is_try => AiFunction::Embed,
        "ai_count_tokens" if !is_try => AiFunction::CountTokens,
        "ai_classify" => AiFunction::Classify,
        "ai_extract" => AiFunction::Extract,
        "ai_summarize" => AiFunction::Summarize,
        "ai_translate" => AiFunction::Translate,
        "ai_sentiment" => AiFunction::Sentiment,
        "ai_redact" => AiFunction::Redact,
        "ai_filter" => AiFunction::Filter,
        "ai_agg" => AiFunction::Agg,
        "ai_summarize_agg" => AiFunction::SummarizeAgg,
        _ => return None,
    };
    Some((function, is_try))
}

/// What surrounds an AI call: its bound FILTER, whether it has an OVER, and where it stands.
pub(super) struct AiClauses<'a> {
    pub(super) filter: Option<&'a Bound>,
    pub(super) window_fn: bool,
    pub(super) cx: &'a Cx<'a>,
}

impl Resolver<'_> {
    /// Resolves the call `f` of an AI function.
    ///
    /// `kids` are the arguments in the order of the signature, defaults filled in; `written` are the bound children
    /// of `e` as written, which the column name shows. `clauses` are those of an aggregate call.
    pub(super) fn ai_call(
        &mut self,
        (function, is_try): (AiFunction, bool),
        e: &Arc<Expr>,
        f: &FunctionCall,
        kids: &[Bound],
        written: &[Bound],
        clauses: &AiClauses<'_>,
    ) -> Result<Bound, AnalysisError> {
        let mut call = AiCall::new(function, String::new());
        call.is_try = is_try;
        let shown = with_children(e, written.iter().map(Bound::shown).collect());
        refuse_clauses(
            call.name(),
            f,
            function.is_aggregate(),
            clauses.window_fn,
            &shown,
            e.origin,
        )?;
        let site = Site {
            e,
            shown: &shown,
            name: call.name(),
        };

        let mut input_index = 0;
        let mut result = match function {
            AiFunction::Complete => {
                call.model = self.ai_model(&site, kids, 1)?;
                // The generated builders send an empty text for a format left out before the options.
                let format = self
                    .ai_text(&site, kids, 2, "response_format")?
                    .filter(|format| !format.trim().is_empty());
                let result = match &format {
                    Some(format) => self
                        .response_type(format)
                        .map_err(|reason| site.failed(&call.model, reason))?,
                    None => DataType::String,
                };
                call.response_format = format;
                call.options = self.ai_options(&site, kids, 3, &call.model)?;
                result
            }
            AiFunction::Embed => {
                call.model = self.ai_model(&site, kids, 1)?;
                DataType::Array(ArrayType::new(DataType::Float, false).into())
            }
            AiFunction::CountTokens => {
                call.model = self.ai_model(&site, kids, 1)?;
                DataType::Integer
            }
            task => {
                let (input, result) = self.ai_task(&site, kids, written.len(), task, &mut call)?;
                input_index = input;
                result
            }
        };
        if is_try {
            let error = DataType::Struct(StructType::new([
                StructField::new("class", DataType::String, true),
                StructField::new("message", DataType::String, true),
            ]));
            result = DataType::Struct(StructType::new([
                StructField::new("result", result, true),
                StructField::new("error", error, true),
            ]));
        }

        let mut input = self.ai_input(&site, kids, input_index, function)?;
        if function.is_aggregate() {
            input = self.ai_group(&input, e.origin, f.distinct, clauses)?;
        }
        let resolved = call.over(vec![Arc::clone(&input.expr)], result.clone());
        let expr =
            Expr::new(ExprNode::Resolved(ResolvedExpr::Function(resolved))).with_origin(e.origin);
        let mut bound = Bound {
            expr: Arc::new(expr),
            ty: arg_type(result, true),
            agg: None,
            win: None,
            outer: None,
            lateral: Vec::new(),
            shown: Some(shown),
        };
        bound.carry_markers(kids);
        bound.carry_markers(std::slice::from_ref(&input));
        Ok(bound)
    }

    /// The texts `input` of a group as one JSON array, NULL for a group without a text.
    ///
    /// `ai_agg` and `ai_summarize_agg` have no aggregate of their own: `collect_list` gathers the texts, so grouping,
    /// spilling, DISTINCT and FILTER are its, and the call then runs once per group.
    fn ai_group(
        &mut self,
        input: &Bound,
        origin: Origin,
        distinct: bool,
        clauses: &AiClauses<'_>,
    ) -> Result<Bound, AnalysisError> {
        let inside = std::iter::once(input).chain(clauses.filter);
        if let Some(inner) = inside.clone().find_map(|bound| bound.agg) {
            return Err(AnalysisError::new(NestedAggregateFunction {}, inner));
        }
        if input.win.is_some() {
            return Err(super::super::windows::window_in_aggregate(origin));
        }
        let texts = Expr::new(ExprNode::Function(FunctionCall {
            sql_operator: None,
            name: "collect_list".to_owned(),
            qualifier: Vec::new(),
            args: vec![Arc::clone(&input.expr)],
            arg_names: Vec::new(),
            distinct,
            filter: clauses.filter.map(|filter| Arc::clone(&filter.expr)),
            within_group: Vec::new(),
        }))
        .with_origin(origin);
        let literal = |value| Expr::new(ExprNode::Literal(value));
        let count = Expr::function("size", vec![texts.clone()]);
        let empty = Expr::function("<", vec![count, literal(Literal::Integer(1))]);
        let group = Expr::function(
            "if",
            vec![
                empty,
                literal(Literal::Null(None)),
                Expr::function("to_json", vec![texts]),
            ],
        )
        .with_origin(origin);
        let mut group = self.expr(&Arc::new(group), clauses.cx)?;
        group.carry_markers(std::slice::from_ref(input));
        Ok(group)
    }

    /// The input of the call as the text (or, for `ai_embed`, the bytes) that is sent.
    pub(super) fn ai_input(
        &self,
        site: &Site<'_>,
        kids: &[Bound],
        index: usize,
        function: AiFunction,
    ) -> Result<Bound, AnalysisError> {
        let input = site.argument(kids, index)?;
        let binary = function == AiFunction::Embed;
        match &input.ty.data_type {
            Some(DataType::Binary) if binary => Ok(input.clone()),
            Some(
                DataType::Array(_) | DataType::Map(_) | DataType::Struct(_) | DataType::Variant,
            ) => {
                let required = if binary {
                    "(\"STRING\" or \"BINARY\")"
                } else {
                    "\"STRING\""
                };
                Err(self.ai_mismatch(site, input, index, required))
            }
            Some(t) if t.is_string_type() => Ok(input.clone()),
            _ => Ok(self.implicit_cast(input, Some(DataType::String))),
        }
    }

    /// The model of argument `index`. NULL (an empty name) stands for the default model of the session, which is
    /// known only when the query runs.
    pub(super) fn ai_model(
        &self,
        site: &Site<'_>,
        kids: &[Bound],
        index: usize,
    ) -> Result<String, AnalysisError> {
        Ok(self
            .ai_text(site, kids, index, "model")?
            .unwrap_or_default())
    }

    /// The constant text of argument `index`; `None` for NULL.
    pub(super) fn ai_text(
        &self,
        site: &Site<'_>,
        kids: &[Bound],
        index: usize,
        param: &str,
    ) -> Result<Option<String>, AnalysisError> {
        let argument = site.argument(kids, index)?;
        match &argument.ty.data_type {
            None | Some(DataType::Null) => return Ok(None),
            Some(t) if t.is_string_type() => {}
            Some(_) => return Err(self.ai_mismatch(site, argument, index, "\"STRING\"")),
        }
        match self.fold(&argument.expr, self.ctx.conf.ansi) {
            Some(Constant::String(text)) => Ok(Some(text)),
            Some(Constant::Null) => Ok(None),
            Some(Constant::Error(error)) => Err(AnalysisError::new(error, site.e.origin)),
            _ => Err(site.not_constant(param, "\"STRING\"")),
        }
    }

    /// The constant options of argument `index`, each checked.
    pub(super) fn ai_options(
        &self,
        site: &Site<'_>,
        kids: &[Bound],
        index: usize,
        model: &str,
    ) -> Result<BTreeMap<String, String>, AnalysisError> {
        const MAP: &str = "\"MAP<STRING, STRING>\"";
        let argument = site.argument(kids, index)?;
        match &argument.ty.data_type {
            None | Some(DataType::Null) => return Ok(BTreeMap::new()),
            Some(t) if t.sql() == "MAP<STRING, STRING>" => {}
            Some(_) => return Err(self.ai_mismatch(site, argument, index, MAP)),
        }
        let pairs = match self.fold(&argument.expr, self.ctx.conf.ansi) {
            Some(Constant::StringMap(pairs)) => pairs,
            Some(Constant::Null) => return Ok(BTreeMap::new()),
            Some(Constant::Error(error)) => {
                return Err(AnalysisError::new(error, site.e.origin));
            }
            _ => return Err(site.not_constant("options", MAP)),
        };
        let mut options = BTreeMap::new();
        for (key, value) in pairs {
            let value = check_option(&key, value).map_err(|reason| site.failed(model, reason))?;
            if options.insert(key.clone(), value).is_some() && !self.ctx.conf.map_key_dedup_last_win
            {
                return Err(AnalysisError::new(
                    DuplicatedMapKey {
                        key,
                        map_key_dedup_policy: "\"spark.sql.mapKeyDedupPolicy\"".to_owned(),
                    },
                    site.e.origin,
                ));
            }
        }
        Ok(options)
    }

    /// The type an answer in `format` has: a JSON schema when it starts with `{`, else a DDL type or column list.
    pub(super) fn response_type(&self, format: &str) -> Result<DataType, String> {
        let text = format.trim();
        if text.starts_with('{') {
            let schema: Value = serde_json::from_str(text)
                .map_err(|error| format!("the response_format is not valid JSON: {error}"))?;
            return json_schema_type(&schema, "the response_format", 0);
        }
        let grammar = krishiv_types::TypeGrammar::new(
            self.ctx.profile >= crate::analyzer::SparkProfile::V4_3,
        );
        let ntz = self.ctx.conf.timestamp_ntz;
        krishiv_types::parse_data_type_with(text, grammar, ntz)
            .or_else(|_| {
                krishiv_types::parse_data_type_with(&format!("STRUCT<{text}>"), grammar, ntz)
            })
            .map_err(|_| {
                "the response_format is neither a type such as 'label STRING, score DOUBLE' nor a JSON schema"
                    .to_owned()
            })
    }

    /// The error for argument `index` having another type than `required`.
    pub(super) fn ai_mismatch(
        &self,
        site: &Site<'_>,
        argument: &Bound,
        index: usize,
        required: &str,
    ) -> AnalysisError {
        let zone = self.ctx.conf.session_zone;
        AnalysisError::new(
            DatatypeMismatchUnexpectedInputType {
                sql_expr: format!("\"{}\"", pretty(site.shown, zone)),
                param_index: coerce::ordinal(index),
                required_type: required.to_owned(),
                input_sql: format!("\"{}\"", pretty(&argument.shown(), zone)),
                input_type: coerce::quoted_type(argument.ty.data_type.as_ref()),
            },
            site.e.origin,
        )
    }
}

/// The call that is being checked, for its errors.
pub(super) struct Site<'a> {
    pub(super) e: &'a Arc<Expr>,
    pub(super) shown: &'a Arc<Expr>,
    pub(super) name: &'static str,
}

impl Site<'_> {
    /// Argument `index`; the signature has filled in the ones left out.
    pub(super) fn argument<'k>(
        &self,
        kids: &'k [Bound],
        index: usize,
    ) -> Result<&'k Bound, AnalysisError> {
        kids.get(index).ok_or_else(|| {
            unsupported(
                format!("{} without its arguments", self.name),
                self.e.origin,
            )
        })
    }

    pub(super) fn not_constant(&self, param: &str, param_type: &str) -> AnalysisError {
        AnalysisError::new(
            NonFoldableArgument {
                func_name: format!("`{}`", self.name),
                param_name: format!("`{param}`"),
                param_type: param_type.to_owned(),
            },
            self.e.origin,
        )
    }

    pub(super) fn failed(&self, model: &str, reason: String) -> AnalysisError {
        let model = if model.is_empty() { "default" } else { model };
        AnalysisError::new(
            KrishivAiFunctionCallFailed {
                function_name: format!("`{}`", self.name),
                model: format!("`{model}`"),
                reason,
            },
            self.e.origin,
        )
    }
}

/// Refuses DISTINCT, FILTER, WITHIN GROUP and OVER: a call is made for each row.
///
/// An `aggregate` call takes DISTINCT and FILTER.
pub(super) fn refuse_clauses(
    name: &str,
    f: &FunctionCall,
    aggregate: bool,
    window_fn: bool,
    shown: &Expr,
    origin: Origin,
) -> Result<(), AnalysisError> {
    let clause = if f.distinct && !aggregate {
        "DISTINCT"
    } else if f.filter.is_some() && !aggregate {
        "FILTER CLAUSE"
    } else if !f.within_group.is_empty() {
        "WITHIN GROUP (ORDER BY ...)"
    } else if window_fn {
        return Err(AnalysisError::new(
            UnsupportedExprForWindow {
                sql_expr: format!("\"{}\"", pretty(shown, None)),
            },
            origin,
        ));
    } else {
        return Ok(());
    };
    Err(AnalysisError::new(
        InvalidSqlSyntaxFunctionWithUnsupportedSyntax {
            pretty_name: format!("`{name}`"),
            syntax: clause.to_owned(),
        },
        origin,
    ))
}

/// The value of the option `key`, or why it is refused.
///
/// EXPLAIN and the call log show the options, so only known ones pass, and none whose value looks like a secret. The
/// reason never holds a value that did not pass that check.
fn check_option(key: &str, value: Option<String>) -> Result<String, String> {
    if !matches!(key, "temperature" | "max_tokens" | "system") {
        // The key itself may be the secret when key and value are swapped.
        let key = redact(key);
        return Err(format!(
            "there is no option {key:?}; the options are max_tokens, system and temperature"
        ));
    }
    let Some(value) = value else {
        return Err(format!("the option {key} cannot be NULL"));
    };
    if matches!(redact(&value), Cow::Owned(_)) {
        return Err(format!(
            "the option {key} holds what looks like a credential; credentials belong in the provider's declaration"
        ));
    }
    let valid = match key {
        "temperature" => value
            .parse::<f64>()
            .is_ok_and(|t| t.is_finite() && t >= 0.0),
        "max_tokens" => value.parse::<u32>().is_ok_and(|n| n > 0),
        _ => true,
    };
    if valid {
        Ok(value)
    } else {
        Err(format!("the option {key} cannot be {value:?}"))
    }
}

/// The type of the values the JSON schema `schema` describes; `path` names it in errors.
///
/// The fields of an object are sorted by name, because the order of JSON members carries no meaning. Every value is
/// nullable: the answer of a model is not trusted to hold a required one. Keywords that only narrow the values
/// (`enum`, `minimum`, `description`) do not change the type.
fn json_schema_type(schema: &Value, path: &str, depth: usize) -> Result<DataType, String> {
    if depth > MAX_FORMAT_DEPTH {
        return Err(format!(
            "the response_format nests more than {MAX_FORMAT_DEPTH} levels"
        ));
    }
    let name = match schema.get("type") {
        Some(Value::String(name)) => Some(name.as_str()),
        // `["string", "null"]`: a nullable value.
        Some(Value::Array(names)) => {
            let mut others = names
                .iter()
                .filter_map(Value::as_str)
                .filter(|name| *name != "null");
            match (others.next(), others.next()) {
                (Some(name), None) => Some(name),
                _ => None,
            }
        }
        _ => None,
    };
    match name {
        Some("string") => Ok(DataType::String),
        Some("integer") => Ok(DataType::Long),
        Some("number") => Ok(DataType::Double),
        Some("boolean") => Ok(DataType::Boolean),
        Some("array") => {
            let items = schema
                .get("items")
                .ok_or_else(|| format!("{path} is an array without \"items\""))?;
            let element = json_schema_type(items, &format!("{path}[]"), depth + 1)?;
            Ok(DataType::Array(ArrayType::new(element, true).into()))
        }
        Some("object") => {
            let properties = schema
                .get("properties")
                .and_then(Value::as_object)
                .filter(|properties| !properties.is_empty())
                .ok_or_else(|| format!("{path} is an object without \"properties\""))?;
            let sorted: BTreeMap<&String, &Value> = properties.iter().collect();
            let fields = sorted
                .into_iter()
                .map(|(name, property)| {
                    let field = json_schema_type(property, &format!("{path}.{name}"), depth + 1)?;
                    Ok(StructField::new(name.as_str(), field, true))
                })
                .collect::<Result<Vec<_>, String>>()?;
            Ok(DataType::Struct(StructType::new(fields)))
        }
        _ => Err(format!(
            "{path} needs a \"type\" that is one of string, integer, number, boolean, array and object"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(text: &str) -> Result<String, String> {
        let schema = serde_json::from_str(text).map_err(|error| error.to_string())?;
        json_schema_type(&schema, "the response_format", 0).map(|t| t.sql())
    }

    #[test]
    fn a_json_schema_gives_a_type_with_sorted_fields() {
        let text = r#"{"type": "object", "properties": {
            "score": {"type": ["number", "null"]},
            "label": {"type": "string", "enum": ["a", "b"]},
            "tags": {"type": "array", "items": {"type": "integer"}}}}"#;
        assert_eq!(
            schema(text).unwrap(),
            "STRUCT<label: STRING, score: DOUBLE, tags: ARRAY<BIGINT>>"
        );
        assert_eq!(schema(r#"{"type": "boolean"}"#).unwrap(), "BOOLEAN");
    }

    #[test]
    fn a_json_schema_without_one_type_is_refused_by_its_path() {
        for (text, path) in [
            (r##"{"$ref": "#/x"}"##, "the response_format needs"),
            (
                r#"{"type": ["string", "number"]}"#,
                "the response_format needs",
            ),
            (r#"{"type": "array"}"#, "without \"items\""),
            (r#"{"type": "object"}"#, "without \"properties\""),
            (
                r#"{"type": "object", "properties": {"a": {"type": "array", "items": {}}}}"#,
                "the response_format.a[] needs",
            ),
        ] {
            let reason = schema(text).unwrap_err();
            assert!(reason.contains(path), "{text}: {reason}");
        }
    }

    #[test]
    fn a_deep_json_schema_is_refused() {
        let mut deep = serde_json::json!({"type": "string"});
        for _ in 0..=MAX_FORMAT_DEPTH {
            deep = serde_json::json!({"type": "array", "items": deep});
        }
        assert!(
            json_schema_type(&deep, "x", 0)
                .unwrap_err()
                .contains("nests")
        );
    }

    #[test]
    fn options_are_checked() {
        let check = |key: &str, value: &str| check_option(key, Some(value.to_owned()));
        assert_eq!(check("temperature", "0.5").unwrap(), "0.5");
        assert_eq!(check("max_tokens", "100").unwrap(), "100");
        assert_eq!(check("system", "Be brief.").unwrap(), "Be brief.");
        for (key, value) in [
            ("temperature", "-1"),
            ("temperature", "NaN"),
            ("max_tokens", "0"),
            ("max_tokens", "many"),
        ] {
            assert!(check(key, value).is_err(), "{key}={value}");
        }
        assert!(check_option("system", None).unwrap_err().contains("NULL"));
    }

    #[test]
    fn an_unknown_option_is_named_without_its_value() {
        let reason = check_option("api_key", Some("hunter2".to_owned())).unwrap_err();
        assert!(reason.contains("api_key"), "{reason}");
        assert!(!reason.contains("hunter2"), "{reason}");
    }

    #[test]
    fn only_the_ai_functions_are_dispatched() {
        assert_eq!(
            ai_function("TRY_AI_COMPLETE"),
            Some((AiFunction::Complete, true))
        );
        assert_eq!(ai_function("ai_embed"), Some((AiFunction::Embed, false)));
        assert_eq!(ai_function("complete"), None);
    }
}
