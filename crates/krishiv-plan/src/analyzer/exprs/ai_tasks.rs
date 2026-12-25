// SPDX-License-Identifier: Apache-2.0
//! The AI task functions (`ai_classify`, `ai_extract`, `ai_summarize`, `ai_translate`, `ai_sentiment`, `ai_redact`,
//! `ai_filter`, `ai_agg`, `ai_summarize_agg`) and `ai_similarity`.
//!
//! A task is a text completion whose instructions are Krishiv's: its constant arguments are rendered here into the
//! call's `system` option and answer format, and the row's text is its only input.

use std::borrow::Cow;

use krishiv_common::names::quote_parts;
use krishiv_common::redact::redact;
use krishiv_functions::ai_tasks::{AiTask, TEMPLATE_VERSION};

use super::ai::{Site, refuse_clauses};
use super::*;
use crate::ai::{AiCall, AiFunction};
use crate::analyzer::SparkProfile;

/// The SQL name of the function that compares the embeddings of two texts.
pub(super) const SIMILARITY: &str = "ai_similarity";

impl Resolver<'_> {
    /// Fills in `call` for the task function `function` and gives the index of its input and its result type.
    ///
    /// `written` is how many arguments the query wrote: `ai_filter` reads its first one differently without a second.
    pub(super) fn ai_task(
        &self,
        site: &Site<'_>,
        kids: &[Bound],
        written: usize,
        function: AiFunction,
        call: &mut AiCall,
    ) -> Result<(usize, DataType), AnalysisError> {
        let failed = |model: &str, reason: &str| site.failed(model, reason.to_owned());
        let text = DataType::String;
        let (request, input, result) = match function {
            AiFunction::Classify => {
                call.model = self.ai_model(site, kids, 2)?;
                let labels = self
                    .ai_texts(site, kids, 1, "labels", &call.model)?
                    .filter(|labels| !labels.is_empty())
                    .ok_or_else(|| failed(&call.model, "ai_classify needs at least one label"))?;
                let mut seen = std::collections::HashSet::new();
                if !labels.iter().all(|label| seen.insert(label.trim())) {
                    return Err(failed(&call.model, "a label is there twice"));
                }
                call.options = self.task_options(site, kids, 3, &call.model)?;
                (AiTask::Classify(&labels).request(), 0, text)
            }
            AiFunction::Extract => {
                call.model = self.ai_model(site, kids, 2)?;
                let (fields, result) = self.ai_fields(site, kids, &call.model)?;
                call.options = self.task_options(site, kids, 3, &call.model)?;
                (AiTask::Extract(&fields).request(), 0, result)
            }
            AiFunction::Summarize => {
                call.model = self.ai_model(site, kids, 2)?;
                let words = self.ai_count(site, kids, 1, "max_words", &call.model)?;
                call.options = self.task_options(site, kids, 3, &call.model)?;
                (AiTask::Summarize(words).request(), 0, text)
            }
            AiFunction::Translate => {
                call.model = self.ai_model(site, kids, 3)?;
                let given = |t: &String| !t.trim().is_empty();
                let to = self
                    .ai_text(site, kids, 1, "to_lang")?
                    .filter(given)
                    .ok_or_else(|| failed(&call.model, "to_lang must name a language"))?;
                let from = self.ai_text(site, kids, 2, "from_lang")?.filter(given);
                call.options = self.task_options(site, kids, 4, &call.model)?;
                let task = AiTask::Translate {
                    to: &to,
                    from: from.as_deref(),
                };
                (task.request(), 0, text)
            }
            AiFunction::Sentiment => {
                call.model = self.ai_model(site, kids, 1)?;
                call.options = self.task_options(site, kids, 2, &call.model)?;
                (AiTask::Sentiment.request(), 0, text)
            }
            AiFunction::Agg => {
                call.model = self.ai_model(site, kids, 2)?;
                let instruction = self
                    .ai_text(site, kids, 1, "instruction")?
                    .filter(|text| !text.trim().is_empty())
                    .ok_or_else(|| {
                        let reason = "instruction must say what to do with the texts".to_owned();
                        site.failed(&call.model, reason)
                    })?;
                call.options = self.task_options(site, kids, 3, &call.model)?;
                (AiTask::Agg(&instruction).request(), 0, text)
            }
            AiFunction::SummarizeAgg => {
                call.model = self.ai_model(site, kids, 1)?;
                call.options = self.task_options(site, kids, 2, &call.model)?;
                (AiTask::SummarizeAgg.request(), 0, text)
            }
            AiFunction::Redact => {
                call.model = self.ai_model(site, kids, 2)?;
                let categories = self
                    .ai_texts(site, kids, 1, "categories", &call.model)?
                    .unwrap_or_default();
                call.options = self.task_options(site, kids, 3, &call.model)?;
                (AiTask::Redact(&categories).request(), 0, text)
            }
            AiFunction::Filter if written < 2 => {
                (AiTask::Filter(None).request(), 0, DataType::Boolean)
            }
            AiFunction::Filter => {
                let predicate = self
                    .ai_text(site, kids, 0, "predicate_prompt")?
                    .filter(|p| !p.trim().is_empty())
                    .ok_or_else(|| failed(&call.model, "predicate_prompt must hold a statement"))?;
                let request = AiTask::Filter(Some(&predicate)).request();
                (request, 1, DataType::Boolean)
            }
            _ => {
                return Err(unsupported(
                    format!("{} as an AI task", site.name),
                    site.e.origin,
                ));
            }
        };
        // EXPLAIN and the call log show the prompt.
        if matches!(redact(&request.system), Cow::Owned(_)) {
            let reason = "an argument holds what looks like a credential; credentials belong in the provider's declaration";
            return Err(failed(&call.model, reason));
        }
        call.template_version = TEMPLATE_VERSION;
        call.response_format = request.response_format;
        call.options.insert("system".to_owned(), request.system);
        Ok((input, result))
    }

    /// The options of a task: those of `ai_complete` but `system`, which holds the task's own prompt.
    fn task_options(
        &self,
        site: &Site<'_>,
        kids: &[Bound],
        index: usize,
        model: &str,
    ) -> Result<std::collections::BTreeMap<String, String>, AnalysisError> {
        let options = self.ai_options(site, kids, index, model)?;
        if options.contains_key("system") {
            let reason = format!(
                "{} has its own system prompt; use ai_complete to write one",
                site.name
            );
            return Err(site.failed(model, reason));
        }
        Ok(options)
    }

    /// The constant texts of argument `index`; `None` for NULL. A NULL or blank element is refused.
    fn ai_texts(
        &self,
        site: &Site<'_>,
        kids: &[Bound],
        index: usize,
        param: &str,
        model: &str,
    ) -> Result<Option<Vec<String>>, AnalysisError> {
        const ARRAY: &str = "\"ARRAY<STRING>\"";
        let argument = site.argument(kids, index)?;
        match &argument.ty.data_type {
            None | Some(DataType::Null) => return Ok(None),
            Some(t) if t.sql() == "ARRAY<STRING>" => {}
            Some(DataType::String) if self.left_out(argument) => return Ok(None),
            Some(_) => return Err(self.ai_mismatch(site, argument, index, ARRAY)),
        }
        let texts = match self.fold(&argument.expr, self.ctx.conf.ansi) {
            Some(Constant::StringArray(texts)) => texts,
            Some(Constant::Null) => return Ok(None),
            Some(Constant::Error(error)) => return Err(AnalysisError::new(error, site.e.origin)),
            _ => return Err(site.not_constant(param, ARRAY)),
        };
        texts
            .into_iter()
            .map(|text| text.filter(|t| !t.trim().is_empty()))
            .collect::<Option<Vec<_>>>()
            .map(Some)
            .ok_or_else(|| site.failed(model, format!("{param} cannot hold NULL or a blank text")))
    }

    /// Whether an argument is the empty text a DataFrame function sends for one the caller left out before a later one.
    fn left_out(&self, argument: &Bound) -> bool {
        matches!(self.fold(&argument.expr, self.ctx.conf.ansi), Some(Constant::String(text)) if text.is_empty())
    }

    /// The constant positive integer of argument `index`; `None` for NULL.
    fn ai_count(
        &self,
        site: &Site<'_>,
        kids: &[Bound],
        index: usize,
        param: &str,
        model: &str,
    ) -> Result<Option<i64>, AnalysisError> {
        const INT: &str = "\"INT\"";
        let argument = site.argument(kids, index)?;
        match &argument.ty.data_type {
            None | Some(DataType::Null) => return Ok(None),
            Some(DataType::Byte | DataType::Short | DataType::Integer | DataType::Long) => {}
            Some(DataType::String) if self.left_out(argument) => return Ok(None),
            Some(_) => return Err(self.ai_mismatch(site, argument, index, INT)),
        }
        match self.fold(&argument.expr, self.ctx.conf.ansi) {
            Some(Constant::Integral(n)) if n > 0 => Ok(Some(n)),
            Some(Constant::Integral(n)) => {
                Err(site.failed(model, format!("{param} must be positive, not {n}")))
            }
            Some(Constant::Null) => Ok(None),
            Some(Constant::Error(error)) => Err(AnalysisError::new(error, site.e.origin)),
            _ => Err(site.not_constant(param, INT)),
        }
    }

    /// The fields of `ai_extract` as the text of a column list, and the struct they make: an array of names (each a
    /// `STRING`), or a schema as `ai_complete` takes it.
    fn ai_fields(
        &self,
        site: &Site<'_>,
        kids: &[Bound],
        model: &str,
    ) -> Result<(String, DataType), AnalysisError> {
        let is_array = matches!(
            &site.argument(kids, 1)?.ty.data_type,
            Some(DataType::Array(_))
        );
        let fields = if is_array {
            self.ai_texts(site, kids, 1, "fields", model)?.map(|names| {
                let columns: Vec<_> = names
                    .iter()
                    .map(|name| format!("{} STRING", quote_parts(std::slice::from_ref(name))))
                    .collect();
                columns.join(", ")
            })
        } else {
            self.ai_text(site, kids, 1, "fields")?
        };
        let fields = fields
            .filter(|f| !f.trim().is_empty())
            .ok_or_else(|| site.failed(model, "ai_extract needs at least one field".to_owned()))?;
        let result = self
            .response_type(&fields)
            .map_err(|reason| site.failed(model, reason))?;
        let DataType::Struct(of) = &result else {
            let reason = format!(
                "ai_extract needs named fields such as 'name STRING, age INT', not the type {}",
                result.sql()
            );
            return Err(site.failed(model, reason));
        };
        let mut seen = std::collections::HashSet::new();
        for field in of.fields().iter() {
            if !seen.insert(field.name().to_lowercase()) {
                let reason = format!("the field {} is there twice", field.name());
                return Err(site.failed(model, reason));
            }
        }
        Ok((fields, result))
    }

    /// Resolves `ai_similarity(a, b[, model])`: the cosine of the embeddings of the two texts, as a `DOUBLE`.
    pub(super) fn ai_similarity(
        &self,
        e: &Arc<Expr>,
        f: &FunctionCall,
        kids: &[Bound],
        written: &[Bound],
        window_fn: bool,
    ) -> Result<Bound, AnalysisError> {
        let shown = with_children(e, written.iter().map(Bound::shown).collect());
        refuse_clauses(SIMILARITY, f, false, window_fn, &shown, e.origin)?;
        let site = Site {
            e,
            shown: &shown,
            name: SIMILARITY,
        };
        let model = self.ai_model(&site, kids, 2)?;
        let resolved = |f: ResolvedFunction| {
            let node = ExprNode::Resolved(ResolvedExpr::Function(f));
            Arc::new(Expr::new(node).with_origin(e.origin))
        };
        let vector = DataType::Array(ArrayType::new(DataType::Float, false).into());
        let mut vectors = Vec::with_capacity(2);
        for index in 0..2 {
            let input = self.ai_input(&site, kids, index, AiFunction::Embed)?;
            let call = AiCall::new(AiFunction::Embed, model.clone());
            vectors.push(resolved(call.over(vec![input.expr], vector.clone())));
        }
        // Krishiv's own function, so its helper is there under every Spark version.
        let FunctionLookup::Found(cosine) = self
            .ctx
            .functions
            .lookup(&["vector_cosine_similarity".to_owned()], SparkProfile::V4_3)
        else {
            return Err(unsupported(
                "ai_similarity without vector_cosine_similarity".to_owned(),
                e.origin,
            ));
        };
        let expr = resolved(ResolvedFunction {
            id: cosine.id,
            kind: FunctionKind::Scalar,
            args: vectors,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: DataType::Float,
            nullable: true,
            deterministic: true,
        });
        let mut cosine = Bound {
            expr,
            ty: arg_type(DataType::Float, true),
            agg: None,
            win: None,
            outer: None,
            lateral: Vec::new(),
            shown: None,
        };
        cosine.carry_markers(kids);
        let mut bound = self.implicit_cast(&cosine, Some(DataType::Double));
        bound.shown = Some(shown);
        Ok(bound)
    }
}
