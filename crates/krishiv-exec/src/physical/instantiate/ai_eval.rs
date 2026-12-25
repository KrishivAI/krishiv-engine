// SPDX-License-Identifier: Apache-2.0
//! Instantiation of a `PhysNode::AiEval`: each call's guard and argument
//! compiled over the input, and its model looked up in the session's
//! declarations. Everything that can be refused is refused here, before the
//! first request.

use super::python_eval::ends_in_sort;
use super::*;
use krishiv_ai_sdk::{Capabilities, CompleteParams, ProviderError, ProviderErrorKind};
use krishiv_common::error::{KrishivAiFunctionCallFailed, KrishivError, KrishivUnsupportedFeature};
use krishiv_plan::{AiCall, AiFunction, ai_call};
use krishiv_types::DataType;

use crate::ai_eval::{AiEvalCall, AiEvalSink, AiRuntime, QueryUsage, ResolvedModel, TypedAnswer};
use crate::operators::ScalarExpr;
use crate::physical::AiCallPlan;

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// The call cannot be sent as written.
fn refused(call: &AiCall, reason: &str) -> KrishivError {
    KrishivAiFunctionCallFailed {
        function_name: format!("`{}`", call.name()),
        model: call.model.clone(),
        reason: reason.to_owned(),
    }
    .into()
}

impl WorkerContext {
    /// The same context calling models through `runtime`. A plan calling an AI
    /// function without one fails with `KRISHIV_UNSUPPORTED_FEATURE`.
    #[must_use]
    pub fn with_ai(mut self, runtime: Arc<dyn AiRuntime>) -> Self {
        self.ai = Some(runtime);
        self
    }

    /// What the queries run with this context have used of models, when its runtime counts it.
    #[must_use]
    pub fn ai_usage(&self) -> Option<Arc<QueryUsage>> {
        self.ai.as_ref()?.usage()
    }
}

impl Instantiation<'_> {
    /// An `AiEval` over `input`: a breaker whose sink sends the calls and whose
    /// source yields the input's batches with the answers.
    pub(super) fn ai_eval(&mut self, node: &PhysNode) -> Result<Built> {
        let PhysNode::AiEval {
            input,
            layout,
            calls,
        } = node
        else {
            return Err(internal("not an AiEval node".to_owned()));
        };
        let runtime = self
            .worker
            .ai
            .clone()
            .ok_or_else(|| unsupported("running AI functions"))?;
        let range_ordered = self
            .range_ordered
            .contains(&std::ptr::from_ref(node).addr());
        let ordered = ends_in_sort(input) || range_ordered;
        let mut input = self.node(input)?;
        if range_ordered {
            input.node = Arc::new(OrderedNode { inner: input.node });
        }
        let calls = calls
            .iter()
            .map(|c| self.ai_eval_call(c, layout, &input.schema, runtime.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let sink = AiEvalSink::new(&input.schema, calls, runtime, self.spill.clone());
        let source = SharedSource::ordered(sink.schema());
        Ok(Built {
            schema: sink.schema(),
            node: Arc::new(BreakerNode {
                input: input.node,
                sink,
                source,
                ordered,
            }),
        })
    }

    fn ai_eval_call(
        &self,
        plan: &AiCallPlan,
        layout: &[AttrId],
        schema: &SchemaRef,
        runtime: &dyn AiRuntime,
    ) -> Result<AiEvalCall> {
        let (call, f) = ai_call(&plan.call)
            .ok_or_else(|| internal("an AiEval call is not an AI function".to_owned()))?;
        let args = plan.arguments()?;
        let [arg] = args.as_slice() else {
            return Err(internal("an AI function takes one input".to_owned()));
        };
        if matches!(arg.resolved_type(), Some(DataType::Binary)) {
            return Err(unsupported("ai_embed over BINARY"));
        }
        let resolved = runtime.resolve(&call.model)?;
        check_capability(call, &resolved)?;
        let values = Values {
            env: &self.env,
            subqueries: &[],
        };
        let mut exprs: Vec<&Expr> = vec![arg.as_ref()];
        exprs.extend(plan.guard.as_deref());
        let mut compiled = compile_all(&exprs, layout, schema, &values)?
            .into_iter()
            .map(|e| Arc::new(Compiled(e)) as Arc<dyn ScalarExpr>);
        let input = compiled
            .next()
            .ok_or_else(|| internal("the input of an AI function was not compiled".to_owned()))?;
        Ok(AiEvalCall {
            function: call.function,
            name: call.name(),
            is_try: call.is_try,
            identity: call.identity().into(),
            template_version: call.template_version,
            params: complete_params(call, &resolved)?,
            typed: self.typed_answer(call, &f.data_type)?,
            labels: labels(call)?,
            resolved,
            guard: compiled.next(),
            input,
            output: f.data_type.to_arrow(),
        })
    }
}

impl Instantiation<'_> {
    /// How the answers of a call with a `response_format` are read; `output` is
    /// the type of the call.
    fn typed_answer(&self, call: &AiCall, output: &DataType) -> Result<Option<TypedAnswer>> {
        // The answers of these are read by `krishiv_functions::ai_tasks`.
        let read_as_text = matches!(
            call.function,
            AiFunction::Classify | AiFunction::Sentiment | AiFunction::Filter
        );
        if call.response_format.is_none() || read_as_text {
            return Ok(None);
        }
        let answer = match output {
            DataType::Struct(fields) if call.is_try => fields
                .fields()
                .first()
                .map(krishiv_types::StructField::data_type)
                .ok_or_else(|| internal("a try_ AI call without a result field".to_owned()))?,
            other => other,
        };
        let target = krishiv_types::arrow::client_arrow_type(&answer.as_nullable().to_arrow());
        let before_4_3 = self.env.kernels.spark_version() < krishiv_kernels::SparkVersion::V4_3;
        Ok(Some(TypedAnswer::new(
            target,
            before_4_3,
            self.env.zone_rules()?,
            self.env.query_start_micros,
        )))
    }
}

/// The labels an answer may be, for a function that answers one of a set.
fn labels(call: &AiCall) -> Result<Option<Vec<String>>> {
    if !matches!(call.function, AiFunction::Classify | AiFunction::Sentiment) {
        return Ok(None);
    }
    call.response_format
        .as_deref()
        .and_then(krishiv_functions::ai_tasks::format_labels)
        .map(Some)
        .ok_or_else(|| internal(format!("{} without its labels", call.name())))
}

fn check_capability(call: &AiCall, resolved: &ResolvedModel) -> Result<()> {
    let Capabilities {
        complete,
        embed,
        count_tokens,
        ..
    } = resolved.provider.capabilities(&resolved.model);
    let can = match call.function {
        f if f.is_completion() => complete,
        AiFunction::Embed => embed,
        AiFunction::CountTokens => count_tokens,
        _ => false,
    };
    if can {
        return Ok(());
    }
    let error = ProviderError::new(
        ProviderErrorKind::Unsupported,
        "the model's provider does not offer the function",
        &[],
    );
    Err(refused(call, error.message()))
}

/// The options of a completion. An option Krishiv does not know is refused, so
/// that a misspelt one is not paid for.
fn complete_params(call: &AiCall, resolved: &ResolvedModel) -> Result<CompleteParams> {
    let mut params = CompleteParams::default();
    // A DDL type is only checked here; a JSON schema is also sent to a provider that takes one.
    if let Some(format) = &call.response_format
        && format.trim_start().starts_with('{')
        && resolved.provider.capabilities(&resolved.model).json_schema
    {
        params.json_schema = Some(format.clone());
    }
    for (key, value) in &call.options {
        let bad = || refused(call, &format!("the option {key} cannot be {value:?}"));
        match (call.function, key.as_str()) {
            (f, "temperature") if f.is_completion() => {
                let t: f64 = value.trim().parse().map_err(|_| bad())?;
                if !t.is_finite() || t < 0.0 {
                    return Err(bad());
                }
                params.temperature = Some(t);
            }
            (f, "max_tokens") if f.is_completion() => {
                let n: u32 = value.trim().parse().map_err(|_| bad())?;
                if n == 0 {
                    return Err(bad());
                }
                params.max_tokens = Some(n);
            }
            (f, "system") if f.is_completion() => params.system = Some(value.clone()),
            _ => return Err(refused(call, &format!("there is no option {key:?}"))),
        }
    }
    Ok(params)
}
