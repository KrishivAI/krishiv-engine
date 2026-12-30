// SPDX-License-Identifier: Apache-2.0
//! Testing a source and listing what it holds through an SDK connector (CN-E2): each call has a
//! time limit, and no secret it was given appears in what it returns.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::{KrishivConnectorInvalidOption, KrishivConnectorIo, KrishivError};
use krishiv_connector_sdk::{
    CheckOutcome, CheckRequest, CheckResult, Connector, ConnectorError, ContextHost,
    DiscoverRequest, DiscoveredObject, Lease, OpenRequest, OptionKind, OptionValue as SdkValue,
    Options, PlanContext, Secret,
};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::{error_redactions, krishiv_error, scrub, url_secret_parts};
use crate::Executor;
use crate::error::internal;
use crate::executor::run_blocking;

/// Tests the source `request` names with `connector`, in at most `limit`.
///
/// The first step is `options`: the declared options that are required and missing, or that do
/// not read as their type. Then come the connector's own checks, in the order its profile
/// declares them, or one `open` step for a connector that has none. A source that fails is a
/// result, not an error.
///
/// # Errors
/// An internal error when the connector panics.
pub async fn check_connector(
    executor: Arc<dyn Executor>,
    connector: Arc<dyn Connector>,
    request: CheckRequest,
    limit: Duration,
) -> Result<Vec<CheckResult>, KrishivError> {
    let (redact, declared, problems) = guarded(|| {
        (
            redactions(&*connector, &request),
            connector.profile().checks,
            option_problems(&*connector, &request),
        )
    })?;
    let mut results = Vec::new();
    if let Some((message, fix)) = problems {
        results.push(CheckResult::failed("options", message, fix));
        results.extend(not_run(&declared, "the options are not valid"));
        return Ok(scrubbed(results, &redact));
    }
    results.push(CheckResult::passed("options"));

    let cx = plan_context(&executor, limit);
    let steps = declared.clone();
    let ran = run_limited(&executor, limit, async move {
        let own = connector.check(&request, cx).await?;
        if !own.is_empty() || !steps.is_empty() {
            return Ok(own);
        }
        let open = OpenRequest::analyze(request.options, request.paths, None);
        connector.open(&open).await?;
        Ok(vec![CheckResult::passed("open")])
    })
    .await?;
    match ran {
        Some(Ok(own)) => results.extend(in_declared_order(&declared, own)),
        Some(Err(error)) => {
            results.push(CheckResult::failed(
                if declared.is_empty() { "open" } else { "check" },
                error.message,
                "check the options and that the source can be reached",
            ));
            results.extend(not_run(&declared, "the test could not run"));
        }
        None => {
            results.push(CheckResult::failed(
                "time_limit",
                format!("the test did not finish within {limit:?}"),
                "check that the source can be reached, or allow more time",
            ));
            results.extend(not_run(&declared, "the time limit passed"));
        }
    }
    Ok(scrubbed(results, &redact))
}

/// Lists what the source `request` names holds, at most `request.limit` objects, in at most
/// `limit`.
///
/// # Errors
/// `KRISHIV_CONNECTOR_INVALID_OPTION` for a missing or malformed declared option,
/// `KRISHIV_CONNECTOR_IO` when the time limit passes, the connector's own error, or an internal
/// error when it panics.
pub async fn discover_connector(
    executor: Arc<dyn Executor>,
    connector: Arc<dyn Connector>,
    request: DiscoverRequest,
    limit: Duration,
) -> Result<Vec<DiscoveredObject>, KrishivError> {
    let (name, redact, problems) = guarded(|| {
        (
            connector.name().into_owned(),
            redactions(&*connector, &request.source),
            option_problems(&*connector, &request.source),
        )
    })?;
    if let Some((message, _)) = problems {
        return Err(KrishivConnectorInvalidOption {
            connector: name,
            message,
        }
        .into());
    }
    let most = request.limit;
    let cx = plan_context(&executor, limit);
    let ran = run_limited(&executor, limit, async move {
        connector.discover(&request, cx).await
    })
    .await?;
    let mut found = match ran {
        Some(Ok(found)) => found,
        Some(Err(error)) => return Err(krishiv_error(&name, &redact, &error)),
        None => {
            return Err(KrishivConnectorIo {
                connector: name,
                message: format!("listing the source did not finish within {limit:?}"),
            }
            .into());
        }
    };
    found.truncate(most);
    for object in &mut found {
        object.name = scrub(&object.name, &redact);
        for part in &mut object.namespace {
            *part = scrub(part, &redact);
        }
    }
    Ok(found)
}

/// Runs what a connector says about itself, a panic as the internal error one in its other
/// calls gives. The panic's own text is dropped: it may quote an option.
fn guarded<T>(call: impl FnOnce() -> T) -> Result<T, KrishivError> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(call))
        .map_err(|_| internal("a connector panicked".to_owned()))
}

/// The values to remove from a connector's text: the classified secrets, the options it declares
/// sensitive (every option of a connector that declares none, as [`Connector::options`] says),
/// and the secret parts of a path that is a URL.
fn redactions(connector: &dyn Connector, request: &CheckRequest) -> Options {
    let mut out = error_redactions(connector, request.options.clone());
    let parts = request.paths.iter().flat_map(|path| url_secret_parts(path));
    for (i, part) in parts.enumerate() {
        // A key no option can have: options are named by the user in SQL or the API.
        out.insert(&format!("\0path{i}"), SdkValue::Secret(Secret::new(part)));
    }
    out
}

/// What is wrong with the declared options and how to fix it, or `None`. No value is quoted.
fn option_problems(connector: &dyn Connector, request: &CheckRequest) -> Option<(String, String)> {
    let mut messages = Vec::new();
    let mut fixes = Vec::new();
    for spec in connector.options().unwrap_or_default().iter() {
        let name = &spec.name;
        let value = match request.options.get(name) {
            Some(SdkValue::Plain(v)) => Some(v.as_str()),
            Some(SdkValue::Secret(v)) => Some(v.expose()),
            _ => None,
        };
        let is_path = name.eq_ignore_ascii_case("path") || name.eq_ignore_ascii_case("paths");
        match value {
            None if spec.required && spec.default.is_none() => {
                if !(is_path && !request.paths.is_empty()) {
                    messages.push(format!("option `{name}` is required"));
                    fixes.push(format!("set `{name}`: {}", spec.doc));
                }
            }
            Some(v)
                if spec.kind == OptionKind::Bool
                    && !v.eq_ignore_ascii_case("true")
                    && !v.eq_ignore_ascii_case("false") =>
            {
                messages.push(format!("option `{name}` is not `true` or `false`"));
                fixes.push(format!("set `{name}` to `true` or `false`"));
            }
            Some(v) if spec.kind == OptionKind::Integer && v.trim().parse::<i64>().is_err() => {
                messages.push(format!("option `{name}` is not a whole number"));
                fixes.push(format!("set `{name}` to a whole number"));
            }
            Some(v)
                if spec.kind == OptionKind::Duration
                    && krishiv_common::time_string::time_string_ms(v).is_err() =>
            {
                messages.push(format!("option `{name}` is not a time string"));
                fixes.push(format!("set `{name}` to a time such as `30s`"));
            }
            _ => {}
        }
    }
    (!messages.is_empty()).then(|| (messages.join("; "), fixes.join("; ")))
}

fn not_run<'a>(steps: &'a [String], why: &'a str) -> impl Iterator<Item = CheckResult> + 'a {
    steps
        .iter()
        .map(move |step| CheckResult::not_run(step, why))
}

/// The connector's results in the order of its declared steps, a step it did not report marked
/// as not run; results under other names come after.
fn in_declared_order(declared: &[String], mut own: Vec<CheckResult>) -> Vec<CheckResult> {
    let mut out = Vec::new();
    for step in declared {
        match own.iter().position(|result| &result.name == step) {
            Some(at) => out.push(own.remove(at)),
            None => out.push(CheckResult::not_run(
                step,
                "the connector reported no result",
            )),
        }
    }
    out.extend(own);
    out
}

fn scrubbed(mut results: Vec<CheckResult>, redact: &Options) -> Vec<CheckResult> {
    for result in &mut results {
        // A result that passed has no text of the connector's besides its name and message.
        if result.outcome != CheckOutcome::Passed || !result.message.is_empty() {
            result.message = scrub(&result.message, redact);
        }
        result.name = scrub(&result.name, redact);
        result.fix = result.fix.take().map(|fix| scrub(&fix, redact));
    }
    results
}

/// The task running a connector call, aborted when the caller stops waiting.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Runs `call` on the I/O runtime; `None` when it does not finish within `limit`.
async fn run_limited<T: Send + 'static>(
    executor: &Arc<dyn Executor>,
    limit: Duration,
    call: impl Future<Output = Result<T, ConnectorError>> + Send + 'static,
) -> Result<Option<Result<T, ConnectorError>>, KrishivError> {
    let mut task = AbortOnDrop(
        executor
            .io_handle()
            .spawn(async move { tokio::time::timeout(limit, call).await.ok() }),
    );
    // The panic's own text is dropped: it may quote an option.
    (&mut task.0)
        .await
        .map_err(|_| internal("a connector panicked".to_owned()))
}

fn plan_context(executor: &Arc<dyn Executor>, limit: Duration) -> PlanContext {
    PlanContext::new(Arc::new(CheckHost {
        executor: Arc::clone(executor),
        deadline: Instant::now().checked_add(limit),
    }))
}

/// What a connector may ask of a check: the time limit as its cancellation and the blocking
/// pool. A check belongs to no query, so a lease charges nothing.
struct CheckHost {
    executor: Arc<dyn Executor>,
    deadline: Option<Instant>,
}

impl ContextHost for CheckHost {
    fn cancelled(&self) -> krishiv_connector_sdk::BoxFuture<'static, ()> {
        match self.deadline {
            Some(deadline) => Box::pin(tokio::time::sleep_until(deadline)),
            None => Box::pin(std::future::pending()),
        }
    }
    fn run_blocking(
        &self,
        job: Box<dyn FnOnce() + Send>,
    ) -> krishiv_connector_sdk::BoxFuture<'static, Result<(), ConnectorError>> {
        let executor = Arc::clone(&self.executor);
        Box::pin(async move {
            run_blocking(&*executor, move || {
                job();
                Ok(())
            })
            .await
            .map_err(|e| ConnectorError::io(e.to_string()))
        })
    }
    fn add_metric(&self, _name: &str, _delta: u64) {}
    fn reserve(&self, _bytes: usize) -> Result<Lease, ConnectorError> {
        Ok(Lease::new(Box::new(Unaccounted)))
    }
}

/// A check or a discovery holds no engine memory, so there is nothing to account for.
struct Unaccounted;

impl krishiv_connector_sdk::LeaseGuard for Unaccounted {
    fn resize(&mut self, _bytes: usize) -> Result<(), ConnectorError> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "check_tests.rs"]
mod tests;
