// SPDX-License-Identifier: Apache-2.0
//! Tests of [`super::check_connector`] and [`super::discover_connector`].

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use krishiv_connector_sdk::{
    BoxFuture, CheckOutcome, CheckRequest, CheckResult, Connector, ConnectorError,
    ConnectorProfile, ConnectorVersion, DiscoverRequest, DiscoveredObject, ObjectKind, OpenRequest,
    OptionKind, OptionSpec, OptionValue, Options, PlanContext, Table,
};

use super::{check_connector, discover_connector};
use crate::{Executor, ExecutorConfig, TokioExecutor};

/// Behaves as its `mode` option says.
struct Probe {
    specs: Vec<OptionSpec>,
    steps: &'static [&'static str],
}

impl Probe {
    fn new(steps: &'static [&'static str]) -> Arc<Self> {
        Arc::new(Self {
            specs: vec![
                OptionSpec::new("host", OptionKind::String, "the server").required(),
                OptionSpec::new("port", OptionKind::Integer, "the port"),
                OptionSpec::new("tls", OptionKind::Bool, "use TLS"),
                OptionSpec::new("wait", OptionKind::Duration, "how long to wait"),
                OptionSpec::new("ticket", OptionKind::String, "the ticket").sensitive(),
            ],
            steps,
        })
    }
}

impl Connector for Probe {
    fn name(&self) -> Cow<'_, str> {
        "probe".into()
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(1, 0)
    }
    fn options(&self) -> Option<Cow<'_, [OptionSpec]>> {
        Some(Cow::Borrowed(&self.specs))
    }
    fn open<'a>(
        &'a self,
        _: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async { Err(ConnectorError::io("ticket t0p-secret was refused")) })
    }
    fn profile(&self) -> ConnectorProfile {
        assert!(self.steps != ["boom"], "a broken profile");
        ConnectorProfile::new().with_checks(self.steps)
    }
    fn check<'a>(
        &'a self,
        req: &'a CheckRequest,
        cx: PlanContext,
    ) -> BoxFuture<'a, Result<Vec<CheckResult>, ConnectorError>> {
        Box::pin(async move {
            match req.options.string("mode")? {
                Some("hang") => {
                    cx.cancelled().await;
                    std::future::pending().await
                }
                Some("panic") => panic!("t0p-secret"),
                _ if self.steps.is_empty() => Ok(Vec::new()),
                _ => Ok(vec![CheckResult::failed(
                    "login",
                    "t0p-secret is not a ticket",
                    "ask for a new one instead of t0p-secret",
                )]),
            }
        })
    }
    fn discover<'a>(
        &'a self,
        req: &'a DiscoverRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, Result<Vec<DiscoveredObject>, ConnectorError>> {
        Box::pin(async move {
            let under = req.under.clone();
            Ok(["a", "t0p-secret", "c"]
                .map(|n| DiscoveredObject::new(under.clone(), n, ObjectKind::Table))
                .into())
        })
    }
}

fn request(options: &[(&str, &str)]) -> CheckRequest {
    let mut out = Options::new();
    for (key, value) in options {
        out.insert(key, OptionValue::Plain((*value).to_owned()));
    }
    CheckRequest::new(out, Vec::new())
}

fn executor() -> Arc<dyn Executor> {
    TokioExecutor::new(&ExecutorConfig::default()).unwrap()
}

fn outcomes(results: &[CheckResult]) -> Vec<(&str, CheckOutcome)> {
    results
        .iter()
        .map(|r| (r.name.as_str(), r.outcome))
        .collect()
}

const LIMIT: Duration = Duration::from_secs(30);

#[test]
fn bad_options_fail_the_first_step_and_no_other_runs() {
    let checked = futures::executor::block_on(check_connector(
        executor(),
        Probe::new(&["reach", "login"]),
        request(&[("port", "x"), ("tls", "maybe"), ("wait", "soon")]),
        LIMIT,
    ))
    .unwrap();
    assert_eq!(
        outcomes(&checked),
        [
            ("options", CheckOutcome::Failed),
            ("reach", CheckOutcome::NotRun),
            ("login", CheckOutcome::NotRun),
        ]
    );
    for part in ["`host`", "`port`", "`tls`", "`wait` is not a time string"] {
        assert!(checked[0].message.contains(part), "{}", checked[0].message);
    }
}

#[test]
fn declared_steps_keep_their_order_and_no_sensitive_value_comes_back() {
    let checked = futures::executor::block_on(check_connector(
        executor(),
        Probe::new(&["reach", "login"]),
        request(&[("host", "h"), ("ticket", "t0p-secret")]),
        LIMIT,
    ))
    .unwrap();
    assert_eq!(
        outcomes(&checked),
        [
            ("options", CheckOutcome::Passed),
            ("reach", CheckOutcome::NotRun),
            ("login", CheckOutcome::Failed),
        ]
    );
    assert!(!format!("{checked:?}").contains("t0p-secret"));
}

#[test]
fn a_connector_without_steps_is_tested_by_opening_it() {
    let checked = futures::executor::block_on(check_connector(
        executor(),
        Probe::new(&[]),
        request(&[("host", "h"), ("ticket", "t0p-secret")]),
        LIMIT,
    ))
    .unwrap();
    assert_eq!(
        outcomes(&checked),
        [
            ("options", CheckOutcome::Passed),
            ("open", CheckOutcome::Failed),
        ]
    );
    assert!(checked[1].message.contains("***"), "{}", checked[1].message);
}

#[test]
fn a_test_that_hangs_ends_at_the_time_limit_and_a_panic_is_an_error() {
    let checked = futures::executor::block_on(check_connector(
        executor(),
        Probe::new(&["reach"]),
        request(&[("host", "h"), ("mode", "hang")]),
        Duration::from_millis(50),
    ))
    .unwrap();
    assert_eq!(
        outcomes(&checked),
        [
            ("options", CheckOutcome::Passed),
            ("time_limit", CheckOutcome::Failed),
            ("reach", CheckOutcome::NotRun),
        ]
    );
    let error = futures::executor::block_on(check_connector(
        executor(),
        Probe::new(&["reach"]),
        request(&[("host", "h"), ("mode", "panic")]),
        LIMIT,
    ))
    .unwrap_err();
    assert!(!error.to_string().contains("t0p-secret"), "{error}");
}

#[test]
fn discovery_stops_at_the_limit_and_hides_sensitive_values() {
    let source = request(&[("host", "h"), ("ticket", "t0p-secret")]);
    let found = futures::executor::block_on(discover_connector(
        executor(),
        Probe::new(&[]),
        DiscoverRequest::new(source, 2).under(vec!["s".to_owned()]),
        LIMIT,
    ))
    .unwrap();
    let names: Vec<_> = found.iter().map(|o| o.name.as_str()).collect();
    assert_eq!(names, ["a", "***"]);
    assert_eq!(found[0].namespace, ["s"]);
}

#[test]
fn a_url_password_with_a_slash_is_a_secret_part() {
    let parts = super::url_secret_parts("https://user:pa/ss@host/data");
    assert!(parts.iter().any(|p| p.expose() == "pa/ss"), "{parts:?}");
}

#[test]
fn a_profile_that_panics_is_an_error_without_its_text() {
    let error = futures::executor::block_on(check_connector(
        executor(),
        Probe::new(&["boom"]),
        request(&[("host", "h")]),
        LIMIT,
    ))
    .unwrap_err()
    .to_string();
    assert!(error.contains("a connector panicked"), "{error}");
    assert!(!error.contains("broken profile"), "{error}");
}
