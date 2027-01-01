// SPDX-License-Identifier: Apache-2.0
//! `CheckStatement` (ADR 0077): the objects one statement needs, for a service that asks its users to
//! approve statements before they run.
//!
//! - The gate runs before the SQL is parsed, so a refused caller learns nothing from a parse error. It
//!   reads the principal privilege `check-statement`, never a role: the answer names objects whatever
//!   the caller or the later runner may see.
//! - At most [`MAX_AT_ONCE`] analyses run at once on a server, each for at most [`TIMEOUT`]. The place
//!   belongs to the analysis, not to the request, so abandoned requests cannot pile up more.
//! - Every call an allowed caller makes writes one `krishiv::audit` record, one that is dropped
//!   half-way too: the statement's hash, class and object count, never its text or an object's name.

use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::KrishivError;
use krishiv_session::auth::{Authenticated, ServerAuth};
use krishiv_session::{
    CheckRefused, CheckedObject, Privilege, SparkProfile, StatementCheck, StatementCheckAnswer,
};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

use super::session_admin::{Refused, SessionAdmin};
use super::{
    AdminError, AdminResult, Call, CheckStatementRequest, CheckStatementResponse, ErrorKind,
    ObjectName, StatementContext, StatementObject,
};

/// The analyses that may run at once on a server. A starting guess, not measured.
const MAX_AT_ONCE: usize = 8;

/// How long one analysis may take. A starting guess, not measured.
const TIMEOUT: Duration = Duration::from_secs(10);

const RPC: &str = "CheckStatement";

/// What `CheckStatement` needs of the server.
pub(super) struct StatementChecks {
    /// The session whose catalogs and defaults a check starts from; no statement runs in it.
    base: krishiv_session::Session,
    auth: Arc<ServerAuth>,
    places: Arc<Semaphore>,
    timeout: Duration,
}

impl SessionAdmin {
    /// The same, serving `CheckStatement` to the service principals of `auth` that hold
    /// `check-statement`. Checks start from the catalogs and defaults of `base`. Without this call every
    /// caller is refused.
    #[must_use]
    pub fn with_statement_checks(
        mut self,
        base: krishiv_session::Session,
        auth: Arc<ServerAuth>,
    ) -> Self {
        self.checks = Some(Arc::new(StatementChecks {
            base,
            auth,
            places: Arc::new(Semaphore::new(MAX_AT_ONCE)),
            timeout: TIMEOUT,
        }));
        self
    }

    pub(super) async fn do_check_statement(
        &self,
        call: &Call,
        request: CheckStatementRequest,
    ) -> AdminResult<CheckStatementResponse> {
        let (checks, caller) = self.may_check(call)?;
        let mut record = Record {
            call,
            sha256: sha256(&request.sql),
            class: "",
            objects: 0,
            complete: false,
            result: "cancelled",
            error_class: String::new(),
        };
        let answer = checks.check(caller, request).await;
        match &answer {
            Ok(a) => {
                record.class = a.class;
                record.objects = a.objects.len();
                record.complete = a.complete();
                record.result = "ok";
            }
            Err(e) => {
                record.result = "failed";
                record.error_class.clone_from(&e.error_class);
            }
        }
        self.log(call, RPC, "", false, record.result, &record.error_class);
        answer.map(response)
    }

    /// The gate: a service principal with `check-statement` that acts for no one.
    fn may_check<'a>(
        &'a self,
        call: &'a Call,
    ) -> AdminResult<(&'a StatementChecks, &'a Authenticated)> {
        let caller = call
            .caller
            .identity
            .as_ref()
            .and_then(|i| i.downcast_ref::<Authenticated>());
        let reason = match (&self.checks, caller) {
            (Some(checks), Some(caller)) => match checks.auth.may_check_statement(caller) {
                Ok(()) => return Ok((checks, caller)),
                Err(denial) => denial.as_str(),
            },
            _ => "no_authentication",
        };
        let error = AdminError::new(
            ErrorKind::PermissionDenied,
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "42501",
            "Permission denied.",
        );
        let refused = Refused {
            // The counter has no label for a principal privilege; this is the closest.
            counted: Privilege::Manage,
            privilege: &"check-statement",
            reason: Some(reason),
        };
        Err(self.refused(call, &refused, RPC, "statements", "", error))
    }
}

impl StatementChecks {
    async fn check(
        &self,
        caller: &Authenticated,
        request: CheckStatementRequest,
    ) -> AdminResult<StatementCheckAnswer> {
        let profile = match request.spark_profile.as_str() {
            "" => None,
            line => Some(SparkProfile::from_line(line).ok_or_else(|| {
                AdminError::invalid_argument("`spark_profile` is not a profile of this server")
            })?),
        };
        let Ok(place) = Arc::clone(&self.places).try_acquire_owned() else {
            return Err(AdminError::new(
                ErrorKind::TooManyCalls,
                "KRISHIV_STATEMENT_CHECK_LIMIT",
                "53400",
                format!(
                    "The server already checks {MAX_AT_ONCE} statements, the most at once. Retry when one has finished."
                ),
            )
            .with_parameter("limit", MAX_AT_ONCE.to_string()));
        };
        let check = StatementCheck {
            sql: request.sql,
            catalog: request.catalog,
            namespace: request.namespace,
            profile,
            settings: request.settings.into_iter().collect(),
        };
        // Boxed: an analysis is a large future.
        let analysis = Box::pin(
            self.base
                .check_statement(caller.principal.clone(), check, place),
        );
        match tokio::time::timeout(self.timeout, analysis).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(CheckRefused::Request(reason))) => Err(AdminError::invalid_argument(reason)),
            Ok(Err(CheckRefused::Statement(e))) => Err(statement_error(&e)),
            Err(_) => {
                let limit = format!("{}s", self.timeout.as_secs_f64());
                Err(AdminError::new(
                    ErrorKind::Unavailable,
                    "KRISHIV_STATEMENT_CHECK_TIMEOUT",
                    "HY008",
                    format!("The check of the statement took longer than {limit} and was stopped."),
                )
                .with_parameter("limit", limit))
            }
        }
    }
}

/// The error a run of the statement gives, as the admin API answers it.
fn statement_error(e: &KrishivError) -> AdminError {
    let class = e.error_class();
    let state = class.sql_state().unwrap_or("XX000");
    let kind = match state.get(..2) {
        Some("08") => ErrorKind::Unavailable,
        Some("XX") => ErrorKind::Internal,
        _ => ErrorKind::InvalidArgument,
    };
    let mut out = AdminError::new(kind, class.name(), state, e.message());
    for (k, v) in e.message_parameters() {
        out = out.with_parameter(k, v.clone());
    }
    out
}

fn sha256(sql: &str) -> String {
    Sha256::digest(sql.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn response(a: StatementCheckAnswer) -> CheckStatementResponse {
    CheckStatementResponse {
        complete: a.complete(),
        statement_sha256: a.sha256,
        context: Some(StatementContext {
            catalog: a.catalog,
            namespace: a.namespace,
            spark_profile: a.profile.line().to_owned(),
            settings: a.settings.into_iter().collect(),
        }),
        statement_class: a.class.to_owned(),
        objects: a.objects.into_iter().map(object).collect(),
        incomplete_reasons: a.incomplete.iter().map(|r| r.code().to_owned()).collect(),
        warnings: a.warnings.into_iter().map(str::to_owned).collect(),
    }
}

fn object(o: CheckedObject) -> StatementObject {
    StatementObject {
        kind: o.kind,
        name: o.name,
        privilege: o.privilege,
        access: if o.write { "write" } else { "read" }.to_owned(),
        via: o
            .via
            .into_iter()
            .map(|parts| ObjectName { parts })
            .collect(),
        definer: o.definer,
    }
}

/// The audit record of one call, written when it is dropped: a caller that goes away before the
/// answer is on record as well.
struct Record<'a> {
    call: &'a Call,
    sha256: String,
    class: &'static str,
    objects: usize,
    complete: bool,
    result: &'static str,
    error_class: String,
}

impl Drop for Record<'_> {
    fn drop(&mut self) {
        tracing::info!(
            target: "krishiv::audit",
            principal = %self.call.caller.principal,
            surface = "admin",
            request_id = %self.call.request_id,
            statement_sha256 = %self.sha256,
            statement_class = self.class,
            objects = self.objects,
            complete = self.complete,
            result = self.result,
            error_class = %self.error_class,
            "statement checked"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::mpsc::{Receiver, Sender, channel};

    use krishiv_common::error::KrishivError;
    use krishiv_plan::TableVersion;
    use krishiv_plan::analyzer::{BoxFuture, NameForm, TableIdent, TableMeta};
    use krishiv_session::auth::{AuthConfig, Method};
    use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
    use krishiv_session::catalog_registry::{
        CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup,
    };
    use krishiv_session::{EngineRuntime, PrincipalKind, Session};

    use super::*;

    fn checks(runtime: Arc<EngineRuntime>, timeout: Duration) -> StatementChecks {
        let auth = AuthConfig::from_settings([(
            "krishiv.auth.principals.c.privileges",
            "check-statement",
        )]);
        StatementChecks {
            base: Session::builder().runtime(runtime).build().unwrap(),
            auth: Arc::new(ServerAuth::new(&auth.unwrap()).unwrap()),
            places: Arc::new(Semaphore::new(MAX_AT_ONCE)),
            timeout,
        }
    }

    fn caller() -> Authenticated {
        let principal = krishiv_session::Principal::new("c", PrincipalKind::Service);
        Authenticated::new(principal, None, Method::Token)
    }

    fn request(sql: &str) -> CheckStatementRequest {
        CheckStatementRequest {
            sql: sql.to_owned(),
            catalog: "spark_catalog".to_owned(),
            namespace: "default".to_owned(),
            ..CheckStatementRequest::default()
        }
    }

    /// The ninth check at once is refused before its statement is read, and a finished one makes room.
    #[tokio::test]
    async fn the_check_over_the_limit_is_refused() {
        let checks = checks(EngineRuntime::builder().build().unwrap(), TIMEOUT);
        let caller = caller();
        let mut running: Vec<_> = (0..MAX_AT_ONCE)
            .map(|_| Arc::clone(&checks.places).try_acquire_owned().unwrap())
            .collect();
        let refused = checks.check(&caller, request("SELEC")).await.unwrap_err();
        assert_eq!(refused.error_class, "KRISHIV_STATEMENT_CHECK_LIMIT");
        running.pop();
        // The place is given back when a check ends, with an answer or with an error.
        for _ in 0..3 {
            let error = checks.check(&caller, request("SELEC")).await.unwrap_err();
            assert_eq!(error.error_class, "PARSE_SYNTAX_ERROR");
            assert!(
                checks
                    .check(&caller, request("SELECT 1"))
                    .await
                    .unwrap()
                    .complete()
            );
        }
    }

    /// A catalog that holds its thread until the test lets it go: work that dropping its future cannot end.
    #[derive(Debug)]
    struct Stuck(Mutex<Receiver<()>>);

    impl CallerCatalog for Stuck {
        fn load_table<'a>(
            &'a self,
            _: &'a CatalogCaller,
            _: &'a TableIdent,
            _: Option<TableVersion>,
            _: NameForm,
        ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
            Box::pin(async {
                // Ends with the test's sender too, so a failed assertion leaves no thread behind.
                let _ = self.0.lock().unwrap().recv();
                Ok(None)
            })
        }
    }

    #[derive(Debug)]
    struct StuckFactory(Mutex<Option<Receiver<()>>>);

    impl CatalogFactory for StuckFactory {
        fn kind(&self) -> CatalogType {
            CatalogType::Memory
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "a test double: a second build is a test bug"
        )]
        fn build(
            &self,
            _: &CatalogDecl,
            _: &CatalogDeps,
        ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
            let gate = self.0.lock().unwrap().take().unwrap();
            Ok(Arc::new(Stuck(Mutex::new(gate))))
        }
    }

    /// A check past its time is answered at once, and its place stays taken until its work has ended: callers
    /// that give up cannot start more than [`MAX_AT_ONCE`] analyses.
    #[tokio::test]
    async fn a_check_past_its_time_keeps_its_place_until_it_ends() {
        let (release, gate): (Sender<()>, _) = channel();
        let setup = CatalogSetup::new(DeclMode::Server)
            .factory(Arc::new(StuckFactory(Mutex::new(Some(gate)))))
            .setting("krishiv.catalog.slow.type", "memory");
        let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
        let checks = checks(runtime, Duration::from_millis(500));
        let error = checks
            .check(&caller(), request("SELECT * FROM slow.db.t"))
            .await
            .unwrap_err();
        assert_eq!(error.error_class, "KRISHIV_STATEMENT_CHECK_TIMEOUT");
        assert!(matches!(error.kind, ErrorKind::Unavailable));
        assert_eq!(checks.places.available_permits(), MAX_AT_ONCE - 1);
        drop(release);
        let all = checks
            .places
            .acquire_many(u32::try_from(MAX_AT_ONCE).unwrap());
        let all = tokio::time::timeout(Duration::from_secs(30), all).await;
        assert!(all.is_ok(), "the place is free once the work has ended");
    }
}
