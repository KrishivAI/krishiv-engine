// SPDX-License-Identifier: Apache-2.0
//! A delegated catalog behind Flight SQL (design P3-T067 §3.2, §3.3): every call asks it with the
//! user token of that same request, also when two tokens share one session.

use std::collections::BTreeSet;
use std::time::SystemTime;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::SecretString;
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{NameForm, TableColumn, TableIdent, TableKind, TableMeta};
use krishiv_session::auth::{
    AuthFailure, Authenticated, CredentialKind, Credentials, ExchangeClaims, InboundCredential,
    Role,
};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup,
};
use krishiv_session::{BoxFuture, EngineRuntime, Principal, PrincipalKind};

use super::*;

const FIRST: &str = "first-jwt";
const SECOND: &str = "second-jwt";

/// The user token of every catalog request, `None` for a request without one.
type Calls = Arc<Mutex<Vec<Option<String>>>>;

/// A catalog holding `db.t (x INT)` that records the token of each request.
#[derive(Debug)]
struct Recording(Calls);

impl Recording {
    fn record(&self, caller: &CatalogCaller) {
        let token = caller.credential.as_ref();
        self.0
            .lock()
            .unwrap()
            .push(token.map(|c| c.token().expose_secret().to_owned()));
    }
}

impl CallerCatalog for Recording {
    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        _read: TableRead,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        self.record(caller);
        Box::pin(async move {
            Ok(
                (id.namespace == ["db"] && id.name == "t").then(|| TableMeta {
                    ident: id.clone(),
                    columns: vec![TableColumn::new("x", DataType::Integer, true)],
                    pin: None,
                    canonical: Default::default(),
                    restriction: None,
                    kind: TableKind::Table,
                    file_metadata: Default::default(),
                    column_comments: Default::default(),
                }),
            )
        })
    }

    fn list_namespaces<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        self.record(caller);
        let top = parent.is_empty();
        Box::pin(async move {
            Ok(Some(if top {
                vec![vec!["db".to_owned()]]
            } else {
                vec![]
            }))
        })
    }

    fn list_tables<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        _namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        self.record(caller);
        Box::pin(async move { Ok(Some(vec!["t".to_owned()])) })
    }
}

#[derive(Debug)]
struct RecordingFactory(Calls);

impl CatalogFactory for RecordingFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Ok(Arc::new(Recording(Arc::clone(&self.0))))
    }
}

/// Every bearer token is an OIDC token of the user `uma`, kept as the request's credential.
struct OneUser;

impl Authenticator for OneUser {
    fn authenticate<'a>(
        &'a self,
        credentials: &'a Credentials<'a>,
    ) -> BoxFuture<'a, Result<Authenticated, AuthFailure>> {
        Box::pin(async move {
            let token = credentials.bearer.ok_or(AuthFailure::Missing)?;
            Ok(Authenticated::new(
                Principal::new("uma", PrincipalKind::User),
                Some(Role::Operator),
                Method::Oidc,
            )
            .with_credential(Some(InboundCredential::new(
                CredentialKind::Oidc,
                SecretString::new(token),
                ExchangeClaims::with_audiences(vec!["lake".to_owned()]),
                SystemTime::now() + Duration::from_secs(3600),
            ))))
        })
    }
}

/// A server whose catalog `lake` is delegated, and the tokens the catalog saw.
async fn delegated() -> (Harness, Calls) {
    let calls = Calls::default();
    let setup = [
        ("krishiv.catalog.lake.type", "memory"),
        ("krishiv.catalog.lake.auth", "delegated"),
        ("krishiv.catalog.lake.delegation", "forward"),
        ("krishiv.catalog.lake.audience", "lake"),
    ]
    .into_iter()
    .fold(
        CatalogSetup::new(DeclMode::Server).factory(Arc::new(RecordingFactory(Arc::clone(&calls)))),
        |s, (k, v)| s.setting(k, v),
    );
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let setup = Setup {
        base: Some(Session::builder().runtime(runtime).build().unwrap()),
        authenticator: Some(Arc::new(OneUser)),
        ..Setup::default()
    };
    (start_with(FlightSqlConfig::default(), setup).await, calls)
}

/// The catalog was asked since the last look, and only with `token`.
#[track_caller]
fn asked_only_with(calls: &Calls, token: &str, what: &str) {
    let seen: BTreeSet<_> = std::mem::take(&mut *calls.lock().unwrap())
        .into_iter()
        .collect();
    assert_eq!(seen, BTreeSet::from([Some(token.to_owned())]), "{what}");
}

#[tokio::test(flavor = "multi_thread")]
async fn each_call_asks_a_delegated_catalog_with_its_own_token() {
    let (mut h, calls) = delegated().await;
    let query = "SELECT * FROM lake.db.t";
    // One session, first opened with the first token; the calls after it alternate.
    let (_, cookie) = info(&mut h, FIRST, None, query).await.expect("info");
    let cookie = cookie.expect("a cookie");
    asked_only_with(&calls, FIRST, "the call that opens the session");

    for token in [SECOND, FIRST] {
        info(&mut h, token, Some(&cookie), query)
            .await
            .expect("info");
        asked_only_with(&calls, token, "GetFlightInfo of a query");

        info(&mut h, token, Some(&cookie), "SHOW TABLES IN lake.db")
            .await
            .expect("show tables");
        asked_only_with(&calls, token, "GetFlightInfo of a command");

        let view = "CREATE OR REPLACE TEMPORARY VIEW v AS SELECT * FROM lake.db.t";
        updates::update(&mut h, token, Some(&cookie), view)
            .await
            .expect("update");
        asked_only_with(&calls, token, "an update");

        prepared::create(&mut h, token, Some(&cookie), query)
            .await
            .expect("prepare");
        asked_only_with(&calls, token, "CreatePreparedStatement");
    }
}

/// A statement planned under one token and fetched, or a handle prepared under one token and run,
/// with another: the later call asks with its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_call_does_not_reuse_the_token_that_planned_the_statement() {
    let (mut h, calls) = delegated().await;
    let query = "SELECT * FROM lake.db.t";
    let (planned, cookie) = info(&mut h, FIRST, None, query).await.expect("info");
    let cookie = cookie.expect("a cookie");
    let (handle, _) = prepared::create(&mut h, FIRST, Some(&cookie), query)
        .await
        .expect("prepare");
    asked_only_with(&calls, FIRST, "planning");

    let fetched = fetch(&mut h, SECOND, Some(&cookie), ticket(&planned)).await;
    asked_only_with(&calls, SECOND, "DoGet");
    // The recording catalog has no data to read, so the fetch ends after the catalog's answer.
    let refused = fetched.expect_err("no data");
    assert!(
        refused
            .message()
            .contains("reading the tables of the declared catalog `lake`"),
        "{refused:?}"
    );

    prepared::prepared_info(&mut h, SECOND, &handle.prepared_statement_handle)
        .await
        .expect("prepared info");
    asked_only_with(&calls, SECOND, "GetFlightInfo of a prepared statement");
}
