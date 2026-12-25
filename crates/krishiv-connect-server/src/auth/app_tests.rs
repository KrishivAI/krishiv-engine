// SPDX-License-Identifier: Apache-2.0
//! The two lists of what an app session is refused, and their use on a session.
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::command::CommandType;
use krishiv_connect::proto::v4_3::ml_command::Command as MlCommandType;
use krishiv_session::auth::Method;
use krishiv_session::{AllowAll, Session};

use super::{
    Authenticated, CatalogCall, CommandCheck, allows_catalog_call, ensure_kept,
    refused_catalog_call, refused_command,
};

const MODE: &str = "KRISHIV_SESSION_MODE_NOT_ALLOWED";

fn command(c: CommandType) -> pb::Command {
    pb::Command {
        command_type: Some(c),
    }
}

fn extension(name: &str) -> CommandType {
    CommandType::Extension(Box::new(prost_types::Any {
        type_url: format!("type.googleapis.com/krishiv.v1.{name}"),
        value: Vec::new(),
    }))
}

fn view(is_global: bool) -> CommandType {
    CommandType::CreateDataframeView(Box::new(pb::CreateDataFrameViewCommand {
        is_global,
        ..Default::default()
    }))
}

fn checkpoint(local: bool) -> CommandType {
    CommandType::CheckpointCommand(Box::new(pb::CheckpointCommand {
        local,
        ..Default::default()
    }))
}

fn merge(with_schema_evolution: bool) -> CommandType {
    CommandType::MergeIntoTableCommand(Box::new(pb::MergeIntoTableCommand {
        with_schema_evolution,
        ..Default::default()
    }))
}

fn ml(command: Option<MlCommandType>) -> CommandType {
    CommandType::MlCommand(Box::new(pb::MlCommand { command }))
}

/// A session of an administrator, and one of an app acting for the same person.
fn person_and_app() -> (Session, Session) {
    let base = Session::new().expect("session");
    let ana = Principal::new("ana", PrincipalKind::User);
    let person = base.new_session_as(ana.clone(), Arc::new(AllowAll));
    let app = base.new_session_as(ana.with_acting_app("app:sales"), Arc::new(AllowAll));
    (person, app)
}

#[test]
fn commands_an_app_is_refused() {
    let (person, app) = person_and_app();
    for c in [
        view(true),
        checkpoint(false),
        merge(true),
        extension("PersistPythonFunction"),
        extension("Echo"),
        ml(None),
        ml(Some(MlCommandType::GetCacheInfo(Default::default()))),
        CommandType::PipelineCommand(Box::default()),
        CommandType::ExecuteExternalCommand(Box::default()),
        CommandType::CreateResourceProfileCommand(Box::default()),
        CommandType::StreamingQueryCommand(Box::default()),
    ] {
        let c = command(c);
        let e = block_on(CommandCheck::of(&c).enforce(&app)).expect_err("refused");
        assert_eq!(e.error_class().name(), MODE, "{c:?}: {e}");
        // The person's own session is asked its class only.
        if let Err(e) = block_on(CommandCheck::of(&c).enforce(&person)) {
            assert_ne!(e.error_class().name(), MODE, "{c:?}: {e}");
        }
    }
}

#[test]
fn commands_an_app_may_send() {
    let (_, app) = person_and_app();
    for c in [
        CommandType::SqlCommand(Box::default()),
        CommandType::WriteOperation(Box::default()),
        CommandType::WriteOperationV2(Box::default()),
        merge(false),
        view(false),
        checkpoint(true),
        CommandType::RegisterFunction(Box::default()),
        CommandType::RegisterTableFunction(Box::default()),
        CommandType::RegisterDataSource(Box::default()),
        CommandType::GetResourcesCommand(Box::default()),
        CommandType::RemoveCachedRemoteRelationCommand(Box::default()),
        ml(Some(MlCommandType::CleanCache(Default::default()))),
    ] {
        let c = command(c);
        assert_eq!(refused_command(&c), None, "{c:?}");
        block_on(CommandCheck::of(&c).enforce(&app)).unwrap_or_else(|e| panic!("{c:?}: {e}"));
    }
    assert_eq!(refused_command(&pb::Command::default()), None);
}

#[test]
fn catalog_calls_an_app_is_refused() {
    let (person, app) = person_and_app();
    let t = || "t".to_owned();
    for call in [
        CatalogCall::DropTable {
            table: t(),
            if_exists: true,
            purge: false,
        },
        CatalogCall::DropView {
            view: t(),
            if_exists: true,
        },
        CatalogCall::DropGlobalTempView(t()),
        CatalogCall::CreateDatabase {
            db: t(),
            if_not_exists: true,
            properties: std::collections::BTreeMap::new(),
        },
        CatalogCall::DropDatabase {
            db: t(),
            if_exists: true,
            cascade: false,
        },
        CatalogCall::RecoverPartitions(t()),
        CatalogCall::TruncateTable(t()),
        CatalogCall::AnalyzeTable {
            table: t(),
            no_scan: true,
        },
        CatalogCall::ClearCache,
        CatalogCall::RefreshTable(t()),
        CatalogCall::RefreshByPath(t()),
    ] {
        let e = allows_catalog_call(&call, &app).expect_err("refused");
        assert_eq!(e.error_class().name(), MODE, "{call:?}: {e}");
        allows_catalog_call(&call, &person).unwrap_or_else(|e| panic!("{call:?}: {e}"));
    }
}

#[test]
fn catalog_calls_an_app_may_make() {
    let t = || "t".to_owned();
    for call in [
        CatalogCall::CurrentDatabase,
        CatalogCall::SetCurrentDatabase(t()),
        CatalogCall::ListTables(None, None),
        CatalogCall::GetTable {
            db: None,
            table: t(),
        },
        CatalogCall::DropTempView(t()),
        CatalogCall::CacheTable {
            table: t(),
            level: None,
        },
        CatalogCall::UncacheTable(t()),
        CatalogCall::IsCached(t()),
    ] {
        assert_eq!(refused_catalog_call(&call), None, "{call:?}");
    }
}

#[test]
fn a_factory_that_drops_the_app_opens_no_session() {
    let ana = Principal::new("ana", PrincipalKind::User);
    let caller = |p: Principal| Authenticated::new(p, None, Method::Oidc);
    let base = Session::new().expect("session");
    let app = caller(ana.clone().with_acting_app("app:sales"));
    let e = ensure_kept(&app, &base).expect_err("dropped");
    assert_eq!(e.error_class().name(), MODE);
    let kept = base.new_session_as(app.principal.clone(), Arc::new(AllowAll));
    ensure_kept(&app, &kept).expect("kept");
    ensure_kept(&caller(ana), &base).expect("a person's");
}
