// SPDX-License-Identifier: Apache-2.0
//! View writes of declared `iceberg-rest` and `sql` catalogs through `CallerViewCatalog` (P4 ice-views): create, replace,
//! properties and rename, with conflicts, lost answers and refused locations.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::IcebergViewMetadata;
use krishiv_connectors_iceberg::testing::LocalIo;
use krishiv_plan::analyzer::{StoredView, ViewDraft, ViewText};
use krishiv_session::catalog_registry::{
    CallerViewCatalog, CatalogCaller, ScanInputs, ScopedStores,
};
use serde_json::{Value, json};

use super::tests::{FORM, ident, path};
use super::view_tests::{document, rest, runtime};
use crate::iceberg_rest::test_server::{Reply, Server, serve};

/// What a session reads and writes with, over `io`.
pub(super) fn inputs(io: &LocalIo) -> ScanInputs {
    let config = Arc::new(Config::new());
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    ScanInputs::new(io.io(), io.paths(), config, 1, stores)
}

fn class(e: &KrishivError) -> &'static str {
    e.error_class().name()
}

/// A draft over the golden view's columns with the text `sql`.
fn draft(sql: &str) -> ViewDraft {
    let stored = IcebergViewMetadata::from_json(document("create_columns_comment_properties"))
        .unwrap()
        .stored_view(ident(&["db"], "v"))
        .unwrap();
    let text = ViewText {
        sql: sql.into(),
        dialect: "spark".into(),
    };
    let mut draft = ViewDraft::new(stored.columns, text);
    draft.default_namespace = vec!["db".into()];
    draft.properties = map(&[("k", "v")]);
    draft
}

fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

async fn load(views: &dyn CallerViewCatalog, name: &str, io: &LocalIo) -> Option<StoredView> {
    let who = CatalogCaller::server("lake");
    let id = ident(&["db"], name);
    views
        .load_view(&who, &id, FORM, Some(inputs(io)))
        .await
        .unwrap()
}

fn sql_of(view: &StoredView) -> String {
    view.text().unwrap().sql.clone()
}

/// What happens to one write request of the REST server.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// Applied and answered.
    None,
    /// 409, not applied.
    Conflict,
    /// 503, not applied.
    LostBefore,
    /// 503, applied.
    LostAfter,
}

/// The views of the REST server's one namespace, `db`.
#[derive(Default)]
struct Lake {
    views: BTreeMap<String, Value>,
    faults: VecDeque<Fault>,
}

type Shared = Arc<Mutex<Lake>>;

fn refused(status: u16, kind: &str) -> Reply {
    let body = json!({"error": {"message": "no", "type": kind, "code": status}});
    Reply::Json(status, body.to_string())
}

fn loaded(view: &Value) -> Reply {
    let body = json!({"metadata-location": "s3://bucket/wh/v/metadata/v1.json", "metadata": view});
    Reply::Json(200, body.to_string())
}

impl Lake {
    fn answer(&mut self, method: &str, path: &str, body: &str) -> Reply {
        if path == "/v1/config" {
            return Reply::Json(
                200,
                r#"{"defaults": {}, "overrides": {}, "endpoints": [
                    "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
                    "POST /v1/{prefix}/namespaces/{namespace}/views",
                    "POST /v1/{prefix}/namespaces/{namespace}/views/{view}",
                    "POST /v1/{prefix}/views/rename"]}"#
                    .into(),
            );
        }
        let view = path.strip_prefix("/v1/namespaces/db/views/");
        if method == "GET" {
            return match view.and_then(|v| self.views.get(v)) {
                Some(found) => loaded(found),
                None => refused(404, "NoSuchViewException"),
            };
        }
        let fault = self.faults.pop_front().unwrap_or(Fault::None);
        match fault {
            Fault::Conflict => return refused(409, "CommitFailedException"),
            Fault::LostBefore => return refused(503, "ServiceUnavailableException"),
            Fault::None | Fault::LostAfter => {}
        }
        let body: Value = serde_json::from_str(body).unwrap();
        let reply = match view {
            Some(name) => self.commit(name, &body),
            None if path == "/v1/views/rename" => self.rename(&body),
            None if path == "/v1/namespaces/db/views" => self.create(&body),
            None => refused(404, "NoSuchNamespaceException"),
        };
        if fault == Fault::LostAfter {
            return refused(503, "ServiceUnavailableException");
        }
        reply
    }

    fn create(&mut self, body: &Value) -> Reply {
        let name = body["name"].as_str().unwrap();
        if self.views.contains_key(name) {
            return refused(409, "AlreadyExistsException");
        }
        let version = &body["view-version"];
        let default = json!(format!("s3://bucket/wh/{name}"));
        let view = json!({
            "view-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "format-version": 1,
            "location": body.get("location").unwrap_or(&default),
            "properties": body["properties"],
            "schemas": [body["schema"]],
            "current-version-id": version["version-id"],
            "versions": [version],
            "version-log": [{
                "timestamp-ms": version["timestamp-ms"],
                "version-id": version["version-id"],
            }],
        });
        let reply = loaded(&view);
        self.views.insert(name.to_owned(), view);
        reply
    }

    fn commit(&mut self, name: &str, body: &Value) -> Reply {
        let Some(view) = self.views.get_mut(name) else {
            return refused(404, "NoSuchViewException");
        };
        assert_eq!(
            body["requirements"],
            json!([{"type": "assert-view-uuid", "uuid": view["view-uuid"]}])
        );
        for update in body["updates"].as_array().unwrap() {
            apply(view, update);
        }
        loaded(view)
    }

    fn rename(&mut self, body: &Value) -> Reply {
        let (from, to) = (&body["source"], &body["destination"]);
        let (from_name, to_name) = (from["name"].as_str().unwrap(), to["name"].as_str().unwrap());
        if !self.views.contains_key(from_name) {
            return refused(404, "NoSuchViewException");
        }
        if to["namespace"] != json!(["db"]) {
            return refused(404, "NoSuchNamespaceException");
        }
        if self.views.contains_key(to_name) {
            return refused(409, "AlreadyExistsException");
        }
        let view = self.views.remove(from_name).unwrap();
        self.views.insert(to_name.to_owned(), view);
        Reply::Json(204, String::new())
    }
}

/// Applies one `ViewUpdate` as a REST server does; `-1` names what the same commit added last.
fn apply(view: &mut Value, update: &Value) {
    match update["action"].as_str().unwrap() {
        "set-properties" => {
            let properties = view["properties"].as_object_mut().unwrap();
            properties.extend(update["updates"].as_object().unwrap().clone());
        }
        "remove-properties" => {
            for key in update["removals"].as_array().unwrap() {
                let properties = view["properties"].as_object_mut().unwrap();
                properties.remove(key.as_str().unwrap());
            }
        }
        "set-location" => view["location"] = update["location"].clone(),
        "add-schema" => {
            let schemas = view["schemas"].as_array_mut().unwrap();
            schemas.push(update["schema"].clone());
        }
        "add-view-version" => {
            let mut version = update["view-version"].clone();
            if version["schema-id"] == json!(-1) {
                let last = view["schemas"].as_array().unwrap().last().unwrap();
                version["schema-id"] = last["schema-id"].clone();
            }
            view["versions"].as_array_mut().unwrap().push(version);
        }
        "set-current-view-version" => {
            let versions = view["versions"].as_array().unwrap();
            let wanted = &update["view-version-id"];
            let version = versions
                .iter()
                .rev()
                .find(|v| *wanted == json!(-1) || v["version-id"] == *wanted)
                .unwrap()
                .clone();
            view["current-version-id"] = version["version-id"].clone();
            view["version-log"].as_array_mut().unwrap().push(json!({
                "timestamp-ms": version["timestamp-ms"],
                "version-id": version["version-id"],
            }));
        }
        other => panic!("unexpected update {other}"),
    }
}

fn lake() -> (Shared, Server) {
    let lake = Shared::default();
    let state = Arc::clone(&lake);
    let server = serve(move |r| {
        let mut lake = state.lock().unwrap();
        lake.answer(r.method.as_str(), path(r), r.body.as_ref())
    });
    (lake, server)
}

fn versions(lake: &Shared, name: &str) -> usize {
    let lake = lake.lock().unwrap();
    lake.views[name]["versions"].as_array().unwrap().len()
}

fn fail_next(lake: &Shared, faults: &[Fault]) {
    lake.lock().unwrap().faults = faults.iter().copied().collect();
}

#[test]
fn a_rest_catalog_creates_replaces_alters_and_renames_views() {
    let (lake, server) = lake();
    let dir = tempfile::tempdir().unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let catalog = rest(&server);
    let views = catalog.as_view_catalog().unwrap();
    let who = CatalogCaller::server("lake");
    runtime().block_on(async {
        let (v, w) = (ident(&["db"], "v"), ident(&["db"], "w"));
        let epoch = catalog.epoch();
        let one = draft("SELECT 1");
        views
            .create_view(&who, &v, &one, Some(inputs(&io)))
            .await
            .unwrap();
        assert!(catalog.epoch() > epoch);
        let made = load(views, "v", &io).await.unwrap();
        assert_eq!(sql_of(&made), "SELECT 1");
        assert_eq!(made.properties.get("k").map(String::as_str), Some("v"));

        let again = views.create_view(&who, &v, &one, Some(inputs(&io))).await;
        assert_eq!(class(&again.unwrap_err()), "VIEW_ALREADY_EXISTS");

        views
            .replace_view(&who, &v, &draft("SELECT 2"), Some(inputs(&io)))
            .await
            .unwrap();
        assert_eq!(sql_of(&load(views, "v", &io).await.unwrap()), "SELECT 2");
        assert_eq!(versions(&lake, "v"), 2);

        let set = map(&[("p", "q")]);
        let unset = ["k".to_owned()];
        let altered = views.alter_view_properties(&who, &v, &set, &unset, Some(inputs(&io)));
        assert!(altered.await.unwrap());
        let now = load(views, "v", &io).await.unwrap();
        assert_eq!(now.properties.get("p").map(String::as_str), Some("q"));
        assert_eq!(now.properties.get("k"), None);

        // Replacing a view that is not there creates it.
        views
            .replace_view(&who, &w, &one, Some(inputs(&io)))
            .await
            .unwrap();
        let taken = views.rename_view(&who, &v, &w).await.unwrap_err();
        assert_eq!(class(&taken), "VIEW_ALREADY_EXISTS");
        let x = ident(&["db"], "x");
        assert!(views.rename_view(&who, &v, &x).await.unwrap());
        assert!(load(views, "v", &io).await.is_none());
        assert_eq!(sql_of(&load(views, "x", &io).await.unwrap()), "SELECT 2");

        // A view that is not there.
        assert!(!views.rename_view(&who, &v, &w).await.unwrap());
        let altered = views.alter_view_properties(&who, &v, &set, &[], Some(inputs(&io)));
        assert!(!altered.await.unwrap());
    });
}

#[test]
fn a_rest_catalog_without_the_namespace_says_so() {
    let (_lake, server) = lake();
    let dir = tempfile::tempdir().unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let catalog = rest(&server);
    let views = catalog.as_view_catalog().unwrap();
    let who = CatalogCaller::server("lake");
    runtime().block_on(async {
        let (v, away) = (ident(&["db"], "v"), ident(&["nope"], "v"));
        let one = draft("SELECT 1");
        let e = views
            .create_view(&who, &away, &one, Some(inputs(&io)))
            .await;
        assert_eq!(class(&e.unwrap_err()), "SCHEMA_NOT_FOUND");
        let e = views
            .replace_view(&who, &away, &one, Some(inputs(&io)))
            .await;
        assert_eq!(class(&e.unwrap_err()), "SCHEMA_NOT_FOUND");
        views
            .create_view(&who, &v, &one, Some(inputs(&io)))
            .await
            .unwrap();
        let e = views.rename_view(&who, &v, &away).await.unwrap_err();
        assert_eq!(class(&e), "SCHEMA_NOT_FOUND");
        assert!(load(views, "v", &io).await.is_some());

        // Without the session's settings there is no clock and no policy to write with.
        let e = views.create_view(&who, &v, &one, None).await.unwrap_err();
        assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE");
    });
}

#[test]
fn a_rest_write_whose_answer_is_lost_lands_once() {
    let (lake, server) = lake();
    let dir = tempfile::tempdir().unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let catalog = rest(&server);
    let views = catalog.as_view_catalog().unwrap();
    let who = CatalogCaller::server("lake");
    runtime().block_on(async {
        for fault in [Fault::LostBefore, Fault::LostAfter] {
            let v = ident(&["db"], "v");
            lake.lock().unwrap().views.clear();
            fail_next(&lake, &[fault]);
            views
                .create_view(&who, &v, &draft("SELECT 1"), Some(inputs(&io)))
                .await
                .unwrap();
            assert_eq!(versions(&lake, "v"), 1, "{fault:?}");

            fail_next(&lake, &[fault]);
            views
                .replace_view(&who, &v, &draft("SELECT 2"), Some(inputs(&io)))
                .await
                .unwrap();
            assert_eq!(versions(&lake, "v"), 2, "{fault:?}");
            assert_eq!(sql_of(&load(views, "v", &io).await.unwrap()), "SELECT 2");

            fail_next(&lake, &[fault]);
            let w = ident(&["db"], "w");
            assert!(views.rename_view(&who, &v, &w).await.unwrap(), "{fault:?}");
            assert!(load(views, "w", &io).await.is_some(), "{fault:?}");
        }
    });
}

#[test]
fn a_rest_replace_is_applied_again_after_a_conflict_and_gives_up_in_the_end() {
    let (lake, server) = lake();
    let dir = tempfile::tempdir().unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let catalog = rest(&server);
    let views = catalog.as_view_catalog().unwrap();
    let who = CatalogCaller::server("lake");
    runtime().block_on(async {
        let v = ident(&["db"], "v");
        views
            .create_view(&who, &v, &draft("SELECT 1"), Some(inputs(&io)))
            .await
            .unwrap();
        fail_next(&lake, &[Fault::Conflict, Fault::Conflict]);
        views
            .replace_view(&who, &v, &draft("SELECT 2"), Some(inputs(&io)))
            .await
            .unwrap();
        assert_eq!(versions(&lake, "v"), 2);

        fail_next(&lake, &[Fault::Conflict; 20]);
        let third = draft("SELECT 3");
        let e = views.replace_view(&who, &v, &third, Some(inputs(&io)));
        let e = e.await.unwrap_err();
        assert_eq!(class(&e), "KRISHIV_ICEBERG_VIEW_COMMIT_FAILED");
        fail_next(&lake, &[]);
        assert_eq!(sql_of(&load(views, "v", &io).await.unwrap()), "SELECT 2");
    });
}

#[test]
fn a_rest_write_that_fails_after_a_lost_answer_says_the_outcome_is_unknown() {
    let (lake, server) = lake();
    let dir = tempfile::tempdir().unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let catalog = rest(&server);
    let views = catalog.as_view_catalog().unwrap();
    let who = CatalogCaller::server("lake");
    runtime().block_on(async {
        let v = ident(&["db"], "v");
        views
            .create_view(&who, &v, &draft("SELECT 1"), Some(inputs(&io)))
            .await
            .unwrap();
        let mut faults = vec![Fault::LostBefore];
        faults.extend([Fault::Conflict; 20]);
        fail_next(&lake, &faults);
        let second = draft("SELECT 2");
        let e = views.replace_view(&who, &v, &second, Some(inputs(&io)));
        let e = e.await.unwrap_err();
        assert_eq!(class(&e), "KRISHIV_ICEBERG_VIEW_COMMIT_STATE_UNKNOWN");
        assert!(e.to_string().contains("; then: "), "{e}");
    });
}

#[cfg(feature = "sqlite")]
mod sql {
    use super::super::sql_tests::{build, catalog_file, embedded, uri};
    use super::super::tests::deps;
    use krishiv_session::catalog_decl::DeclMode;
    use krishiv_session::catalog_registry::CallerCatalog;
    use krishiv_store::egress::PrivateAddresses;

    fn confined(dir: &std::path::Path) -> std::sync::Arc<dyn CallerCatalog> {
        let u = uri(dir);
        let deps = deps(DeclMode::Server, PrivateAddresses::Allow)
            .with_local_roots(vec![dir.to_path_buf()]);
        let decl = [
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
        ];
        build(&decl, DeclMode::Server, &deps).unwrap()
    }
    use super::*;

    /// A catalog file with the table `db.t`, in the layout that knows views.
    fn catalog_in(dir: &std::path::Path) {
        catalog_file(dir, "file:///nowhere/t.metadata.json");
        rusqlite::Connection::open(dir.join("catalog.db"))
            .unwrap()
            .execute_batch("ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5)")
            .unwrap();
    }

    /// The metadata files below `folder`, none when it does not exist.
    fn files(folder: &std::path::Path) -> usize {
        std::fs::read_dir(folder.join("metadata")).map_or(0, Iterator::count)
    }

    #[test]
    fn a_sql_catalog_creates_replaces_alters_and_renames_views() {
        let dir = tempfile::tempdir().unwrap();
        catalog_in(dir.path());
        let io = LocalIo::new(dir.path()).unwrap();
        let catalog = embedded(dir.path());
        let views = catalog.as_view_catalog().unwrap();
        let who = CatalogCaller::server("lake");
        let folder = dir.path().join("v");
        io.handle().block_on(async {
            let (v, w) = (ident(&["db"], "v"), ident(&["db"], "w"));
            let mut one = draft("SELECT 1");
            one.location = Some(format!("file://{}", folder.display()));
            let epoch = catalog.epoch();
            views
                .create_view(&who, &v, &one, Some(inputs(&io)))
                .await
                .unwrap();
            assert!(catalog.epoch() > epoch);
            assert_eq!(files(&folder), 1);
            assert_eq!(sql_of(&load(views, "v", &io).await.unwrap()), "SELECT 1");

            // A name that is taken, by a view or by a table, writes nothing.
            for id in [&v, &ident(&["db"], "t")] {
                let e = views.create_view(&who, id, &one, Some(inputs(&io))).await;
                assert_eq!(class(&e.unwrap_err()), "VIEW_ALREADY_EXISTS", "{id:?}");
            }
            assert_eq!(files(&folder), 1);

            views
                .replace_view(&who, &v, &draft("SELECT 2"), Some(inputs(&io)))
                .await
                .unwrap();
            assert_eq!(files(&folder), 2);
            let set = map(&[("p", "q")]);
            let unset = ["k".to_owned()];
            let altered = views.alter_view_properties(&who, &v, &set, &unset, Some(inputs(&io)));
            assert!(altered.await.unwrap());
            let now = load(views, "v", &io).await.unwrap();
            assert_eq!(sql_of(&now), "SELECT 2");
            assert_eq!(now.properties.get("p").map(String::as_str), Some("q"));
            assert_eq!(now.properties.get("k"), None);

            let taken = views.rename_view(&who, &v, &ident(&["db"], "t")).await;
            assert_eq!(class(&taken.unwrap_err()), "VIEW_ALREADY_EXISTS");
            assert!(views.rename_view(&who, &v, &w).await.unwrap());
            assert!(load(views, "v", &io).await.is_none());
            assert_eq!(sql_of(&load(views, "w", &io).await.unwrap()), "SELECT 2");

            assert!(!views.rename_view(&who, &v, &w).await.unwrap());
            let altered = views.alter_view_properties(&who, &v, &set, &[], Some(inputs(&io)));
            assert!(!altered.await.unwrap());
        });
    }

    #[test]
    fn a_sql_view_needs_a_place_the_session_may_write() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        catalog_in(dir.path());
        let io = LocalIo::new(dir.path()).unwrap();
        // A server confines what it writes to its allowed folders; embedded use is not confined.
        let catalog = confined(dir.path());
        let views = catalog.as_view_catalog().unwrap();
        let who = CatalogCaller::server("lake");
        let away = format!("file://{}/v", outside.path().display());
        io.handle().block_on(async {
            // No warehouse, no namespace location, no LOCATION; and a name that is no folder.
            for name in ["v", ".."] {
                let id = ident(&["db"], name);
                let e = views
                    .create_view(&who, &id, &draft("SELECT 1"), Some(inputs(&io)))
                    .await
                    .unwrap_err();
                assert_eq!(class(&e), "KRISHIV_ICEBERG_VIEW_UNSUPPORTED", "{name}");
            }

            // Neither the location nor `write.metadata.path` leads out of the folders the session may write.
            let v = ident(&["db"], "v");
            let mut by_location = draft("SELECT 1");
            by_location.location = Some(away.clone());
            let mut by_property = draft("SELECT 1");
            by_property.location = Some(format!("file://{}/v", dir.path().display()));
            by_property
                .properties
                .insert("write.metadata.path".into(), away.clone());
            for draft in [by_location, by_property] {
                let made = views.create_view(&who, &v, &draft, Some(inputs(&io))).await;
                assert!(made.is_err(), "{:?}", draft.location);
                assert!(load(views, "v", &io).await.is_none());
            }
            assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
        });
    }
}
