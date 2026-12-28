// SPDX-License-Identifier: Apache-2.0
//! `DROP TABLE` and the cascade of `DROP SCHEMA` against a fake Unity Catalog that holds tables, renames them and can
//! be changed between two calls: what is deleted, what gets its name back, and what the error says.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use krishiv_common::error::ErrorClass;

use super::{RestCaller, UcWriteError, UnityCatalog, UnityClient, UnityConfig};
use crate::http_test_server::{Reply, Seen, Server, serve};
use crate::location::RemoteLocationPolicy;

const API: &str = "/api/2.1/unity-catalog";
const RENAME: &str = "POST /v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/rename";
const PRIVATE: &str = "__krishiv_drop_";

/// What the fake server holds and how it misbehaves.
#[derive(Default)]
struct Uc {
    /// Name to (id, type).
    tables: BTreeMap<String, (String, String)>,
    /// Its Delta API lists no rename route.
    no_route: bool,
    /// Put in the table's place just before the first rename: someone dropped and recreated it.
    replaced_by: Option<(String, String)>,
    /// Created under the old name just after the first rename.
    retaken: bool,
    /// The first rename is applied, then answered with a 500.
    rename_answer_lost: bool,
    /// The first rename is answered with a 500 and applied only after the next one: a slow server.
    rename_applied_late: bool,
    late: Option<(String, String)>,
    /// The first rename is refused with a 403.
    rename_refused: bool,
    /// Its table entries have no `table_id`.
    no_id: bool,
    /// A delete is refused with a 403.
    delete_refused: bool,
    /// A delete is applied, then answered with a 500.
    delete_answer_lost: bool,
    /// Loading a private name fails with a 500.
    private_load_fails: bool,
    renames: usize,
}

fn table_json(name: &str, id: &str, kind: &str) -> String {
    format!(
        r#"{{"name":"{name}","catalog_name":"unity","schema_name":"db","table_id":"{id}","table_type":"{kind}",
        "data_source_format":"DELTA","storage_location":"s3://b/{name}","columns":[]}}"#
    )
}

fn delta_error(status: u16, kind: &str) -> Reply {
    Reply::Json(
        status,
        format!(r#"{{"error":{{"message":"secret detail","type":"{kind}","code":{status}}}}}"#),
    )
}

fn uc_error(status: u16, code: &str) -> Reply {
    Reply::Json(
        status,
        format!(r#"{{"error_code":"{code}","message":"secret detail"}}"#),
    )
}

impl Uc {
    fn with(names: &[&str]) -> Self {
        let tables = names
            .iter()
            .map(|n| ((*n).to_owned(), (format!("id-{n}"), "EXTERNAL".to_owned())))
            .collect();
        Self {
            tables,
            ..Self::default()
        }
    }

    fn answer(&mut self, seen: &Seen) -> Reply {
        let path = seen.target.split('?').next().unwrap_or("");
        let path = path.strip_prefix(API).unwrap_or(path);
        match (seen.method.as_str(), path) {
            ("GET", "/delta/v1/config") if self.no_route => uc_error(404, "NOT_FOUND"),
            ("GET", "/delta/v1/config") => Reply::Json(
                200,
                format!(r#"{{"endpoints":["{RENAME}"],"protocol-version":"1.0"}}"#),
            ),
            ("GET", "/tables") => {
                let all: Vec<String> = self
                    .tables
                    .iter()
                    .map(|(n, (id, kind))| table_json(n, id, kind))
                    .collect();
                Reply::Json(200, format!(r#"{{"tables":[{}]}}"#, all.join(",")))
            }
            ("DELETE", "/schemas/unity.db") => Reply::Json(200, String::new()),
            ("POST", _) => self.rename(path, &seen.body),
            (method, _) => {
                let name = path.strip_prefix("/tables/unity.db.").unwrap_or("");
                if method == "GET" {
                    self.load(name)
                } else {
                    self.delete(name)
                }
            }
        }
    }

    fn load(&self, name: &str) -> Reply {
        if self.private_load_fails && name.starts_with(PRIVATE) {
            return uc_error(500, "INTERNAL");
        }
        match self.tables.get(name) {
            Some((_, kind)) if self.no_id => Reply::Json(
                200,
                table_json(name, "", kind).replace(r#""table_id":"","#, ""),
            ),
            Some((id, kind)) => Reply::Json(200, table_json(name, id, kind)),
            None => uc_error(404, "TABLE_NOT_FOUND"),
        }
    }

    fn delete(&mut self, name: &str) -> Reply {
        if self.delete_refused {
            return uc_error(403, "PERMISSION_DENIED");
        }
        let gone = self.tables.remove(name).is_some();
        if self.delete_answer_lost {
            return uc_error(500, "INTERNAL");
        }
        if gone {
            Reply::Json(200, String::new())
        } else {
            uc_error(404, "TABLE_NOT_FOUND")
        }
    }

    fn rename(&mut self, path: &str, body: &str) -> Reply {
        let from = path
            .strip_prefix("/delta/v1/catalogs/unity/schemas/db/tables/")
            .and_then(|p| p.strip_suffix("/rename"))
            .unwrap_or("")
            .to_owned();
        let body: serde_json::Value = serde_json::from_str(body).unwrap();
        let to = body["new-name"].as_str().unwrap().to_owned();
        self.renames += 1;
        let first = self.renames == 1;
        if first && let Some(new) = self.replaced_by.take() {
            self.tables.insert(from.clone(), new);
        }
        if first && self.rename_refused {
            return delta_error(403, "PermissionDeniedException");
        }
        if first && self.rename_applied_late {
            self.late = Some((from, to));
            return delta_error(500, "InternalServerErrorException");
        }
        if !self.tables.contains_key(&from) {
            if let Some((from, to)) = self.late.take() {
                let entry = self.tables.remove(&from).unwrap();
                self.tables.insert(to, entry);
            }
            return delta_error(404, "NoSuchTableException");
        }
        if self.tables.contains_key(&to) {
            return delta_error(409, "AlreadyExistsException");
        }
        let entry = self.tables.remove(&from).unwrap();
        self.tables.insert(to, entry);
        if first && self.retaken {
            let new = ("id-new".to_owned(), "MANAGED".to_owned());
            self.tables.insert(from, new);
        }
        if first && self.rename_answer_lost {
            return delta_error(500, "InternalServerErrorException");
        }
        Reply::Json(204, String::new())
    }
}

fn start(uc: Uc) -> (Server, Arc<Mutex<Uc>>, UnityCatalog) {
    let state = Arc::new(Mutex::new(uc));
    let shared = Arc::clone(&state);
    let server = serve(move |seen: &Seen| shared.lock().unwrap().answer(seen));
    let mut config = UnityConfig::new(&server.base, "unity").unwrap();
    config.allow_http = true;
    let policy = Arc::new(RemoteLocationPolicy::default());
    let catalog = UnityCatalog::new("uc", config, policy).unwrap();
    (server, state, catalog)
}

fn drop_t(catalog: &UnityCatalog) -> Result<bool, krishiv_common::error::KrishivError> {
    catalog.drop_table_as(&RestCaller::server(), &["db".to_owned()], "t")
}

/// The tables left, as `name=id`.
fn left(state: &Mutex<Uc>) -> Vec<String> {
    let state = state.lock().unwrap();
    let tables = state.tables.iter();
    tables.map(|(n, (id, _))| format!("{n}={id}")).collect()
}

fn calls(server: &Server, method: &str) -> Vec<String> {
    let seen = server.seen();
    let of_method = seen.iter().filter(|s| s.method == method);
    of_method
        .map(|s| s.target.strip_prefix(API).unwrap_or(&s.target).to_owned())
        .collect()
}

#[test]
fn a_drop_deletes_the_private_name_never_the_tables_own() {
    let (server, state, catalog) = start(Uc::with(&["t", "u"]));
    assert!(drop_t(&catalog).unwrap());
    assert_eq!(left(&state), ["u=id-u"]);
    assert_eq!(
        calls(&server, "POST"),
        ["/delta/v1/catalogs/unity/schemas/db/tables/t/rename"]
    );
    let deletes = calls(&server, "DELETE");
    assert_eq!(deletes.len(), 1);
    let private = deletes[0].strip_prefix("/tables/unity.db.").unwrap();
    let hex = private.strip_prefix(PRIVATE).unwrap();
    assert_eq!(hex.len(), 32);
    assert!(hex.bytes().all(|b| b.is_ascii_hexdigit()));
}

#[test]
fn a_missing_table_is_not_dropped_and_nothing_is_written() {
    let (server, _, catalog) = start(Uc::with(&["u"]));
    assert!(!drop_t(&catalog).unwrap());
    assert_eq!(server.seen().len(), 1);
}

#[test]
fn a_table_recreated_before_the_rename_gets_its_name_back() {
    for (id, kind) in [
        ("id-new", "MANAGED"),
        ("id-new", "EXTERNAL"),
        ("id-t", "MANAGED"),
    ] {
        let mut uc = Uc::with(&["t"]);
        uc.replaced_by = Some((id.to_owned(), kind.to_owned()));
        let (server, state, catalog) = start(uc);
        drop_t(&catalog).unwrap_err();
        assert_eq!(left(&state), [format!("t={id}")], "{id} {kind}");
        assert!(calls(&server, "DELETE").is_empty(), "{id} {kind}");
    }
}

#[test]
fn a_name_taken_before_the_rename_back_leaves_the_private_name_in_the_error() {
    let mut uc = Uc::with(&["t"]);
    uc.replaced_by = Some(("id-other".to_owned(), "MANAGED".to_owned()));
    uc.retaken = true;
    let (server, state, catalog) = start(uc);
    let e = drop_t(&catalog).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    assert!(calls(&server, "DELETE").is_empty());
    let left = left(&state);
    assert_eq!(left.len(), 2);
    let private = left[0].strip_suffix("=id-other").unwrap();
    assert!(e.to_string().contains(private), "{e}");
    assert!(!e.to_string().contains("secret detail"), "{e}");
}

#[test]
fn a_new_table_under_the_old_name_does_not_stop_the_drop_of_the_old_one() {
    let mut uc = Uc::with(&["t"]);
    uc.retaken = true;
    let (_server, state, catalog) = start(uc);
    assert!(drop_t(&catalog).unwrap());
    assert_eq!(left(&state), ["t=id-new"]);
}

#[test]
fn a_refused_delete_or_a_failed_load_gives_the_table_its_name_back() {
    for refused in [true, false] {
        let mut uc = Uc::with(&["t"]);
        uc.delete_refused = refused;
        uc.private_load_fails = !refused;
        let (_server, state, catalog) = start(uc);
        drop_t(&catalog).unwrap_err();
        assert_eq!(left(&state), ["t=id-t"], "delete refused: {refused}");
    }
}

#[test]
fn lost_answers_leave_no_private_name() {
    let mut uc = Uc::with(&["t"]);
    uc.rename_answer_lost = true;
    let (server, state, catalog) = start(uc);
    drop_t(&catalog).unwrap_err();
    assert_eq!(left(&state), ["t=id-t"]);
    assert!(calls(&server, "DELETE").is_empty());

    let mut uc = Uc::with(&["t"]);
    uc.delete_answer_lost = true;
    let (_server, state, catalog) = start(uc);
    assert!(drop_t(&catalog).unwrap());
    assert!(left(&state).is_empty());
}

#[test]
fn a_rename_applied_after_the_rename_back_leaves_the_private_name_in_the_error() {
    let mut uc = Uc::with(&["t"]);
    uc.rename_applied_late = true;
    let (server, state, catalog) = start(uc);
    let e = drop_t(&catalog).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    assert!(calls(&server, "DELETE").is_empty());
    let left = left(&state);
    let private = left[0].strip_suffix("=id-t").unwrap();
    assert!(private.starts_with(PRIVATE), "{private}");
    assert!(e.to_string().contains(private), "{e}");
}

#[test]
fn a_refused_rename_is_not_followed_by_a_rename_back() {
    let mut uc = Uc::with(&["t"]);
    uc.rename_refused = true;
    let (server, state, catalog) = start(uc);
    let e = drop_t(&catalog).unwrap_err();
    assert!(!e.to_string().contains(PRIVATE), "{e}");
    assert_eq!(calls(&server, "POST").len(), 1);
    assert_eq!(left(&state), ["t=id-t"]);
}

#[test]
fn a_table_without_an_id_is_not_dropped_by_rename() {
    let mut uc = Uc::with(&["t"]);
    uc.no_id = true;
    let (server, state, catalog) = start(uc);
    let e = drop_t(&catalog).unwrap_err();
    assert!(e.to_string().contains("no usable table id"), "{e}");
    assert!(calls(&server, "POST").is_empty());
    assert!(calls(&server, "DELETE").is_empty());
    assert_eq!(left(&state), ["t=id-t"]);
}

#[test]
fn a_server_without_the_route_deletes_by_name() {
    let mut uc = Uc::with(&["t"]);
    uc.no_route = true;
    let (server, state, catalog) = start(uc);
    assert!(drop_t(&catalog).unwrap());
    assert!(left(&state).is_empty());
    assert!(calls(&server, "POST").is_empty());
    assert_eq!(calls(&server, "DELETE"), ["/tables/unity.db.t"]);
}

#[test]
fn a_cascade_drops_each_table_by_rename_and_asks_for_the_route_once() {
    let (server, state, catalog) = start(Uc::with(&["a", "b"]));
    let mut dropped = Vec::new();
    catalog
        .drop_schema_as(
            &RestCaller::server(),
            &["db".to_owned()],
            true,
            &mut dropped,
        )
        .unwrap();
    assert_eq!(dropped, ["a", "b"]);
    assert!(left(&state).is_empty());
    let gets = calls(&server, "GET");
    let configs = gets.iter().filter(|t| t.starts_with("/delta/v1/config"));
    assert_eq!(configs.count(), 1);
    let deletes = calls(&server, "DELETE");
    assert_eq!(deletes.len(), 3);
    assert!(deletes[..2].iter().all(|t| t.contains(PRIVATE)));
}

#[test]
fn a_failing_config_call_is_not_read_as_no_route() {
    for status in [400, 403, 500] {
        let server = serve(move |_| uc_error(status, "SOMETHING_ELSE"));
        let mut config = UnityConfig::new(&server.base, "unity").unwrap();
        config.allow_http = true;
        let client = UnityClient::new("uc", config).unwrap();
        client.renames_tables_as(&RestCaller::server()).unwrap_err();
    }
}

#[test]
fn a_rename_reads_the_delta_error_form() {
    for (status, kind, want) in [
        (404, "NoSuchTableException", "not found"),
        (404, "NoSuchSchemaException", "not found"),
        (404, "NoSuchCatalogException", "failed"),
        (409, "AlreadyExistsException", "exists"),
        (403, "PermissionDeniedException", "failed"),
        (500, "InternalServerErrorException", "unclear"),
    ] {
        let server = serve(move |_| delta_error(status, kind));
        let mut config = UnityConfig::new(&server.base, "unity").unwrap();
        config.allow_http = true;
        let client = UnityClient::new("uc", config).unwrap();
        let got = match client.rename_table_as(&RestCaller::server(), "db", "t", "t2") {
            Ok(()) => "ok",
            Err(UcWriteError::NotFound) => "not found",
            Err(UcWriteError::AlreadyExists) => "exists",
            Err(UcWriteError::Failed(_)) => "failed",
            Err(UcWriteError::Unclear(_)) => "unclear",
        };
        assert_eq!(got, want, "{status} {kind}");
    }
}
