// SPDX-License-Identifier: Apache-2.0
//! The console's materialized view pages (P4-T051b): `GET /api/internal/mvs`, `/mvs/{name}` and
//! `/mvs/{name}/refreshes`, read from `system.materialized_views` and `system.mv_refreshes` as the caller: those
//! tables decide which views a principal sees, and a view outside them is unknown here too.

use axum::Extension;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};

use crate::guard::Caller;
use crate::internal::{
    Row, SystemTable, UiState, error, int, json_response, pick, table_for, text,
};

/// Views one answer lists: the failed ones first, so what is cut is never a failure.
const MAX_VIEWS: usize = 1000;
/// Refreshes one answer lists, the newest first.
const MAX_REFRESHES: usize = 100;

const VIEW_COLUMNS: &[&str] = &[
    "name",
    "pipeline",
    "state",
    "refresh_mode",
    "last_refresh_at",
    "last_refresh_kind",
    "last_refresh_reason",
    "last_refresh_reason_text",
    "freshness_lag_ms",
    "sources",
    "row_count",
    "size_bytes",
    "error_class",
    "error",
    "primary_key",
    "serving_index",
];

const REFRESH_COLUMNS: &[&str] = &[
    "mv_name",
    "refresh_id",
    "started_at",
    "finished_at",
    "kind",
    "reason",
    "reason_text",
    "rows_inserted",
    "rows_deleted",
    "duration_ms",
    "error_class",
    "error",
];

/// `GET /api/internal/mvs`: the views, failed ones first and then by name; `truncated` says that more than
/// [`MAX_VIEWS`] exist.
pub(crate) async fn mvs(State(s): State<UiState>, caller: Option<Extension<Caller>>) -> Response {
    let caller = caller.as_ref().map(|c| &c.0);
    let mut rows = match table_for(&s, SystemTable::MaterializedViews, caller).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    rows.sort_by(|a, b| {
        let key = |r: &Row| text(r, "state") != "failed";
        key(a)
            .cmp(&key(b))
            .then_with(|| text(a, "name").cmp(text(b, "name")))
    });
    let truncated = rows.len() > MAX_VIEWS;
    rows.truncate(MAX_VIEWS);
    let views: Vec<Value> = rows
        .iter()
        .map(|r| Value::Object(pick(r, VIEW_COLUMNS)))
        .collect();
    json_response(
        StatusCode::OK,
        &json!({"mvs": views, "truncated": truncated}),
    )
}

/// The parts of a dataset name, a part quoted with backticks or not (a backtick inside a quoted part is
/// doubled). `None` for a name with an unmatched or misplaced backtick, which names nothing.
fn parts(name: &str) -> Option<Vec<String>> {
    let mut parts = Vec::new();
    let mut chars = name.chars().peekable();
    loop {
        let mut part = String::new();
        if chars.next_if_eq(&'`').is_some() {
            loop {
                match chars.next()? {
                    '`' if chars.next_if_eq(&'`').is_none() => break,
                    c => part.push(c),
                }
            }
        } else {
            while let Some(c) = chars.next_if(|c| *c != '.') {
                if c == '`' {
                    return None;
                }
                part.push(c);
            }
        }
        parts.push(part);
        match chars.next() {
            None => return Some(parts),
            Some('.') => {}
            Some(_) => return None,
        }
    }
}

/// Every view `caller` sees, and the place of the one `name` names among them; else the 404 answer. The table quotes each
/// part of a name and a link need not, so the parts are compared.
async fn views_with(
    s: &UiState,
    name: &str,
    caller: Option<&Caller>,
) -> Result<(Vec<Row>, usize), Box<Response>> {
    let rows = table_for(s, SystemTable::MaterializedViews, caller).await?;
    let wanted = parts(name);
    let found = rows
        .iter()
        .position(|r| wanted.is_some() && parts(text(r, "name")) == wanted);
    if let Some(at) = found {
        return Ok((rows, at));
    }
    Err(Box::new(error(
        StatusCode::NOT_FOUND,
        "no_such_view",
        "no materialized view with that name",
    )))
}

/// Whether the `sources` of a row of `system.materialized_views` name `view`: the table names a source that is
/// itself a view the caller sees as its `name` column does.
fn reads(row: &Row, view: &str) -> bool {
    row.get("sources")
        .and_then(Value::as_array)
        .is_some_and(|sources| sources.iter().any(|s| s.as_str() == Some(view)))
}

/// `GET /api/internal/mvs/{name}`: one view, with `downstream`, the views that read it.
pub(crate) async fn mv_detail(
    State(s): State<UiState>,
    caller: Option<Extension<Caller>>,
    Path(name): Path<String>,
) -> Response {
    let caller = caller.as_ref().map(|c| &c.0);
    let (rows, at) = match views_with(&s, &name, caller).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    let Some(row) = rows.get(at) else {
        return error(
            StatusCode::NOT_FOUND,
            "no_such_view",
            "no materialized view with that name",
        );
    };
    let listed = text(row, "name");
    let mut downstream: Vec<&str> = rows
        .iter()
        .filter(|r| reads(r, listed))
        .map(|r| text(r, "name"))
        .collect();
    downstream.sort_unstable();
    let mut view = pick(row, VIEW_COLUMNS);
    view.insert("downstream".to_owned(), json!(downstream));
    json_response(StatusCode::OK, &Value::Object(view))
}

/// `GET /api/internal/mvs/{name}/refreshes`: the view's last [`MAX_REFRESHES`] refreshes, newest first.
pub(crate) async fn mv_refreshes(
    State(s): State<UiState>,
    caller: Option<Extension<Caller>>,
    Path(name): Path<String>,
) -> Response {
    let caller = caller.as_ref().map(|c| &c.0);
    let listed = match views_with(&s, &name, caller).await {
        Ok((rows, at)) => rows.get(at).map(|r| text(r, "name").to_owned()),
        Err(e) => return *e,
    };
    let mut rows = match table_for(&s, SystemTable::MvRefreshes, caller).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    rows.retain(|r| Some(text(r, "mv_name")) == listed.as_deref());
    rows.sort_by_key(|r| std::cmp::Reverse(int(r, "started_at")));
    rows.truncate(MAX_REFRESHES);
    let refreshes: Vec<Value> = rows
        .iter()
        .map(|r| Value::Object(pick(r, REFRESH_COLUMNS)))
        .collect();
    json_response(StatusCode::OK, &json!({ "refreshes": refreshes }))
}
