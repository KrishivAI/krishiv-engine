// SPDX-License-Identifier: Apache-2.0
//! The console's materialized view pages (P4-T051b): `GET /api/internal/mvs`, `/mvs/{name}` and
//! `/mvs/{name}/refreshes`, read from `system.materialized_views` and `system.mv_refreshes`. Which views a caller
//! sees is decided by those tables; a view outside them is unknown here too.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};

use crate::internal::{Row, SystemTable, UiState, error, int, json_response, pick, table, text};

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
pub(crate) async fn mvs(State(s): State<UiState>) -> Response {
    let mut rows = match table(&s, SystemTable::MaterializedViews).await {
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

/// Every view, when `name` is one of them; else the 404 answer.
async fn views_with(s: &UiState, name: &str) -> Result<Vec<Row>, Box<Response>> {
    let rows = table(s, SystemTable::MaterializedViews).await?;
    if rows.iter().any(|r| text(r, "name") == name) {
        return Ok(rows);
    }
    Err(Box::new(error(
        StatusCode::NOT_FOUND,
        "no_such_view",
        "no materialized view with that name",
    )))
}

/// Whether the `sources` of a row of `system.materialized_views` name `view`.
fn reads(row: &Row, view: &str) -> bool {
    row.get("sources")
        .and_then(Value::as_array)
        .is_some_and(|sources| sources.iter().any(|s| s.as_str() == Some(view)))
}

/// `GET /api/internal/mvs/{name}`: one view, with `downstream`, the views that read it.
pub(crate) async fn mv_detail(State(s): State<UiState>, Path(name): Path<String>) -> Response {
    let rows = match views_with(&s, &name).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    let mut downstream: Vec<&str> = rows
        .iter()
        .filter(|r| reads(r, &name))
        .map(|r| text(r, "name"))
        .collect();
    downstream.sort_unstable();
    let Some(row) = rows.iter().find(|r| text(r, "name") == name) else {
        return error(
            StatusCode::NOT_FOUND,
            "no_such_view",
            "no materialized view with that name",
        );
    };
    let mut view = pick(row, VIEW_COLUMNS);
    view.insert("downstream".to_owned(), json!(downstream));
    json_response(StatusCode::OK, &Value::Object(view))
}

/// `GET /api/internal/mvs/{name}/refreshes`: the view's last [`MAX_REFRESHES`] refreshes, newest first.
pub(crate) async fn mv_refreshes(State(s): State<UiState>, Path(name): Path<String>) -> Response {
    if let Err(e) = views_with(&s, &name).await {
        return *e;
    }
    let mut rows = match table(&s, SystemTable::MvRefreshes).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    rows.retain(|r| text(r, "mv_name") == name);
    rows.sort_by_key(|r| std::cmp::Reverse(int(r, "started_at")));
    rows.truncate(MAX_REFRESHES);
    let refreshes: Vec<Value> = rows
        .iter()
        .map(|r| Value::Object(pick(r, REFRESH_COLUMNS)))
        .collect();
    json_response(StatusCode::OK, &json!({ "refreshes": refreshes }))
}
