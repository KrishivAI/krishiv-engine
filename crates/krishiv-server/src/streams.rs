// SPDX-License-Identifier: Apache-2.0
//! The server console's Streaming page (P4-T051a, S16): the streaming queries of the runtime
//! (`system.streams`), read through [`UiSource`](crate::internal::UiSource) like every other page
//! and cut to the columns named here.

use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};

use crate::embed::Scope;
use crate::internal::{
    Row, SystemTable, UiState, error, int, json_response, link_opens, link_refused, pick,
    query_param, signed_link, table, text,
};

/// Streams one answer lists: the running ones first, so a long tail of stopped streams is what is cut.
const MAX_STREAMS: usize = 1000;

const STREAM_COLUMNS: &[&str] = &[
    "stream_id",
    "name",
    "principal",
    "state",
    "started_at",
    "last_progress_at",
    "delivery_guarantee",
    "source_lag",
    "watermark_lag_ms",
    "input_rows_per_sec",
    "epoch_latency_ms",
    "last_checkpoint_at",
    "checkpoint_duration_ms",
    "checkpoint_size_bytes",
    "checkpoint_alignment_ms",
    "backpressure_ratio",
    "state_size_bytes",
    "late_rows_dropped",
    "error",
    "freshness_ms",
    "backfill_ratio",
    "state_hint",
    "pipeline",
];

/// Whether a `system.streams` row is a stream that still runs.
fn is_running(row: &Row) -> bool {
    matches!(text(row, "state"), "starting" | "running")
}

/// The order both answers use: the running streams first, then the newest.
fn listed(rows: &[Row]) -> Vec<&Row> {
    let mut listed: Vec<&Row> = rows.iter().collect();
    listed.sort_by_key(|r| (!is_running(r), std::cmp::Reverse(int(r, "started_at"))));
    listed
}

/// `GET /api/internal/streams`: the running streams, then the stopped and failed ones the engine still
/// remembers, each part newest first; `truncated` says that more than [`MAX_STREAMS`] exist.
pub(crate) async fn streams(State(s): State<UiState>) -> Response {
    let rows = match table(&s, SystemTable::Streams).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    let mut listed = listed(&rows);
    let truncated = listed.len() > MAX_STREAMS;
    listed.truncate(MAX_STREAMS);
    json_response(
        StatusCode::OK,
        &json!({
            "streams": listed
                .into_iter()
                .map(|r| Value::Object(pick(r, STREAM_COLUMNS)))
                .collect::<Vec<_>>(),
            "truncated": truncated,
        }),
    )
}

/// The stream `id` names in the console's links: a stream's `name` when one stream has it, else its
/// `stream_id`. Names come first because a link carries the name when the stream has one; a stopped and a
/// running stream may share a name, and the order of the list (running first, then newest) picks.
fn find<'a>(rows: &'a [Row], id: &str) -> Option<&'a Row> {
    let listed = listed(rows);
    listed
        .iter()
        .find(|r| text(r, "name") == id)
        .or_else(|| listed.iter().find(|r| text(r, "stream_id") == id))
        .copied()
}

/// One stream's columns, by name or id (see [`find`]), with the state advisor's `state_hint` and the `pipeline`
/// it belongs to (null when none). An unknown stream is 404 with the class the query lookup uses.
async fn stream_row(s: &UiState, id: &str) -> Result<Row, Box<Response>> {
    let rows = table(s, SystemTable::Streams).await?;
    let Some(row) = find(&rows, id) else {
        return Err(Box::new(error(
            StatusCode::NOT_FOUND,
            "no_such_query",
            "no stream with that name or id",
        )));
    };
    let mut stream = pick(row, STREAM_COLUMNS);
    // A runtime without pipelines has no such column; the page hides the link on null.
    stream.entry("pipeline").or_insert(Value::Null);
    Ok(stream)
}

/// `GET /api/internal/streams/{id}`: one stream (see [`stream_row`]).
pub(crate) async fn stream_detail(State(s): State<UiState>, Path(id): Path<String>) -> Response {
    match stream_row(&s, &id).await {
        Ok(stream) => json_response(StatusCode::OK, &Value::Object(stream)),
        Err(e) => *e,
    }
}

/// `GET /api/internal/streams/{id}/embed-link[?ttl=seconds&theme=json]`: a signed read-only link to one stream's
/// page (`stream:` scope, P4-T056) for an embedding console, as the query's link is issued. The stream need not
/// exist yet: the link names it, and the page says when it is unknown.
pub(crate) async fn stream_embed_link(
    State(s): State<UiState>,
    Path(id): Path<String>,
    RawQuery(raw): RawQuery,
) -> Response {
    let page = format!("/streams/{}", crate::embed::percent_encode(&id));
    match signed_link(&s, Scope::Stream(&id), &page, raw.as_deref(), &[]) {
        Ok((url, expires)) => json_response(
            StatusCode::OK,
            &json!({"url": url, "expires_at": expires, "stream": id}),
        ),
        Err(e) => *e,
    }
}

/// `GET /api/internal/embed/streams/{id}?exp=&sig=[&pipeline=]`: the stream for a valid signed link, nothing
/// else. A `stream:` link opens its own stream. A `pipeline:` link (with `pipeline` naming it) opens a stream
/// whose `pipeline` is that one at the time of the request: a stream that left the pipeline, or never was in
/// it, is refused as any other invalid link is, before anything about it is told.
pub(crate) async fn embed_stream(
    State(s): State<UiState>,
    Path(id): Path<String>,
    RawQuery(raw): RawQuery,
) -> Response {
    let raw = raw.as_deref();
    let pipeline = query_param(raw, "pipeline");
    let scope = match &pipeline {
        Some(p) => Scope::Pipeline(p),
        None => Scope::Stream(&id),
    };
    if !link_opens(&s, scope, raw) {
        return link_refused();
    }
    let stream = match stream_row(&s, &id).await {
        Ok(stream) => stream,
        // An unknown stream in a pipeline's link is no member: refused, not 404. A failed or throttled read says
        // nothing about the stream and stays what it is, so the page tries again.
        Err(e) if pipeline.is_some() && e.status() == StatusCode::NOT_FOUND => {
            return link_refused();
        }
        Err(e) => return *e,
    };
    if let Some(p) = &pipeline
        && stream.get("pipeline").and_then(Value::as_str) != Some(p.as_str())
    {
        return link_refused();
    }
    json_response(StatusCode::OK, &Value::Object(stream))
}
