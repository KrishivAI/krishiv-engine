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
    "error_class",
    "freshness_ms",
    "backfill_ratio",
    "state_hint",
    "pipeline",
];

/// What a signed link shows of a stream (P4-T056): an embedding console's readers are not the server's, so the
/// owner, the pipeline, the error's text (it may quote a source's data) and the state advice are left out. A new
/// column of `system.streams` is not shown until it is named here.
const EMBED_STREAM_COLUMNS: &[&str] = &[
    "stream_id",
    "name",
    "state",
    "started_at",
    "last_progress_at",
    "last_checkpoint_at",
    "delivery_guarantee",
    "error_class",
];

/// The metrics a signed link shows, each only when it is a number (a source may report its lag as text of its own).
const EMBED_STREAM_NUMBERS: &[&str] = &[
    "source_lag",
    "watermark_lag_ms",
    "input_rows_per_sec",
    "epoch_latency_ms",
    "checkpoint_duration_ms",
    "checkpoint_size_bytes",
    "checkpoint_alignment_ms",
    "backpressure_ratio",
    "state_size_bytes",
    "late_rows_dropped",
    "freshness_ms",
    "backfill_ratio",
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

/// The stream `id` names: the one whose `stream_id` it is, else one with that `name`. Ids come first because a
/// name is free text that anyone may give a stream: a stream named like another's id must not answer for it. A
/// stopped and a running stream may share a name, and the order of the list (running first, then newest) picks.
fn find<'a>(rows: &'a [Row], id: &str) -> Option<&'a Row> {
    let listed = listed(rows);
    listed
        .iter()
        .find(|r| text(r, "stream_id") == id)
        .or_else(|| listed.iter().find(|r| text(r, "name") == id))
        .copied()
}

/// The answer for an unknown stream: 404 with the class the query lookup uses.
fn no_such_stream() -> Response {
    error(
        StatusCode::NOT_FOUND,
        "no_such_query",
        "no stream with that name or id",
    )
}

/// One stream's columns, by id or name (see [`find`]), with the state advisor's `state_hint` and the `pipeline`
/// it belongs to (null when none).
async fn stream_row(s: &UiState, id: &str) -> Result<Row, Box<Response>> {
    let rows = table(s, SystemTable::Streams).await?;
    let row = find(&rows, id).ok_or_else(|| Box::new(no_such_stream()))?;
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
/// page (`stream:` scope, P4-T056) for an embedding console, as the query's link is issued. `id` is an id
/// or a name (see [`find`]), resolved here once: the link is signed for the `stream_id` it has now, so a later
/// stream that takes the name is not opened by it. The answer's `stream` is that id: a host that renews a link asks
/// with it, not with the name, which may be another stream's by then. An unknown stream is 404.
pub(crate) async fn stream_embed_link(
    State(s): State<UiState>,
    Path(id): Path<String>,
    RawQuery(raw): RawQuery,
) -> Response {
    let rows = match table(&s, SystemTable::Streams).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    let Some(row) = find(&rows, &id) else {
        return no_such_stream();
    };
    let stream_id = text(row, "stream_id");
    let page = format!("/streams/{}", crate::embed::percent_encode(stream_id));
    match signed_link(&s, Scope::Stream(stream_id), &page, raw.as_deref(), &[]) {
        Ok((url, expires)) => json_response(
            StatusCode::OK,
            &json!({"url": url, "expires_at": expires, "stream": stream_id}),
        ),
        Err(e) => *e,
    }
}

/// What a signed link shows of `row`: the columns named for it, the metrics only as numbers.
fn embedded(row: &Row) -> Row {
    let mut stream = pick(row, EMBED_STREAM_COLUMNS);
    let mut numbers = pick(row, EMBED_STREAM_NUMBERS);
    numbers.retain(|_, v| v.is_number());
    stream.append(&mut numbers);
    stream
}

/// `GET /api/internal/embed/streams/{id}?exp=&sig=[&pipeline=]`: the stream whose `stream_id` is `id` (never a
/// name, which another stream may take) for a valid signed link, cut to what an embedding console may show. A
/// `stream:` link opens its own stream. A `pipeline:` link (with `pipeline` naming it) opens a stream whose
/// `pipeline` is that one at the time of the request: a stream that left the pipeline, or never was in it, is
/// refused as any other invalid link is, before anything about it is told.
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
    // A failed or throttled read says nothing about the stream and stays what it is, so the page tries again.
    let rows = match table(&s, SystemTable::Streams).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    let row = rows.iter().find(|r| text(r, "stream_id") == id);
    match (row, &pipeline) {
        (Some(row), None) => json_response(StatusCode::OK, &Value::Object(embedded(row))),
        (Some(row), Some(p)) if row.get("pipeline").and_then(Value::as_str) == Some(p) => {
            json_response(StatusCode::OK, &Value::Object(embedded(row)))
        }
        // The stream this link was signed for is gone from the engine's memory.
        (None, None) => no_such_stream(),
        (_, Some(_)) => link_refused(),
    }
}
