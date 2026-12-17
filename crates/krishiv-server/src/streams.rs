// SPDX-License-Identifier: Apache-2.0
//! The server console's Streaming page (P4-T051a, S16): the streaming queries of the runtime
//! (`system.streams`), read through [`UiSource`](crate::internal::UiSource) like every other page
//! and cut to the columns named here.

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};

use crate::internal::{Row, SystemTable, UiState, int, json_response, pick, table, text};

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
];

/// Whether a `system.streams` row is a stream that still runs.
fn is_running(row: &Row) -> bool {
    matches!(text(row, "state"), "starting" | "running")
}

/// `GET /api/internal/streams`: the running streams, then the stopped and failed ones the engine still
/// remembers, each part newest first; `truncated` says that more than [`MAX_STREAMS`] exist.
pub(crate) async fn streams(State(s): State<UiState>) -> Response {
    let rows = match table(&s, SystemTable::Streams).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    let mut listed: Vec<&Row> = rows.iter().collect();
    listed.sort_by_key(|r| (!is_running(r), std::cmp::Reverse(int(r, "started_at"))));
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
