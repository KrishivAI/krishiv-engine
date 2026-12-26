// SPDX-License-Identifier: Apache-2.0
//! `ListStreams` of [`SessionAdmin`]: the streaming queries in this server's stream registry, the
//! rows `system.streams` shows. A number the stream did not report is unset, never 0.

use krishiv_session::StreamInfo;

use super::page::Page;
use super::session_admin::{SessionAdmin, Who, timestamp};
use super::{AdminResult, Call, ListStreamsRequest, ListStreamsResponse, Stream};

fn message(s: StreamInfo) -> Stream {
    Stream {
        state: s.state.as_str().to_owned(),
        live: s.state.is_live(),
        started: Some(timestamp(s.started_ms)),
        last_progress: s.last_progress_ms.map(timestamp),
        delivery_guarantee: s.delivery_guarantee.as_str().to_owned(),
        stream_id: s.stream_id,
        name: s.name,
        principal: s.principal,
        source_lag: s.source_lag,
        watermark_lag_ms: s.watermark_lag_ms,
        input_rows_per_sec: s.input_rows_per_sec,
        epoch_latency_ms: s.epoch_latency_ms,
        last_checkpoint: s.last_checkpoint_ms.map(timestamp),
        checkpoint_duration_ms: s.checkpoint_duration_ms,
        checkpoint_size_bytes: s.checkpoint_size_bytes,
        checkpoint_alignment_ms: s.checkpoint_alignment_ms,
        backpressure_ratio: s.backpressure_ratio,
        state_size_bytes: s.state_size_bytes,
        late_rows_dropped: s.late_rows_dropped,
        error: s.error.unwrap_or_default(),
    }
}

impl SessionAdmin {
    /// The caller's own streams, or everyone's with `Monitor`. A stream the caller may not see is
    /// left out exactly as one that does not exist.
    pub(super) fn do_list_streams(
        &self,
        call: &Call,
        request: &ListStreamsRequest,
    ) -> AdminResult<ListStreamsResponse> {
        let who = Who::of(call);
        let filter = format!("streams{:?}", (&request.stream_id, request.live_only));
        let page = Page::parse(request.page_size, &request.page_token, &filter)?;
        let rows: Vec<StreamInfo> = self
            .runtime()
            .streams()
            .snapshot()
            .into_iter()
            .filter(|s| who.monitor || s.is_owned_by(&who.principal))
            .filter(|s| request.stream_id.is_empty() || s.stream_id == request.stream_id)
            .filter(|s| !request.live_only || s.state.is_live())
            .collect();
        let (rows, next_page_token) =
            page.apply(rows, |s| (s.started_ms, s.stream_id.clone()), &filter);
        Ok(ListStreamsResponse {
            streams: rows.into_iter().map(message).collect(),
            next_page_token,
        })
    }
}
