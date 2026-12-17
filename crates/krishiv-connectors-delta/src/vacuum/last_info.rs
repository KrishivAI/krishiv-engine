// SPDX-License-Identifier: Apache-2.0
//! `_delta_log/_last_vacuum_info` (`design/0.4-delta-D1.md` §3.1 item 13, §3.2): delta-spark's
//! `LastVacuumInfo`, read by a LITE run and written after every successful non-dry run (a FULL
//! run writes no version, erasing what a LITE run left). A missing or unparsable file reads as
//! no info; a write failure is logged and swallowed.

use bytes::Bytes;
use delta_kernel::StorageHandler;
use krishiv_common::error::{InternalError, KrishivError};
use url::Url;

use crate::engine::DeltaEngine;

/// The file's name under `_delta_log/`.
pub const LAST_VACUUM_INFO: &str = "_last_vacuum_info";
/// Its one field.
const LATEST_OUTSIDE: &str = "latestCommitVersionOutsideOfRetentionWindow";

fn location(engine: &DeltaEngine) -> Result<Url, KrishivError> {
    let name = format!("_delta_log/{LAST_VACUUM_INFO}");
    engine.table_root().join(&name).map_err(|e| {
        InternalError {
            message: format!("VACUUM cannot name `{name}` under its table root: {e}"),
        }
        .into()
    })
}

/// The version a JSON body records: `None` for a body without it (absent or `null`) or one that
/// does not parse.
#[must_use]
pub(crate) fn parse(body: &[u8]) -> Option<u64> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    v.get(LATEST_OUTSIDE)?.as_u64()
}

/// The body for `version` (`{}` for none: delta-spark's mapper leaves out an absent option).
#[must_use]
pub(crate) fn render(version: Option<u64>) -> String {
    match version {
        Some(v) => format!("{{\"{LATEST_OUTSIDE}\":{v}}}"),
        None => "{}".to_owned(),
    }
}

/// The last LITE run's `latestCommitVersionOutsideOfRetentionWindow`; `None` when the file is
/// missing, unreadable or holds none.
///
/// # Errors
/// Only the log pool's own failures (`OPERATION_CANCELED`).
pub async fn read(engine: &DeltaEngine) -> Result<Option<u64>, KrishivError> {
    let url = location(engine)?;
    engine
        .delta_blocking(move |e| {
            let mut files = e.storage().read_files(vec![(url, None)]).ok()?;
            let body = files.next()?.ok()?;
            parse(&body)
        })
        .await
}

/// Writes `version` (overwriting). A failure is logged and dropped, as delta-spark does.
///
/// # Errors
/// Only the log pool's own failures (`OPERATION_CANCELED`).
pub async fn write(engine: &DeltaEngine, version: Option<u64>) -> Result<(), KrishivError> {
    let url = location(engine)?;
    let body = Bytes::from(render(version));
    engine
        .delta_blocking(move |e| {
            if let Err(err) = e.storage().put(&url, body, true) {
                tracing::warn!(error = %err, %url, "could not write _last_vacuum_info");
            }
        })
        .await
}
