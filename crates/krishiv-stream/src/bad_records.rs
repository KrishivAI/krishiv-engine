// SPDX-License-Identifier: Apache-2.0
//! Records a stream leaves out (`onBadRecord=skip|dead_letter`): the writer of a query's
//! dead-letter table, and the sinks such a table needs.
//!
//! Decoders and operators put bad records into the task's
//! [`BadRecords`](krishiv_types::bad_record::BadRecords); the barrier step counts them per epoch
//! and gives the kept ones to [`BadRecordsWriter`], whose transaction commits with the epoch's
//! output. After a restart an epoch is read again, so the table holds each bad record once.

use std::fmt;

use krishiv_common::error::{KrishivError, KrishivInvalidFormatOptionValue};
use krishiv_types::bad_record::{BadRecord, bad_records_batch, bad_records_table};
use krishiv_types::stream::EpochId;

use crate::late_rows::refusal;
use crate::sink::{Delivery, PreparedTxn, StreamSinkWriter};

/// Writes a task's bad records to the dead-letter table's sink.
pub struct BadRecordsWriter {
    inner: Box<dyn StreamSinkWriter>,
}

impl fmt::Debug for BadRecordsWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BadRecordsWriter").finish_non_exhaustive()
    }
}

impl BadRecordsWriter {
    /// A writer over `inner`, a writer of the dead-letter table with
    /// [`bad_records_schema`](krishiv_types::bad_record::bad_records_schema).
    #[must_use]
    pub fn new(inner: Box<dyn StreamSinkWriter>) -> Self {
        Self { inner }
    }

    /// Writes `records`, found in `epoch`. No records write nothing.
    ///
    /// # Errors
    /// The sink's write errors.
    pub async fn write(
        &mut self,
        records: Vec<BadRecord>,
        epoch: EpochId,
    ) -> Result<(), KrishivError> {
        if records.is_empty() {
            return Ok(());
        }
        let batch = bad_records_batch(&records, Some(epoch))?;
        self.inner.write(&batch).await
    }

    /// Prepares the transaction of everything written since the last call.
    ///
    /// # Errors
    /// The sink's prepare errors.
    pub async fn prepare(&mut self, epoch: EpochId) -> Result<PreparedTxn, KrishivError> {
        self.inner.prepare(epoch).await
    }
}

/// Checks that a query writing to `target` can keep its bad records in `<target>__bad`: both
/// sinks must be exactly-once, or a restart would lose or repeat records. `side` is the
/// dead-letter table's delivery, `None` when `target`'s sink cannot open a second table.
///
/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for `onBadRecord`, with the reason.
pub fn check_bad_records(
    target: &str,
    main: Delivery,
    side: Option<Delivery>,
) -> Result<(), KrishivError> {
    match refusal(target, &bad_records_table(target), main, side, &[], "") {
        None => Ok(()),
        Some(reason) => Err(KrishivInvalidFormatOptionValue {
            value: "'dead_letter'".to_owned(),
            option: "\"onBadRecord\"".to_owned(),
            format: "\"any\"".to_owned(),
            reason,
        }
        .into()),
    }
}

/// What the crate root re-exports.
pub(crate) mod exports {
    pub use super::{BadRecordsWriter, check_bad_records};
}
