// SPDX-License-Identifier: Apache-2.0
//! Spark's console sink: for every epoch, `Batch: <id>` and then `Dataset.show(numRows, truncate)`
//! (`ConsoleStreamingWrite.scala`). Options `numRows` (default 20) and `truncate` (default true).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_cast::display::array_value_to_string;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{InternalError, KrishivError, KrishivInvalidFormatOptionValue};
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::context::StreamTaskContext;
use crate::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, TxnPayload,
};

/// Where the rendered text goes (standard output in a query, a buffer in a test).
pub type Output = Arc<dyn Fn(&str) + Send + Sync>;

/// The console sink.
#[derive(Clone)]
pub struct ConsoleSink {
    sink_id: SinkId,
    num_rows: usize,
    truncate: bool,
    out: Output,
}

impl std::fmt::Debug for ConsoleSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsoleSink")
            .field("num_rows", &self.num_rows)
            .field("truncate", &self.truncate)
            .finish_non_exhaustive()
    }
}

impl ConsoleSink {
    /// A sink from the writer's options (names case-insensitive).
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` with Spark's message for a value that is not a number
    /// or `true`/`false`.
    pub fn try_new(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        out: Output,
    ) -> Result<Self> {
        let get = |name: &str| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        let num_rows = match get("numRows") {
            None => 20,
            Some(text) => text
                .trim()
                .parse::<usize>()
                .map_err(|_| invalid("numRows", text, &format!("For input string: \"{text}\"")))?,
        };
        let truncate = match get("truncate").map(|t| (t, t.to_ascii_lowercase())) {
            None => true,
            Some((_, t)) if t == "true" => true,
            Some((_, t)) if t == "false" => false,
            Some((text, _)) => {
                return Err(invalid(
                    "truncate",
                    text,
                    &format!("For input string: \"{text}\""),
                ));
            }
        };
        Ok(Self {
            sink_id,
            num_rows,
            truncate,
            out,
        })
    }
}

impl ConsoleSink {
    /// A writer for one task; [`StreamSink::writer`] without the task context.
    #[must_use]
    pub fn task_writer(&self) -> Box<dyn StreamSinkWriter> {
        Box::new(ConsoleWriter {
            sink: self.clone(),
            shown: Shown::default(),
        })
    }
}

impl StreamSink for ConsoleSink {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceRow
    }

    fn writer(&self, _ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(self.task_writer())
    }

    fn commit(
        &self,
        _key: StreamCommit,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        ready(Ok(StreamCommitOutcome::NoOp)).boxed()
    }

    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>> {
        ready(Ok(LeftStaged::default())).boxed()
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }
}

struct ConsoleWriter {
    sink: ConsoleSink,
    /// What the open epoch prints. It holds text and no batch: an epoch of the continuous profile
    /// may be long, and a batch would keep its buffers for a few rows.
    shown: Shown,
}

impl StreamSinkWriter for ConsoleWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        let (num_rows, truncate) = (self.sink.num_rows, self.sink.truncate);
        ready(self.shown.add(batch.data(), num_rows, truncate)).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        let shown = std::mem::take(&mut self.shown);
        let mut text = banner(epoch.0);
        text.push_str(&shown.text(self.sink.num_rows, self.sink.truncate));
        (self.sink.out)(&text);
        ready(Ok(PreparedTxn {
            sink_id: self.sink.sink_id.clone(),
            epoch,
            generation: 0,
            format_version: 0,
            has_file_actions: false,
            payload: TxnPayload::None,
        }))
        .boxed()
    }
}

/// What the sink prints for one epoch: the banner, then `show(num_rows, truncate)`.
///
/// # Errors
/// When a value cannot be rendered.
pub fn render(
    batch_id: u64,
    batches: &[RecordBatch],
    num_rows: usize,
    truncate: bool,
) -> Result<String> {
    let mut shown = Shown::default();
    for batch in batches {
        shown.add(batch, num_rows, truncate)?;
    }
    Ok(banner(batch_id) + &shown.text(num_rows, truncate))
}

fn banner(batch_id: u64) -> String {
    let line = "-------------------------------------------";
    format!("{line}\nBatch: {batch_id}\n{line}\n")
}

/// Spark's `Dataset.show` over batches added one by one: the cells of the first rows, and a count
/// of all.
#[derive(Default)]
struct Shown {
    /// The column names, from the first batch; without a batch nothing is printed.
    names: Option<Vec<String>>,
    cells: Vec<Vec<String>>,
    total: usize,
}

impl Shown {
    fn add(&mut self, batch: &RecordBatch, num_rows: usize, truncate: bool) -> Result<()> {
        if self.names.is_none() {
            let schema = batch.schema();
            self.names = Some(schema.fields().iter().map(|f| f.name().clone()).collect());
        }
        self.total += batch.num_rows();
        let wanted = num_rows.saturating_sub(self.cells.len());
        for row in 0..batch.num_rows().min(wanted) {
            let mut line = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                let text = if column.is_null(row) {
                    "null".to_owned()
                } else {
                    array_value_to_string(column, row).map_err(|e| internal(&e.to_string()))?
                };
                let text = escape_cell(&text);
                line.push(if truncate { cut(&text) } else { text });
            }
            self.cells.push(line);
        }
        Ok(())
    }

    fn text(&self, num_rows: usize, truncate: bool) -> String {
        match &self.names {
            Some(names) => table(
                names,
                &self.cells,
                self.total > num_rows,
                num_rows,
                truncate,
            ),
            None => String::new(),
        }
    }
}

/// The table `Dataset.show` prints; `more`: there are rows that are not shown.
fn table(
    names: &[String],
    cells: &[Vec<String>],
    more: bool,
    num_rows: usize,
    truncate: bool,
) -> String {
    let widths: Vec<usize> = (0..names.len())
        .map(|c| {
            cells
                .iter()
                .map(|r| r[c].chars().count())
                .chain([names[c].chars().count(), 3])
                .max()
                .unwrap_or(3)
        })
        .collect();
    let rule: String = widths.iter().fold(String::from("+"), |mut s, w| {
        s.push_str(&"-".repeat(*w));
        s.push('+');
        s
    });
    let line = |row: &[String]| -> String {
        let mut s = String::from("|");
        for (cell, w) in row.iter().zip(&widths) {
            let pad = " ".repeat(w - cell.chars().count());
            if truncate {
                s.push_str(&pad);
                s.push_str(cell);
            } else {
                s.push_str(cell);
                s.push_str(&pad);
            }
            s.push('|');
        }
        s
    };
    let mut out = format!("{rule}\n{}\n{rule}\n", line(names));
    for row in cells {
        out.push_str(&line(row));
        out.push('\n');
    }
    out.push_str(&rule);
    out.push('\n');
    if more {
        out.push_str(&format!("only showing top {num_rows} rows\n"));
    } else {
        // The run shows a blank line after a table that holds every row, and none after the note.
        out.push('\n');
    }
    out
}

/// Spark's cell escaping (`Dataset.scala:344-348`): `\n`, `\r`, `\t`, `\f`, `\b`, U+000B and
/// U+0007 print as their backslash forms. ESC and other controls pass through as in Spark, so
/// a value holding a terminal sequence reaches the terminal.
fn escape_cell(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0C}' => out.push_str("\\f"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0B}' => out.push_str("\\v"),
            '\u{07}' => out.push_str("\\a"),
            c => out.push(c),
        }
    }
    out
}

/// Spark's `truncate = true`: 20 characters, the last three being `...` when it is cut.
fn cut(text: &str) -> String {
    if text.chars().count() > 20 {
        let head: String = text.chars().take(17).collect();
        format!("{head}...")
    } else {
        text.to_owned()
    }
}

fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: "\"console\"".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}
