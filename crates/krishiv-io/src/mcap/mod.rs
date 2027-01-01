// SPDX-License-Identifier: Apache-2.0
//! MCAP, the container format of ROS 2 robot logs: a reader and writer,
//! labelled preview (rows F2 and B7). `spark.read.format("mcap")` returns one row per
//! message (topic, channel, times, raw payload), or one of the
//! side tables (`table` = channels, schemas, attachments or metadata). Spark
//! has no MCAP source, so the format and its options are a Krishiv extension.
//! With `decode` = typed, protobuf and JSON payloads decode into a `message`
//! struct (the `typed` module).
//!
//! Files are read with the sans-IO readers of the `mcap` crate (pinned,
//! without its default features), and chunks decompress through the
//! engine's own `zstd` and `lz4_flex` (the `codec` module). A file with a summary
//! section and chunk and message indexes that cover every message is read
//! chunk by chunk: each chunk is a scan
//! unit, pruned by the `topics`, `startTime` and `endTime` options and by
//! pushed predicates on `log_time`, `channel_id` and `topic`. A file without
//! them (or a side table the summary does not list) is read in one linear
//! pass. `count(*)` without a time filter can be answered from the
//! summary's statistics without reading a chunk, when the file is read
//! through its chunk indexes and its statistics and message indexes agree
//! (`docs/io/mcap.md` lists the conditions); otherwise it reads the
//! messages.
//!
//! A write (the `encode` module) takes the reader's own columns and writes
//! each payload unchanged; `includeSchema` makes a read return the schema
//! bytes a write needs. Decoding ROS 2 CDR payloads is not supported.

mod check;
mod codec;
mod decode;
mod encode;
mod meta;
mod options;
mod typed;

#[cfg(test)]
mod tests;
mod typed_write;

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::ErrorClass;

use self::decode::{McapDecoder, Plan, plan_of};
use self::encode::McapEncoder;
use self::meta::{McapMetadata, read_meta};
use self::options::{Decode, McapOptions, OPTIONS, Table};
use self::typed_write::TypedEncoder;
use crate::error::{FormatError, FormatResult};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, MetadataNeeds, ScanUnit, Splittable,
    UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::FormatOptions;
use crate::request::ScanRequest;
use crate::stats::{TriState, prune};

/// Rows a unit is taken to hold when its chunk has no message index.
fn estimated_rows(uncompressed: u64) -> u64 {
    (uncompressed / 256).max(1)
}

/// Downcasts format metadata.
fn mcap_meta(m: &dyn FileMetadata) -> FormatResult<&McapMetadata> {
    let any: &dyn std::any::Any = m;
    any.downcast_ref::<McapMetadata>()
        .ok_or_else(|| FormatError::Corrupt("not MCAP metadata".to_owned()))
}

/// Whether the typed decoder of `m` found a selected channel in its file.
#[cfg(test)]
fn has_channel(m: &dyn FileMetadata) -> bool {
    mcap_meta(m)
        .ok()
        .and_then(|m| m.typed.as_ref())
        .is_some_and(typed::Typed::has_channel)
}

/// The units of `split` under `req` (see [`FileFormat::plan_units`]).
fn plan_units(meta: &McapMetadata, split: &ByteRange, req: &ScanRequest) -> UnitPlan {
    let mut plan = UnitPlan::default();
    let whole = 0..meta.size;
    let one = |rows: u64, plan: &mut UnitPlan| {
        if split.owns(&whole) {
            plan.owned += 1;
            plan.units.push(ScanUnit {
                index: 0,
                first_row: 0,
                rows,
                bytes: whole.clone(),
            });
        }
    };
    match plan_of(meta, req) {
        Plan::Count(n) => one(n, &mut plan),
        Plan::Linear => one(estimated_rows(meta.size), &mut plan),
        Plan::Catalog => one(
            match meta.opts.table {
                Table::Schemas => meta.catalog.schemas.len() as u64,
                _ => meta.catalog.channels.len() as u64,
            },
            &mut plan,
        ),
        Plan::Records => {
            // In file order, whatever order the summary lists them in.
            let mut ranges: Vec<_> = match meta.opts.table {
                Table::Attachments => meta
                    .attachments
                    .iter()
                    .flatten()
                    .map(|i| i.offset..i.offset + i.length)
                    .collect(),
                _ => meta
                    .metadata
                    .iter()
                    .flatten()
                    .map(|i| i.offset..i.offset + i.length)
                    .collect(),
            };
            ranges.sort_unstable_by_key(|r| r.start);
            for (index, bytes) in ranges.into_iter().enumerate() {
                if split.owns(&bytes) {
                    plan.owned += 1;
                    plan.units.push(ScanUnit {
                        index,
                        first_row: index as u64,
                        rows: 1,
                        bytes,
                    });
                }
            }
        }
        Plan::Chunks => {
            let opts = &meta.opts;
            // The channels of the listed topics.
            let wanted: Option<BTreeSet<u16>> = opts.topics.as_ref().map(|topics| {
                meta.catalog
                    .channels
                    .iter()
                    .filter(|(_, c)| topics.iter().any(|t| **t == *c.topic))
                    .map(|(id, _)| *id)
                    .collect()
            });
            // A chunk's first row counts every chunk before it in the
            // file, owned or pruned or not.
            let mut file_rows: u64 = 0;
            for (index, c) in meta.chunks.iter().enumerate() {
                let i = &c.index;
                let rows = c
                    .rows
                    .unwrap_or_else(|| estimated_rows(i.uncompressed_size));
                let first_row = file_rows;
                file_rows = file_rows.saturating_add(rows);
                if !split.owns(&c.bytes) {
                    continue;
                }
                plan.owned += 1;
                let by_time = opts.start.is_some_and(|s| i.message_end_time < s)
                    || opts.end.is_some_and(|e| i.message_start_time >= e);
                let by_topic = wanted.as_ref().is_some_and(|w| {
                    w.is_empty()
                        || (!i.message_index_offsets.is_empty()
                            && !i.message_index_offsets.keys().any(|k| w.contains(k)))
                });
                let by_predicate = req
                    .predicate
                    .as_ref()
                    .is_some_and(|p| prune(p, &c.stats) == TriState::False);
                if by_time || by_topic || by_predicate {
                    plan.pruned_by_statistics += 1;
                    continue;
                }
                plan.units.push(ScanUnit {
                    index,
                    first_row,
                    rows,
                    bytes: c.bytes.clone(),
                });
            }
        }
    }
    plan
}

/// The MCAP format (see the module docs).
///
/// Not yet run through `krishiv_testkit::file_format_conformance!`: the
/// suite writes rows of its own types, and this writer takes the message
/// columns only. The conformance files of foxglove/mcap
/// (`tests/conformance.rs`) and the write tests stand in for it.
#[derive(Debug, Default, Clone, Copy)]
pub struct McapFormat;

impl FileFormat for McapFormat {
    fn name(&self) -> &'static str {
        "mcap"
    }

    fn options(&self) -> &'static crate::options::OptionSchema {
        &OPTIONS
    }

    fn capabilities(&self, _o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(Splittable::Yes);
        c.self_describing = true;
        c.statistics = true;
        c.write = true;
        c
    }

    fn file_suffix(&self, _o: &FormatOptions) -> String {
        ".mcap".to_owned()
    }

    fn infer_schema<'a>(
        &'a self,
        io: &'a IoContext,
        files: &'a [FileRef],
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        Box::pin(async move {
            let opts = McapOptions::new(o).map_err(FormatError::Other)?;
            if opts.decode == Decode::Envelope {
                // The envelope and side tables have one schema for every file.
                return Ok(meta::table_schema(opts.table, opts.include_schema));
            }
            if files.is_empty() {
                return Err(FormatError::Other(crate::error::internal(
                    "schema inference without files",
                )));
            }
            // The message type comes from the first file with a selected
            // channel: a file without one has no type to give (an empty
            // struct, or messageSchema), so it decides only when no file
            // has a selected channel.
            // Under `ignoreCorruptFiles` (or `ignoreMissingFiles`) a file
            // the scan would skip types nothing; its error stands when no
            // file is left.
            let skip = o.bool("ignoreCorruptFiles").unwrap_or(false);
            let missing = o.bool("ignoreMissingFiles").unwrap_or(false);
            let mut first = None;
            let mut skipped = None;
            for file in files {
                let m = match io
                    .read_metadata(self, file, MetadataNeeds::default(), o)
                    .await
                {
                    Ok(m) => m,
                    Err(e)
                        if (skip
                            && matches!(
                                e.error_class(),
                                ErrorClass::FailedReadFileNoHint
                                    | ErrorClass::FailedReadFileCannotReadFileFooter
                            ))
                            || (missing
                                && e.error_class() == ErrorClass::FailedReadFileFileNotExist) =>
                    {
                        skipped.get_or_insert(e);
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                };
                if mcap_meta(m.as_ref())?
                    .typed
                    .as_ref()
                    .is_some_and(typed::Typed::has_channel)
                {
                    return Ok(m.schema());
                }
                first.get_or_insert_with(|| m.schema());
            }
            match (first, skipped) {
                (Some(schema), _) => Ok(schema),
                (None, Some(e)) => Err(e.into()),
                (None, None) => Err(FormatError::Other(crate::error::internal(
                    "schema inference without files",
                ))),
            }
        })
    }

    fn read_metadata<'a>(
        &'a self,
        io: &'a IoContext,
        file: &'a FileRef,
        _needs: MetadataNeeds,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        Box::pin(async move {
            let opts = McapOptions::new(o).map_err(FormatError::Other)?;
            let m = read_meta(io, file, &opts).await?;
            Ok(Arc::new(m) as Arc<dyn FileMetadata>)
        })
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        Ok(plan_units(mcap_meta(m)?, split, req))
    }

    fn open<'a>(
        &'a self,
        _io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        Box::pin(async move {
            let any: Arc<dyn std::any::Any + Send + Sync> = m;
            let meta = any
                .downcast::<McapMetadata>()
                .map_err(|_| FormatError::Corrupt("not MCAP metadata".to_owned()))?;
            let mut d = McapDecoder::new(&meta, &units, req)?;
            if meta.typed.is_some() {
                // The zone typed JSON reads in, and the date a time without
                // one takes, are the read's, not the cached metadata's.
                d.set_read(o.str("timeZone").unwrap_or("UTC"), typed::read_start());
            }
            Ok(Box::new(d) as Box<dyn Decoder>)
        })
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        let writer = if typed_write::is_typed(&schema) {
            TypedEncoder::new(&schema, o).map(|e| Box::new(e) as Box<dyn Encoder>)
        } else {
            McapEncoder::new(&schema, o).map(|e| Box::new(e) as Box<dyn Encoder>)
        };
        Box::pin(std::future::ready(writer))
    }

    fn check_write(&self, schema: &SchemaRef, o: &FormatOptions) -> FormatResult<()> {
        if typed_write::is_typed(schema) {
            typed_write::check(schema, o)
        } else {
            encode::check(schema, o)
        }
    }
}
