// SPDX-License-Identifier: Apache-2.0
//! What decoding each unit of a file holds, from the file's metadata alone.

use std::ops::Range;

use crate::error::Result;
use crate::format::{ColumnBytes, FileFormat, MetadataNeeds, Step, UnitPlan};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::FormatOptions;
use crate::request::ScanRequest;
use crate::schema_map::SchemaMapper;

/// The bytes a decoder holds for one unit, for the columns it reads.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UnitCost {
    /// The columns' bytes in the file.
    pub stored: u64,
    /// The columns' values decoded, a repeated text as often as it occurs;
    /// `None` if the metadata does not say
    /// ([`UnitWeight::decoded`](crate::UnitWeight::decoded)).
    pub decoded: Option<u64>,
    /// Those of each column of text or lists
    /// ([`UnitWeight::columns`](crate::UnitWeight::columns)).
    pub columns: Vec<ColumnBytes>,
    /// Decompressed pages and the batch being built
    /// ([`Decoder::next_decode_bytes`](crate::Decoder::next_decode_bytes)).
    pub decoding: u64,
    /// Bytes between the columns that a read of them takes along
    /// ([`IoContext::request_bytes`]).
    pub gaps: u64,
    /// The most of them for a scan with a filter, which may read parts of the
    /// columns ([`IoContext::gap_limit`]).
    pub filtered_gaps: u64,
    /// The most a scan with a filter reads before the columns, to skip pages
    /// or the unit, with the bytes between
    /// ([`UnitWeight::probes`](crate::UnitWeight::probes)). It is freed before
    /// the columns are read.
    pub probes: u64,
    /// Chunks the decoder rewrites before it decodes them
    /// ([`Decoder::rewrite_bytes`](crate::Decoder::rewrite_bytes)).
    pub rewritten: u64,
    /// The most it keeps to skip pages, which only a scan with a filter does
    /// ([`UnitWeight::page_skipping`](crate::UnitWeight::page_skipping)).
    pub page_skipping: u64,
}

impl UnitCost {
    /// The most a scan reserves at once for the unit; `filtered` says whether
    /// the query has a filter.
    #[must_use]
    pub fn reserved(&self, filtered: bool) -> u64 {
        let (gaps, skipping, probes) = if filtered {
            (self.filtered_gaps, self.page_skipping, self.probes)
        } else {
            (self.gaps, 0, 0)
        };
        [self.decoding, gaps, self.rewritten, skipping]
            .into_iter()
            .fold(self.stored, u64::saturating_add)
            .max(probes)
    }
}

/// The cost of every unit of `file` that has rows, with the unit's index,
/// for the columns of the table-level request `req`. Its predicate is not
/// used: [`UnitCost::filtered_gaps`], [`UnitCost::probes`] and
/// [`UnitCost::page_skipping`] have what one may add. Reads the file's metadata
/// and no data. The gaps are those of the I/O settings of `io`.
///
/// The numbers are the decoder's own: it is asked what it would read and
/// hold, and is never given the bytes.
///
/// # Errors
/// Metadata, mapping or open errors, as
/// [`ScanStream::open`](crate::ScanStream::open).
pub async fn unit_costs(
    io: &IoContext,
    format: &dyn FileFormat,
    file: &FileRef,
    req: &ScanRequest,
    o: &FormatOptions,
) -> Result<Vec<(usize, UnitCost)>> {
    let path = file.display_path();
    let meta = io
        .read_metadata(format, file, MetadataNeeds::new(false, false), o)
        .await?;
    let req = ScanRequest {
        predicate: None,
        dynamic: Vec::new(),
        variant_predicates: Vec::new(),
        ..req.clone()
    };
    let dates_as_numbers = format.capabilities(o).dates_as_numbers;
    let mapper = SchemaMapper::typed(
        &req,
        meta.schema(),
        meta.mapping_schema(),
        &path,
        dates_as_numbers,
    )?;
    let req = mapper.file_request(&req);
    let planned = format
        .plan_units(meta.as_ref(), &ByteRange::whole(file.size), &req)
        .map_err(|e| e.into_error(&path))?;
    let weights = meta.unit_weights(&req.projection, o);
    let mut costs = Vec::with_capacity(planned.units.len());
    for unit in planned.units.into_iter().filter(|u| u.rows > 0) {
        let index = unit.index;
        let alone = UnitPlan {
            units: vec![unit],
            owned: 1,
            pruned_by_statistics: 0,
        };
        let mut cost = UnitCost {
            decoded: Some(0),
            ..UnitCost::default()
        };
        // Without a column to read there is nothing to hold.
        if !req.projection.is_empty() {
            let mut decoder = format
                .open(io, std::sync::Arc::clone(&meta), alone, &req, o)
                .await
                .map_err(|e| e.into_error(&path))?;
            let weight = weights.get(index);
            cost.decoded = weight.and_then(|w| w.decoded);
            if let Some(weight) = weight {
                cost.columns.clone_from(&weight.columns);
                cost.page_skipping = weight.page_skipping;
                cost.probes = (weight.probes.iter())
                    .fold(io.gap_limit(file, &weight.probes), |n, r| {
                        n.saturating_add(r.end.saturating_sub(r.start))
                    });
            }
            if let Step::NeedData(ranges) = decoder.step().map_err(|e| e.into_error(&path))? {
                cost.stored = ranges
                    .iter()
                    .fold(0, |n, r| n.saturating_add(r.end.saturating_sub(r.start)));
                cost.gaps = io.request_bytes(file, &ranges).saturating_sub(cost.stored);
                cost.filtered_gaps = io.gap_limit(file, &ranges).max(cost.gaps);
                if let Some(weight) = weight {
                    cost.filtered_gaps = cost.filtered_gaps.saturating_add(read_again(
                        io,
                        file,
                        &ranges,
                        &weight.dictionaries,
                    ));
                }
                cost.decoding = decoder.next_decode_bytes() as u64;
                cost.rewritten = decoder.rewrite_bytes() as u64;
            }
        }
        costs.push((index, cost));
    }
    Ok(costs)
}

/// The bytes of `dictionaries` that a read of `ranges` without them may take
/// along: a gap between two columns is then wider by the dictionary, which the
/// decoder still holds.
fn read_again(
    io: &IoContext,
    file: &FileRef,
    ranges: &[Range<u64>],
    dictionaries: &[Range<u64>],
) -> u64 {
    let first = ranges.iter().map(|r| r.start).min().unwrap_or(0);
    let last = ranges.iter().map(|r| r.end).max().unwrap_or(0);
    dictionaries
        .iter()
        .map(|d| {
            // The columns may already have a gap before this one.
            let before = ranges.iter().map(|r| r.end).filter(|end| *end <= d.start);
            let Some(before) = before.max() else {
                return 0;
            };
            io.gap_limit(file, &[first..before, d.end..last])
                .saturating_sub(d.start - before)
        })
        .fold(0, u64::saturating_add)
}
