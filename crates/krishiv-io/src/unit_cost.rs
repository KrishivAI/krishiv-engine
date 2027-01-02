// SPDX-License-Identifier: Apache-2.0
//! What decoding each unit of a file holds, from the file's metadata alone.

use crate::error::Result;
use crate::format::{FileFormat, MetadataNeeds, Step, UnitPlan};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::FormatOptions;
use crate::request::ScanRequest;
use crate::schema_map::SchemaMapper;

/// The bytes a decoder holds for one unit, for the columns it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UnitCost {
    /// The columns' bytes in the file.
    pub stored: u64,
    /// The columns' pages without compression; 0 if the format does not say.
    pub uncompressed: u64,
    /// Decompressed pages and the batch being built
    /// ([`Decoder::next_decode_bytes`](crate::Decoder::next_decode_bytes)).
    pub decoding: u64,
    /// Bytes between the columns that a read takes along
    /// ([`IoContext::request_bytes`]).
    pub gaps: u64,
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
        let skipping = if filtered { self.page_skipping } else { 0 };
        [self.decoding, self.gaps, self.rewritten, skipping]
            .into_iter()
            .fold(self.stored, u64::saturating_add)
    }
}

/// The cost of every unit of `file` that has rows, with the unit's index,
/// for the columns of the table-level request `req`. Its predicate is not
/// used: [`UnitCost::page_skipping`] has what one may add. Reads the file's
/// metadata and no data.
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
    let weights = meta.unit_weights(&req.projection);
    let mut costs = Vec::with_capacity(planned.units.len());
    for unit in planned.units.into_iter().filter(|u| u.rows > 0) {
        let index = unit.index;
        let alone = UnitPlan {
            units: vec![unit],
            owned: 1,
            pruned_by_statistics: 0,
        };
        let mut cost = UnitCost::default();
        // Without a column to read there is nothing to hold.
        if !req.projection.is_empty() {
            let mut decoder = format
                .open(io, std::sync::Arc::clone(&meta), alone, &req, o)
                .await
                .map_err(|e| e.into_error(&path))?;
            if let Some(weight) = weights.get(index) {
                cost.uncompressed = weight.uncompressed;
                cost.page_skipping = weight.page_skipping;
            }
            if let Step::NeedData(ranges) = decoder.step().map_err(|e| e.into_error(&path))? {
                cost.stored = ranges
                    .iter()
                    .fold(0, |n, r| n.saturating_add(r.end.saturating_sub(r.start)));
                cost.gaps = io.request_bytes(file, &ranges).saturating_sub(cost.stored);
                cost.decoding = decoder.next_decode_bytes() as u64;
                cost.rewritten = decoder.rewrite_bytes() as u64;
            }
        }
        costs.push((index, cost));
    }
    Ok(costs)
}
