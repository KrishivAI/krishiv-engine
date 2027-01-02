// SPDX-License-Identifier: Apache-2.0
//! The bounds of a data file's geometry and geography columns, as the table spec's "Bounds for
//! Geometry and Geography" gives them: the corners of the values' bounding box, each the X, Y and, when a
//! value has them, Z and M as little-endian doubles (`x:y`, `x:y:z`, `x:y:NaN:m`, `x:y:z:m`).
//!
//! The Parquet writer's statistics have no box (`krishiv-io`'s `parquet/geo.rs`), so the writer collects it
//! from the rows of each file. `NaN` ordinates are skipped; a file without an X or a Y has no bounds, nor
//! has one with a line or polygon in a geography column (`krishiv_types::geo::BoundingBox`). A geography's
//! box never crosses the antimeridian: the spec allows one that does, which would be smaller, never
//! demands it.
//!
//! apache-iceberg 1.12.0 under Spark 4.1 writes counts alone for these columns. Krishiv does not prune
//! by the bounds: it has no predicate they answer (`plan::bounds::decode`).

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch, StructArray};
use arrow_buffer::NullBuffer;
use krishiv_types::arrow::{SPATIAL_WKB_FIELD, is_spatial_struct};
use krishiv_types::geo::{BoundingBox, Corner, SpatialKind};

use crate::plan::MetricsMode;
use crate::plan::file_metrics::FileMetrics;
use crate::plan::types::{IcebergType, SchemaField};

/// The bounding boxes of one data file's columns.
#[derive(Debug, Clone)]
pub(super) struct GeoBounds {
    /// Field id, path and box.
    columns: Vec<(i32, Vec<String>, BoundingBox)>,
}

impl GeoBounds {
    /// Empty boxes for the geometry and geography columns of `fields` whose metrics mode has bounds.
    pub(super) fn new(fields: &[SchemaField], mode: impl Fn(i32) -> MetricsMode) -> Self {
        let columns = fields
            .iter()
            .filter(|f| mode(f.id).trusts_bounds())
            .filter_map(|f| {
                let kind = match f.ty {
                    IcebergType::Geometry => SpatialKind::Geometry,
                    IcebergType::Geography => SpatialKind::Geography,
                    _ => return None,
                };
                Some((f.id, f.path.0.clone(), BoundingBox::new(kind)))
            })
            .collect();
        Self { columns }
    }

    /// Widens the boxes to hold the rows of `batch`, rows of the file.
    pub(super) fn add(&mut self, batch: &RecordBatch) {
        self.columns
            .retain_mut(|(_, path, bounds)| add_column(batch, path, bounds).is_some());
    }

    /// Adds the boxes to the file's metrics.
    pub(super) fn write_to(&self, metrics: &mut FileMetrics) {
        for (id, _, bounds) in &self.columns {
            if let Some((min, max)) = bounds.corners() {
                metrics.lower_bounds.insert(*id, corner_bytes(min));
                metrics.upper_bounds.insert(*id, corner_bytes(max));
            }
        }
    }
}

/// Adds the column at `path` of `batch` to `bounds`; `None` when its box cannot be known.
fn add_column(batch: &RecordBatch, path: &[String], bounds: &mut BoundingBox) -> Option<()> {
    let (top, inner) = path.split_first()?;
    let mut column: &StructArray = batch.column_by_name(top)?.as_struct_opt()?;
    // A value under a null struct is no value, whatever its own validity says.
    let mut valid = column.nulls().cloned();
    for name in inner {
        column = column.column_by_name(name)?.as_struct_opt()?;
        valid = NullBuffer::union(valid.as_ref(), column.nulls());
    }
    if !is_spatial_struct(column.data_type()) {
        return None;
    }
    let wkb = column
        .column_by_name(SPATIAL_WKB_FIELD)?
        .as_binary_view_opt()?;
    for row in 0..wkb.len() {
        if valid.as_ref().is_none_or(|v| v.is_valid(row)) {
            bounds.add(wkb.value(row)).ok()?;
        }
    }
    Some(())
}

/// The spec's serialisation of a bound.
fn corner_bytes(c: Corner) -> Vec<u8> {
    let mut out = [c.x.to_le_bytes(), c.y.to_le_bytes()].concat();
    match (c.z, c.m) {
        (None, None) => {}
        (Some(z), None) => out.extend(z.to_le_bytes()),
        // `NaN` stands for the missing Z.
        (z, Some(m)) => {
            out.extend(z.unwrap_or(f64::NAN).to_le_bytes());
            out.extend(m.to_le_bytes());
        }
    }
    out
}

#[cfg(test)]
#[path = "geo_bounds_tests.rs"]
mod tests;
