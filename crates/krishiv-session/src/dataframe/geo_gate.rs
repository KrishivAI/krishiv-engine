// SPDX-License-Identifier: Apache-2.0
//! The write gate for spatial columns (P2-T181): a child of `dataframe` so `dataframe.rs` does not
//! grow (`cargo xtask file-size`).

use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, UnsupportedDataTypeForDatasource,
};
use krishiv_types::{DataType, Srid};

/// Parquet holds a geometry or geography, at any depth, as a WKB column with a logical type
/// (`krishiv-io` `parquet/geo.rs`). Any other format is refused rather than given the
/// `{srid, wkb}` struct Spark cannot read. `GEOMETRY(ANY)` / `GEOGRAPHY(ANY)`, at any depth, has
/// no CRS to write: refused here, before a dry check passes or an overwrite drops the existing
/// table.
///
/// # Errors
/// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` for a column that is or holds an ANY-SRID type in
/// Parquet, `KRISHIV_UNSUPPORTED_FEATURE` for a spatial column in any other format.
pub(super) fn check(
    output: &[krishiv_plan::BoundColumn],
    format: &str,
) -> Result<(), KrishivError> {
    if format.eq_ignore_ascii_case("parquet") {
        return match output.iter().find(|c| holds_any_srid(&c.data_type)) {
            Some(c) => Err(UnsupportedDataTypeForDatasource {
                format: "Parquet".to_owned(),
                column_name: format!("`{}`", c.name),
                column_type: format!("\"{}\"", c.data_type.sql()),
            }
            .into()),
            None => Ok(()),
        };
    }
    if output
        .iter()
        .any(|c| krishiv_types::geo::holds_spatial(&c.data_type))
    {
        return Err(KrishivUnsupportedFeature {
            feature: "writing GEOMETRY or GEOGRAPHY columns to files".to_owned(),
        }
        .into());
    }
    Ok(())
}

/// Whether `t` is, or holds anywhere inside it, a spatial type without a fixed SRID.
fn holds_any_srid(t: &DataType) -> bool {
    match t {
        DataType::Geometry { srid } | DataType::Geography { srid } => *srid == Srid::Any,
        DataType::Array(a) => holds_any_srid(a.element_type()),
        DataType::Map(m) => holds_any_srid(m.key_type()) || holds_any_srid(m.value_type()),
        DataType::Struct(s) => s.fields().iter().any(|f| holds_any_srid(f.data_type())),
        _ => false,
    }
}
