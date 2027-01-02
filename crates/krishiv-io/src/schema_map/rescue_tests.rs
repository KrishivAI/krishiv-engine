// SPDX-License-Identifier: Apache-2.0
//! Which formats rescue data in the schema mapper. The values are tested
//! with files, in `src/parquet/rescue_tests.rs` and
//! `src/avro/tests/rescue.rs`.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::{ErrorClass, KrishivError};

use super::SchemaMapper;
use crate::avro::AvroFormat;
use crate::format::FileFormat;
use crate::json::JsonFormat;
use crate::options::FormatOptions;
use crate::orc::OrcFormat;
use crate::parquet::ParquetFormat;
use crate::request::ScanRequest;
use crate::rescued::RescuedData;

/// The default options of `format`, with rescued data when `on`.
fn options(format: &dyn FileFormat, on: bool) -> FormatOptions {
    (format.options())
        .parse(
            &std::collections::BTreeMap::new(),
            &krishiv_common::config::Config::new(),
        )
        .unwrap()
        .0
        .with_rescued_data(on.then(|| RescuedData::new("r")))
}

/// The mapper of a file with a text column that the table reads as an `int`.
fn mapper(format: &dyn FileFormat, on: bool) -> Result<SchemaMapper, KrishivError> {
    let one = |t| Arc::new(Schema::new(vec![Field::new("a", t, true)]));
    let req = ScanRequest::all(one(DataType::Int32));
    SchemaMapper::for_read(
        format,
        &req,
        one(DataType::Utf8View),
        one(DataType::Utf8View),
        "f",
        &options(format, on),
    )
}

#[test]
fn parquet_and_avro_rescue_a_mismatch_that_is_an_error_otherwise() {
    for format in [&ParquetFormat as &dyn FileFormat, &AvroFormat] {
        assert!(mapper(format, true).is_ok(), "{}", format.name());
        assert!(mapper(format, false).is_err(), "{}", format.name());
    }
}

#[test]
fn json_rescues_in_its_decoder_and_not_here() {
    assert!(mapper(&JsonFormat, true).is_err());
}

#[test]
fn orc_has_no_rescued_data() {
    let e = mapper(&OrcFormat, true).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(
        e.to_string().contains("rescued data for the orc format"),
        "{e}"
    );
}
