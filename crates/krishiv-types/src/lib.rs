// SPDX-License-Identifier: Apache-2.0
//! Spark data types, DDL parsing and the Arrow-backed `Batch`: the types the session and UDF APIs speak.
//!
//! [`DataType`] models Spark SQL data types with Spark's renderings
//! (`simpleString`, `catalogString`, `sql`, `typeName`, `json`), maps them to and from
//! Arrow ([`arrow`]), and parses Spark DDL type strings ([`parse_data_type`]).
//! [`batch::Batch`] is the engine's unit of data: Arrow columns plus row weights.

#![forbid(unsafe_code)]

pub mod arrow;
pub mod bad_record;
pub mod batch;
pub mod calendar;
mod collation;
mod data_type;
mod ddl;
pub mod error;
pub mod geo;
pub mod interval;
pub mod interval_parse;
mod json;
mod name_fold;
mod nested;
mod srs;
pub mod stream;
pub mod variant;

pub use collation::{CatalogEntry, Collation, CollationFamily};
pub use data_type::{
    DataType, DayTimeField, DecimalStorage, DecimalType, Srid, TypeGrammar, YearMonthField,
};
pub use ddl::{parse_data_type, parse_data_type_in, parse_data_type_with};
pub use json::parse_metadata;
pub use name_fold::{NAME_FOLD_VERSION, fold_name};
pub use nested::{
    ArrayType, MapType, Metadata, StructField, StructType, UdtType, equals_ignore_case,
};

#[cfg(test)]
mod tests;
