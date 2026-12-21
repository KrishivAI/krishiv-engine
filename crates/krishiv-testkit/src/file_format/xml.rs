// SPDX-License-Identifier: Apache-2.0
//! The XML format's fixture for the conformance suite.
//!
//! XML is read with the table's schema (it carries none), so the suite's
//! evolution check applies only to the flat renames it supports. The fixture
//! sets the options that make a round trip exact: the row tag Spark requires,
//! timestamps with microseconds and no white-space trimming.

use std::sync::Arc;

use arrow_schema::DataType;
use krishiv_io::FileFormat;
use krishiv_io::xml_format::XmlFormat;

use super::FormatFixture;

/// The XML format's fixture (see the module docs).
#[derive(Debug, Clone, Copy, Default)]
pub struct XmlFixture;

fn opt(k: &str, v: &str) -> (String, String) {
    (k.to_owned(), v.to_owned())
}

impl FormatFixture for XmlFixture {
    fn format(&self) -> Arc<dyn FileFormat> {
        Arc::new(XmlFormat)
    }

    fn options(&self) -> Vec<(String, String)> {
        vec![
            opt("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
            opt("timestampNTZFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"),
            opt("rowTag", "row"),
            opt("ignoreSurroundingSpaces", "false"),
        ]
    }

    fn unit_rows(&self, _rows: usize) -> Vec<(String, String)> {
        Vec::new()
    }

    fn footerless(&self) -> bool {
        true
    }

    fn holds_nul(&self) -> bool {
        false
    }

    fn supports(&self, dt: &DataType) -> bool {
        // Nested values and binary have no flat round trip here, and a void
        // column is refused on read (`from_xml` with a field of type Null).
        !matches!(
            dt,
            DataType::Null
                | DataType::Struct(_)
                | DataType::List(_)
                | DataType::Map(..)
                | DataType::Binary
                | DataType::BinaryView
                | DataType::LargeBinary
        )
    }
}
