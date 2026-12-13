// SPDX-License-Identifier: Apache-2.0
//! The options of the `xml` format (Spark's names) and the name/value pairs
//! the XML reader, writer and inference take.

use std::sync::LazyLock;

use krishiv_common::error::XmlRowTagMissing;

use crate::error::{FormatError, FormatResult};
use crate::options::{FormatOptions, OptionDefault, OptionKind, OptionSchema, OptionSpec};

fn string(name: &'static str, doc: &'static str) -> OptionSpec {
    OptionSpec {
        name,
        kind: OptionKind::String,
        default: OptionDefault::None,
        conf_fallback: None,
        metadata_key: false,
        doc,
    }
}

macro_rules! options {
    ($($spec:expr;)*) => { vec![$($spec),*] };
}

static SPECS: LazyLock<Vec<OptionSpec>> = LazyLock::new(|| {
    options! {
        string("rowTag", "The element that is one row (required to read and write).");
        string("rootTag", "The element that holds the rows of a written file (default ROWS).");
        string("mode", "PERMISSIVE (default), DROPMALFORMED or FAILFAST.");
        string("inferSchema", "Infer column types (default true), else every column is a string.");
        string("samplingRatio", "Fraction of the rows schema inference reads, above 0.");
        string("columnNameOfCorruptRecord", "The column that receives a malformed record's text.");
        string("attributePrefix", "Prefix of attribute names (default `_`).");
        string("valueTag", "The field that holds an element's text next to attributes or children (default `_VALUE`).");
        string("nullValue", "Text read as NULL, and written for a NULL field.");
        string("ignoreSurroundingSpaces", "Trim the values read (default true).");
        string("ignoreNamespace", "Drop namespace prefixes of names.");
        string("excludeAttribute", "Read no attributes.");
        string("prefersDecimal", "Infer decimals for numbers with a fraction.");
        string("dateFormat", "The pattern of DATE values.");
        string("timeFormat", "The pattern of TIME values.");
        string("timestampFormat", "The pattern of TIMESTAMP values.");
        string("timestampNTZFormat", "The pattern of TIMESTAMP_NTZ values.");
        string("timeZone", "The time zone of timestamps without an offset.");
        string("wildcardColName", "Accepted by Spark's XML source; not implemented.");
        string("rowValidationXSDPath", "Accepted by Spark's XML source; not implemented.");
        string("charset", "Accepted by Spark's XML source; not implemented.");
        string("encoding", "Accepted and ignored: files are read and written as UTF-8.");
        string("locale", "The locale of numbers; only en-US is implemented.");
        string("multiLine", "Accepted and without effect.");
        string("useLegacyXMLParser", "Accepted and without effect.");
        string("preferDate", "Accepted and without effect.");
        string("validateName", "Refuse element names that are not XML names when writing (default true).");
        string("indent", "The indent of written elements.");
        string("declaration", "Accepted and without effect.");
        string("arrayElementName", "Accepted by Spark's XML source; not implemented.");
        string("treatEmptyValuesAsNulls", "Accepted by Spark's XML source; not implemented.");
        string("compression", "Accepted by Spark's XML source; not implemented.");
        string("nanValue", "Accepted by Spark's XML source; not implemented.");
        string("positiveInf", "Accepted by Spark's XML source; not implemented.");
        string("negativeInf", "Accepted by Spark's XML source; not implemented.");
    }
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "xml",
    options: SPECS.as_slice(),
});

/// The parsed options a read or write uses.
#[derive(Debug, Clone)]
pub(crate) struct XmlOptions {
    pub row_tag: String,
    pub root_tag: String,
    /// Every option given, by Spark's name.
    pub pairs: Vec<(String, String)>,
    pub drop_malformed: bool,
    pub corrupt_column: String,
}

impl XmlOptions {
    /// The options of a read or write.
    ///
    /// # Errors
    /// `XML_ROW_TAG_MISSING` without `rowTag`.
    pub(crate) fn new(o: &FormatOptions) -> FormatResult<Self> {
        let row_tag = o
            .str("rowTag")
            .ok_or_else(|| {
                FormatError::Other(
                    XmlRowTagMissing {
                        row_tag: "rowTag".to_owned(),
                    }
                    .into(),
                )
            })?
            .to_owned();
        let mut pairs = Vec::new();
        for spec in OPTIONS.options {
            if let Some(v) = o.str(spec.name) {
                pairs.push((spec.name.to_owned(), v.to_owned()));
            }
        }
        let mode = o.str("mode").map(str::to_ascii_uppercase);
        Ok(Self {
            row_tag,
            root_tag: o.str("rootTag").unwrap_or("ROWS").to_owned(),
            drop_malformed: mode.as_deref() == Some("DROPMALFORMED"),
            corrupt_column: o
                .str("columnNameOfCorruptRecord")
                .unwrap_or(krishiv_kernels::json::DEFAULT_CORRUPT_COLUMN)
                .to_owned(),
            pairs,
        })
    }

    /// The pairs of a read: `DROPMALFORMED` read as `PERMISSIVE` (the format
    /// drops the rows), and no sampling ratio (inference only).
    pub(crate) fn read_pairs(&self) -> Vec<(String, String)> {
        self.pairs
            .iter()
            .filter(|(k, _)| k != "samplingRatio" && k != "inferSchema")
            .map(|(k, v)| {
                if k == "mode" && v.eq_ignore_ascii_case("DROPMALFORMED") {
                    (k.clone(), "PERMISSIVE".to_owned())
                } else {
                    (k.clone(), v.clone())
                }
            })
            .collect()
    }
}
