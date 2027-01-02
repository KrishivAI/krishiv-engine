// SPDX-License-Identifier: Apache-2.0
//! The options of the `xml` format (Spark's names) and the name/value pairs
//! the XML reader, writer and inference take.

use std::sync::LazyLock;

use krishiv_common::error::XmlRowTagMissing;

use crate::error::{FormatError, FormatResult};
use crate::options::{
    FormatOptions, ON_BAD_RECORD, OptionDefault, OptionKind, OptionSchema, OptionSpec,
    on_bad_record_spec,
};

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

/// An option read from the session conf `conf` when not given.
fn conf(
    name: &'static str,
    kind: OptionKind,
    default: OptionDefault,
    conf: &'static str,
    doc: &'static str,
) -> OptionSpec {
    OptionSpec {
        name,
        kind,
        default,
        conf_fallback: Some(conf),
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
        on_bad_record_spec();
        string("inferSchema", "Infer column types (default true), else every column is a string.");
        string("samplingRatio", "Fraction of the records schema inference reads: only 1 (the default) is implemented.");
        conf("ignoreCorruptFiles", OptionKind::Bool, OptionDefault::Bool(false), "spark.sql.files.ignoreCorruptFiles", "Inference: skip a file that cannot be decompressed, as the scan does.");
        conf("columnNameOfCorruptRecord", OptionKind::String, OptionDefault::Str("_corrupt_record"), "spark.sql.columnNameOfCorruptRecord", "The column that receives a malformed record's text.");
        string("attributePrefix", "Prefix of attribute names (default `_`).");
        string("valueTag", "The field that holds an element's text next to attributes or children (default `_VALUE`).");
        string("nullValue", "Text read as NULL, and written for a NULL field.");
        string("ignoreSurroundingSpaces", "Trim the values read (default true).");
        string("ignoreNamespace", "Drop namespace prefixes of names.");
        string("excludeAttribute", "Read no attributes, on a read and in schema inference (default false).");
        string("prefersDecimal", "Infer decimals for numbers with a fraction.");
        string("dateFormat", "The pattern of DATE values.");
        string("timeFormat", "The pattern of TIME values.");
        string("timestampFormat", "The pattern of TIMESTAMP values.");
        string("timestampNTZFormat", "The pattern of TIMESTAMP_NTZ values.");
        conf("timeZone", OptionKind::String, OptionDefault::Str("UTC"), "spark.sql.session.timeZone", "The time zone of timestamps without an offset.");
        conf(crate::text::PARSER_POLICY_CONF, OptionKind::String, OptionDefault::Str("CORRECTED"), crate::text::PARSER_POLICY_CONF, "The session's `spark.sql.legacy.timeParserPolicy`: `LEGACY` reads dates and timestamps with `FastDateFormat` patterns, `EXCEPTION` refuses what the old parser read differently.");
        conf("binaryOutputStyle", OptionKind::String, OptionDefault::Str("HEX_DISCRETE"), "spark.sql.binaryOutputStyle", "How a BINARY value prints (UTF-8, BASIC, BASE64, HEX or HEX_DISCRETE).");
        conf(crate::text::TIME_TYPE_CONF, OptionKind::Bool, OptionDefault::Bool(false), crate::text::TIME_TYPE_CONF, "The session's `spark.sql.timeType.enabled`: a TIME column may be read and written.");
        conf(crate::text::TIME_NANOS_CONF, OptionKind::Bool, OptionDefault::Bool(true), crate::text::TIME_NANOS_CONF, "The session's `krishiv.io.text.timeNanos` (from its Spark profile): true answers as Spark 4.3, false as 4.2 (a TIME keeps six fraction digits).");
        conf(crate::text::SECOND_OFFSETS_CONF, OptionKind::Bool, OptionDefault::Bool(true), crate::text::SECOND_OFFSETS_CONF, "The session's `krishiv.io.text.secondOffsets` (from its Spark profile): the default `timestampFormat` of a write keeps the seconds of a zone offset.");
        conf(crate::text::TIME_INFER_CONF, OptionKind::Bool, OptionDefault::Bool(true), crate::text::TIME_INFER_CONF, "The session's `krishiv.io.text.inferTime` (from its Spark profile): inference may give `TIME` (Spark 4.3).");
        crate::text::java_charsets_spec(crate::text::JAVA_CHARSETS_CONF);
        crate::text::java_charsets_spec(crate::text::LEGACY_JAVA_CHARSETS_CONF);
        crate::text::compression_suffixes_spec();
        conf(CASE_SENSITIVE, OptionKind::Bool, OptionDefault::Bool(false), "spark.sql.caseSensitive", "The session's `spark.sql.caseSensitive`: a read and schema inference keep names that differ only in case apart.");
        string("wildcardColName", "The field, a STRING (the last match) or ARRAY<STRING> (all), that receives the child elements no field read names (default `xs_any`, matched exactly).");
        string("rowValidationXSDPath", "Accepted by Spark's XML source; not implemented.");
        string("charset", "Alias of `encoding`.");
        string("encoding", "The charset of a write (UTF-8, ISO-8859-1, US-ASCII); a read follows the file's XML declaration (or a byte order mark), else this option, else UTF-8.");
        string("locale", "The locale of numbers; only en-US is implemented.");
        string("multiLine", "Accepted and without effect: a file is always read whole, record by record.");
        string("useLegacyXMLParser", "Accepted and without effect.");
        string("preferDate", "Accepted and without effect.");
        string("validateName", "Refuse element names that are not XML names when writing (default true).");
        string("indent", "The indent of written elements.");
        string("declaration", "Write: the text of the XML declaration (`version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"` by default); empty writes none.");
        string("arrayElementName", "Write: the element of an array directly inside an array (default `item`).");
        string("treatEmptyValuesAsNulls", "Accepted and without effect, as in Spark.");
        string("compression", "Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy. A compressed file is read by its suffix.");
        string("codec", "Alias of `compression`.");
        string("singleVariantColumn", "Accepted by Spark's XML source; not implemented.");
        string("nanValue", "Accepted and without effect, as in Spark.");
        string("positiveInf", "Accepted and without effect, as in Spark.");
        string("negativeInf", "Accepted and without effect, as in Spark.");
    }
});

pub(super) static OPTIONS: LazyLock<OptionSchema> = LazyLock::new(|| OptionSchema {
    format: "xml",
    options: SPECS.as_slice(),
});

/// The session's case rule. Its name is Krishiv's own, so an option written as
/// `spark.sql.caseSensitive` is ignored, as Spark ignores it.
const CASE_SENSITIVE: &str = "krishiv.io.xml.caseSensitive";

/// How malformed records are handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Permissive,
    DropMalformed,
    FailFast,
}

/// The names the format reads itself (or takes from the session): they never
/// go to the XML reader and writer.
const FORMAT_ONLY: [&str; 10] = [
    "charset",
    "encoding",
    "compression",
    "codec",
    "declaration",
    "timeZone",
    "binaryOutputStyle",
    "singleVariantColumn",
    "rootTag",
    ON_BAD_RECORD,
];

/// The parsed options a read or write uses.
#[derive(Debug, Clone)]
pub(crate) struct XmlOptions {
    pub row_tag: String,
    pub root_tag: String,
    /// The attributes of a written root element, from `rootTag="name a='b'"`.
    pub root_attributes: Vec<(String, String)>,
    /// The options for the XML reader, writer and inference, by Spark's name.
    pub pairs: Vec<(String, String)>,
    pub mode: Mode,
    pub corrupt_column: String,
    pub ignore_namespace: bool,
}

fn bad(option: &str, value: &str, reason: &str) -> FormatError {
    FormatError::Other(crate::text::invalid_option("xml", option, value, reason))
}

fn no_brackets(option: &str, value: &str) -> FormatResult<()> {
    // Spark refuses a leading `<` or a trailing `>` only.
    if value.starts_with('<') || value.ends_with('>') {
        return Err(bad(
            option,
            value,
            "must not start with `<` or end with `>`",
        ));
    }
    Ok(())
}

impl XmlOptions {
    /// The options of a read (`write` false) or a write.
    ///
    /// # Errors
    /// `XML_ROW_TAG_MISSING` without `rowTag`; an option Spark refuses (an
    /// empty `rowTag`, a leading `<` or trailing `>` in a tag or the declaration, an empty
    /// `attributePrefix` on a write) or this format does not implement
    /// (`singleVariantColumn`, a `samplingRatio` below 1).
    pub(crate) fn new(o: &FormatOptions, write: bool) -> FormatResult<Self> {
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
            .trim()
            .to_owned();
        if row_tag.is_empty() {
            return Err(bad("rowTag", "", "must not be empty"));
        }
        no_brackets("rowTag", &row_tag)?;
        if o.str("singleVariantColumn").is_some() {
            return Err(FormatError::Other(crate::error::unsupported(
                "the XML option singleVariantColumn",
            )));
        }
        if let Some(r) = o.str("samplingRatio") {
            let one = r.trim().parse::<f64>().is_ok_and(|v| v == 1.0);
            if !one {
                return Err(FormatError::Other(crate::error::unsupported(format!(
                    "the XML option samplingRatio={r}: inference reads every record (only 1 is implemented)"
                ))));
            }
        }
        if let Some(d) = o.str("declaration") {
            no_brackets("declaration", d)?;
        }
        let (root_tag, root_attributes) = match o.str("rootTag") {
            None => ("ROWS".to_owned(), Vec::new()),
            Some(r) => {
                no_brackets("rootTag", r)?;
                // A read does not split it: Spark ignores one only a writer
                // would refuse.
                if write {
                    // Spark's writer splits it in the write task.
                    root(r).map_err(|e| match e {
                        FormatError::Other(e) => FormatError::WriteFailed(e.to_string()),
                        e => e,
                    })?
                } else {
                    (r.to_owned(), Vec::new())
                }
            }
        };
        if write && o.str("attributePrefix") == Some("") {
            return Err(bad("attributePrefix", "", "must not be empty"));
        }
        let mut pairs = Vec::new();
        for spec in OPTIONS.options {
            if spec.name.contains('.')
                || FORMAT_ONLY.contains(&spec.name)
                || spec.name == "samplingRatio"
            {
                continue;
            }
            if let Some(v) = o.str(spec.name) {
                // `en-US` is the one locale implemented, and Spark's default.
                if spec.name == "locale" && v.trim().replace('_', "-").eq_ignore_ascii_case("en-US")
                {
                    continue;
                }
                // `rowTag` goes on as it was validated: trimmed.
                let v = if spec.name == "rowTag" { &row_tag } else { v };
                pairs.push((spec.name.to_owned(), v.to_owned()));
            }
        }
        if o.bool(CASE_SENSITIVE).unwrap_or(false) {
            pairs.push(("spark.sql.caseSensitive".to_owned(), "true".to_owned()));
        }
        let mode = match o.str("mode").map(str::to_ascii_uppercase).as_deref() {
            Some("DROPMALFORMED") => Mode::DropMalformed,
            Some("FAILFAST") => Mode::FailFast,
            _ => Mode::Permissive,
        };
        let ignore_namespace = o
            .str("ignoreNamespace")
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
        Ok(Self {
            row_tag,
            root_tag,
            root_attributes,
            mode,
            corrupt_column: o
                .str("columnNameOfCorruptRecord")
                .unwrap_or(krishiv_kernels::json::DEFAULT_CORRUPT_COLUMN)
                .to_owned(),
            ignore_namespace,
            pairs,
        })
    }

    /// The pairs of a write: what a read or inference takes alone (the corrupt
    /// column, the parse mode, `inferSchema`) left out.
    pub(crate) fn write_pairs(&self) -> Vec<(String, String)> {
        self.pairs
            .iter()
            .filter(|(k, _)| {
                !matches!(
                    k.as_str(),
                    "columnNameOfCorruptRecord" | "mode" | "inferSchema"
                )
            })
            .cloned()
            .collect()
    }

    /// The pairs of a read: `DROPMALFORMED` read as `PERMISSIVE` (the format
    /// drops the rows), and no `inferSchema` (inference only).
    pub(crate) fn read_pairs(&self) -> Vec<(String, String)> {
        self.pairs
            .iter()
            .filter(|(k, _)| k != "inferSchema")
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

#[cfg(test)]
pub(super) fn root_for_tests(text: &str) -> FormatResult<(String, Vec<(String, String)>)> {
    root(text)
}

/// `rootTag` split as Spark's writer splits it: the name, then one
/// `name=value` for each single space, with every quote taken out of a value.
/// Trailing empty pieces are dropped, as Java's `split` drops them.
fn root(text: &str) -> FormatResult<(String, Vec<(String, String)>)> {
    fn pieces(text: &str, at: char) -> Vec<&str> {
        let mut out: Vec<&str> = text.split(at).collect();
        while out.last().is_some_and(|p| p.is_empty()) {
            out.pop();
        }
        out
    }
    let tokens = pieces(text, ' ');
    let Some((name, rest)) = tokens.split_first().filter(|(n, _)| !n.is_empty()) else {
        return Err(bad("rootTag", text, "must name an element"));
    };
    let mut attributes: Vec<(String, String)> = Vec::new();
    for token in rest {
        let pair = pieces(token, '=');
        let [key, value] = pair.as_slice() else {
            return Err(bad("rootTag", text, "an attribute must be name=value"));
        };
        let value = value.replace(['\'', '"'], "");
        match attributes.iter_mut().find(|(k, _)| k == key) {
            Some(a) => a.1 = value,
            None => attributes.push(((*key).to_owned(), value)),
        }
    }
    Ok(((*name).to_owned(), attributes))
}
