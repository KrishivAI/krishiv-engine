// SPDX-License-Identifier: Apache-2.0
//! XML documents into structs and back: the record reader, converter, writer and schema inference
//! behind `from_xml`, `to_xml` and `schema_of_xml` (`krishiv-functions` binds them; the XML data source reads files through
//! the same code).
//!
//! The model is Spark's XML data source: the text of `from_xml` is one XML
//! document whose root element is the row (its name is not checked, so
//! `rowTag` does not select anything); attributes read as fields named
//! `attributePrefix` + name (default `_`), the text of an element that also
//! has attributes or children as the field named `valueTag` (default
//! `_VALUE`), repeated children as an array, and an element with attributes
//! or children read as a `MAP<STRING, T>` as one entry per attribute and
//! child. Field names match without regard to case. A value that does not
//! convert is NULL (`PERMISSIVE`) or fails the call (`FAILFAST`); text that is
//! not well-formed XML gives a row of NULLs. `to_xml` writes the inverse:
//! NULL fields are left out, an array writes one element per item, and
//! `indent` (default four spaces) pretty-prints.
//!
//! `schema_of_xml` infers the type of every element (see [`schema_of_xml_ddl`]).
//!
//! Where this differs from Spark, on purpose:
//! * A document nested deeper than `MAX_DEPTH` (1,000 elements) is not read:
//!   it is malformed (a row of NULLs, or the `_corrupt_record` schema). Spark
//!   has no limit; here every pass over a document recurses, so the bound
//!   keeps a hostile column value from overflowing the stack. A record of
//!   more than 4,000,000 elements is malformed too. (The `xpath` family
//!   raises an error where this reader gives a malformed record.)
//! * `to_xml` refuses a name that is not an XML name or a character XML 1.0
//!   cannot hold with `KRISHIV_UNSUPPORTED_FEATURE` (Spark raises a raw
//!   `XMLStreamException`); `validateName=false` writes names unchecked.
//! * Options of Spark's XML source that this module does not implement are
//!   `KRISHIV_UNSUPPORTED_FEATURE` naming the function and option; names
//!   Spark does not know are ignored, as in Spark, and so are `declaration`
//!   and `encoding`, which only matter when files are written.
//! * A DTD is never read: a custom entity makes the document malformed.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder, Float64Builder, Int8Builder,
    Int16Builder, Int32Builder, Int64Builder, LargeStringBuilder, StringBuilder, StringViewBuilder,
    Time64NanosecondBuilder, TimestampMicrosecondBuilder, TimestampNanosecondBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time64NanosecondType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, MapArray, StructArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use krishiv_common::error::{ErrorClass, InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::csv::{ConvError, Converter, FieldKind, Val};
use krishiv_kernels::datetime_pattern::{DateTimePattern, ExceptionCheck, Purpose, Zone};
use krishiv_kernels::error::KernelError;
use krishiv_kernels::text::{
    java_decimal_string, java_double_string, java_float_string32, option_get_bool,
    option_to_boolean, spark_string_to_timestamp, spark_string_to_timestamp_ntz,
    timestamp_nanos_of, timestamp_string_sub_micros,
};
use quick_xml::Reader;
use quick_xml::events::Event;

/// How a malformed row is handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Permissive,
    FailFast,
}

/// XML source options (lower case) that Spark defines and this module does not
/// implement.
const UNIMPLEMENTED: &[&str] = &[
    "treatemptyvaluesasnulls",
    "rowvalidationxsdpath",
    "arrayelementname",
    "nanvalue",
    "positiveinf",
    "negativeinf",
    "compression",
];

/// Options of both functions, resolved once at bind.
struct Opts {
    mode: Mode,
    attribute_prefix: String,
    value_tag: String,
    /// `from_xml`: the column that receives a malformed record's text.
    corrupt_column: String,
    row_tag: String,
    /// Text reading as NULL (`from_xml`), or written for a NULL field
    /// (`to_xml`, when the option is given).
    null_value: Option<String>,
    ignore_surrounding_spaces: bool,
    /// `to_xml` indent: `None` is the default (four spaces).
    indent: Option<String>,
    /// `schema_of_xml`: infer types from the text (default) or read strings.
    infer_schema: bool,
    /// `schema_of_xml`: a time text infers `TIME(6)` (`spark.sql.timeType.enabled`, Spark 4.3 on).
    time_type: bool,
    /// `schema_of_xml`: infer decimals for numbers with a fraction.
    prefers_decimal: bool,
    /// `schema_of_xml`: ignore attributes (an element with attributes and a text is its text).
    exclude_attribute: bool,
    /// `schema_of_xml`: element and attribute names lose their namespace prefix (`ns:a` is `a`).
    ignore_namespace: bool,
    /// `to_xml`: refuse element and attribute names that are not XML names.
    validate_name: bool,
    date: Option<DateTimePattern>,
    time: Option<DateTimePattern>,
    timestamp: Option<DateTimePattern>,
    ntz: Option<DateTimePattern>,
}

impl Opts {
    fn parse(pairs: &[(String, String)], func: &str, legacy: bool) -> Result<Self, KrishivError> {
        let mut o = Self {
            mode: Mode::Permissive,
            attribute_prefix: "_".to_owned(),
            value_tag: "_VALUE".to_owned(),
            corrupt_column: krishiv_kernels::json::DEFAULT_CORRUPT_COLUMN.to_owned(),
            row_tag: "ROW".to_owned(),
            null_value: None,
            ignore_surrounding_spaces: true,
            indent: None,
            infer_schema: true,
            time_type: false,
            prefers_decimal: false,
            exclude_attribute: false,
            ignore_namespace: false,
            validate_name: true,
            date: None,
            time: None,
            timestamp: None,
            ntz: None,
        };
        let purpose = if func == "to_xml" {
            Purpose::Format
        } else {
            Purpose::Parse
        };
        let pattern = |v: &str, name: &str| -> Result<DateTimePattern, KrishivError> {
            datetime_option_as(v, func, name, purpose)
        };
        // Under LEGACY these two are Spark's lenient `FastDateFormat`.
        let fast_or = |v: &str, name: &str| -> Result<DateTimePattern, KrishivError> {
            if legacy {
                Ok(DateTimePattern::new_fast(v))
            } else {
                pattern(v, name)
            }
        };
        for (k, v) in pairs {
            let lower = k.to_ascii_lowercase();
            match lower.as_str() {
                "mode" => {
                    o.mode = match v.to_ascii_uppercase().as_str() {
                        "FAILFAST" => Mode::FailFast,
                        "DROPMALFORMED" => {
                            return Err(krishiv_common::error::ParseModeUnsupported {
                                func_name: format!("`{func}`"),
                                mode: "DROPMALFORMED".to_owned(),
                            }
                            .into());
                        }
                        // PERMISSIVE, and a name Spark does not know (it logs a
                        // warning and reads PERMISSIVE).
                        _ => Mode::Permissive,
                    };
                }
                "attributeprefix" => o.attribute_prefix = v.clone(),
                "valuetag" => {
                    if v.is_empty() {
                        return Err(unsupported(
                            func,
                            "an empty valueTag (Spark: 'valueTag' option should not be empty string)",
                        ));
                    }
                    o.value_tag = v.clone();
                }
                "rowtag" => o.row_tag = v.clone(),
                "nullvalue" => o.null_value = Some(v.clone()),
                "ignoresurroundingspaces" => {
                    o.ignore_surrounding_spaces = option_get_bool("ignoreSurroundingSpaces", v)?;
                }
                "indent" => o.indent = Some(v.clone()),
                "dateformat" => o.date = Some(fast_or(v, "dateFormat")?),
                "timeformat" => o.time = Some(pattern(v, "timeFormat")?),
                "timestampformat" => o.timestamp = Some(fast_or(v, "timestampFormat")?),
                "timestampntzformat" => o.ntz = Some(pattern(v, "timestampNTZFormat")?),
                // Accepted and ignored: they select or label input this
                // function does not read, or change nothing it writes.
                "declaration" | "encoding" => {}
                "inferschema" => o.infer_schema = option_get_bool("inferSchema", v)?,
                "prefersdecimal" => {
                    o.prefers_decimal = option_to_boolean("XML", "prefersDecimal", v)?;
                }
                // Read by the schema inference only: `from_xml` would have to skip attributes too.
                "excludeattribute" if func == "schema_of_xml" => {
                    o.exclude_attribute = option_get_bool("excludeAttribute", v)?;
                }
                // `samplingRatio` must be a number above 0 (Spark: `requirement failed: samplingRatio (x) should be greater than 0`).
                "samplingratio" if func == "schema_of_xml" => match v.trim().parse::<f64>() {
                    Ok(r) if r > 0.0 && r.is_finite() => {}
                    _ => {
                        return Err(unsupported(
                            func,
                            &format!("samplingRatio {v} (it must be a number above 0)"),
                        ));
                    }
                },
                // Accepted by Spark's XML source and without effect on an inferred schema (Spark 4.2.0 run).
                "columnnameofcorruptrecord" | "wildcardcolname" | "charset"
                    if func == "schema_of_xml" => {}
                // `locale` changes how numbers are inferred (`1,5` is a decimal in `de-DE`): only the default is implemented.
                "locale"
                    if func == "schema_of_xml"
                        && v.trim().replace('_', "-").eq_ignore_ascii_case("en-US") => {}
                "columnnameofcorruptrecord" if func == "from_xml" => {
                    o.corrupt_column = v.clone();
                }
                "samplingratio"
                | "columnnameofcorruptrecord"
                | "wildcardcolname"
                | "charset"
                | "locale" => return Err(unsupported(func, &format!("option {k}"))),
                // Spark reads these with `getBool` when it builds `XmlOptions`,
                // so a value that is not a boolean fails as it does there.
                // `false` is Spark's default and accepted; `true` is not
                // implemented outside the schema inference and is refused.
                "ignorenamespace" => o.ignore_namespace = option_get_bool("ignoreNamespace", v)?,
                // `false` is Spark's default and accepted; `true` is not
                // implemented outside the schema inference and is refused.
                "excludeattribute" => {
                    if option_get_bool("excludeAttribute", v)? {
                        return Err(unsupported(func, &format!("option {k}")));
                    }
                }
                // Read and without effect here (one record per value; one
                // parser), checked as Spark's `toBoolean` reads them.
                "multiline" => {
                    option_to_boolean("XML", "multiLine", v)?;
                }
                "uselegacyxmlparser" => {
                    option_to_boolean("XML", "useLegacyXMLParser", v)?;
                }
                // `XmlOptions.preferDate`: never read under LEGACY.
                "preferdate" if !legacy => {
                    option_get_bool("preferDate", v)?;
                }
                "validatename" => o.validate_name = option_get_bool("validateName", v)?,
                // Names Spark's XML source defines and this module does not
                // implement: refused, not silently ignored.
                name if UNIMPLEMENTED.contains(&name) => {
                    return Err(unsupported(func, &format!("option {k}")));
                }
                // Spark ignores names it does not know.
                _ => {}
            }
        }
        if legacy && func == "from_xml" {
            // `XmlOptions` under LEGACY: Spark's default patterns are explicit.
            o.date
                .get_or_insert_with(|| DateTimePattern::new_fast("yyyy-MM-dd"));
            o.timestamp
                .get_or_insert_with(|| DateTimePattern::new_fast("yyyy-MM-dd'T'HH:mm:ss.SSSXXX"));
        }
        Ok(o)
    }
}

/// A datetime pattern option, with `func` and the option named in an unsupported-feature error.
fn datetime_option_as(
    pattern: &str,
    func: &str,
    option: &str,
    purpose: Purpose,
) -> Result<DateTimePattern, KrishivError> {
    DateTimePattern::new(pattern, purpose).map_err(|e| {
        if e.error_class() == ErrorClass::KrishivUnsupportedFeature {
            KrishivUnsupportedFeature {
                feature: format!("{func} with option {option}"),
            }
            .into()
        } else {
            e
        }
    })
}

fn unsupported(func: &str, what: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!("{func} with {what}"),
    }
    .into()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

// ---------------------------------------------------------------------------
// A parsed element tree.
// ---------------------------------------------------------------------------

/// One element: its attributes, child elements, own text and raw content.
#[derive(Debug, Default)]
struct Elem {
    name: String,
    attrs: Vec<(String, String)>,
    children: Vec<Elem>,
    /// The element's own text (character data and entity references).
    text: String,
    /// The raw text between the start and end tags.
    inner: (usize, usize),
}

/// A name without its namespace prefix (`ns:a` is `a`), for `ignoreNamespace`.
fn local_name(n: &str) -> &str {
    n.rsplit_once(':').map_or(n, |(_, l)| l)
}

/// The deepest element nesting read. Spark has no limit; a deeper document is
/// treated as not well-formed so that no recursion over it can overflow the
/// stack.
const MAX_DEPTH: usize = 1000;

/// The most elements one record may hold; a record with more is malformed (an `Elem` is about 112 bytes).
const MAX_ELEMENTS: usize = 4_000_000;

/// The root element of `text`, or `None` when it is not a well-formed
/// document with an element.
fn parse_document(text: &str) -> Option<Elem> {
    parse_document_with(text, MAX_ELEMENTS)
}

/// [`parse_document`] with a limit of `max_elements` elements.
fn parse_document_with(text: &str, max_elements: usize) -> Option<Elem> {
    let mut reader = Reader::from_str(text);
    reader.config_mut().trim_text(false);
    let mut stack: Vec<(Elem, usize)> = Vec::new();
    let mut root: Option<Elem> = None;
    let mut elements = 0usize;
    loop {
        let before = usize::try_from(reader.buffer_position()).ok()?;
        let event = reader.read_event().ok()?;
        let after = usize::try_from(reader.buffer_position()).ok()?;
        if matches!(event, Event::Start(_) | Event::Empty(_)) {
            elements += 1;
            if elements > max_elements {
                return None;
            }
        }
        match event {
            Event::Start(e) => {
                if stack.len() >= MAX_DEPTH {
                    return None;
                }
                stack.push((start_elem(&e)?, after));
            }
            Event::Empty(e) => {
                let elem = start_elem(&e)?;
                match stack.last_mut() {
                    Some((parent, _)) => parent.children.push(elem),
                    None => {
                        root = Some(elem);
                        break;
                    }
                }
            }
            Event::End(_) => {
                let (mut elem, start) = stack.pop()?;
                text.get(start..before)?;
                elem.inner = (start, before);
                match stack.last_mut() {
                    Some((parent, _)) => parent.children.push(elem),
                    None => {
                        // Whatever follows the root element is not read.
                        root = Some(elem);
                        break;
                    }
                }
            }
            Event::Text(t) => {
                if let Some((elem, _)) = stack.last_mut() {
                    elem.text.push_str(&t.decode().ok()?);
                }
            }
            Event::CData(c) => {
                if let Some((elem, _)) = stack.last_mut() {
                    elem.text.push_str(&c.decode().ok()?);
                }
            }
            Event::GeneralRef(r) => {
                if let Some((elem, _)) = stack.last_mut() {
                    let resolved = if r.is_char_ref() {
                        r.resolve_char_ref().ok()??.to_string()
                    } else {
                        match r.decode().ok()?.as_ref() {
                            "lt" => "<".to_owned(),
                            "gt" => ">".to_owned(),
                            "amp" => "&".to_owned(),
                            "quot" => "\"".to_owned(),
                            "apos" => "'".to_owned(),
                            _ => return None,
                        }
                    };
                    elem.text.push_str(&resolved);
                }
            }
            Event::Eof => break,
            Event::Comment(_) | Event::Decl(_) | Event::PI(_) | Event::DocType(_) => {}
        }
    }
    if stack.is_empty() { root } else { None }
}

fn start_elem(e: &quick_xml::events::BytesStart<'_>) -> Option<Elem> {
    let mut attrs = Vec::new();
    for a in e.attributes() {
        let a = a.ok()?;
        attrs.push((
            String::from_utf8(a.key.as_ref().to_vec()).ok()?,
            a.normalized_value(quick_xml::XmlVersion::Implicit1_0)
                .ok()?
                .into_owned(),
        ));
    }
    Some(Elem {
        name: String::from_utf8(e.name().as_ref().to_vec()).ok()?,
        attrs,
        ..Elem::default()
    })
}

// ---------------------------------------------------------------------------
// Reading: element tree to values.
// ---------------------------------------------------------------------------

/// A converted value.
#[derive(Debug, Clone)]
enum V {
    Null,
    Leaf(Val),
    List(Vec<V>),
    Struct(Vec<V>),
    Map(Vec<(String, V)>),
}

/// The `timeParserPolicy=EXCEPTION` check of a reader's options `pairs` (the last of a name,
/// case ignored).
fn exception_check(pairs: &[(String, String)]) -> ExceptionCheck {
    let named = |key: &str| {
        pairs
            .iter()
            .rev()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.as_str())
    };
    ExceptionCheck::new(
        named("dateFormat"),
        named("timestampFormat"),
        named("timestampNTZFormat"),
    )
}

/// `from_xml` under `timeParserPolicy=EXCEPTION`.
struct Exception {
    /// The legacy formatters a datetime text nothing read is checked against.
    check: ExceptionCheck,
    /// XML's default date read (no `dateFormat`) is the strict `yyyy-MM-dd`: a text it refuses
    /// is checked even where the lenient grammar reads a prefix (Spark 4.2.1 run: `2020-1-1`,
    /// `2020-01-01 10:00:61` and `2020-01-01T10:00:00.000+00:00` raise).
    strict_date: DateTimePattern,
}

/// What reading a document needs.
struct Reading<'a> {
    o: &'a Opts,
    conv: Converter<'a>,
    /// `timeParserPolicy=EXCEPTION`.
    exception: Option<&'a Exception>,
    zone: &'a dyn TimeZoneRules,
    today: i32,
    /// `spark.sql.binaryOutputStyle`: a `BINARY` field's text is read back as the style prints it.
    binary: krishiv_kernels::binary_style::BinaryStyle,
    /// Spark 4.1+ reads a `BINARY` field back; 4.0.x has no such case (every text is a miss).
    binary_readable: bool,
    /// The lower-cased name index of each wide struct (by where its fields are), built once per reader.
    names: std::cell::RefCell<HashMap<usize, std::rc::Rc<HashMap<String, usize>>>>,
}

/// `name` in ASCII lower case, borrowed when it already is.
fn lower(name: &str) -> std::borrow::Cow<'_, str> {
    if name.bytes().any(|b| b.is_ascii_uppercase()) {
        std::borrow::Cow::Owned(name.to_ascii_lowercase())
    } else {
        std::borrow::Cow::Borrowed(name)
    }
}

impl Reading<'_> {
    /// A text as a value of `field`'s type; sets `bad` when it does not convert.
    fn leaf(&self, field: &Field, raw: &str, bad: &mut bool) -> Result<V, KrishivError> {
        let dt = field.data_type();
        let text = if self.o.ignore_surrounding_spaces {
            raw.trim()
        } else {
            raw
        };
        let Ok(kind) = FieldKind::of(dt) else {
            return Err(unsupported("from_xml", &format!("a field of type {dt}")));
        };
        // A nanosecond timestamp's precision rides the field's Spark type tag (9 when untagged).
        // Only a nanosecond field reads its tag, so other leaves skip the conversion.
        let kind = match kind {
            FieldKind::TimestampNanos(_) | FieldKind::TimestampNtzNanos(_) => {
                match (kind, krishiv_types::DataType::from_arrow_field(field)) {
                    (
                        FieldKind::TimestampNanos(_),
                        Ok(krishiv_types::DataType::TimestampNanos { precision }),
                    ) => FieldKind::TimestampNanos(precision),
                    (
                        FieldKind::TimestampNtzNanos(_),
                        Ok(krishiv_types::DataType::TimestampNtzNanos { precision }),
                    ) => FieldKind::TimestampNtzNanos(precision),
                    (kind, _) => kind,
                }
            }
            kind => kind,
        };
        let null_text = self.o.null_value.as_deref();
        if null_text == Some(text) && !(text.is_empty() && kind == FieldKind::Str) {
            return Ok(V::Null);
        }
        if text.is_empty() {
            // An empty element is NULL, except for a string, which is empty.
            return Ok(if kind == FieldKind::Str {
                V::Leaf(Val::Text(String::new()))
            } else {
                V::Null
            });
        }
        let fatal = |e: KernelError| e.error().clone();
        let micros = |parsed: Result<Option<i64>, KrishivError>, bad: &mut bool| match parsed {
            Ok(Some(m)) => V::Leaf(Val::I64(m)),
            _ => {
                *bad = true;
                V::Null
            }
        };
        if let FieldKind::TimestampNanos(p) | FieldKind::TimestampNtzNanos(p) = kind {
            return self.nanos(text, p, kind == FieldKind::TimestampNtzNanos(p), bad);
        }
        // A timestamp is parsed once: under EXCEPTION a miss is checked first.
        let parsed_micros = match kind {
            FieldKind::Timestamp => Some(self.timestamp(text)),
            FieldKind::TimestampNtz => Some(self.ntz(text)),
            _ => None,
        };
        if let Some(x) = self.exception {
            match (kind, &parsed_micros) {
                (FieldKind::Date, _) if self.o.date.is_none() => {
                    if !matches!(x.strict_date.parse_date(text), Ok(Some(_))) {
                        x.check.date(text)?;
                    }
                }
                (FieldKind::Timestamp, Some(parsed)) if !matches!(parsed, Ok(Some(_))) => {
                    x.check.timestamp(text, self.zone)?;
                }
                (FieldKind::TimestampNtz, Some(parsed)) if !matches!(parsed, Ok(Some(_))) => {
                    x.check.ntz(text, self.zone)?;
                }
                _ => {}
            }
        }
        if let Some(parsed) = parsed_micros {
            return Ok(micros(parsed, bad));
        }
        Ok(match kind {
            // Spark has no keep-the-text fallback: a decoder that throws is a miss (4.0.x has no
            // BINARY read-back at all, so every non-empty text misses there).
            FieldKind::Bin => match self
                .binary_readable
                .then(|| self.binary.parse(text))
                .flatten()
            {
                Some(bytes) => V::Leaf(Val::Bytes(bytes)),
                None => {
                    *bad = true;
                    V::Null
                }
            },
            _ => match self.conv.convert(&kind, Some(text)) {
                Ok(Val::Null) => V::Null,
                Ok(v) => V::Leaf(v),
                Err(ConvError::Malformed) => {
                    *bad = true;
                    V::Null
                }
                Err(ConvError::Fatal(e)) => return Err(fatal(e)),
            },
        })
    }

    /// A `TIMESTAMP` text read: `timestampFormat`, else the default grammar.
    fn timestamp(&self, text: &str) -> Result<Option<i64>, KrishivError> {
        match &self.o.timestamp {
            Some(p) => p.parse_timestamp(text, self.zone),
            None => spark_string_to_timestamp(text, self.zone, self.today),
        }
    }

    /// A `TIMESTAMP_LTZ(p)` / `TIMESTAMP_NTZ(p)` text read (Spark 4.3 `parseNanos` /
    /// `parseWithoutTimeZoneNanos(s, p, false)`): the pattern, else the default grammar, with
    /// no fallback after a pattern fails. Under EXCEPTION a text nothing read is checked as the
    /// micros reads are (Spark 4.3.0 run, `tests/scripts/probe_time_parser_exception_6.scala`:
    /// an unnamed `TIMESTAMP_NTZ(p)` is not checked); a value past the nanosecond carrier is a
    /// miss but no parse failure, so it is not checked.
    fn nanos(&self, text: &str, p: u8, ntz: bool, bad: &mut bool) -> Result<V, KrishivError> {
        let parsed = if ntz {
            match &self.o.ntz {
                Some(pat) => pat.parse_local_nanos(text, false),
                None => Ok(spark_string_to_timestamp_ntz(text)
                    .map(|m| (m, timestamp_string_sub_micros(text)))),
            }
        } else {
            match &self.o.timestamp {
                Some(pat) => pat.parse_timestamp_nanos(text, self.zone),
                None => spark_string_to_timestamp(text, self.zone, self.today)
                    .map(|m| m.map(|m| (m, timestamp_string_sub_micros(text)))),
            }
        };
        // As the micros reads: a pattern that fails on the text is a miss.
        let parsed = parsed.ok().flatten();
        if parsed.is_none()
            && let Some(x) = self.exception
        {
            if ntz {
                x.check.ntz(text, self.zone)?;
            } else {
                x.check.timestamp(text, self.zone)?;
            }
        }
        Ok(
            match parsed.and_then(|(m, rest)| timestamp_nanos_of(m, rest, p)) {
                Some(v) => V::Leaf(Val::I64(v)),
                None => {
                    *bad = true;
                    V::Null
                }
            },
        )
    }

    /// A `TIMESTAMP_NTZ` text read: `timestampNTZFormat`, else the default grammar.
    fn ntz(&self, text: &str) -> Result<Option<i64>, KrishivError> {
        match &self.o.ntz {
            Some(p) => p.parse_local(text, false),
            None => Ok(spark_string_to_timestamp_ntz(text)),
        }
    }

    /// An element as a value of `field`'s type.
    fn value(&self, doc: &str, field: &Field, e: &Elem, bad: &mut bool) -> Result<V, KrishivError> {
        match field.data_type() {
            DataType::Struct(fields) => self.row(doc, fields, e, None, bad),
            DataType::Map(entries, _) => {
                let DataType::Struct(kv) = entries.data_type() else {
                    return Err(internal("a map without entries".to_owned()));
                };
                let Some(vt) = kv.get(1) else {
                    return Err(internal("a map without values".to_owned()));
                };
                let mut out = Vec::new();
                for (k, v) in &e.attrs {
                    let key = format!("{}{k}", self.o.attribute_prefix);
                    out.push((key, self.leaf(vt, v, bad)?));
                }
                for c in &e.children {
                    out.push((c.name.clone(), self.value(doc, vt, c, bad)?));
                }
                Ok(V::Map(out))
            }
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 if !e.children.is_empty() => {
                // An element with children read as text is its raw content.
                Ok(V::Leaf(Val::Text(
                    doc.get(e.inner.0..e.inner.1)
                        .unwrap_or_default()
                        .trim()
                        .to_owned(),
                )))
            }
            DataType::List(_) | DataType::LargeList(_) => {
                Err(unsupported("from_xml", "an array inside an array"))
            }
            // Child elements where a scalar is read do not convert.
            _ if !e.children.is_empty() => {
                *bad = true;
                Ok(V::Null)
            }
            _ => self.leaf(field, &e.text, bad),
        }
    }

    /// An element as a struct of `fields`.
    ///
    /// The first value that does not convert sets `bad` and ends the reading,
    /// as Spark's parser does: a bad attribute or text leaves every field
    /// `NULL`; a bad child leaves its field as it was (a list keeps the items
    /// before it) and the children after it unread. `corrupt` names the
    /// corrupt-record column at the root, which is not read.
    fn row(
        &self,
        doc: &str,
        fields: &Fields,
        e: &Elem,
        corrupt: Option<&str>,
        bad: &mut bool,
    ) -> Result<V, KrishivError> {
        let ns = self.o.ignore_namespace;
        let bare = |n: &str| {
            if ns {
                local_name(n).to_owned()
            } else {
                n.to_owned()
            }
        };
        // A wide struct looks names up in a map built once per record, not by a scan per attribute and child.
        let by_name: Option<std::rc::Rc<HashMap<String, usize>>> = (fields.len() > 8).then(|| {
            let key = fields.as_ptr() as usize;
            let mut cache = self.names.borrow_mut();
            std::rc::Rc::clone(cache.entry(key).or_insert_with(|| {
                let mut m = HashMap::with_capacity(fields.len());
                for (i, f) in fields.iter().enumerate() {
                    m.entry(f.name().to_ascii_lowercase()).or_insert(i);
                }
                std::rc::Rc::new(m)
            }))
        });
        let find = |name: &str| {
            match &by_name {
                Some(m) => m.get(lower(name).as_ref()).copied(),
                None => fields
                    .iter()
                    .position(|f| f.name().eq_ignore_ascii_case(name)),
            }
            .filter(|&i| corrupt != Some(fields[i].name().as_str()))
        };
        let nulls = || fields.iter().map(|_| V::Null).collect::<Vec<_>>();
        let mut vals = nulls();
        let mut lists: Vec<Option<Vec<V>>> = fields.iter().map(|_| None).collect();
        let scalar = |f: &Field| {
            !matches!(
                f.data_type(),
                DataType::Struct(_)
                    | DataType::Map(..)
                    | DataType::List(_)
                    | DataType::LargeList(_)
            )
        };
        for (k, v) in &e.attrs {
            if let Some(i) = find(&format!("{}{}", self.o.attribute_prefix, bare(k)))
                && scalar(&fields[i])
            {
                vals[i] = self.leaf(&fields[i], v, bad)?;
                if *bad {
                    return Ok(V::Struct(nulls()));
                }
            }
        }
        if let Some(i) = find(&self.o.value_tag)
            && scalar(&fields[i])
            && !e.text.trim().is_empty()
        {
            vals[i] = self.leaf(&fields[i], &e.text, bad)?;
            if *bad {
                return Ok(V::Struct(nulls()));
            }
        }
        for c in &e.children {
            let Some(i) = find(&bare(&c.name)) else {
                continue;
            };
            match fields[i].data_type() {
                DataType::List(item) | DataType::LargeList(item) => {
                    let v = self.value(doc, item, c, bad)?;
                    if !*bad {
                        lists[i].get_or_insert_with(Vec::new).push(v);
                    }
                }
                _ => {
                    let v = self.value(doc, &fields[i], c, bad)?;
                    if !*bad {
                        vals[i] = v;
                    }
                }
            }
            if *bad {
                break;
            }
        }
        for (i, l) in lists.into_iter().enumerate() {
            if let Some(items) = l {
                vals[i] = V::List(items);
            }
        }
        Ok(V::Struct(vals))
    }
}

// ---------------------------------------------------------------------------
// Values to Arrow.
// ---------------------------------------------------------------------------

fn leaf_of<'a>(v: &'a V, dt: &DataType) -> Result<Option<&'a Val>, KrishivError> {
    match v {
        V::Null => Ok(None),
        V::Leaf(x) => Ok(Some(x)),
        _ => Err(internal(format!("a nested value for a {dt} column"))),
    }
}

fn narrow<T: TryFrom<i64>>(x: &Val, dt: &DataType) -> Result<T, KrishivError> {
    match x {
        Val::I64(n) => T::try_from(*n).map_err(|_| internal(format!("{n} out of range for {dt}"))),
        _ => Err(internal(format!("a non-integer value for {dt}"))),
    }
}

/// The values `vals` as an array of `dt`.
fn build(dt: &DataType, vals: &[V]) -> Result<ArrayRef, KrishivError> {
    macro_rules! primitive {
        ($builder:expr, $get:expr) => {{
            let mut b = $builder;
            for v in vals {
                match leaf_of(v, dt)? {
                    None => b.append_null(),
                    Some(x) => b.append_value($get(x)?),
                }
            }
            Arc::new(b.finish()) as ArrayRef
        }};
    }
    Ok(match dt {
        DataType::Boolean => primitive!(BooleanBuilder::new(), |x: &Val| match x {
            Val::Bool(b) => Ok(*b),
            _ => Err(internal("a non-boolean value".to_owned())),
        }),
        DataType::Int8 => primitive!(Int8Builder::new(), |x: &Val| narrow::<i8>(x, dt)),
        DataType::Int16 => primitive!(Int16Builder::new(), |x: &Val| narrow::<i16>(x, dt)),
        DataType::Int32 => primitive!(Int32Builder::new(), |x: &Val| narrow::<i32>(x, dt)),
        DataType::Int64 => primitive!(Int64Builder::new(), |x: &Val| narrow::<i64>(x, dt)),
        DataType::Float32 => primitive!(Float32Builder::new(), |x: &Val| match x {
            Val::F32(f) => Ok(*f),
            _ => Err(internal("a non-float value".to_owned())),
        }),
        DataType::Float64 => primitive!(Float64Builder::new(), |x: &Val| match x {
            Val::F64(f) => Ok(*f),
            _ => Err(internal("a non-double value".to_owned())),
        }),
        DataType::Decimal128(p, s) => {
            let b = Decimal128Builder::new()
                .with_precision_and_scale(*p, *s)
                .map_err(|e| internal(e.to_string()))?;
            primitive!(b, |x: &Val| match x {
                Val::I128(n) => Ok(*n),
                _ => Err(internal("a non-decimal value".to_owned())),
            })
        }
        DataType::Date32 => primitive!(Date32Builder::new(), |x: &Val| narrow::<i32>(x, dt)),
        DataType::Time64(TimeUnit::Nanosecond) => {
            primitive!(Time64NanosecondBuilder::new(), |x: &Val| narrow::<i64>(
                x, dt
            ))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let b = TimestampMicrosecondBuilder::new().with_timezone_opt(tz.clone());
            primitive!(b, |x: &Val| narrow::<i64>(x, dt))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            let b = TimestampNanosecondBuilder::new().with_timezone_opt(tz.clone());
            primitive!(b, |x: &Val| narrow::<i64>(x, dt))
        }
        DataType::Utf8 => primitive!(StringBuilder::new(), text_of),
        DataType::LargeUtf8 => primitive!(LargeStringBuilder::new(), text_of),
        DataType::Utf8View => primitive!(StringViewBuilder::new(), text_of),
        DataType::Binary => primitive!(arrow_array::builder::BinaryBuilder::new(), bytes_of),
        DataType::LargeBinary => {
            primitive!(arrow_array::builder::LargeBinaryBuilder::new(), bytes_of)
        }
        DataType::BinaryView => {
            primitive!(arrow_array::builder::BinaryViewBuilder::new(), bytes_of)
        }
        DataType::Struct(fields) => {
            let mut valid = Vec::with_capacity(vals.len());
            let mut cols: Vec<Vec<V>> = fields.iter().map(|_| Vec::new()).collect();
            for v in vals {
                match v {
                    V::Struct(items) => {
                        valid.push(true);
                        for (c, item) in cols.iter_mut().zip(items) {
                            c.push(item.clone());
                        }
                    }
                    V::Null => {
                        valid.push(false);
                        for c in &mut cols {
                            c.push(V::Null);
                        }
                    }
                    _ => return Err(internal("a non-struct value".to_owned())),
                }
            }
            let arrays = fields
                .iter()
                .zip(&cols)
                .map(|(f, c)| build(f.data_type(), c))
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(
                StructArray::try_new_with_length(
                    fields.clone(),
                    arrays,
                    Some(NullBuffer::from(valid)),
                    vals.len(),
                )
                .map_err(|e| internal(e.to_string()))?,
            )
        }
        DataType::List(item) => {
            let mut offsets = vec![0i32];
            let mut valid = Vec::with_capacity(vals.len());
            let mut flat: Vec<V> = Vec::new();
            for v in vals {
                if let V::List(items) = v {
                    valid.push(true);
                    flat.extend(items.iter().cloned());
                } else {
                    valid.push(false);
                }
                offsets.push(
                    i32::try_from(flat.len()).map_err(|_| internal("too many items".to_owned()))?,
                );
            }
            Arc::new(
                arrow_array::ListArray::try_new(
                    Arc::clone(item),
                    OffsetBuffer::new(offsets.into()),
                    build(item.data_type(), &flat)?,
                    Some(NullBuffer::from(valid)),
                )
                .map_err(|e| internal(e.to_string()))?,
            )
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(internal("a map without entries".to_owned()));
            };
            let (Some(kf), Some(vf)) = (kv.first(), kv.get(1)) else {
                return Err(internal("a map without key and value".to_owned()));
            };
            let mut offsets = vec![0i32];
            let mut valid = Vec::with_capacity(vals.len());
            let (mut keys, mut values): (Vec<V>, Vec<V>) = (Vec::new(), Vec::new());
            for v in vals {
                if let V::Map(items) = v {
                    valid.push(true);
                    for (k, x) in items {
                        keys.push(V::Leaf(Val::Text(k.clone())));
                        values.push(x.clone());
                    }
                } else {
                    valid.push(false);
                }
                offsets.push(
                    i32::try_from(keys.len())
                        .map_err(|_| internal("too many entries".to_owned()))?,
                );
            }
            let entries_array = StructArray::try_new(
                kv.clone(),
                vec![
                    build(kf.data_type(), &keys)?,
                    build(vf.data_type(), &values)?,
                ],
                None,
            )
            .map_err(|e| internal(e.to_string()))?;
            Arc::new(
                MapArray::try_new(
                    Arc::clone(entries),
                    OffsetBuffer::new(offsets.into()),
                    entries_array,
                    Some(NullBuffer::from(valid)),
                    *sorted,
                )
                .map_err(|e| internal(e.to_string()))?,
            )
        }
        other => return Err(unsupported("from_xml", &format!("a field of type {other}"))),
    })
}

/// A binary field's bytes (`Reading::leaf` decoded the element's text by the output style).
fn bytes_of(x: &Val) -> Result<&[u8], KrishivError> {
    match x {
        Val::Bytes(b) => Ok(b),
        _ => Err(internal("a non-binary value".to_owned())),
    }
}

fn text_of(x: &Val) -> Result<String, KrishivError> {
    match x {
        Val::Text(t) => Ok(t.clone()),
        _ => Err(internal("a non-string value".to_owned())),
    }
}

/// A row as Spark prints a failed record: `[1,null]` (nested fields as
/// `null`; only the top-level scalars are shown).
fn row_text(vals: &[V], fields: &Fields) -> String {
    let parts: Vec<String> = vals
        .iter()
        .zip(fields.iter())
        .map(|(v, f)| match v {
            V::Leaf(Val::Bool(b)) => b.to_string(),
            V::Leaf(Val::I64(n)) => n.to_string(),
            V::Leaf(Val::I128(n)) => match f.data_type() {
                DataType::Decimal128(_, s) => java_decimal_string(*n, *s),
                _ => n.to_string(),
            },
            V::Leaf(Val::F32(x)) => java_float_string32(*x),
            V::Leaf(Val::F64(x)) => java_double_string(*x),
            V::Leaf(Val::Text(t)) => t.clone(),
            _ => "null".to_owned(),
        })
        .collect();
    format!("[{}]", parts.join(","))
}

/// A column type `from_xml` can build.
fn check_read_type(dt: &DataType) -> Result<(), KrishivError> {
    match dt {
        DataType::Struct(fields) => fields
            .iter()
            .try_for_each(|f| check_read_type(f.data_type())),
        DataType::List(f) | DataType::LargeList(f) => {
            if matches!(f.data_type(), DataType::List(_) | DataType::LargeList(_)) {
                return Err(unsupported("from_xml", "an array inside an array"));
            }
            check_read_type(f.data_type())
        }
        DataType::Map(e, _) => {
            // The reader keeps map values to scalars; a struct, array or map
            // value has no child/attribute reading yet.
            if let DataType::Struct(kv) = e.data_type()
                && kv.get(1).is_some_and(|v| {
                    matches!(
                        v.data_type(),
                        DataType::Struct(_)
                            | DataType::Map(..)
                            | DataType::List(_)
                            | DataType::LargeList(_)
                    )
                })
            {
                return Err(unsupported("from_xml", "a map with a complex value"));
            }
            check_read_type(e.data_type())
        }
        other => FieldKind::of(other)
            .map(|_| ())
            .map_err(|_| unsupported("from_xml", &format!("a field of type {other}"))),
    }
}

// ---------------------------------------------------------------------------
// Writing: arrays to text.
// ---------------------------------------------------------------------------

/// What writing a document needs.
struct Writing<'a> {
    o: &'a Opts,
    zone: &'a dyn TimeZoneRules,
    /// The session zone's id, for the `VV` and `z` pattern letters.
    zone_id: &'a str,
    date: &'a DateTimePattern,
    time: Option<&'a DateTimePattern>,
    timestamp: &'a DateTimePattern,
    ntz: &'a DateTimePattern,
    /// `spark.sql.binaryOutputStyle`.
    binary: krishiv_kernels::binary_style::BinaryStyle,
}

/// `text` escaped for element content (or an attribute value). `>` is only
/// escaped after `]]`, as Spark's writer does; a character XML 1.0 cannot
/// hold is refused, as Spark's writer refuses it.
fn escape(text: &str, attribute: bool) -> Result<String, KrishivError> {
    let mut out = String::with_capacity(text.len());
    let mut prev = ['\0'; 2];
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' if prev == [']', ']'] => out.push_str("&gt;"),
            '"' if attribute => out.push_str("&quot;"),
            c if (c < ' ' && !matches!(c, '\t' | '\n' | '\r'))
                || matches!(c, '\u{FFFE}' | '\u{FFFF}') =>
            {
                return Err(unsupported(
                    "to_xml",
                    &format!(
                        "the character U+{:04X} in a value (XML 1.0 cannot hold it)",
                        u32::from(c)
                    ),
                ));
            }
            c => out.push(c),
        }
        prev = [prev[1], c];
    }
    Ok(out)
}

/// Whether `name` is an XML name without a colon (what Spark's writer accepts).
fn is_xml_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
        && chars.all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.' | '\u{B7}'))
}

/// The text of a string-carrier value.
fn string_at(a: &ArrayRef, i: usize) -> Option<String> {
    if let Some(s) = a.as_string_view_opt() {
        return Some(s.value(i).to_owned());
    }
    if let Some(s) = a.as_string_opt::<i32>() {
        return Some(s.value(i).to_owned());
    }
    a.as_string_opt::<i64>().map(|s| s.value(i).to_owned())
}

impl Writing<'_> {
    /// A scalar value as its text, `None` when the type is not a scalar.
    fn scalar(&self, a: &ArrayRef, i: usize) -> Result<Option<String>, KrishivError> {
        let t = a.data_type();
        if let Some(s) = string_at(a, i) {
            return Ok(Some(s));
        }
        Ok(Some(match t {
            DataType::Boolean => a.as_boolean().value(i).to_string(),
            DataType::Int8 => a.as_primitive::<Int8Type>().value(i).to_string(),
            DataType::Int16 => a.as_primitive::<Int16Type>().value(i).to_string(),
            DataType::Int32 => a.as_primitive::<Int32Type>().value(i).to_string(),
            DataType::Int64 => a.as_primitive::<Int64Type>().value(i).to_string(),
            DataType::Float32 => java_float_string32(a.as_primitive::<Float32Type>().value(i)),
            DataType::Float64 => java_double_string(a.as_primitive::<Float64Type>().value(i)),
            DataType::Decimal128(_, s) => {
                java_decimal_string(a.as_primitive::<Decimal128Type>().value(i), *s)
            }
            DataType::Date32 => self
                .date
                .format_date(a.as_primitive::<Date32Type>().value(i))?,
            DataType::Time64(TimeUnit::Nanosecond) => {
                let nanos = a.as_primitive::<Time64NanosecondType>().value(i);
                match self.time {
                    Some(p) => p.format_local(nanos.div_euclid(1_000))?,
                    None => krishiv_kernels::cast::format_time(nanos),
                }
            }
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
                self.timestamp.format_timestamp(
                    a.as_primitive::<TimestampMicrosecondType>().value(i),
                    Zone {
                        id: self.zone_id,
                        rules: self.zone,
                    },
                )?
            }
            DataType::Timestamp(TimeUnit::Microsecond, None) => self
                .ntz
                .format_local(a.as_primitive::<TimestampMicrosecondType>().value(i))?,
            DataType::Binary => self.binary.render(a.as_binary::<i32>().value(i)),
            DataType::LargeBinary => self.binary.render(a.as_binary::<i64>().value(i)),
            DataType::BinaryView => self.binary.render(a.as_binary_view().value(i)),
            _ => return Ok(None),
        }))
    }

    /// Refuses a name that is not an XML name (unless `validateName=false`),
    /// as Spark's writer does: an unchecked name would break the markup.
    fn check_name(&self, name: &str) -> Result<(), KrishivError> {
        if self.o.validate_name && !is_xml_name(name) {
            return Err(unsupported(
                "to_xml",
                &format!(
                    "the name {name:?}, which is not an XML name (option validateName=false writes it anyway)"
                ),
            ));
        }
        Ok(())
    }

    fn newline(&self, out: &mut String, depth: usize) {
        if let Some(unit) = self.indent() {
            out.push('\n');
            for _ in 0..depth {
                out.push_str(unit);
            }
        }
    }

    fn indent(&self) -> Option<&str> {
        match self.o.indent.as_deref() {
            Some("") => None,
            Some(s) => Some(s),
            None => Some("    "),
        }
    }

    /// The element `name` for row `i` of `a` (a null is left out, or written
    /// with `nullValue` when the option is given).
    fn element(
        &self,
        out: &mut String,
        name: &str,
        a: &ArrayRef,
        i: usize,
        depth: usize,
    ) -> Result<(), KrishivError> {
        // A `VOID` value (Arrow `Null`, which keeps no validity buffer) is
        // always null.
        if matches!(a.data_type(), DataType::Null) || a.is_null(i) {
            if let Some(n) = &self.o.null_value {
                self.check_name(name)?;
                let text = escape(n, false)?;
                self.newline(out, depth);
                out.push_str(&format!("<{name}>{text}</{name}>"));
            }
            return Ok(());
        }
        match a.data_type() {
            DataType::Struct(_) => self.struct_element(out, name, a.as_struct(), i, depth),
            DataType::List(_) => {
                let list = a.as_list::<i32>();
                let items = list.value(i);
                for j in 0..items.len() {
                    if matches!(items.data_type(), DataType::List(_)) {
                        // An array inside an array: each inner array is an
                        // element `name` holding `item` elements.
                        if items.is_null(j) {
                            continue;
                        }
                        self.check_name(name)?;
                        self.newline(out, depth);
                        out.push_str(&format!("<{name}>"));
                        self.element(out, "item", &items, j, depth + 1)?;
                        self.newline(out, depth);
                        out.push_str(&format!("</{name}>"));
                    } else {
                        self.element(out, name, &items, j, depth)?;
                    }
                }
                Ok(())
            }
            DataType::Map(..) => {
                let map = a.as_map();
                let (keys, values) = (map.keys(), map.values());
                let range = map.value_offsets();
                let (from, to) = (
                    usize::try_from(range[i]).unwrap_or(0),
                    usize::try_from(range[i + 1]).unwrap_or(0),
                );
                self.check_name(name)?;
                let mut body = String::new();
                for j in from..to {
                    let key = string_at(keys, j).ok_or_else(|| {
                        unsupported("to_xml", "a map with keys that are not strings")
                    })?;
                    self.element(&mut body, &key, values, j, depth + 1)?;
                }
                self.newline(out, depth);
                // A map that writes no entry is an empty element, as Spark's
                // writer closes it.
                if body.is_empty() {
                    out.push_str(&format!("<{name}/>"));
                } else {
                    out.push_str(&format!("<{name}>{body}"));
                    self.newline(out, depth);
                    out.push_str(&format!("</{name}>"));
                }
                Ok(())
            }
            _ => {
                let text = self.scalar(a, i)?.ok_or_else(|| {
                    unsupported("to_xml", &format!("a field of type {}", a.data_type()))
                })?;
                self.check_name(name)?;
                let text = escape(&text, false)?;
                self.newline(out, depth);
                out.push_str(&format!("<{name}>{text}</{name}>"));
                Ok(())
            }
        }
    }

    fn struct_element(
        &self,
        out: &mut String,
        name: &str,
        s: &StructArray,
        i: usize,
        depth: usize,
    ) -> Result<(), KrishivError> {
        self.check_name(name)?;
        let prefix = self.o.attribute_prefix.as_str();
        let mut attributes = String::new();
        let mut text = String::new();
        let mut body = String::new();
        for (f, col) in s.fields().iter().zip(s.columns()) {
            if col.is_null(i) {
                // A NULL field is left out, or written as `nullValue`.
                self.element(&mut body, f.name(), col, i, depth + 1)?;
                continue;
            }
            if f.name() == &self.o.value_tag
                && let Some(v) = self.scalar(col, i)?
            {
                text.push_str(&escape(&v, false)?);
            } else if let Some(attr) = f.name().strip_prefix(prefix)
                && !prefix.is_empty()
                && let Some(v) = self.scalar(col, i)?
            {
                self.check_name(attr)?;
                attributes.push_str(&format!(" {attr}=\"{}\"", escape(&v, true)?));
            } else {
                self.element(&mut body, f.name(), col, i, depth + 1)?;
            }
        }
        // The document starts with its root element, not a line break.
        if depth > 0 {
            self.newline(out, depth);
        }
        if body.is_empty() && text.is_empty() {
            out.push_str(&format!("<{name}{attributes}/>"));
        } else {
            out.push_str(&format!("<{name}{attributes}>{text}{body}"));
            if !body.is_empty() {
                self.newline(out, depth);
            }
            out.push_str(&format!("</{name}>"));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Schema inference (`schema_of_xml`).
// ---------------------------------------------------------------------------

/// An inferred type; `Null` is the type of an empty element.
#[derive(Debug, Clone, PartialEq)]
enum T {
    Null,
    Long,
    Double,
    Decimal(u32, u32),
    Time,
    Date,
    Timestamp,
    Bool,
    Str,
    Array(Box<T>),
    Struct(Rec),
}

/// The fields of an inferred struct, with a lower-cased name index so that merging stays linear in the
/// number of names (names match without regard to case; the first spelling stays).
#[derive(Debug, Clone, Default, PartialEq)]
struct Rec {
    fields: Vec<(String, T)>,
    index: std::collections::HashMap<String, usize>,
}

/// The type of a text, by Spark's ladder: long, double (finite), time (under
/// [`Opts::time_type`]), date, timestamp, boolean, else string.
fn infer_leaf(raw: &str, o: &Opts) -> T {
    let text = if o.ignore_surrounding_spaces {
        raw.trim()
    } else {
        raw
    };
    if text.is_empty() || o.null_value.as_deref() == Some(text) {
        return T::Null;
    }
    if !o.infer_schema {
        return T::Str;
    }
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && text.parse::<i64>().is_ok()
    {
        return T::Long;
    }
    // Java's double parser trims; text read untrimmed that has spaces is not a number.
    let numeric = (text.trim() == text)
        .then(|| krishiv_kernels::text::java_parse_double(text))
        .flatten()
        .filter(|d| d.is_finite());
    if numeric.is_some() && !text.eq_ignore_ascii_case("nan") {
        if o.prefers_decimal
            && let Some((p, sc)) = decimal_shape(text)
        {
            return T::Decimal(p, sc);
        }
        return T::Double;
    }
    if o.time_type && is_time(text, o) {
        return T::Time;
    }
    let date = match &o.date {
        Some(p) => p.parse_date(text).ok().flatten().is_some(),
        None => {
            static DEFAULT_DATE: std::sync::OnceLock<Option<DateTimePattern>> =
                std::sync::OnceLock::new();
            DEFAULT_DATE
                .get_or_init(|| DateTimePattern::new("yyyy-MM-dd", Purpose::Parse).ok())
                .as_ref()
                .and_then(|p| p.parse_date(text).ok().flatten())
                .is_some()
        }
    };
    if date {
        return T::Date;
    }
    let timestamp = match &o.timestamp {
        Some(p) => p
            .parse_timestamp(text, &krishiv_kernels::cast::FixedOffset(0))
            .ok()
            .flatten()
            .is_some(),
        None => spark_string_to_timestamp(text, &krishiv_kernels::cast::FixedOffset(0), 0)
            .ok()
            .flatten()
            .is_some(),
    };
    if timestamp {
        return T::Timestamp;
    }
    if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false") {
        return T::Bool;
    }
    T::Str
}

/// Whether `text` reads as a time under the `timeFormat` option, else the default time grammar
/// (Spark's `XmlInferSchema.isTime`: a failure of any kind is no time).
fn is_time(text: &str, o: &Opts) -> bool {
    match &o.time {
        Some(p) => p.parse_time_of_day_nanos(text).ok().flatten().is_some(),
        None => krishiv_kernels::cast::parse_time_nanos(text).is_some(),
    }
}

/// `(precision, scale)` of a plain decimal text (`1.5`, `-.25`, an integer beyond `long`), else `None`.
fn decimal_shape(text: &str) -> Option<(u32, u32)> {
    let body = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    if !int.bytes().all(|b| b.is_ascii_digit()) || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let scale = u32::try_from(frac.len()).ok()?;
    let unscaled = format!("{int}{frac}");
    let significant = unscaled.trim_start_matches('0').len().max(1);
    let precision = u32::try_from(significant).ok()?.max(scale);
    (precision <= 38).then_some((precision, scale))
}

/// The type both `a` and `b` can be read as.
fn merge(a: T, b: T, tag: &str) -> T {
    match (a, b) {
        (T::Null, x) | (x, T::Null) => x,
        (x, y) if x == y => x,
        (T::Long | T::Decimal(..), T::Double) | (T::Double, T::Long | T::Decimal(..)) => T::Double,
        // Decimals (a `long` counts as DECIMAL(20,0)) widen to the scale and integer digits of the larger: `1.5` and `2` give
        // DECIMAL(21,1); past 38 digits they are a double.
        (T::Decimal(p1, s1), T::Decimal(p2, s2)) => widen_decimal(p1, s1, p2, s2),
        (T::Decimal(p, s), T::Long) | (T::Long, T::Decimal(p, s)) => widen_decimal(p, s, 20, 0),
        (T::Date, T::Timestamp) | (T::Timestamp, T::Date) => T::Timestamp,
        (T::Array(x), T::Array(y)) => T::Array(Box::new(merge(*x, *y, tag))),
        (T::Array(x), y) | (y, T::Array(x)) => T::Array(Box::new(merge(*x, y, tag))),
        (T::Struct(x), T::Struct(y)) => T::Struct(merge_fields(x, y.fields, tag)),
        // An element with attributes or children meets one that is a bare value: the value joins the struct as its value tag.
        (T::Struct(x), y) | (y, T::Struct(x))
            if x.index.contains_key(&tag.to_ascii_lowercase()) =>
        {
            T::Struct(merge_fields(x, vec![(tag.to_owned(), y)], tag))
        }
        _ => T::Str,
    }
}

/// The decimal both can be read as: the larger scale and the larger count of integer digits, a double past 38 digits.
fn widen_decimal(p1: u32, s1: u32, p2: u32, s2: u32) -> T {
    let scale = s1.max(s2);
    let range = (p1 - s1).max(p2 - s2);
    if range + scale > 38 {
        T::Double
    } else {
        T::Decimal(range + scale, scale)
    }
}

/// The union of two field lists; names match without regard to case and the
/// first spelling stays.
fn merge_fields(mut a: Rec, b: Vec<(String, T)>, tag: &str) -> Rec {
    for (name, t) in b {
        let key = name.to_ascii_lowercase();
        match a.index.get(&key) {
            Some(&i) => {
                let old = std::mem::replace(&mut a.fields[i].1, T::Null);
                a.fields[i].1 = merge(old, t, tag);
            }
            None => {
                a.index.insert(key, a.fields.len());
                a.fields.push((name, t));
            }
        }
    }
    a
}

/// The type of an element: a leaf, or a struct of its attributes, text and
/// children (repeated children are arrays).
fn infer_elem(e: &Elem, o: &Opts, root: bool) -> T {
    let text_blank = e.text.trim().is_empty();
    let attrs: &[(String, String)] = if o.exclude_attribute { &[] } else { &e.attrs };
    let local = |n: &str| -> String {
        if o.ignore_namespace {
            n.rsplit_once(':').map_or(n, |(_, l)| l).to_owned()
        } else {
            n.to_owned()
        }
    };
    if attrs.is_empty() && e.children.is_empty() && !root {
        return infer_leaf(&e.text, o);
    }
    let mut fields = Rec::default();
    for (k, v) in attrs {
        fields = merge_fields(
            fields,
            vec![(
                format!("{}{}", o.attribute_prefix, local(k)),
                infer_leaf(v, o),
            )],
            &o.value_tag,
        );
    }
    if !text_blank {
        fields = merge_fields(
            fields,
            vec![(o.value_tag.clone(), infer_leaf(&e.text, o))],
            &o.value_tag,
        );
    }
    let mut seen: Vec<(String, T, usize)> = Vec::new();
    // Child names are compared case-insensitively: one lower-cased key per child, looked up in a map, not searched for in a list.
    let mut index: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for c in &e.children {
        let t = infer_elem(c, o, false);
        let name = local(&c.name);
        let key = name.to_ascii_lowercase();
        match index.get(&key) {
            Some(&i) => {
                let old = std::mem::replace(&mut seen[i].1, T::Null);
                seen[i].1 = merge(old, t, &o.value_tag);
                seen[i].2 += 1;
            }
            None => {
                index.insert(key, seen.len());
                seen.push((name, t, 1));
            }
        }
    }
    for (name, t, n) in seen {
        let t = if n > 1 { T::Array(Box::new(t)) } else { t };
        fields = merge_fields(fields, vec![(name, t)], &o.value_tag);
    }
    T::Struct(fields)
}

/// `name` as Spark's `StructType.sql` spells it: quoted unless it is a word.
fn ddl_name(name: &str) -> String {
    if !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        name.to_owned()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}

fn ddl(t: &T) -> String {
    match t {
        T::Null | T::Str => "STRING".to_owned(),
        T::Long => "BIGINT".to_owned(),
        T::Double => "DOUBLE".to_owned(),
        T::Decimal(p, s) => format!("DECIMAL({p},{s})"),
        T::Time => "TIME(6)".to_owned(),
        T::Date => "DATE".to_owned(),
        T::Timestamp => "TIMESTAMP".to_owned(),
        T::Bool => "BOOLEAN".to_owned(),
        T::Array(x) => format!("ARRAY<{}>", ddl(x)),
        T::Struct(fields) => {
            let mut sorted: Vec<&(String, T)> = fields.fields.iter().collect();
            sorted.sort_by(|x, y| x.0.cmp(&y.0));
            let parts: Vec<String> = sorted
                .iter()
                .map(|(n, t)| format!("{}: {}", ddl_name(n), ddl(t)))
                .collect();
            format!("STRUCT<{}>", parts.join(", "))
        }
    }
}

/// The DDL `schema_of_xml(xml[, options])` returns (Spark's
/// `StructType.sql`): the document read as one record, fields sorted by
/// name, `STRUCT<_corrupt_record: STRING>` for text that is not a document.
/// With `time_type` a time text is a `TIME(6)`.
///
/// # Errors
/// `PARSE_MODE_UNSUPPORTED` for `DROPMALFORMED`, `KRISHIV_UNSUPPORTED_FEATURE`
/// for an option this module does not implement, and the pattern errors of
/// `dateFormat` and `timestampFormat`.
pub fn schema_of_xml_ddl(
    xml: &str,
    pairs: &[(String, String)],
    time_type: bool,
) -> Result<String, KrishivError> {
    let mut opts = Opts::parse(pairs, "schema_of_xml", false)?;
    opts.time_type = time_type;
    Ok(match parse_document(xml) {
        Some(root) => ddl(&infer_elem(&root, &opts, true)),
        None => "STRUCT<_corrupt_record: STRING>".to_owned(),
    })
}

/// The schema the XML data source infers from records, one at a time (so a
/// directory of files is never held at once): every record read as
/// `schema_of_xml` reads a document, the types merged across records. A text
/// that is not a document adds `corrupt_column` as a string.
pub struct InferAcc {
    opts: Opts,
    merged: Option<T>,
    malformed: bool,
    corrupt_column: String,
}

impl std::fmt::Debug for InferAcc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InferAcc")
            .field("malformed", &self.malformed)
            .finish_non_exhaustive()
    }
}

impl InferAcc {
    /// An accumulator under the options `pairs`.
    ///
    /// # Errors
    /// As [`schema_of_xml_ddl`].
    pub fn new(
        pairs: &[(String, String)],
        legacy_time_parser: bool,
        corrupt_column: &str,
    ) -> Result<Self, KrishivError> {
        Ok(Self {
            opts: Opts::parse(pairs, "schema_of_xml", legacy_time_parser)?,
            merged: None,
            malformed: false,
            corrupt_column: corrupt_column.to_owned(),
        })
    }

    /// Adds one record; `false` when it is not a document (it adds only the
    /// corrupt-record column, and only if [`Self::finish`] is not told to leave it out).
    pub fn add(&mut self, row: &str) -> bool {
        let Some(root) = parse_document(row) else {
            self.malformed = true;
            return false;
        };
        let t = infer_elem(&root, &self.opts, true);
        self.merged = Some(match self.merged.take() {
            Some(m) => merge(m, t, &self.opts.value_tag),
            None => t,
        });
        true
    }

    /// Notes that a record was not a document (one the file's markup broke).
    pub fn add_malformed(&mut self) {
        self.malformed = true;
    }

    /// The DDL of the merged type; with `corrupt` and a malformed record
    /// seen, the corrupt-record column too. With no record, `STRUCT<>`.
    #[must_use]
    pub fn finish(mut self, corrupt: bool) -> String {
        // A record that is not well-formed adds the corrupt-record column, as in `schema_of_xml`.
        if self.malformed && corrupt {
            let extra = T::Struct(merge_fields(
                Rec::default(),
                vec![(self.corrupt_column.clone(), T::Str)],
                &self.opts.value_tag,
            ));
            self.merged = Some(match self.merged.take() {
                Some(m) => merge(m, extra, &self.opts.value_tag),
                None => extra,
            });
        }
        self.merged
            .map_or_else(|| "STRUCT<>".to_owned(), |t| ddl(&t))
    }
}

/// The DDL of the schema the XML data source infers from `rows`, the text of
/// each record element (see [`InferAcc`]).
///
/// # Errors
/// As [`schema_of_xml_ddl`].
pub fn infer_rows_ddl<'a>(
    rows: impl IntoIterator<Item = &'a str>,
    pairs: &[(String, String)],
    legacy_time_parser: bool,
    corrupt_column: &str,
) -> Result<String, KrishivError> {
    let mut acc = InferAcc::new(pairs, legacy_time_parser, corrupt_column)?;
    for row in rows {
        acc.add(row);
    }
    Ok(acc.finish(true))
}

// ---------------------------------------------------------------------------
// The calls the SQL functions (and the data source) make.
// ---------------------------------------------------------------------------

/// The session settings reading and writing depend on.
#[derive(Clone)]
pub struct XmlEnv {
    /// The session time zone.
    pub time_zone: Arc<dyn TimeZoneRules>,
    /// The session zone's id, for the `VV` and `z` pattern letters.
    pub time_zone_name: Arc<str>,
    /// `spark.sql.binaryOutputStyle`.
    pub binary_style: krishiv_kernels::binary_style::BinaryStyle,
    /// The Spark version the session answers as.
    pub spark_version: krishiv_kernels::SparkVersion,
    /// `spark.sql.legacy.timeParserPolicy = LEGACY`.
    pub legacy_time_parser: bool,
    /// `spark.sql.legacy.timeParserPolicy = EXCEPTION`.
    pub exception_time_parser: bool,
    /// When the query started (`current_date`), in microseconds.
    pub query_start_micros: i64,
    /// The timestamp pattern written when none is given.
    pub timestamp_write_default: &'static str,
}

/// A reader of one XML document per row into a struct column.
pub struct XmlReader {
    parsed: Opts,
    fields: Fields,
    corrupt: Option<usize>,
    zone: Arc<dyn TimeZoneRules>,
    binary: krishiv_kernels::binary_style::BinaryStyle,
    binary_readable: bool,
    time_micros_only: bool,
    exception: Option<Exception>,
    /// The fields as the values are read (they carry Spark type tags); `fields` is the type built.
    read_fields: Option<Fields>,
    today: i32,
}

impl XmlReader {
    /// A reader of `fields` under the options `pairs` of `func`.
    ///
    /// # Errors
    /// An option error (`PARSE_MODE_UNSUPPORTED`, `KRISHIV_UNSUPPORTED_FEATURE`, a datetime pattern).
    pub fn new(
        func: &str,
        fields: Fields,
        pairs: &[(String, String)],
        env: &XmlEnv,
    ) -> Result<Self, KrishivError> {
        let parsed = Opts::parse(pairs, func, env.legacy_time_parser)?;
        let corrupt = fields
            .iter()
            .rposition(|f| f.name() == &parsed.corrupt_column);
        let today =
            krishiv_kernels::datetime::current_date(env.query_start_micros, env.time_zone.as_ref())
                .map_err(KrishivError::from)?;
        let exception = if env.exception_time_parser {
            Some(Exception {
                check: exception_check(pairs),
                strict_date: DateTimePattern::new("yyyy-MM-dd", Purpose::Parse)?,
            })
        } else {
            None
        };
        Ok(Self {
            parsed,
            fields,
            corrupt,
            exception,
            read_fields: None,
            zone: Arc::clone(&env.time_zone),
            binary: env.binary_style,
            binary_readable: env.spark_version != krishiv_kernels::SparkVersion::V4_0,
            time_micros_only: env.spark_version < krishiv_kernels::SparkVersion::V4_3,
            today,
        })
    }

    /// Reads the values by `tagged`, the same fields with their Spark type tags (a nanosecond
    /// timestamp's precision), while the column built keeps the fields given to [`Self::new`].
    #[must_use]
    pub fn with_read_fields(mut self, tagged: Fields) -> Self {
        self.read_fields = Some(tagged);
        self
    }

    /// The name of the column that receives a malformed record's text.
    #[must_use]
    pub fn corrupt_column(&self) -> &str {
        &self.parsed.corrupt_column
    }

    /// Fails for a field type the reader cannot hold.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` naming `from_xml` and the type.
    pub fn check_types(&self) -> Result<(), KrishivError> {
        self.fields
            .iter()
            .try_for_each(|f| check_read_type(f.data_type()))
    }

    /// The struct column of the documents in `docs`.
    ///
    /// # Errors
    /// A value that does not convert under `FAILFAST`, or a build failure.
    pub fn read(&self, docs: &arrow_array::StringArray) -> Result<ArrayRef, KrishivError> {
        let parsed = &self.parsed;
        let fields = &self.fields;
        let reading = Reading {
            o: parsed,
            conv: Converter {
                null_value: "",
                nan: "NaN",
                pos_inf: "Infinity",
                neg_inf: "-Infinity",
                date: parsed.date.as_ref(),
                time: parsed.time.as_ref(),
                fallback: false,
                date_fallback: false,
                time_micros_only: self.time_micros_only,
                exception: self.exception.as_ref().map(|e| &e.check),
            },
            exception: self.exception.as_ref(),
            zone: self.zone.as_ref(),
            today: self.today,
            binary: self.binary,
            binary_readable: self.binary_readable,
            names: std::cell::RefCell::new(HashMap::new()),
        };
        let mut rows: Vec<V> = Vec::with_capacity(docs.len());
        for i in 0..docs.len() {
            if docs.is_null(i) {
                rows.push(V::Null);
                continue;
            }
            let mut bad = false;
            let mut row = match parse_document(docs.value(i)) {
                Some(root) => reading.row(
                    docs.value(i),
                    self.read_fields.as_ref().unwrap_or(fields),
                    &root,
                    Some(&parsed.corrupt_column),
                    &mut bad,
                )?,
                None => {
                    // Not a document (an empty one included): a row of NULLs.
                    bad = true;
                    V::Struct(fields.iter().map(|_| V::Null).collect())
                }
            };
            if bad
                && let Some(c) = self.corrupt
                && let V::Struct(vals) = &mut row
                && let Some(slot) = vals.get_mut(c)
            {
                *slot = V::Leaf(Val::Text(docs.value(i).to_owned()));
            }
            if bad && parsed.mode == Mode::FailFast {
                let text = match &row {
                    V::Struct(vals) => row_text(vals, fields),
                    _ => "[]".to_owned(),
                };
                return Err(KernelError::malformed_record(i, &text).error().clone());
            }
            rows.push(row);
        }
        build(&DataType::Struct(fields.clone()), &rows)
    }
}

/// A writer of a struct column as one XML document per row.
pub struct XmlWriter {
    parsed: Opts,
    date: DateTimePattern,
    timestamp: DateTimePattern,
    ntz: DateTimePattern,
    zone: Arc<dyn TimeZoneRules>,
    zone_name: Arc<str>,
    binary: krishiv_kernels::binary_style::BinaryStyle,
}

impl XmlWriter {
    /// A writer under the options `pairs` of `func`.
    ///
    /// # Errors
    /// An option error, or a datetime pattern that does not build.
    pub fn new(func: &str, pairs: &[(String, String)], env: &XmlEnv) -> Result<Self, KrishivError> {
        let parsed = Opts::parse(pairs, func, env.legacy_time_parser)?;
        let legacy = env.legacy_time_parser;
        let default = |p: &str| DateTimePattern::new(p, Purpose::Format);
        let date = parsed.date.clone().map_or_else(
            || {
                if legacy {
                    Ok(DateTimePattern::new_fast("yyyy-MM-dd"))
                } else {
                    default("yyyy-MM-dd")
                }
            },
            Ok,
        )?;
        let timestamp = parsed.timestamp.clone().map_or_else(
            || {
                if legacy {
                    Ok(DateTimePattern::new_fast("yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
                } else {
                    default(env.timestamp_write_default)
                }
            },
            Ok,
        )?;
        // Spark's generator builds the timestamp formatter eagerly.
        if let Some(e) = timestamp.build_error() {
            return Err(e);
        }
        let ntz = parsed
            .ntz
            .clone()
            .map_or_else(|| default("yyyy-MM-dd'T'HH:mm:ss.SSS"), Ok)?;
        Ok(Self {
            parsed,
            date,
            timestamp,
            ntz,
            zone: Arc::clone(&env.time_zone),
            zone_name: Arc::clone(&env.time_zone_name),
            binary: env.binary_style,
        })
    }

    /// The documents of the rows of `rows` (a NULL row is a NULL document).
    ///
    /// # Errors
    /// A name or character XML cannot hold, or a result past the string offsets.
    pub fn write(&self, rows: &StructArray) -> Result<ArrayRef, KrishivError> {
        self.write_at(rows, 0)
    }

    /// Whether the elements are indented (the `indent` option is not empty).
    #[must_use]
    pub fn indented(&self) -> bool {
        self.parsed.indent.as_deref() != Some("")
    }

    /// As [`Self::write`], each row's element starting at nesting `depth`:
    /// with a depth above 0 a document begins with the line break and the
    /// indent of its level (none without indentation) and has no final line
    /// feed, so a file's root element can hold the documents as they are.
    ///
    /// # Errors
    /// As [`Self::write`].
    pub fn write_at(&self, rows: &StructArray, depth: usize) -> Result<ArrayRef, KrishivError> {
        let parsed = &self.parsed;
        let writing = Writing {
            o: parsed,
            zone: self.zone.as_ref(),
            zone_id: &self.zone_name,
            date: &self.date,
            time: parsed.time.as_ref(),
            timestamp: &self.timestamp,
            ntz: &self.ntz,
            binary: self.binary,
        };
        let mut out = arrow_array::builder::StringBuilder::new();
        let mut total = 0usize;
        for i in 0..rows.len() {
            if rows.is_null(i) {
                out.append_null();
                continue;
            }
            let mut text = String::new();
            writing.struct_element(&mut text, &parsed.row_tag, rows, i, depth)?;
            // Without pretty-printing the document ends with a line feed.
            if depth == 0 && writing.indent().is_none() {
                text.push('\n');
            }
            // The builder's offsets are i32: report instead of panicking.
            total = total.saturating_add(text.len());
            if total > i32::MAX as usize {
                return Err(krishiv_common::error::UnableToAcquireMemory {
                    requested_bytes: total.to_string(),
                    received_bytes: "0".to_owned(),
                }
                .into());
            }
            out.append_value(text);
        }
        Ok(Arc::new(out.finish()) as ArrayRef)
    }
}

impl std::fmt::Debug for XmlEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XmlEnv").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for XmlReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XmlReader").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for XmlWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XmlWriter").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::{infer_rows_ddl, parse_document_with, schema_of_xml_ddl};

    #[test]
    fn the_element_bound_is_a_malformed_record_just_past_it() {
        let doc = "<r><a/><a/></r>";
        assert!(parse_document_with(doc, 3).is_some());
        assert!(parse_document_with(doc, 2).is_none());
    }

    #[test]
    fn a_record_with_many_distinct_names_infers_in_linear_time() {
        // Sizes at which a quadratic merge would take minutes; the test timeout is the guard.
        let kids: String = (0..200_000).map(|i| format!("<a{i}>1</a{i}>")).collect();
        let ddl = schema_of_xml_ddl(&format!("<r>{kids}</r>"), &[], false).unwrap();
        assert!(ddl.starts_with("STRUCT<"));
        // Records that each add a new name merge into one running struct.
        let rows: Vec<String> = (0..100_000)
            .map(|i| format!("<r><n{i}>1</n{i}></r>"))
            .collect();
        let ddl = infer_rows_ddl(rows.iter().map(String::as_str), &[], false, "_c").unwrap();
        assert!(ddl.contains("n99999: BIGINT"));
    }

    #[test]
    fn names_merge_without_regard_to_case() {
        let ddl =
            infer_rows_ddl(["<r><A>1</A></r>", "<r><a>2.5</a></r>"], &[], false, "_c").unwrap();
        assert_eq!(ddl, "STRUCT<A: DOUBLE>");
    }
}
