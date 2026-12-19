// SPDX-License-Identifier: Apache-2.0
//! Schema inference for XML (`schema_of_xml` and the data source): the inferred type of every element, merged across records.

use super::*;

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
    // Spark's `isDouble`: after the sign the text starts with a digit or `.` (so `NaN` and `Infinity` are strings) and
    // does not end in d, D, f or F; an overflowing `1e309` is a double (infinity). Java's parser trims, so text read
    // untrimmed that has spaces is not a number.
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let double_shape = unsigned.starts_with(|c: char| c.is_ascii_digit() || c == '.')
        && !unsigned.ends_with(['d', 'D', 'f', 'F']);
    if double_shape
        && text.trim() == text
        && krishiv_kernels::text::java_parse_double(text).is_some()
    {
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

/// `(precision, scale)` of a decimal text (`1.5`, `-.25`, `9007199254740993.0e0`, an integer beyond `long`), else
/// `None`: Java's `BigDecimal` of the text, whose exponent moves the point (precision never below the scale; a
/// negative scale is not a decimal here, as in Spark's `DecimalType(max(precision, scale), scale)` over `1E+3`).
fn decimal_shape(text: &str) -> Option<(u32, u32)> {
    let body = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (mantissa, exp) = match body.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (body, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if !int.bytes().all(|b| b.is_ascii_digit())
        || !frac.bytes().all(|b| b.is_ascii_digit())
        || (int.is_empty() && frac.is_empty())
    {
        return None;
    }
    let scale = i64::try_from(frac.len()).ok()?.checked_sub(exp)?;
    let unscaled = format!("{int}{frac}");
    let significant = i64::try_from(unscaled.trim_start_matches('0').len().max(1)).ok()?;
    if scale < 0 {
        return None;
    }
    let precision = significant.max(scale);
    if precision > 38 {
        return None;
    }
    Some((u32::try_from(precision).ok()?, u32::try_from(scale).ok()?))
}

/// The type both `a` and `b` can be read as.
fn merge(a: T, b: T, tag: &str, cs: bool) -> T {
    match (a, b) {
        (T::Null, x) | (x, T::Null) => x,
        (x, y) if x == y => x,
        (T::Long | T::Decimal(..), T::Double) | (T::Double, T::Long | T::Decimal(..)) => T::Double,
        // Decimals (a `long` counts as DECIMAL(20,0)) widen to the scale and integer digits of the larger: `1.5` and `2` give
        // DECIMAL(21,1); past 38 digits they are a double.
        (T::Decimal(p1, s1), T::Decimal(p2, s2)) => widen_decimal(p1, s1, p2, s2),
        (T::Decimal(p, s), T::Long) | (T::Long, T::Decimal(p, s)) => widen_decimal(p, s, 20, 0),
        (T::Date, T::Timestamp) | (T::Timestamp, T::Date) => T::Timestamp,
        (T::Array(x), T::Array(y)) => T::Array(Box::new(merge(*x, *y, tag, cs))),
        (T::Array(x), y) | (y, T::Array(x)) => T::Array(Box::new(merge(*x, y, tag, cs))),
        (T::Struct(x), T::Struct(y)) => T::Struct(merge_fields(x, y.fields, tag, cs)),
        // An element with attributes or children meets one that is a bare value: the value joins the struct as its value tag.
        (T::Struct(x), y) | (y, T::Struct(x)) if x.index.contains_key(&name_key(tag, cs)) => {
            T::Struct(merge_fields(x, vec![(tag.to_owned(), y)], tag, cs))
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

/// The key two names match by: the name itself under `spark.sql.caseSensitive`, else lower-cased.
fn name_key(name: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        name.to_owned()
    } else {
        name.to_ascii_lowercase()
    }
}

/// The union of two field lists; names match without regard to case (unless `cs`) and the
/// first spelling stays.
fn merge_fields(mut a: Rec, b: Vec<(String, T)>, tag: &str, cs: bool) -> Rec {
    for (name, t) in b {
        let key = name_key(&name, cs);
        match a.index.get(&key) {
            Some(&i) => {
                let old = std::mem::replace(&mut a.fields[i].1, T::Null);
                a.fields[i].1 = merge(old, t, tag, cs);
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
            o.case_sensitive,
        );
    }
    if !text_blank {
        fields = merge_fields(
            fields,
            vec![(o.value_tag.clone(), infer_leaf(&e.text, o))],
            &o.value_tag,
            o.case_sensitive,
        );
    }
    let mut seen: Vec<(String, T, usize)> = Vec::new();
    // Child names are compared case-insensitively: one lower-cased key per child, looked up in a map, not searched for in a list.
    let mut index: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for c in &e.children {
        let t = infer_elem(c, o, false);
        let name = local(&c.name);
        let key = name_key(&name, o.case_sensitive);
        match index.get(&key) {
            Some(&i) => {
                let old = std::mem::replace(&mut seen[i].1, T::Null);
                seen[i].1 = merge(old, t, &o.value_tag, o.case_sensitive);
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
        fields = merge_fields(fields, vec![(name, t)], &o.value_tag, o.case_sensitive);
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
            Some(m) => merge(m, t, &self.opts.value_tag, self.opts.case_sensitive),
            None => t,
        });
        true
    }

    /// Whether a text that reads as a time infers as `TIME` (off until set).
    pub(crate) fn set_time_type(&mut self, time_type: bool) {
        self.opts.time_type = time_type;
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
                self.opts.case_sensitive,
            ));
            self.merged = Some(match self.merged.take() {
                Some(m) => merge(m, extra, &self.opts.value_tag, self.opts.case_sensitive),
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
