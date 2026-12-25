// SPDX-License-Identifier: Apache-2.0
//! `from_csv` and `to_csv`: CSV records into structs and back.
//!
//! `from_csv(csvStr, schema[, options])` parses one CSV record per row into
//! the struct its foldable DDL schema names; `to_csv(struct[, options])`
//! renders a struct to one CSV line. Options are parsed once at bind; plans
//! stay data. Malformed rows follow `mode` (`PERMISSIVE` with
//! `columnNameOfCorruptRecord`, `DROPMALFORMED`, `FAILFAST`).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, Field, Fields};
use krishiv_common::error::{ErrorClass, InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::csv::{
    FieldKind, FromCsvOptions, ParseMode, Syntax, ToCsvOptions, Unescaped,
    from_csv as kernel_from_csv, struct_to_csv,
};
use krishiv_kernels::datetime_pattern::{DateTimePattern, ExceptionCheck, Purpose};
use krishiv_kernels::text::{
    option_get_bool, option_to_boolean, spark_string_to_timestamp, spark_string_to_timestamp_ntz,
};

use super::args::{Inputs, internal, is_string, to_utf8, unsupported};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &["from_csv", "to_csv"];

/// The shape of an argument list for error messages.
fn shape(args: &[BindArg]) -> String {
    args.iter()
        .map(|a| match a {
            BindArg::Column { ty, .. } => match ty {
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => 'S',
                DataType::Struct(_) => 'T',
                _ => '?',
            },
            BindArg::Literal(a) => match a.data_type() {
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => 's',
                DataType::Struct(_) => 't',
                DataType::Map(_, _) => 'm',
                DataType::Null => 'n',
                _ => '?',
            },
        })
        .collect()
}

/// Reads a `STRING` literal's value.
pub(super) fn literal_string(arg: &BindArg) -> Result<String, KrishivError> {
    let BindArg::Literal(a) = arg else {
        return Err(internal(
            "a literal schema where a column was bound".to_owned(),
        ));
    };
    let s = to_utf8(a.as_ref())?;
    if s.is_null(0) {
        return Err(internal("a null literal schema".to_owned()));
    }
    Ok(s.value(0).to_owned())
}

/// Parses a DDL schema string into struct fields (Spark's `DataType.fromDDL`).
pub(super) fn struct_fields(ddl: &str) -> Result<Fields, KrishivError> {
    let s = struct_type(ddl)?;
    let fields: Vec<Field> = s
        .fields()
        .iter()
        .map(|f| {
            // Spark reads into `schema.asNullable`.
            let arrow =
                krishiv_types::arrow::client_arrow_type(&f.data_type().as_nullable().to_arrow());
            Field::new(f.name().to_owned(), arrow, true)
        })
        .collect();
    Ok(Fields::from(fields))
}

/// The struct type a schema string names.
pub(super) fn struct_type(ddl: &str) -> Result<krishiv_types::StructType, KrishivError> {
    // The analyzer checked the schema under the session's grammar; a nanosecond type here was enabled.
    let grammar = krishiv_types::TypeGrammar::V4_3Nanos;
    let parsed = krishiv_types::parse_data_type_in(ddl, grammar)
        .or_else(|_: KrishivError| {
            krishiv_types::parse_data_type_in(&format!("STRUCT<{ddl}>"), grammar)
        })
        .or_else(|e| crate::registry::json_schema(ddl, grammar).ok_or(e))?;
    let krishiv_types::DataType::Struct(s) = parsed else {
        // The registry already rejected non-struct schemas; the binding
        // sees only structs.
        return Err(krishiv_common::error::InvalidSchemaNonStructType {
            input_schema: format!("\"{ddl}\""),
            data_type: format!("\"{}\"", parsed.sql()),
        }
        .into());
    };
    Ok(s)
}

/// One `sep`/`delimiter` value with Spark's backslash escapes.
fn parse_sep(raw: &str) -> Result<String, KrishivError> {
    if raw.is_empty() {
        return Err(unsupported("from_csv with an empty separator".to_owned()));
    }
    let mut out = String::new();
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('b') => out.push('\u{8}'),
            Some('f') => out.push('\u{c}'),
            Some('"') => out.push('"'),
            Some('\'') => out.push('\''),
            Some('\\') => out.push('\\'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                let c = u32::from_str_radix(&hex, 16)
                    .ok()
                    .filter(|_| hex.len() == 4)
                    .and_then(char::from_u32)
                    .ok_or_else(|| {
                        unsupported("from_csv with a bad \\u escape in sep".to_owned())
                    })?;
                out.push(c);
            }
            _ => {
                return Err(unsupported(
                    "from_csv with an unsupported escape in sep".to_owned(),
                ));
            }
        }
    }
    Ok(out)
}

/// A single-character option (`quote`, `escape`): `None` when empty.
fn one_char(value: &str, name: &str, func: &str) -> Result<Option<char>, KrishivError> {
    let mut chars = value.chars();
    match (chars.next(), chars.next()) {
        (None, _) => Ok(None),
        (Some(c), None) => Ok(Some(c)),
        _ => Err(unsupported(format!(
            "{func} with option {name} of more than one character"
        ))),
    }
}

/// Reads `MAP<STRING, STRING>` literal options into pairs.
pub(super) fn map_pairs(arg: &BindArg) -> Result<Vec<(String, String)>, KrishivError> {
    let BindArg::Literal(a) = arg else {
        return Err(internal("CSV options that are not a literal".to_owned()));
    };
    let map = a.as_map();
    if map.len() != 1 {
        return Err(internal(format!("CSV options of {} rows", map.len())));
    }
    let keys = to_utf8(map.keys().as_ref())?;
    let values = to_utf8(map.values().as_ref())?;
    let mut out = Vec::with_capacity(keys.len());
    for i in 0..keys.len() {
        if keys.is_null(i) || values.is_null(i) {
            continue;
        }
        out.push((keys.value(i).to_owned(), values.value(i).to_owned()));
    }
    Ok(out)
}

/// Binds the CSV function `name`.
pub(super) fn bind(name: &str, args: &[BindArg], opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    let result = match shape(args).as_str() {
        s if listed == "from_csv" && matches!(s, "Ss" | "SS" | "Ssm" | "SSm" | "Ss?" | "SS?") => {
            bind_from_csv(args, opts)
        }
        s if listed == "to_csv" && matches!(s, "T" | "Tm" | "t" | "tm") => bind_to_csv(args, opts),
        _ => Err(bad_types(listed, args)),
    };
    // Handle shapes the table above misses (e.g. a `Utf8View` column is
    // `S`, but a literal struct or map has its own letters).
    let result = match result {
        Err(e) if args.len() == 2 && listed == "from_csv" && is_string(&args[0].data_type()) => {
            bind_from_csv_fallback(args, opts, e)
        }
        Err(e) if args.len() == 3 && listed == "from_csv" && is_string(&args[0].data_type()) => {
            bind_from_csv_fallback(args, opts, e)
        }
        Err(e) if (args.len() == 1 || args.len() == 2) && listed == "to_csv" => {
            bind_to_csv_fallback(args, opts, e)
        }
        other => other,
    };
    Some((listed, result))
}

/// `from_csv` when the shape table misses (e.g. a `LargeUtf8` column): check
/// by kind rather than by letter.
fn bind_from_csv_fallback(
    args: &[BindArg],
    opts: &BindOptions,
    first_err: KrishivError,
) -> Result<Binding, KrishivError> {
    if !is_string(&args[0].data_type()) {
        return Err(first_err);
    }
    bind_from_csv(args, opts)
}

/// `to_csv` shape fallback: the first argument must be a struct.
fn bind_to_csv_fallback(
    args: &[BindArg],
    opts: &BindOptions,
    first_err: KrishivError,
) -> Result<Binding, KrishivError> {
    if !matches!(args[0].data_type(), DataType::Struct(_)) {
        return Err(first_err);
    }
    bind_to_csv(args, opts)
}

/// Parses shared CSV options from `pairs` for `func`.
struct Parsed {
    /// Tokenizer syntax.
    syntax: Syntax,
    /// Parse mode.
    mode: ParseMode,
    /// Corrupt-record column name.
    corrupt_column: String,
    /// NULL text.
    null_value: String,
    /// NaN text.
    nan: String,
    /// +Inf text.
    pos_inf: String,
    /// -Inf text.
    neg_inf: String,
    /// Date pattern.
    date_pattern: Option<DateTimePattern>,
    /// Time pattern.
    time_pattern: Option<DateTimePattern>,
    /// Timestamp pattern.
    timestamp_pattern: Option<DateTimePattern>,
    /// Timestamp_ntz pattern.
    ntz_pattern: Option<DateTimePattern>,
    /// Fallback to lenient grammar.
    fallback: bool,
    /// `enableDateTimeParsingFallback` as written (`None`: not named).
    fallback_option: Option<bool>,
    /// `preferDate` (on unless named off): a read without `dateFormat`
    /// takes the strict `yyyy-MM-dd` (`CSVOptions.dateFormatInRead`).
    prefer_date: bool,
    /// `spark.sql.legacy.timeParserPolicy=LEGACY`.
    legacy: bool,
    /// Quote every value (`to_csv` write).
    quote_all: bool,
    /// Quote values holding a quote.
    escape_quotes: bool,
    /// Custom line separator.
    line_sep: Option<String>,
}

/// A `dateFormat` / `timestampFormat` / `timestampNTZFormat` option, compiled
/// for the operation: `to_csv` formats, `from_csv` parses. Spark's pattern
/// errors pass through; only a pattern letter this engine lacks becomes an
/// unsupported-feature error naming the option.
pub(super) fn datetime_option(
    pattern: &str,
    func: &str,
    option: &str,
) -> Result<DateTimePattern, KrishivError> {
    let purpose = if func == "to_csv" {
        Purpose::Format
    } else {
        Purpose::Parse
    };
    datetime_option_as(pattern, func, option, purpose)
}

/// [`datetime_option`] for an explicit `purpose` (the XML functions).
pub(super) fn datetime_option_as(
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

impl Parsed {
    /// Defaults for `func`.
    fn defaults(legacy: bool) -> Self {
        Self {
            legacy,
            syntax: Syntax::default(),
            mode: ParseMode::Permissive,
            corrupt_column: "_corrupt_record".to_owned(),
            null_value: String::new(),
            nan: "NaN".to_owned(),
            pos_inf: "Inf".to_owned(),
            neg_inf: "-Inf".to_owned(),
            date_pattern: None,
            time_pattern: None,
            timestamp_pattern: None,
            ntz_pattern: None,
            fallback: legacy,
            fallback_option: None,
            prefer_date: true,
            quote_all: false,
            escape_quotes: true,
            line_sep: None,
        }
    }

    /// Applies `pairs` for `func` (analysis already checked the map holds
    /// strings).
    fn apply(&mut self, pairs: &[(String, String)], func: &str) -> Result<(), KrishivError> {
        for (k, v) in pairs {
            // Option names are case-insensitive in Spark.
            let lower = k.to_ascii_lowercase();
            match lower.as_str() {
                "sep" | "delimiter" => {
                    if lower.as_str() == "delimiter"
                        && pairs.iter().any(|(k2, _)| k2.eq_ignore_ascii_case("sep"))
                    {
                        // `sep` wins when both are given (as Spark's reader does).
                        continue;
                    }
                    self.syntax.sep = parse_sep(v)?;
                }
                "quote" => self.syntax.quote = one_char(v, "quote", func)?,
                "escape" => self.syntax.escape = one_char(v, "escape", func)?,
                "chartoescapequoteescaping" => {
                    self.syntax.escape_escape = one_char(v, "charToEscapeQuoteEscaping", func)?;
                }
                "nullvalue" => self.null_value = v.clone(),
                "nanvalue" => self.nan = v.clone(),
                "positiveinf" => self.pos_inf = v.clone(),
                "negativeinf" => self.neg_inf = v.clone(),
                "mode" => {
                    self.mode = match v.to_ascii_uppercase().as_str() {
                        // Spark's `from_csv` and `to_csv` accept PERMISSIVE and
                        // FAILFAST only.
                        "DROPMALFORMED" => {
                            return Err(krishiv_common::error::ParseModeUnsupported {
                                func_name: format!("`{func}`"),
                                mode: "DROPMALFORMED".to_owned(),
                            }
                            .into());
                        }
                        "FAILFAST" => ParseMode::FailFast,
                        // PERMISSIVE, and, as Spark's `ParseMode.fromString`, any other text.
                        _ => ParseMode::Permissive,
                    };
                }
                "columnnameofcorruptrecord" => self.corrupt_column = v.clone(),
                // Under LEGACY these two are Spark's lenient `FastDateFormat`
                // (built lazily: a bad pattern only surfaces on use).
                "dateformat" => {
                    self.date_pattern = Some(if self.legacy {
                        DateTimePattern::new_fast(v)
                    } else {
                        datetime_option(v, func, "dateFormat")?
                    });
                }
                "timestampformat" => {
                    self.timestamp_pattern = Some(if self.legacy {
                        DateTimePattern::new_fast(v)
                    } else {
                        datetime_option(v, func, "timestampFormat")?
                    });
                }
                // Spark's NTZ formatter (`forTimestampNTZ`) is never the
                // legacy one.
                "timestampntzformat" => {
                    self.ntz_pattern = Some(datetime_option(v, func, "timestampNTZFormat")?);
                }
                // Scala's `toBoolean` under either policy (a plain
                // `IllegalArgumentException` in Spark for anything else).
                "enabledatetimeparsingfallback" => {
                    self.fallback = option_to_boolean("CSV", "enableDateTimeParsingFallback", v)?;
                    self.fallback_option = Some(self.fallback);
                }
                // `CSVOptions.getBool`: never read under LEGACY (always off),
                // else `true` or `false` in any case or
                // `_LEGACY_ERROR_TEMP_2147` (Spark 4.2.1 / 4.3.0 runs).
                "preferdate" if !self.legacy => {
                    self.prefer_date = option_get_bool("preferDate", v)?;
                }
                "timeformat" => {
                    self.time_pattern = Some(datetime_option(v, func, "timeFormat")?);
                }
                // `header`: ignored for `from_csv` (Spark ignores it);
                // `to_csv` never writes one. Still read by `getBool`.
                "header" => {
                    option_get_bool("header", v)?;
                }
                // `preferDate` under LEGACY: never read, any value goes.
                "preferdate" => {}
                "emptyvalue" => self.syntax.empty_value = v.clone(),
                "ignoreleadingwhitespace" => {
                    self.syntax.ltrim = option_get_bool("ignoreLeadingWhiteSpace", v)?;
                }
                "ignoretrailingwhitespace" => {
                    self.syntax.rtrim = option_get_bool("ignoreTrailingWhiteSpace", v)?;
                }
                "quoteall" => self.quote_all = option_get_bool("quoteAll", v)?,
                "escapequotes" => self.escape_quotes = option_get_bool("escapeQuotes", v)?,
                // No effect on the three expressions (Spark 4.2.1 / 4.3.0
                // runs: equal results for unset, `true` and `false`, the
                // `csv_values` section of `text-bool-options.json`), but
                // Spark reads each value when it builds `CSVOptions`.
                "inferschema" => {
                    option_get_bool("inferSchema", v)?;
                }
                "enforceschema" => {
                    option_get_bool("enforceSchema", v)?;
                }
                "columnpruning" => {
                    option_get_bool("columnPruning", v)?;
                }
                "multiline" => {
                    option_to_boolean("CSV", "multiLine", v)?;
                }
                "linesep" => {
                    if v != "\n" {
                        self.line_sep = Some(v.clone());
                    }
                }
                "unescapedquotehandling" => {
                    self.syntax.unescaped = match v.to_ascii_uppercase().as_str() {
                        "STOP_AT_CLOSING_QUOTE" => Unescaped::StopAtClosingQuote,
                        "BACK_TO_DELIMITER" => Unescaped::BackToDelimiter,
                        "STOP_AT_DELIMITER" => Unescaped::StopAtDelimiter,
                        "SKIP_VALUE" => Unescaped::SkipValue,
                        "RAISE_ERROR" => Unescaped::RaiseError,
                        _ => {
                            return Err(unsupported(format!(
                                "{func} with option unescapedQuoteHandling={v}"
                            )));
                        }
                    };
                }
                "maxcolumns" => {
                    if let Ok(n) = v.parse::<usize>() {
                        self.syntax.max_columns = n.max(1);
                    }
                }
                "maxcharspercolumn" => {
                    if let Ok(n) = v.parse::<i64>() {
                        self.syntax.max_chars = (n >= 0).then(|| usize::try_from(n).ok()).flatten();
                    }
                }
                _ => {
                    return Err(KrishivUnsupportedFeature {
                        feature: format!("{func} with option {k}"),
                    }
                    .into());
                }
            }
        }
        // `sep` wins over `delimiter` when both are given.
        Ok(())
    }
}

/// Binds `from_csv(csvStr, schema[, options])`.
fn bind_from_csv(args: &[BindArg], opts: &BindOptions) -> Result<Binding, KrishivError> {
    if args.len() < 2 || args.len() > 3 {
        return Err(bad_types("from_csv", args));
    }
    if !is_string(&args[0].data_type()) {
        return Err(bad_types("from_csv", args));
    }
    let ddl = literal_string(&args[1])?;
    let fields = struct_fields(&ddl)?;
    let kinds: Vec<FieldKind> = struct_type(&ddl)?
        .fields()
        .iter()
        .zip(fields.iter())
        .map(|(spark, f)| {
            FieldKind::of_read(spark.data_type(), f.data_type()).map_err(|_| {
                KrishivUnsupportedFeature {
                    feature: "from_csv with a nested field type".to_owned(),
                }
            })
        })
        .collect::<Result<_, _>>()?;
    let mut parsed = Parsed::defaults(opts.legacy_time_parser);
    let mut pairs = Vec::new();
    if args.len() == 3 {
        // Options are a `MAP<STRING, STRING>` literal (analysis checked the
        // types); anything else was refused during analysis.
        if !matches!(args[2].data_type(), DataType::Map(_, _)) {
            return Err(bad_types("from_csv", args));
        }
        pairs = map_pairs(&args[2])?;
        parsed.apply(&pairs, "from_csv")?;
    }
    let exception_check = opts.exception_time_parser.then(|| exception_check(&pairs));
    // `UnivocityParser`: a timestamp nothing read is read again without `GMT`
    // unless the option says otherwise, under LEGACY or without a
    // `timestampFormat` option (decided before LEGACY names its default).
    let timestamp_fallback = parsed
        .fallback_option
        .unwrap_or(opts.legacy_time_parser || parsed.timestamp_pattern.is_none());
    if opts.legacy_time_parser {
        // `CSVOptions` under LEGACY: Spark's default patterns are explicit.
        parsed
            .date_pattern
            .get_or_insert_with(|| DateTimePattern::new_fast("yyyy-MM-dd"));
        parsed
            .timestamp_pattern
            .get_or_insert_with(|| DateTimePattern::new_fast("yyyy-MM-dd'T'HH:mm:ss.SSSXXX"));
    }
    // `UnivocityParser`: a date falls back to the lenient grammar unless the
    // option says otherwise, under LEGACY or without a `dateFormat` option.
    let date_fallback = parsed
        .fallback_option
        .unwrap_or(opts.legacy_time_parser || parsed.date_pattern.is_none());
    if parsed.prefer_date && !opts.legacy_time_parser && parsed.date_pattern.is_none() {
        parsed.date_pattern = Some(datetime_option("yyyy-MM-dd", "from_csv", "dateFormat")?);
    }
    let corrupt = fields
        .iter()
        .position(|f| f.name() == &parsed.corrupt_column);
    // A corrupt-record column must be a string.
    if corrupt.is_some() {
        let declared = struct_type(&ddl)?;
        if let Some(field) = declared
            .fields()
            .iter()
            .find(|f| f.name() == parsed.corrupt_column)
        {
            super::json::check_corrupt_column(&parsed.corrupt_column, field.data_type())?;
        }
    }
    let return_type = DataType::Struct(fields.clone());
    let zone: Arc<dyn TimeZoneRules> = Arc::clone(&opts.time_zone);
    let date_pattern = parsed.date_pattern.clone();
    let time_pattern = parsed.time_pattern.clone();
    let timestamp_pattern = parsed.timestamp_pattern.clone();
    let ntz_pattern = parsed.ntz_pattern.clone();
    let from_opts = FromCsvOptions {
        syntax: parsed.syntax,
        mode: parsed.mode,
        null_value: parsed.null_value,
        nan: parsed.nan,
        pos_inf: parsed.pos_inf,
        neg_inf: parsed.neg_inf,
        date_pattern,
        time_pattern,
        timestamp_pattern,
        ntz_pattern,
        fallback: parsed.fallback,
        date_fallback,
        timestamp_fallback,
        exception_check,
        time_micros_only: opts.kernel.spark_version() < krishiv_kernels::SparkVersion::V4_3,
    };
    // A time-only timestamp (`12:30:00`) is today's, in the session zone.
    let today = krishiv_kernels::datetime::current_date(opts.query_start_micros, zone.as_ref())
        .map_err(KrishivError::from)?;
    Ok(Binding::new(return_type, move |x: &Inputs<'_>| {
        let csv = x.strings(0)?;
        let zone_ref: &dyn TimeZoneRules = zone.as_ref();
        let parse_timestamp = |s: &str| {
            spark_string_to_timestamp(s, zone_ref, today)
                .map_err(|e| krishiv_kernels::error::KernelError::with_row(None, e))
        };
        let parse_ntz = |s: &str| -> Result<Option<i64>, krishiv_kernels::error::KernelError> {
            Ok(spark_string_to_timestamp_ntz(s))
        };
        let out = kernel_from_csv(
            &csv,
            &fields,
            &kinds,
            corrupt,
            &from_opts,
            zone_ref,
            &parse_timestamp,
            &parse_ntz,
        )
        .map_err(|e| e.error().clone())?;
        Ok(Arc::new(out) as ArrayRef)
    }))
}

/// The `timeParserPolicy=EXCEPTION` check of a reader's options `pairs` (the last of a name,
/// case ignored, as [`Parsed::apply`] reads them).
pub(super) fn exception_check(pairs: &[(String, String)]) -> ExceptionCheck {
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

/// Binds `to_csv(struct[, options])`.
fn bind_to_csv(args: &[BindArg], opts: &BindOptions) -> Result<Binding, KrishivError> {
    if args.len() > 2 {
        return Err(bad_types("to_csv", args));
    }
    let DataType::Struct(fields) = args[0].data_type() else {
        return Err(bad_types("to_csv", args));
    };
    let kinds: Vec<FieldKind> = fields
        .iter()
        .map(|f| {
            FieldKind::of_write(f.data_type()).map_err(|_| {
                krishiv_common::error::UnsupportedDataTypeForDatasource {
                    format: "CSV".to_owned(),
                    column_name: format!("`{}`", f.name()),
                    column_type: format!("\"{}\"", f.data_type()),
                }
            })
        })
        .collect::<Result<_, _>>()?;
    let mut parsed = Parsed::defaults(opts.legacy_time_parser);
    // Writing defaults (Spark's CSV writer): an empty string is written as
    // two quotes, and the whitespace around a value is dropped.
    parsed.syntax.empty_value = "\"\"".to_owned();
    parsed.syntax.ltrim = true;
    parsed.syntax.rtrim = true;
    if args.len() == 2 {
        if !matches!(args[1].data_type(), DataType::Map(_, _)) {
            return Err(bad_types("to_csv", args));
        }
        let pairs = map_pairs(&args[1])?;
        parsed.apply(&pairs, "to_csv")?;
    }
    let zone: Arc<dyn TimeZoneRules> = Arc::clone(&opts.time_zone);
    // The session zone's id, for the `VV` and `z` pattern letters (as `to_xml`).
    let zone_name: Arc<str> = Arc::clone(&opts.time_zone_name);
    let date_pattern = parsed.date_pattern.clone().or_else(|| {
        if opts.legacy_time_parser {
            Some(DateTimePattern::new_fast("yyyy-MM-dd"))
        } else {
            DateTimePattern::new("yyyy-MM-dd", Purpose::Format).ok()
        }
    });
    let timestamp_pattern = parsed.timestamp_pattern.clone().or_else(|| {
        if opts.legacy_time_parser {
            Some(DateTimePattern::new_fast("yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
        } else {
            DateTimePattern::new(opts.timestamp_write_default(), Purpose::Format).ok()
        }
    });
    // Spark's writer builds the timestamp formatter eagerly.
    if let Some(e) = timestamp_pattern
        .as_ref()
        .and_then(DateTimePattern::build_error)
    {
        return Err(e);
    }
    let ntz_pattern = parsed
        .ntz_pattern
        .clone()
        .or_else(|| DateTimePattern::new("yyyy-MM-dd'T'HH:mm:ss.SSS", Purpose::Format).ok());
    let to_opts = ToCsvOptions {
        binary: opts.binary_style,
        syntax: parsed.syntax,
        quote_all: parsed.quote_all,
        escape_quotes: parsed.escape_quotes,
        line_sep: parsed.line_sep,
        null_value: parsed.null_value,
        date_pattern: date_pattern.clone(),
        // `HH:mm:ss` writes through Spark's fraction formatter.
        time_pattern: parsed
            .time_pattern
            .clone()
            .filter(|p| !p.is_default_time_pattern()),
        timestamp_pattern: timestamp_pattern.clone(),
        ntz_pattern: ntz_pattern.clone(),
    };
    Ok(Binding::new(DataType::Utf8, move |x: &Inputs<'_>| {
        let col = x.plain_column(0)?;
        let col = col.as_struct();
        let zone_ref: &dyn TimeZoneRules = zone.as_ref();
        let missing = || {
            krishiv_kernels::error::KernelError::with_row(
                None,
                KrishivError::from(InternalError {
                    message: "a pattern for writing".to_owned(),
                }),
            )
        };
        let format_date = |d: i32| match &date_pattern {
            Some(p) => p
                .format_date(d)
                .map_err(|e| krishiv_kernels::error::KernelError::with_row(None, e)),
            None => Err(missing()),
        };
        let format_timestamp = |m: i64, rest: Option<u16>| match &timestamp_pattern {
            Some(p) => {
                let zone = krishiv_kernels::datetime_pattern::Zone {
                    id: &zone_name,
                    rules: zone_ref,
                };
                match rest {
                    Some(rest) => p.format_timestamp_nanos(m, rest, zone),
                    None => p.format_timestamp(m, zone),
                }
                .map_err(|e| krishiv_kernels::error::KernelError::with_row(None, e))
            }
            None => Err(missing()),
        };
        let format_ntz = |m: i64, rest: u16| match &ntz_pattern {
            Some(p) => p
                .format_local_nanos(m, rest)
                .map_err(|e| krishiv_kernels::error::KernelError::with_row(None, e)),
            None => Err(missing()),
        };
        let out = struct_to_csv(
            col,
            &kinds,
            &to_opts,
            &format_date,
            &format_timestamp,
            &format_ntz,
        )
        .map_err(|e| e.error().clone())?;
        Ok(Arc::new(out) as ArrayRef)
    }))
}
