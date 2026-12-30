// SPDX-License-Identifier: Apache-2.0
//! The execution binding of built-in scalar functions: [`bind_scalar`] turns
//! a function name and its argument types into a [`ScalarFunction`] the
//! physical planner calls once per batch.
//!
//! The binding is free of the plan IR: it sees Arrow types and values only,
//! so it sits next to the kernels (layer L2) and any evaluator can use it.
//! Arguments arrive **after** the analyzer's implicit casts, so a binding
//! accepts exactly the types its function's signature produces (plus the
//! storage alternatives of ADR 0009 for strings and binary: `Utf8View`,
//! `LargeUtf8`, `BinaryView`, `LargeBinary` are read as `Utf8`/`Binary`).
//! Results use the plain carriers: `Utf8`, `Binary`, `Date32`,
//! `Timestamp(Microsecond, "UTC")` for `timestamp`.
//!
//! The canonical operators (`+`, `==`, `like`, `when`, `concat`, ...) and
//! `CAST` are not registry functions; the evaluator implements them, and the
//! conditionals (`if`, `coalesce`, ...), which evaluate their arguments
//! lazily ([`crate::registry::Execution::Evaluator`]).
//!
//! # Calling convention
//!
//! [`ScalarFunction::invoke`] takes one [`Arg`] per bound argument: a column
//! of `rows` values or a literal as a one-row array. The result always has
//! `rows` values, also when every argument is a literal.

mod aes;
mod approx_top_k;
mod args;
mod arith;
mod array;
mod array_edit;
mod array_scan;
mod array_set;
mod array_shape;
mod avro;
mod bitmap;
mod bitwise;
mod chars;
mod codec;
mod collation;
mod collection;
mod csv;
mod datetime;
mod element;
mod format;
mod geo;
mod hash;
mod hll;
mod interval;
mod json;
mod json_tuple;
mod kll;
mod map;
mod math;
mod mersenne;
mod misc;
mod nanos;
mod number;
mod predicate;
mod protobuf;
mod random;
mod regex;
mod session;
mod shuffle;
mod string;
mod r#struct;
mod text43;
mod theta;
mod time_window;
mod tuple;
mod udf;
mod url;
mod variant;
mod vector;
mod xml;
mod xpath;

pub use json::schema_of_json_ddl;
pub use random::is_stateful;
pub use regex::{Find, FullMatch, extract_all_pieces, split_regex};
pub use xml::schema_of_xml_ddl;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use arrow_array::ArrayRef;
use arrow_schema::DataType;
use krishiv_common::error::KrishivError;
use krishiv_kernels::KernelCtx;
use krishiv_kernels::cast::{FixedOffset, TimeZoneRules};
use krishiv_kernels::map::DedupPolicy;
use krishiv_kernels::string::CharsetOptions;

pub use args::Arg;
use args::{Inputs, broadcast, internal, unsupported};
pub use udf::{bind_udf, failed_execute};

/// An argument as the planner knows it when binding.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum BindArg {
    /// A value computed per row, of this type; `nullable` whether it may be
    /// null (struct construction copies it into its fields).
    Column {
        /// The argument's Arrow type.
        ty: DataType,
        /// Whether the argument may be null.
        nullable: bool,
    },
    /// A literal, as a one-row array. Some functions need the value to
    /// bind (the field of `extract`); others treat it as a column.
    Literal(ArrayRef),
}

impl BindArg {
    /// The argument's Arrow type.
    #[must_use]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Column { ty, .. } => ty.clone(),
            Self::Literal(a) => a.data_type().clone(),
        }
    }

    /// Whether the argument may be null: the column flag, or a null literal.
    #[must_use]
    pub fn nullable(&self) -> bool {
        match self {
            Self::Column { nullable, .. } => *nullable,
            Self::Literal(a) => a.logical_null_count() > 0,
        }
    }
}

impl From<DataType> for BindArg {
    fn from(t: DataType) -> Self {
        Self::Column {
            ty: t,
            nullable: true,
        }
    }
}

/// The session state a binding may read. Everything a function's result
/// depends on besides its arguments is here, so a bound function is a pure
/// function of its inputs.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BindOptions {
    /// `spark.sql.ansi.enabled`: whether overflow and invalid input raise.
    pub ansi: bool,
    /// The kernel context: CPU target and the Spark version whose error
    /// classes and messages kernels raise.
    pub kernel: KernelCtx,
    /// The session time zone (`spark.sql.session.timeZone`), resolved.
    pub time_zone: Arc<dyn TimeZoneRules>,
    /// The session time zone id as Spark normalises it (`GMT+05:00` for
    /// `GMT+5`, `Z` for `+00:00`): what `VV`/`z` patterns print. Always
    /// consistent with [`Self::time_zone`]; a region session zone's rules
    /// cannot cross the plan boundary yet, so functions that need them fail
    /// to bind instead.
    pub time_zone_name: Arc<str>,
    /// `spark.sql.session.timeZone` as configured: what `current_timezone`
    /// returns, not normalised.
    pub configured_time_zone: Arc<str>,
    /// The query's start instant, in microseconds since the epoch (UTC):
    /// `current_date` and `current_timestamp` read it, so one query sees one
    /// clock.
    pub query_start_micros: i64,
    /// `spark.sql.decimalOperations.allowPrecisionLoss`: the result types of
    /// decimal arithmetic (`pmod`, `try_add`, ...).
    pub decimal_precision_loss: bool,
    /// `spark.sql.mapKeyDedupPolicy`: how the map functions resolve
    /// duplicate keys.
    pub map_key_dedup_policy: DedupPolicy,
    /// `spark.sql.legacy.javaCharsets` and
    /// `spark.sql.legacy.codingErrorAction`: what `encode` and `decode`
    /// accept and do with what they cannot map.
    pub charsets: CharsetOptions,
    /// `spark.sql.legacy.timeParserPolicy = LEGACY`: the pattern functions
    /// use `SimpleDateFormat`, and the JSON, CSV and XML functions the
    /// lenient `FastDateFormat` for their `DATE` and `TIMESTAMP` fields.
    pub legacy_time_parser: bool,
    /// `spark.sql.legacy.timeParserPolicy = EXCEPTION`: `from_json`, `from_csv` and `from_xml`
    /// raise `INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER` on a `DATE`,
    /// `TIMESTAMP` or `TIMESTAMP_NTZ` text the new parser refuses and the legacy one reads.
    pub exception_time_parser: bool,
    /// `spark.sql.files.supportSecondOffsetFormat` (`krishiv.io.text.secondOffsets`, off under
    /// the 3.5 profile): outside `LEGACY`, the default `timestampFormat` of `to_json`, `to_csv`
    /// and `to_xml` keeps the seconds of a zone offset (`-07:52:58`), as the file writers do.
    pub second_offsets: bool,
    /// `spark.sql.binaryOutputStyle`: how `to_csv` and `to_xml` print a `BINARY` field (an
    /// unset config prints `[45 61]`, which is `HEX_DISCRETE`).
    pub binary_style: krishiv_kernels::binary_style::BinaryStyle,
    /// The session's user (`current_user()`).
    pub user: Arc<str>,
    /// Counts the unseeded random binds of one plan instantiation, in
    /// compilation order: each draws its own query-seeded stream (Spark's
    /// `ResolveRandomSeed` assigns each its own seed), while one plan
    /// always draws the same streams.
    pub seed_salt: Arc<AtomicU64>,
}

impl BindOptions {
    /// ANSI mode on, the best CPU target, Spark 4.2, `UTC`, query start at
    /// the epoch.
    #[must_use]
    pub fn new() -> Self {
        Self {
            ansi: true,
            kernel: KernelCtx::new(),
            time_zone: Arc::new(FixedOffset(0)),
            time_zone_name: Arc::from("UTC"),
            configured_time_zone: Arc::from("UTC"),
            query_start_micros: 0,
            decimal_precision_loss: true,
            map_key_dedup_policy: DedupPolicy::Exception,
            charsets: CharsetOptions {
                java_charsets: false,
                replace_malformed: false,
            },
            legacy_time_parser: false,
            exception_time_parser: false,
            second_offsets: true,
            binary_style: krishiv_kernels::binary_style::BinaryStyle::HexDiscrete,
            user: Arc::from("unknown"),
            seed_salt: Arc::new(AtomicU64::new(0)),
        }
    }

    /// With `spark.sql.ansi.enabled = ansi`.
    #[must_use]
    pub fn with_ansi(mut self, ansi: bool) -> Self {
        self.ansi = ansi;
        self
    }

    /// With this kernel context.
    #[must_use]
    pub fn with_kernel(mut self, kernel: KernelCtx) -> Self {
        self.kernel = kernel;
        self
    }

    /// With this session time zone.
    #[must_use]
    pub fn with_time_zone(mut self, zone: Arc<dyn TimeZoneRules>) -> Self {
        self.time_zone = zone;
        self
    }

    /// With this session time zone id (see [`Self::time_zone_name`]).
    #[must_use]
    pub fn with_time_zone_name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.time_zone_name = name.into();
        self
    }

    /// With this configured session time zone (see
    /// [`Self::configured_time_zone`]).
    #[must_use]
    pub fn with_configured_time_zone(mut self, name: impl Into<Arc<str>>) -> Self {
        self.configured_time_zone = name.into();
        self
    }

    /// With `spark.sql.decimalOperations.allowPrecisionLoss = loss`.
    #[must_use]
    pub fn with_decimal_precision_loss(mut self, loss: bool) -> Self {
        self.decimal_precision_loss = loss;
        self
    }

    /// With `spark.sql.mapKeyDedupPolicy = policy`.
    #[must_use]
    pub const fn with_map_key_dedup_policy(mut self, policy: DedupPolicy) -> Self {
        self.map_key_dedup_policy = policy;
        self
    }

    /// With `spark.sql.legacy.timeParserPolicy = LEGACY` when `on`.
    #[must_use]
    pub const fn with_legacy_time_parser(mut self, on: bool) -> Self {
        self.legacy_time_parser = on;
        self
    }

    /// With `spark.sql.legacy.timeParserPolicy = EXCEPTION` when `on`.
    #[must_use]
    pub const fn with_exception_time_parser(mut self, on: bool) -> Self {
        self.exception_time_parser = on;
        self
    }

    /// With `spark.sql.files.supportSecondOffsetFormat = on`.
    #[must_use]
    pub const fn with_second_offsets(mut self, on: bool) -> Self {
        self.second_offsets = on;
        self
    }

    /// The default `timestampFormat` of `to_json`, `to_csv` and `to_xml`
    /// outside `LEGACY`: Spark's `FileSourceOptions.commonTimestampFormat`
    /// (`[.SSS]` prints the fraction whenever it formats).
    #[must_use]
    pub(crate) const fn timestamp_write_default(&self) -> &'static str {
        if self.second_offsets {
            "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]"
        } else {
            "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]"
        }
    }

    /// With `spark.sql.binaryOutputStyle = style`.
    #[must_use]
    pub const fn with_binary_style(
        mut self,
        style: krishiv_kernels::binary_style::BinaryStyle,
    ) -> Self {
        self.binary_style = style;
        self
    }

    /// With these `encode`/`decode` switches.
    #[must_use]
    pub const fn with_charset_options(mut self, charsets: CharsetOptions) -> Self {
        self.charsets = charsets;
        self
    }

    /// With this session user (`current_user()`, `user()`, `session_user()`).
    #[must_use]
    pub fn with_user(mut self, user: impl Into<Arc<str>>) -> Self {
        self.user = user.into();
        self
    }

    /// The options a stored query keeps, by name: all of them but the CPU
    /// target, the time zone, the user, the query's start and the random
    /// seed counter, which are those of the run that reads the query.
    ///
    /// The fields are listed without `..`, so a new option does not compile
    /// until somebody decides on which side it is. An option left out here
    /// must not change a function [`is_argument_pure`] accepts.
    #[must_use]
    pub fn stored_settings(&self) -> BTreeMap<String, String> {
        let Self {
            ansi,
            kernel,
            time_zone: _,
            time_zone_name: _,
            configured_time_zone: _,
            query_start_micros: _,
            decimal_precision_loss,
            map_key_dedup_policy,
            charsets:
                CharsetOptions {
                    java_charsets,
                    replace_malformed,
                },
            legacy_time_parser,
            exception_time_parser,
            second_offsets,
            binary_style,
            user: _,
            seed_salt: _,
        } = self;
        [
            ("ansi", ansi.to_string()),
            ("spark_version", format!("{:?}", kernel.spark_version())),
            ("decimal_precision_loss", decimal_precision_loss.to_string()),
            ("map_key_dedup_policy", format!("{map_key_dedup_policy:?}")),
            ("java_charsets", java_charsets.to_string()),
            ("replace_malformed", replace_malformed.to_string()),
            ("legacy_time_parser", legacy_time_parser.to_string()),
            ("exception_time_parser", exception_time_parser.to_string()),
            ("second_offsets", second_offsets.to_string()),
            ("binary_style", format!("{binary_style:?}")),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect()
    }

    /// With this counter of unseeded random binds (see
    /// [`Self::seed_salt`]).
    #[must_use]
    pub fn with_seed_salt(mut self, seed_salt: Arc<AtomicU64>) -> Self {
        self.seed_salt = seed_salt;
        self
    }

    /// With this query start instant (microseconds since the epoch, UTC).
    #[must_use]
    pub fn with_query_start(mut self, micros: i64) -> Self {
        self.query_start_micros = micros;
        self
    }
}

impl Default for BindOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// A built-in scalar function bound to its argument types: what the
/// evaluator calls per batch.
pub trait ScalarFunction: Send + Sync + fmt::Debug {
    /// The function's canonical name.
    fn name(&self) -> &str;
    /// The type of every result.
    fn return_type(&self) -> &DataType;
    /// The function over one batch: `args` in the bound order, each a
    /// column of `rows` values or a one-row literal. The result has `rows`
    /// values.
    ///
    /// # Errors
    /// The function's Spark errors (`ARITHMETIC_OVERFLOW` under ANSI, ...),
    /// and `INTERNAL_ERROR` for arguments that do not match the binding.
    fn invoke(&self, args: &[Arg], rows: usize) -> Result<ArrayRef, KrishivError>;
    /// As [`Self::invoke`], in the executing partition `partition` (Spark's
    /// partition index): a stateful function (`rand`, `uuid`,
    /// `monotonically_increasing_id`, ...) owns one value stream per
    /// partition, and this evaluates the next `rows` values of that
    /// stream. The default runs [`Self::invoke`], for the stateless
    /// functions.
    ///
    /// # Errors
    /// As [`Self::invoke`].
    fn invoke_in(
        &self,
        args: &[Arg],
        rows: usize,
        partition: u32,
    ) -> Result<ArrayRef, KrishivError> {
        let _ = partition;
        self.invoke(args, rows)
    }
}

/// The body of a bound function: computes over [`Inputs`] that hold at
/// least one column when `rows > 1`.
type Body = Box<dyn Fn(&Inputs<'_>) -> Result<ArrayRef, KrishivError> + Send + Sync>;

/// The body of a stateful bound function: computes over [`Inputs`] in the
/// executing partition `partition`, advancing that partition's stream once
/// per row it produces. A stateful body always computes every row (never
/// the one-row broadcast of [`Body`]), so the stream advances with the
/// rows even when every argument is a literal.
type PartitionedBody =
    Box<dyn Fn(&Inputs<'_>, u32) -> Result<ArrayRef, KrishivError> + Send + Sync>;

/// The one [`ScalarFunction`] implementation: a name, a type and a body.
struct Bound {
    name: &'static str,
    types: Vec<DataType>,
    return_type: DataType,
    body: Body,
    partitioned: Option<PartitionedBody>,
}

impl fmt::Debug for Bound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScalarFunction")
            .field("name", &self.name)
            .field("args", &self.types)
            .field("return_type", &self.return_type)
            .finish_non_exhaustive()
    }
}

impl ScalarFunction for Bound {
    fn name(&self) -> &str {
        self.name
    }

    fn return_type(&self) -> &DataType {
        &self.return_type
    }

    fn invoke(&self, args: &[Arg], rows: usize) -> Result<ArrayRef, KrishivError> {
        self.run(args, rows, 0)
    }

    fn invoke_in(
        &self,
        args: &[Arg],
        rows: usize,
        partition: u32,
    ) -> Result<ArrayRef, KrishivError> {
        self.run(args, rows, partition)
    }
}

impl Bound {
    /// Checks `args` against the binding, then computes `rows` values in
    /// `partition`.
    fn run(&self, args: &[Arg], rows: usize, partition: u32) -> Result<ArrayRef, KrishivError> {
        if args.len() != self.types.len() {
            return Err(internal(format!(
                "{} bound to {} arguments called with {}",
                self.name,
                self.types.len(),
                args.len()
            )));
        }
        for (a, t) in args.iter().zip(&self.types) {
            a.check(t, rows, self.name)?;
        }
        // No rows: nothing is computed, so nothing raises.
        if rows == 0 {
            return Ok(arrow_array::new_empty_array(&self.return_type));
        }
        let out = if let Some(run) = &self.partitioned {
            // A stateful body always computes every row, in partition
            // `partition`: the one-row broadcast below would repeat one
            // value instead of advancing the partition's stream.
            run(&Inputs::new(args, rows), partition)?
        } else if args.iter().all(|a| matches!(a, Arg::Scalar(_))) {
            // Every argument a literal: compute one row, then repeat it.
            let one: Vec<Arg> = args.iter().map(Arg::as_column).collect();
            let row = (self.body)(&Inputs::new(&one, 1))?;
            if rows == 1 {
                row
            } else {
                broadcast(&row, rows)?
            }
        } else {
            (self.body)(&Inputs::new(args, rows))?
        };
        if out.len() != rows || out.data_type() != &self.return_type {
            return Err(internal(format!(
                "{} returned {} rows of {} for {rows} rows of {}",
                self.name,
                out.len(),
                out.data_type(),
                self.return_type
            )));
        }
        Ok(out)
    }
}

/// A binding under construction: the body and return type a family's
/// binder chooses for the argument types.
struct Binding {
    return_type: DataType,
    body: Body,
    partitioned: Option<PartitionedBody>,
}

impl Binding {
    fn new(
        return_type: DataType,
        body: impl Fn(&Inputs<'_>) -> Result<ArrayRef, KrishivError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            return_type,
            body: Box::new(body),
            partitioned: None,
        }
    }

    /// A stateful binding: `body` computes every row in the executing
    /// partition (see [`PartitionedBody`]).
    fn partitioned(
        return_type: DataType,
        body: impl Fn(&Inputs<'_>, u32) -> Result<ArrayRef, KrishivError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            return_type,
            body: Box::new(|_: &Inputs<'_>| {
                Err(internal(
                    "a stateful function evaluated without a partition".to_owned(),
                ))
            }),
            partitioned: Some(Box::new(body)),
        }
    }
}

/// What a family's binder answers for a name: `None` when the name is not
/// one of its functions, else the name as listed in the family's `NAMES`
/// (a `'static` copy) and the binding or why there is none.
type FamilyResult = Option<(&'static str, Result<Binding, KrishivError>)>;

/// A family's binder.
type Binder = fn(&str, &[BindArg], &BindOptions) -> FamilyResult;

/// The families (their names and binder), in lookup order.
const FAMILIES: &[(&[&str], Binder)] = &[
    (array::NAMES, array::bind),
    (collection::NAMES, collection::bind),
    (string::NAMES, string::bind),
    (datetime::NAMES, datetime::bind),
    (nanos::NAMES, nanos::bind_family),
    (math::NAMES, math::bind),
    (regex::NAMES, regex::bind),
    (arith::NAMES, arith::bind),
    (hash::NAMES, hash::bind),
    (aes::NAMES, aes::bind),
    (bitmap::NAMES, bitmap::bind),
    (hll::NAMES, hll::bind),
    (theta::NAMES, theta::bind),
    (approx_top_k::NAMES, approx_top_k::bind),
    (tuple::NAMES, tuple::bind),
    (kll::NAMES, kll::bind),
    (interval::NAMES, interval::bind),
    (avro::NAMES, avro::bind),
    (protobuf::NAMES, protobuf::bind),
    (json::NAMES, json::bind),
    (map::NAMES, map::bind),
    (json_tuple::NAMES, json_tuple::bind),
    (session::NAMES, session::bind),
    (bitwise::NAMES, bitwise::bind),
    (predicate::NAMES, predicate::bind),
    (number::NAMES, number::bind),
    (misc::NAMES, misc::bind),
    (random::NAMES, random::bind),
    (shuffle::NAMES, shuffle::bind),
    (chars::NAMES, chars::bind),
    (codec::NAMES, codec::bind),
    (text43::NAMES, text43::bind),
    (r#struct::NAMES, r#struct::bind),
    (url::NAMES, url::bind),
    (geo::NAMES, geo::bind),
    (variant::NAMES, variant::bind),
    (csv::NAMES, csv::bind),
    (format::NAMES, format::bind),
    (xml::NAMES, xml::bind),
    (xpath::NAMES, xpath::bind),
    (vector::NAMES, vector::bind),
    (element::NAMES, element::bind),
    (time_window::NAMES, time_window::bind),
    (collation::NAMES, collation::bind),
    (array_edit::NAMES, array_edit::bind),
    (array_scan::NAMES, array_scan::bind),
    (array_set::NAMES, array_set::bind),
    (array_shape::NAMES, array_shape::bind),
];

/// The name of every scalar function [`bind_scalar`] binds, aliases
/// included, sorted.
#[must_use]
pub fn scalar_names() -> Vec<&'static str> {
    let mut names: Vec<&'static str> = FAMILIES
        .iter()
        .flat_map(|(names, _)| names.iter().copied())
        .collect();
    names.sort_unstable();
    names
}

/// Whether the result of the scalar function `name` depends only on its
/// arguments and `spark.sql.ansi.enabled`: the string (with its character and
/// encoding families), math, arithmetic, interval, struct and map families, and the zone-free
/// JSON functions (`schema_of_json`, `json_array_length`, `json_object_keys`,
/// `get_json_object`; `from_json` and `to_json` read the session time zone for
/// timestamps, and the map family also reads
/// `spark.sql.mapKeyDedupPolicy`). The datetime, session and hash families
/// read the session time zone, the user or the query start, so a caller that
/// evaluates a call before execution (constant folding) must not evaluate
/// those.
#[must_use]
pub fn is_argument_pure(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    if [
        "schema_of_json",
        "json_array_length",
        "json_object_keys",
        "get_json_object",
        "factorial",
    ]
    .contains(&lower.as_str())
    {
        return true;
    }
    [
        string::NAMES,
        chars::NAMES,
        codec::NAMES,
        text43::NAMES,
        math::NAMES,
        arith::NAMES,
        interval::NAMES,
        map::NAMES,
        r#struct::NAMES,
    ]
    .iter()
    .any(|names| names.contains(&lower.as_str()))
}

/// Whether `name` over constant arguments is one value for every row and
/// batch, so an enclosing call over it is constant too: the argument-pure
/// families ([`is_argument_pure`]) and the number family (`hex`, `unhex`,
/// `conv`, `format_number`, ...), which reads nothing but its arguments.
#[must_use]
pub fn is_constant_of_constants(name: &str) -> bool {
    is_argument_pure(name) || number::NAMES.contains(&name.to_ascii_lowercase().as_str())
}

/// Binds the scalar function `name` (ASCII case-insensitive) to `args`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a name with no binding, or argument
/// types the binding does not take (the analyzer's signatures make the
/// latter unreachable for analyzed plans); `INTERNAL_ERROR` for a literal
/// argument that is not one row.
pub fn bind_scalar(
    name: &str,
    args: &[BindArg],
    opts: &BindOptions,
) -> Result<Arc<dyn ScalarFunction>, KrishivError> {
    let lower = name.to_ascii_lowercase();
    if let Some(BindArg::Literal(a)) = args
        .iter()
        .find(|a| matches!(a, BindArg::Literal(a) if a.len() != 1))
    {
        return Err(internal(format!(
            "{lower}: a literal argument of {} rows",
            a.len()
        )));
    }
    if let Some(bound) = nanos::bind(&lower, args, opts) {
        return bound;
    }
    let Some((name, binding)) = FAMILIES
        .iter()
        .find_map(|(_, bind)| bind(&lower, args, opts))
    else {
        return Err(unsupported(format!("the function {lower}")));
    };
    let binding = binding?;
    Ok(Arc::new(Bound {
        name,
        types: args.iter().map(BindArg::data_type).collect(),
        return_type: binding.return_type,
        body: binding.body,
        partitioned: binding.partitioned,
    }))
}

/// The `'static` entry of `names` equal to `name`.
fn listed(names: &'static [&'static str], name: &str) -> Option<&'static str> {
    names.iter().copied().find(|n| *n == name)
}

/// `KRISHIV_UNSUPPORTED_FEATURE` for argument types `name` does not take.
fn bad_types(name: &str, args: &[BindArg]) -> KrishivError {
    let types: Vec<String> = args.iter().map(|a| a.data_type().to_string()).collect();
    unsupported(format!("{name}({})", types.join(", ")))
}

#[cfg(test)]
mod tests;
