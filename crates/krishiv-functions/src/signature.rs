// SPDX-License-Identifier: Apache-2.0
//! How the analyzer types a function call: the kinds of functions, the
//! Spark profile, argument types and constants, the implicit casts a
//! function asks for and its result type.

use std::fmt;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_types::DataType;

/// What kind of function a call is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum FunctionKind {
    /// One row in, one value out.
    Scalar,
    /// An aggregate (`sum`, `count`, ...).
    Aggregate,
    /// A window function (`row_number`, `rank`, ...).
    Window,
    /// A generator (`explode`, ...): one row in, many rows out.
    Generator,
}

impl FunctionKind {
    /// The kind's name as data (`"Scalar"`, `"Aggregate"`, `"Window"`, `"Generator"`).
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Scalar => "Scalar",
            Self::Aggregate => "Aggregate",
            Self::Window => "Window",
            Self::Generator => "Generator",
        }
    }

    /// A stable code per kind, for canonical encodings.
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::Scalar => 1,
            Self::Aggregate => 2,
            Self::Window => 3,
            Self::Generator => 4,
        }
    }
}

/// The Spark version whose behaviour a session follows (ADR 0003, 0008).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[non_exhaustive]
pub enum SparkProfile {
    /// Spark 3.5.
    V3_5,
    /// Spark 4.0.
    V4_0,
    /// Spark 4.1.
    V4_1,
    /// Spark 4.2.
    V4_2,
    /// Spark 4.3 (the default: P3's primary target).
    #[default]
    V4_3,
}

impl SparkProfile {
    /// Every profile, oldest first.
    pub const ALL: [Self; 5] = [Self::V3_5, Self::V4_0, Self::V4_1, Self::V4_2, Self::V4_3];

    /// The kernels' release line for this profile (the kernels model 4.0 as their oldest line;
    /// 3.5 behaves as it).
    #[must_use]
    pub const fn kernel_version(self) -> krishiv_kernels::SparkVersion {
        match self {
            Self::V3_5 | Self::V4_0 => krishiv_kernels::SparkVersion::V4_0,
            Self::V4_1 => krishiv_kernels::SparkVersion::V4_1,
            Self::V4_2 => krishiv_kernels::SparkVersion::V4_2,
            Self::V4_3 => krishiv_kernels::SparkVersion::V4_3,
        }
    }

    /// The release line, as `"4.2"`.
    #[must_use]
    pub const fn line(self) -> &'static str {
        match self {
            Self::V3_5 => "3.5",
            Self::V4_0 => "4.0",
            Self::V4_1 => "4.1",
            Self::V4_2 => "4.2",
            Self::V4_3 => "4.3",
        }
    }

    /// Which `quoteIfNeeded` this line writes names with.
    #[must_use]
    pub const fn name_rule(self) -> krishiv_common::names::NameRule {
        match self {
            Self::V3_5 => krishiv_common::names::NameRule::Spark35,
            Self::V4_0 | Self::V4_1 | Self::V4_2 | Self::V4_3 => {
                krishiv_common::names::NameRule::Spark4
            }
        }
    }

    /// A stable code per profile (`42` for 4.2), for fingerprints.
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::V3_5 => 35,
            Self::V4_0 => 40,
            Self::V4_1 => 41,
            Self::V4_2 => 42,
            Self::V4_3 => 43,
        }
    }

    /// The profile of a release line (`"4.2"`).
    #[must_use]
    pub fn from_line(line: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|p| p.line() == line)
    }
}

/// A literal argument's value, for functions whose typing reads it (the
/// field of `extract`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Constant {
    /// `NULL`.
    Null,
    /// A `BOOLEAN`.
    Boolean(bool),
    /// A `TINYINT` .. `BIGINT`.
    Integral(i64),
    /// A `STRING`.
    String(String),
    /// A `FLOAT`, `DOUBLE` or `DECIMAL`, as the integer it truncates to (what
    /// a cast to `INT` gives: the scale of `round(x, 1.5)`).
    Fractional(i64),
    /// A cast of a literal that Spark raises while folding it (overflow,
    /// malformed input); the function that reads the value raises it.
    Error(KrishivError),
    /// An ANSI interval: months of a year-month interval, microseconds of a
    /// day-time one (the argument's type says which).
    Interval(i64),
    /// A `TIMESTAMP` or `TIMESTAMP_NTZ`, in microseconds since the epoch.
    Timestamp(i64),
    /// A `BINARY` (a protobuf descriptor set, say).
    Binary(Vec<u8>),
    /// A `MAP<STRING, STRING>` with its entries in order, `None` for a NULL
    /// value (an options map); `map()` is the empty list.
    StringMap(Vec<(String, Option<String>)>),
}

/// The type of a value, as function signatures see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArgType {
    /// The type; `None` for an untyped `NULL`.
    pub data_type: Option<DataType>,
    /// Whether it may be null.
    pub nullable: bool,
}

impl ArgType {
    /// A value of type `data_type`.
    #[must_use]
    pub const fn new(data_type: DataType, nullable: bool) -> Self {
        Self {
            data_type: Some(data_type),
            nullable,
        }
    }
}

/// The arguments of a call as typing sees them: their types and, for
/// literal arguments, their values.
#[derive(Clone, Copy)]
pub struct CallTypes<'a> {
    args: &'a [ArgType],
    constants: &'a [Option<Constant>],
    literals: &'a [bool],
    foldable: &'a [bool],
    array_elements: Option<&'a [bool]>,
    sql: Option<&'a dyn Fn(usize) -> Option<String>>,
    bound_sql: Option<&'a dyn Fn(usize) -> Option<String>>,
    ansi: bool,
    decimal_loss: bool,
    case_sensitive: bool,
    concat_binary_as_string: bool,
    elt_output_as_string: bool,
    profile: SparkProfile,
    nanos_types: bool,
    allow_hash_on_map: bool,
}

impl fmt::Debug for CallTypes<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallTypes")
            .field("args", &self.args)
            .field("constants", &self.constants)
            .field("literals", &self.literals)
            .field("ansi", &self.ansi)
            .field("decimal_loss", &self.decimal_loss)
            .field("case_sensitive", &self.case_sensitive)
            .finish_non_exhaustive()
    }
}

impl<'a> CallTypes<'a> {
    /// `args`, with `constants[i]` the value of literal argument `i` (a
    /// shorter `constants` leaves the rest unknown).
    #[must_use]
    pub const fn new(args: &'a [ArgType], constants: &'a [Option<Constant>]) -> Self {
        Self {
            args,
            constants,
            literals: &[],
            foldable: &[],
            array_elements: None,
            sql: None,
            bound_sql: None,
            ansi: true,
            decimal_loss: true,
            case_sensitive: false,
            concat_binary_as_string: false,
            elt_output_as_string: false,
            profile: SparkProfile::V4_3,
            nanos_types: false,
            allow_hash_on_map: false,
        }
    }

    /// With `literals[i]` telling whether argument `i` is a plain literal
    /// (not merely foldable). Without it, every constant counts as a
    /// literal.
    #[must_use]
    pub const fn with_literals(mut self, literals: &'a [bool]) -> Self {
        self.literals = literals;
        self
    }

    /// With `foldable[i]` telling whether argument `i` is foldable in Spark's sense (no column, subquery or
    /// non-deterministic call), whether or not it folds to a [`Constant`] here.
    #[must_use]
    pub const fn with_foldable(mut self, foldable: &'a [bool]) -> Self {
        self.foldable = foldable;
        self
    }

    /// Whether argument `i` is foldable; without [`Self::with_foldable`], whether it has a constant.
    #[must_use]
    pub fn foldable(&self, i: usize) -> bool {
        self.foldable
            .get(i)
            .copied()
            .unwrap_or_else(|| self.constant(i).is_some())
    }

    /// With `nullable[i]` telling whether element `i` can be NULL, for a first argument that is
    /// an `array(..)` call.
    #[must_use]
    pub const fn with_array_elements(mut self, nullable: &'a [bool]) -> Self {
        self.array_elements = Some(nullable);
        self
    }

    /// The elements' nullability of a first argument that is an `array(..)` call, else `None`.
    #[must_use]
    pub const fn array_elements(&self) -> Option<&'a [bool]> {
        self.array_elements
    }

    /// With the session's Spark profile (Spark 4.3 by default): a few rules differ by release
    /// (`current_time(p)` takes `p` up to 6 before 4.3, up to 9 from it).
    #[must_use]
    pub const fn with_profile(mut self, profile: SparkProfile) -> Self {
        self.profile = profile;
        self
    }

    /// The session's Spark profile.
    #[must_use]
    pub const fn profile(&self) -> SparkProfile {
        self.profile
    }

    /// With `spark.sql.timestampNanosTypes.enabled` (off by default): a schema string (`from_json`,
    /// `from_csv`) may name `TIMESTAMP[_NTZ|_LTZ](7..=9)` on the 4.3 profile.
    #[must_use]
    pub const fn with_nanos_types(mut self, enabled: bool) -> Self {
        self.nanos_types = enabled;
        self
    }

    /// The grammar of a type string in a call: the profile's (4.3's from 4.3 on), with the
    /// nanosecond types when they are enabled.
    #[must_use]
    pub const fn type_grammar(&self) -> krishiv_types::TypeGrammar {
        krishiv_types::TypeGrammar::new(self.profile as u8 >= SparkProfile::V4_3 as u8)
            .with_nanos(self.nanos_types)
    }

    /// With `spark.sql.ansi.enabled = ansi` (on by default): some legacy
    /// typing rules differ.
    #[must_use]
    pub const fn with_ansi(mut self, ansi: bool) -> Self {
        self.ansi = ansi;
        self
    }

    /// `spark.sql.ansi.enabled`.
    #[must_use]
    pub const fn ansi(&self) -> bool {
        self.ansi
    }

    /// With `spark.sql.decimalOperations.allowPrecisionLoss = loss` (on by
    /// default): decimal arithmetic result types follow it.
    #[must_use]
    pub const fn with_decimal_loss(mut self, loss: bool) -> Self {
        self.decimal_loss = loss;
        self
    }

    /// `spark.sql.decimalOperations.allowPrecisionLoss`.
    #[must_use]
    pub const fn decimal_loss(&self) -> bool {
        self.decimal_loss
    }

    /// With `spark.sql.caseSensitive` (default off): struct field names
    /// match by case when nested types meet.
    #[must_use]
    pub const fn with_case_sensitive(mut self, case_sensitive: bool) -> Self {
        self.case_sensitive = case_sensitive;
        self
    }

    /// With `spark.sql.function.concatBinaryAsString` (default off): `concat`
    /// of binaries returns a string.
    #[must_use]
    pub const fn with_concat_binary_as_string(mut self, on: bool) -> Self {
        self.concat_binary_as_string = on;
        self
    }

    /// `spark.sql.function.concatBinaryAsString`.
    #[must_use]
    pub const fn concat_binary_as_string(&self) -> bool {
        self.concat_binary_as_string
    }

    /// With `spark.sql.function.eltOutputAsString` (default off): `elt` of
    /// binaries returns a string.
    #[must_use]
    pub const fn with_elt_output_as_string(mut self, on: bool) -> Self {
        self.elt_output_as_string = on;
        self
    }

    /// `spark.sql.function.eltOutputAsString`.
    #[must_use]
    pub const fn elt_output_as_string(&self) -> bool {
        self.elt_output_as_string
    }

    /// With `spark.sql.legacy.allowHashOnMapType` (default off): `hash` and
    /// `xxhash64` accept an argument holding a map.
    #[must_use]
    pub const fn with_allow_hash_on_map(mut self, on: bool) -> Self {
        self.allow_hash_on_map = on;
        self
    }

    /// `spark.sql.legacy.allowHashOnMapType`.
    #[must_use]
    pub const fn allow_hash_on_map(&self) -> bool {
        self.allow_hash_on_map
    }

    /// `spark.sql.caseSensitive`.
    #[must_use]
    pub const fn case_sensitive(&self) -> bool {
        self.case_sensitive
    }

    /// With `sql(i)` rendering argument `i` as Spark's errors quote it
    /// (`extract`'s `INVALID_EXTRACT_FIELD` names the source); rendered
    /// only when a rule asks.
    #[must_use]
    pub const fn with_sql(mut self, sql: &'a dyn Fn(usize) -> Option<String>) -> Self {
        self.sql = Some(sql);
        self
    }

    /// The SQL text of argument `i`, when known.
    #[must_use]
    pub fn sql(&self, i: usize) -> Option<String> {
        self.sql.and_then(|f| f(i))
    }

    /// With `bound_sql(i)` rendering the bound argument `i`: lambdas read
    /// with Spark's `namedlambdavariable()` variables, as quotes of the
    /// lambda itself and output names show them. Rendered only when a rule
    /// asks; falls back to [`Self::sql`] when unset.
    #[must_use]
    pub const fn with_bound_sql(mut self, bound_sql: &'a dyn Fn(usize) -> Option<String>) -> Self {
        self.bound_sql = Some(bound_sql);
        self
    }

    /// The bound SQL text of argument `i`, when known.
    #[must_use]
    pub fn bound_sql(&self, i: usize) -> Option<String> {
        self.bound_sql.and_then(|f| f(i)).or_else(|| self.sql(i))
    }

    /// The argument types.
    #[must_use]
    pub const fn args(&self) -> &'a [ArgType] {
        self.args
    }

    /// The type of argument `i`.
    #[must_use]
    pub fn data_type(&self, i: usize) -> Option<&'a DataType> {
        self.args.get(i).and_then(|a| a.data_type.as_ref())
    }

    /// The value of argument `i`, when it is a literal.
    #[must_use]
    pub fn constant(&self, i: usize) -> Option<&'a Constant> {
        self.constants.get(i).and_then(Option::as_ref)
    }

    /// Whether argument `i` is a plain literal: what Spark's rules that
    /// match `Literal(..)` (the `ignoreNulls` flag of `first`) require, as
    /// opposed to the foldable expressions [`Self::constant`] also gives.
    #[must_use]
    pub fn is_literal(&self, i: usize) -> bool {
        match self.literals.get(i) {
            Some(plain) => *plain && self.constant(i).is_some(),
            None => self.constant(i).is_some(),
        }
    }

    /// Whether argument `i` is a plain literal, whether or not it folds to
    /// a [`Constant`] (a timestamp or binary literal has no constant, but
    /// Spark still folds it): what `schema_of_csv` needs to tell an
    /// unfoldable literal from a non-foldable expression.
    #[must_use]
    pub fn is_plain_literal(&self, i: usize) -> bool {
        self.literals.get(i).is_some_and(|plain| *plain)
    }

    /// Whether any argument may be null.
    #[must_use]
    pub fn any_nullable(&self) -> bool {
        self.args.iter().any(|a| a.nullable)
    }
}

/// A function's result type for its (cast) arguments. A closure, so
/// catalog and session functions can carry state.
pub type ResultType = Arc<dyn Fn(&CallTypes<'_>) -> Result<ArgType, KrishivError> + Send + Sync>;

/// A type an argument must have (Spark's `ExpectsInputTypes`); the analyzer
/// casts an argument of another type to it where Spark's ANSI implicit
/// casts allow, else fails with `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum InputType {
    /// Any type, as it is.
    Any,
    /// Exactly this type.
    Exact(DataType),
    /// The start date of `date_add` and `date_sub`: a `DATE`, which a string, `TIMESTAMP` or
    /// `TIMESTAMP_NTZ` becomes as for [`Self::Exact`]. A `TIME` is never cast: Spark's `DateAdd` and
    /// `DateSub` are `ExpectsInputTypes`, so no implicit cast reaches them, and only
    /// `DateTimeOperations` casts their start (from a timestamp, or a string with ANSI off), so a
    /// `TIME` is `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`, not the refused cast other `DATE`
    /// parameters report (Spark 4.2.0 source and run: `date_add(TIME'12:00:00', 1)`).
    StartDate,
    /// A bound of a temporal `sequence`: a `DATE`, `TIMESTAMP` or `TIMESTAMP_NTZ` is cast to this
    /// datetime type (Spark's common type of the two bounds); any other argument as for [`Self::Exact`].
    DatetimeBound(DataType),
    /// This type and no other: an untyped `NULL` becomes it, any other
    /// type is `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` (Spark's `if`
    /// checks its condition's type instead of casting it).
    Strict(DataType),
    /// One of these types, as it is: an untyped `NULL` becomes the first,
    /// any other type is `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` (no
    /// implicit casts, as Spark's `ExpectsInputTypes` types a
    /// `TypeCollection`: `unix_timestamp` takes a string, date or
    /// timestamp, never a number).
    StrictOneOf(Vec<DataType>),
    /// An integral, `STRING` or `BINARY` type, as it is (`count_min_sketch`'s value, which Spark names
    /// `("INTEGRAL" or "STRING" or "BINARY")`); an untyped `NULL` becomes `INT`.
    StrictIntegralStringOrBinary,
    /// Any `TIME(p)`, or a string (read as `TIME(6)`): Spark's `AnyTimeType` with its implicit cast from a
    /// string, as `time_trunc` takes it. Other time functions take [`Self::StrictOneOf`] times.
    AnyTimeOrString,
    /// Any numeric type; a string or untyped `NULL` becomes `DOUBLE`.
    /// `intervals`: Spark also takes ANSI intervals (it names them in the
    /// error; Krishiv has no interval values yet).
    Numeric {
        /// Whether Spark's required type names ANSI intervals.
        intervals: bool,
    },
    /// Any numeric type and nothing implicit: a string is
    /// `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` (Spark's `ExpectsInputTypes`
    /// with `NumericType`, as `timestamp_seconds` has it); an untyped `NULL`
    /// becomes `DOUBLE`.
    StrictNumeric,
    /// An integral or a decimal type, as it is, and nothing implicit (Spark's
    /// `TypeCollection(IntegralType, DecimalType)` under `ExpectsInputTypes`, as
    /// `timestamp_nanos` takes it); an untyped `NULL` becomes `BIGINT`.
    StrictIntegralOrDecimal,
    /// A nanosecond timestamp of either kind and precision, as it is, and nothing implicit (Spark 4.3's
    /// `AnyTimestampNanoType`, as `unix_nanos` takes it); an untyped `NULL` becomes `TIMESTAMP_LTZ(9)`.
    StrictTimestampNanos,
    /// Any timestamp, as it is, and nothing implicit: `TIMESTAMP`, `TIMESTAMP_NTZ` or a nanosecond one
    /// (Spark 4.3's `TypeCollection(AnyTimestampType, AnyTimestampNanoType)`, as `unix_micros`, `unix_millis`
    /// and `unix_seconds` take it); an untyped `NULL` becomes `TIMESTAMP`.
    StrictAnyTimestamp,
    /// What `sum` and `avg` take: [`Self::Numeric`] with ANSI intervals, and a
    /// `TIMESTAMP` too, read as seconds (`DOUBLE`; Spark 4.2 casts it, a
    /// `DATE` or `TIMESTAMP_NTZ` it refuses). Its message names no timestamp.
    NumericOrTimestamp,
    /// What `histogram_numeric` takes (Spark's `TypeCollection(NumericType,
    /// DateType, TimestampType, TimestampNTZType, YearMonthIntervalType,
    /// DayTimeIntervalType, AnyTimeType)`): these types stay as they are, a
    /// string or untyped `NULL` becomes `DOUBLE`.
    NumericOrTemporal,
    /// Any map type; an untyped `NULL` becomes `map<null, null>` (Spark's
    /// implicit cast of `NULL` to the abstract map type).
    Map,
    /// Any array type; an untyped `NULL` becomes `array<null>`.
    Array,
    /// One of these types (Spark's `TypeCollection`): an argument of one of
    /// them stays as it is, another is cast to the first it may be cast to
    /// implicitly.
    OneOf(Vec<DataType>),
}

impl InputType {
    /// The required type as Spark's errors print it.
    #[must_use]
    pub fn sql(&self) -> String {
        match self {
            Self::Any => "\"ANY\"".to_owned(),
            Self::Exact(t) | Self::Strict(t) | Self::DatetimeBound(t) => format!("\"{}\"", t.sql()),
            Self::StartDate => format!("\"{}\"", DataType::Date.sql()),
            Self::Map => "\"MAP\"".to_owned(),
            Self::Array => "\"ARRAY\"".to_owned(),
            Self::Numeric { intervals: false } | Self::StrictNumeric => "\"NUMERIC\"".to_owned(),
            Self::StrictIntegralOrDecimal => "(\"INTEGRAL\" or \"DECIMAL\")".to_owned(),
            Self::StrictTimestampNanos => {
                "\"(TIMESTAMP_LTZ(P) OR TIMESTAMP_NTZ(P) WITH P IN [7, 9])\"".to_owned()
            }
            Self::StrictAnyTimestamp => "(\"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)\" or \"(TIMESTAMP_LTZ(P) OR TIMESTAMP_NTZ(P) WITH P IN [7, 9])\")".to_owned(),
            Self::NumericOrTemporal => "(\"NUMERIC\" or \"DATE\" or \"TIMESTAMP\" or \"TIMESTAMP_NTZ\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL DAY TO SECOND\" or \"TIME\")".to_owned(),
            Self::Numeric { intervals: true } | Self::NumericOrTimestamp => {
                "\"NUMERIC\" or \"ANSI INTERVAL\"".to_owned()
            }
            // Spark's `AnyTimestampType` names itself in words. The time
            // fields also take a `TIME` (Spark types that overload
            // separately, so its message keeps the timestamp wording).
            Self::OneOf(types) | Self::StrictOneOf(types)
                if matches!(
                    types
                        .iter()
                        .filter(|t| !matches!(t, DataType::Time { .. }))
                        .collect::<Vec<_>>()
                        .as_slice(),
                    [DataType::Timestamp, DataType::TimestampNtz]
                ) =>
            {
                "\"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)\"".to_owned()
            }
            Self::OneOf(types) | Self::StrictOneOf(types) => {
                let names: Vec<String> = types.iter().map(|t| format!("\"{}\"", t.sql())).collect();
                format!("({})", names.join(" or "))
            }
            Self::StrictIntegralStringOrBinary => {
                "(\"INTEGRAL\" or \"STRING\" or \"BINARY\")".to_owned()
            }
            Self::AnyTimeOrString => {
                let names: Vec<String> = [6_u8, 0, 1, 2, 3, 4, 5]
                    .into_iter()
                    .map(|precision| format!("\"{}\"", DataType::Time { precision }.sql()))
                    .collect();
                format!("({})", names.join(" or "))
            }
        }
    }
}

/// Chooses a function's input types from its arguments, as Spark's
/// expression builders choose an overload (`lpad` on binary is the binary
/// pad, else the string pad).
#[derive(Clone, Copy)]
pub struct InputBuilder(pub fn(&CallTypes<'_>) -> Vec<InputType>);

impl fmt::Debug for InputBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InputBuilder")
    }
}

impl PartialEq for InputBuilder {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::fn_addr_eq(self.0, other.0)
    }
}

impl Eq for InputBuilder {}

/// An arithmetic operator whose argument typing a function reuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Operator {
    /// `+`.
    Add,
    /// `-`.
    Subtract,
    /// `*`.
    Multiply,
    /// `/`.
    Divide,
    /// `%`.
    Remainder,
}

/// How a function's arguments are cast before its result type is computed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Inputs {
    /// As they are.
    Any,
    /// Argument `i` takes `types[i]`; the last type repeats for further
    /// arguments.
    Expects(Vec<InputType>),
    /// `map(k1, v1, ...)`: the keys (even positions) and the values (odd)
    /// each take the type they meet at; `CREATE_MAP_KEY_DIFF_TYPES` and
    /// `CREATE_MAP_VALUE_DIFF_TYPES` when either side has none.
    Map,
    /// `map_concat(m1, ...)`: every argument must be a map
    /// (`MAP_CONCAT_DIFF_TYPES` otherwise, an untyped `NULL` included);
    /// with ANSI they must share the type ignoring nullability, without it
    /// they meet at their common type (`DATA_DIFF_TYPES` either way).
    MapConcat,
    /// `map_contains_key(map, key)`: the key meets the map's key type
    /// without string promotion, and both are cast to the wider key type;
    /// no casts when there is none (the result rule reports it).
    MapContainsKey,
    /// `array_append(arr, item)`, `array_prepend(arr, item)` and
    /// `array_insert(arr, pos, item)`: the item meets the array's element
    /// type (Spark's `findTightestCommonType`) and both are cast to it; `pos`
    /// is an `INT`. No casts when there is none (the result rule reports
    /// `ARRAY_FUNCTION_DIFF_TYPES`).
    ArrayItem,
    /// `array_contains(arr, value)`: the value meets the array's element
    /// type without string promotion (Spark's
    /// `findWiderTypeWithoutStringPromotionForTwo`) and both are cast to it.
    /// No casts when there is none, or when either side is an untyped
    /// `NULL` (the result rule reports `ARRAY_FUNCTION_DIFF_TYPES` and
    /// `NULL_TYPE`).
    ArrayContains,
    /// `array_union(a, b)`: both arrays are cast to the wider of their
    /// types; no casts when there is none (the result rule reports
    /// `BINARY_ARRAY_DIFF_TYPES`).
    ArrayPair,
    /// Every argument takes the type all of them meet at (`coalesce`);
    /// `DATATYPE_MISMATCH.DATA_DIFF_TYPES` when there is none.
    Common,
    /// As [`Inputs::Common`], but a string does not meet another type
    /// (`greatest`, `least`): `DATATYPE_MISMATCH.DATA_DIFF_TYPES`.
    CommonNoStrings,
    /// The first arguments take these types, one entry each; the others
    /// take the type they meet at (`if(cond, a, b)`, `nvl2(x, a, b)`).
    Leading(Vec<InputType>),
    /// As [`Inputs::Common`] with a hidden `0` argument (`zeroifnull(x)` is
    /// `coalesce(x, 0)`).
    CommonWithZero,
    /// The arguments must be comparable with `=`
    /// (`DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES` otherwise) but are not
    /// cast: the evaluator compares them, and the result has the first
    /// argument's type (`nullif(a, b)`). With `zero`, the single argument is
    /// compared with a hidden `0` (`nullifzero`).
    Comparable {
        /// Compare the argument with `0`.
        zero: bool,
    },
    /// Like the null-safe `<=>` operator: the arguments must be comparable
    /// (`DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES` otherwise) and are cast
    /// to their common type (`equal_null`).
    NullSafeEqual,
    /// The arguments of the arithmetic operator `op`: the implicit casts of
    /// `a op b` (`mod`, `try_add`, ...).
    Operator(Operator),
    /// As [`Inputs::Operator`], with implicit casts that are `TRY_CAST`s:
    /// `try_add('x', 1)` is NULL, not an error.
    TryOperator(Operator),
    /// As [`Inputs::Expects`], with the types chosen from the arguments.
    Built(InputBuilder),
}

impl Inputs {
    /// The input types for `call`: `None` for [`Inputs::Any`] and
    /// [`Inputs::Common`], which have no per-argument types.
    #[must_use]
    pub fn expected(&self, call: &CallTypes<'_>) -> Option<Vec<InputType>> {
        match self {
            Self::Any
            | Self::Common
            | Self::CommonNoStrings
            | Self::Leading(_)
            | Self::CommonWithZero
            | Self::Map
            | Self::MapConcat
            | Self::MapContainsKey
            | Self::ArrayItem
            | Self::ArrayContains
            | Self::ArrayPair
            | Self::Comparable { .. }
            | Self::NullSafeEqual
            | Self::Operator(_)
            | Self::TryOperator(_) => None,
            Self::Expects(types) => Some(types.clone()),
            Self::Built(b) => Some((b.0)(call)),
        }
    }
}

/// The argument counts a function takes, as Spark's arity check sees them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Arity {
    /// Bit `n` (for `n` up to [`Arity::PROBED`]): whether `n` arguments
    /// pass; counts above take the answer for [`Arity::PROBED`].
    counts: u8,
    /// Spark's `expectedNum` text for `WRONG_NUM_ARGS` (`"1"`, `"[2, 3]"`,
    /// `"> 0"`).
    expected: String,
    /// No count above this passes, when set (see [`Arity::with_ceiling`]).
    ceiling: Option<usize>,
}

impl Arity {
    /// The largest argument count probed one by one.
    pub const PROBED: usize = 6;

    /// `counts[n]` says whether `n` arguments pass, for `n` up to
    /// [`Arity::PROBED`]; `expected` is Spark's `expectedNum` text.
    #[must_use]
    pub fn new(counts: [bool; Self::PROBED + 1], expected: impl Into<String>) -> Self {
        let counts = counts
            .iter()
            .enumerate()
            .fold(0_u8, |acc, (n, ok)| acc | (u8::from(*ok) << n));
        Self {
            counts,
            expected: expected.into(),
            ceiling: None,
        }
    }

    /// Any number of arguments.
    #[must_use]
    pub fn any() -> Self {
        Self::new([true; Self::PROBED + 1], "")
    }

    /// Whether `n` arguments pass the arity check. Counts above [`Arity::PROBED`] take the answer for
    /// `PROBED`, unless the function has a [`ceiling`](Self::with_ceiling).
    #[must_use]
    pub fn accepts(&self, n: usize) -> bool {
        if self.ceiling.is_some_and(|max| n > max) {
            return false;
        }
        self.counts & (1 << n.min(Self::PROBED)) != 0
    }

    /// This arity with no count above `max` (a function whose Spark arity ends below what the probed counts
    /// tell: the probe stops at [`Arity::PROBED`], and `make_timestamp_ntz` takes at most 6).
    #[must_use]
    pub fn with_ceiling(mut self, max: usize) -> Self {
        self.ceiling = Some(max);
        self
    }

    /// Spark's `expectedNum` text.
    #[must_use]
    pub fn expected(&self) -> &str {
        &self.expected
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arity_counts() {
        let a = Arity::new([false, false, true, true, false, false, false], "[2, 3]");
        let ok: Vec<bool> = (0..9).map(|n| a.accepts(n)).collect();
        assert_eq!(
            ok,
            [false, false, true, true, false, false, false, false, false]
        );
        assert_eq!(a.expected(), "[2, 3]");
        let v = Arity::new([false, true, true, true, true, true, true], "> 0");
        assert!(v.accepts(40) && !v.accepts(0));
        assert!(Arity::any().accepts(0) && Arity::any().accepts(99));
        // A listed ceiling holds above the probed counts too (`make_timestamp_ntz` takes `[2, 6]`).
        let l = Arity::new([false, false, true, true, true, true, true], "[2, 6]").with_ceiling(6);
        assert!(l.accepts(6) && !l.accepts(7) && !l.accepts(40));
        let open = Arity::new([false, false, true, true, true, true, true], "[2, 6]");
        assert!(open.accepts(7));
    }

    #[test]
    fn required_types_print_as_spark() {
        assert_eq!(InputType::Any.sql(), r#""ANY""#);
        assert_eq!(InputType::Exact(DataType::Date).sql(), r#""DATE""#);
        assert_eq!(
            InputType::Numeric { intervals: true }.sql(),
            r#""NUMERIC" or "ANSI INTERVAL""#
        );
        assert_eq!(
            InputType::OneOf(vec![DataType::String, DataType::Binary]).sql(),
            r#"("STRING" or "BINARY")"#
        );
    }

    #[test]
    fn profiles_and_kinds() {
        for p in SparkProfile::ALL {
            assert_eq!(SparkProfile::from_line(p.line()), Some(p));
            assert_eq!(p.line().replace('.', ""), p.code().to_string());
        }
        assert_eq!(SparkProfile::from_line("3.4"), None);
        let codes: Vec<u8> = [
            FunctionKind::Scalar,
            FunctionKind::Aggregate,
            FunctionKind::Window,
            FunctionKind::Generator,
        ]
        .map(FunctionKind::code)
        .into();
        assert_eq!(codes, [1, 2, 3, 4]);
    }

    #[test]
    fn call_types_and_builders() {
        let args = [
            ArgType::new(DataType::String, false),
            ArgType {
                data_type: None,
                nullable: true,
            },
        ];
        let consts = [Some(Constant::String("x".to_owned()))];
        let call = CallTypes::new(&args, &consts);
        assert_eq!(call.data_type(0), Some(&DataType::String));
        assert_eq!(call.data_type(1), None);
        assert_eq!(call.constant(0), Some(&Constant::String("x".to_owned())));
        assert_eq!(call.constant(1), None);
        assert!(call.any_nullable());
        assert_eq!(call.args().len(), 2);
        assert_eq!(call.sql(0), None);
        assert!(call.ansi() && !call.with_ansi(false).ansi());
        assert!(format!("{call:?}").starts_with("CallTypes"));
        let sql = |i: usize| (i == 0).then(|| "a".to_owned());
        assert_eq!(call.with_sql(&sql).sql(0).as_deref(), Some("a"));
        fn pick(c: &CallTypes<'_>) -> Vec<InputType> {
            vec![InputType::Exact(
                c.data_type(0).cloned().unwrap_or(DataType::Binary),
            )]
        }
        let built = Inputs::Built(InputBuilder(pick));
        assert_eq!(
            built.expected(&call),
            Some(vec![InputType::Exact(DataType::String)])
        );
        assert_eq!(built, Inputs::Built(InputBuilder(pick)));
        assert_eq!(format!("{built:?}"), "Built(InputBuilder)");
        assert_eq!(Inputs::Common.expected(&call), None);
        assert_eq!(
            Inputs::Expects(vec![InputType::Any]).expected(&call),
            Some(vec![InputType::Any])
        );
    }
}
